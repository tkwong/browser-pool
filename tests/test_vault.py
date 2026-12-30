"""Automated security and E2E tests for the encrypted web-login vault (Option B).

Runs in-process against TestClient plus a loopback mock CDP HTTP + WebSocket
server. Zero real credentials, cluster resources, or external networks touched.
"""

import base64
import hashlib
import http.server
import importlib
import json
import os
import re
import secrets
import shutil
import stat
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode

REPO = Path(__file__).resolve().parent.parent
TEMP = Path(tempfile.mkdtemp(prefix="browser-pool-vault-test-"))

for key in list(os.environ):
    if key.startswith(("CF_ACCESS_", "CONTROL_URL_", "POD_", "CDP_URL_", "TIER_", "VIEW_URL_", "VAULT_")):
        os.environ.pop(key, None)

VAULT_KEY = secrets.token_hex(32)
os.environ.update(
    {
        "ALLOCATOR_SERVICE_TOKEN": "",
        "POOL_PODS": "chrome-vnc-0",
        "DEFAULT_TIER": "chrome-vnc",
        "PROFILES_DIR": str(TEMP),
        "AUDIT_LOG_PATH": str(TEMP / "audit.log"),
        "EPHEMERAL_ONLY_IDENTITIES": "huihui-bot.access",
        "QUICK_TUNNEL_ENABLED": "false",
        "MAX_LEASES_PER_TOKEN": "0",
        "CDP_URL_CHROME_VNC_0": "https://cdp-chrome-vnc-0.cartforge.net",
        "VAULT_PUBLIC_BASE_URL": "https://allocator.test",
        "VAULT_ALLOW_LOCALHOST_ORIGINS": "true",
    }
)

sys.path.insert(0, str(REPO / "allocator"))
main = importlib.import_module("main")
from fastapi.testclient import TestClient
from websockets.sync.server import serve as ws_serve

# Stub side-effects unrelated to vault
main._cdp_health = lambda pod: "healthy"
main._spawn_quick_tunnel = lambda pod, lease_id: (None, None)
main._inject_profile_into_pod = lambda pod, profile: {"cookies": 0}
main._sidecar_viewers = lambda pod: 0
main._sidecar_status = lambda pod: {"chromium_alive": True}
main._sidecar_tabs = lambda pod: []
main._bin_profile_before_wipe = lambda *args, **kwargs: None
main._wipe_pod_profile = lambda pod: True


def _jwt(claims: dict) -> dict:
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=").decode()
    return {"Cf-Access-Jwt-Assertion": f"e30.{payload}.synthetic"}


AGENT_A = _jwt({"common_name": "agent-a.access"})
AGENT_B = _jwt({"common_name": "agent-b.access"})
HUMAN = _jwt({"email": "owner@example.com"})
OTHER_HUMAN = _jwt({"email": "intruder@example.com"})
EPH = _jwt({"common_name": "huihui-bot.access"})


class _MockCDPServer:
    def __init__(self):
        self.page_url = "https://www.penana.com/login.php"
        self.live_origin = "https://www.penana.com"
        self.password_type = "password"
        self.inserted_texts: list[str] = []
        self.key_events: list[dict] = []
        self.ws_connections = 0
        self.clicked_selectors: list[str] = []
        self._field_values: dict[str, str] = {}
        self._focused_selector: str | None = None
        srv_ref = self

        def ws_handler(websocket):
            srv_ref.ws_connections += 1
            for raw in websocket:
                msg = json.loads(raw)
                mid = msg["id"]
                method = msg["method"]
                params = msg.get("params") or {}
                if method == "Runtime.evaluate":
                    expr = params.get("expression", "")
                    if expr == "location.origin":
                        val = srv_ref.live_origin
                    elif "el.click()" in expr:
                        m = re.search(r'querySelector\((["\'].*?["\'])\)', expr)
                        sel = json.loads(m.group(1)) if m else ""
                        srv_ref.clicked_selectors.append(sel)
                        val = True
                    elif "el.dispatchEvent(new Event('change'" in expr:
                        m = re.search(r'querySelector\((["\'].*?["\'])\)', expr)
                        sel = json.loads(m.group(1)) if m else ""
                        val = len(srv_ref._field_values.get(sel, "")) > 0
                    elif "el.focus()" in expr:
                        m = re.search(r'querySelector\((["\'].*?["\'])\)', expr)
                        sel = json.loads(m.group(1)) if m else ""
                        require_pw = "if (true &&" in expr
                        if require_pw and srv_ref.password_type != "password":
                            val = {"ok": False, "error": "target_not_password_input"}
                        else:
                            srv_ref._focused_selector = sel
                            srv_ref._field_values[sel] = ""
                            val = {"ok": True}
                    else:
                        val = None
                    websocket.send(json.dumps({"id": mid, "result": {"result": {"value": val}}}))
                elif method == "Input.insertText":
                    txt = params.get("text", "")
                    srv_ref.inserted_texts.append(txt)
                    if srv_ref._focused_selector is not None:
                        srv_ref._field_values[srv_ref._focused_selector] = txt
                    websocket.send(json.dumps({"id": mid, "result": {}}))
                elif method == "Input.dispatchKeyEvent":
                    srv_ref.key_events.append(params)
                    websocket.send(json.dumps({"id": mid, "result": {}}))
                else:
                    websocket.send(json.dumps({"id": mid, "result": {}}))

        self.ws_server = ws_serve(ws_handler, "127.0.0.1", 0)
        self.ws_port = self.ws_server.socket.getsockname()[1]
        self.ws_thread = threading.Thread(target=self.ws_server.serve_forever, daemon=True)
        self.ws_thread.start()

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/json/list":
                    body = json.dumps([
                        {
                            "type": "page",
                            "url": srv_ref.page_url,
                            "webSocketDebuggerUrl": f"ws://127.0.0.1:{srv_ref.ws_port}/devtools/page/1",
                        }
                    ]).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(404)
                    self.end_headers()

        self.http_server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http_port = self.http_server.server_port
        self.http_thread = threading.Thread(target=self.http_server.serve_forever, daemon=True)
        self.http_thread.start()

    def close(self):
        self.http_server.shutdown()
        self.http_server.server_close()
        self.ws_server.shutdown()


class VaultTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(main.app)
        cls.cdp = _MockCDPServer()

    @classmethod
    def tearDownClass(cls):
        cls.cdp.close()
        shutil.rmtree(TEMP, ignore_errors=True)

    def setUp(self):
        os.environ["VAULT_ENCRYPTION_KEY"] = VAULT_KEY
        os.environ["VAULT_ALLOWED_EMAILS"] = "owner@example.com"
        os.environ["POD_INTERNAL_URL_CHROME_VNC_0"] = f"http://127.0.0.1:{self.cdp.http_port}"
        main._vault_intakes.clear()
        main._vault_intake_by_id.clear()
        if main.VAULT_DIR.exists():
            shutil.rmtree(main.VAULT_DIR)
        audit = Path(main.AUDIT_LOG_PATH)
        if audit.exists():
            audit.unlink()
        self.cdp.page_url = "https://www.penana.com/login.php"
        self.cdp.live_origin = "https://www.penana.com"
        self.cdp.password_type = "password"
        self.cdp.inserted_texts.clear()
        self.cdp.key_events.clear()
        self.cdp.ws_connections = 0
        self.cdp.clicked_selectors.clear()
        self.cdp._field_values.clear()
        self.cdp._focused_selector = None
        # Release any leftover lease
        with main._lock:
            main._state["chrome-vnc-0"] = None
            main._lease_to_pod.clear()

    def _create_and_save(self, name="penana-main", origins=None, username="user@example.com", password="synthetic-pw-value-9988"):
        origins = origins or ["https://www.penana.com"]
        r = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": name, "label": "Penana Login", "allowed_origins": origins},
        )
        self.assertEqual(r.status_code, 201, r.text)
        data = r.json()
        token = data["intake_url"].rsplit("/", 1)[1]
        g = self.client.get(f"/vault/intake/{token}", headers=HUMAN)
        self.assertEqual(g.status_code, 200)
        self.assertEqual(g.headers.get("cache-control"), "no-store")
        self.assertIn("default-src 'none'", g.headers.get("content-security-policy", ""))
        csrf = re.search(r"name='csrf_token' value='([^']+)'", g.text).group(1)
        p = self.client.post(
            f"/vault/intake/{token}",
            headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded", "Origin": "http://testserver"},
            content=urlencode({"csrf_token": csrf, "username": username, "password": password}),
        )
        self.assertEqual(p.status_code, 200, p.text)
        return data, token, csrf

    def test_unconfigured_key_returns_503(self):
        os.environ.pop("VAULT_ENCRYPTION_KEY", None)
        r = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": "test-x", "label": "Test", "allowed_origins": ["https://example.com"]},
        )
        self.assertEqual(r.status_code, 503)

    def test_human_sso_required_and_csrf_origin_single_use(self):
        r = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": "penana-sec", "label": "Penana", "allowed_origins": ["https://www.penana.com"]},
        )
        self.assertEqual(r.status_code, 201)
        token = r.json()["intake_url"].rsplit("/", 1)[1]
        intake_id = r.json()["intake_id"]

        # Service token and unauthorized human blocked on human-only routes
        for hdrs in (AGENT_A, OTHER_HUMAN, {}):
            self.assertEqual(self.client.get(f"/vault/intake/{token}", headers=hdrs).status_code, 403)
            self.assertEqual(self.client.post(f"/vault/intake/{token}", headers=hdrs, content="x=1").status_code, 403)
            self.assertEqual(self.client.get("/vault/manage", headers=hdrs).status_code, 403)

        # GET form & check wrong CSRF / wrong Origin
        g = self.client.get(f"/vault/intake/{token}", headers=HUMAN)
        csrf = re.search(r"name='csrf_token' value='([^']+)'", g.text).group(1)
        self.assertEqual(
            self.client.post(
                f"/vault/intake/{token}",
                headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded", "Origin": "https://evil.example"},
                content=urlencode({"csrf_token": csrf, "username": "u", "password": "p"}),
            ).status_code,
            403,
        )
        self.assertEqual(
            self.client.post(
                f"/vault/intake/{token}",
                headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded"},
                content=urlencode({"csrf_token": "wrong", "username": "u", "password": "p"}),
            ).status_code,
            403,
        )

        # Valid save -> single-use replay rejected with 410
        ok = self.client.post(
            f"/vault/intake/{token}",
            headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded"},
            content=urlencode({"csrf_token": csrf, "username": "u", "password": "secret-do-not-store-plain"}),
        )
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(
            self.client.get(f"/vault/intake/{token}", headers=HUMAN).status_code,
            410,
        )
        self.assertEqual(
            self.client.post(
                f"/vault/intake/{token}",
                headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded"},
                content=urlencode({"csrf_token": csrf, "username": "u", "password": "p2"}),
            ).status_code,
            410,
        )

        # Verify file permissions, encryption, metadata-only status, and clean audit log
        enc_path = main.VAULT_DIR / "penana-sec.enc"
        self.assertEqual(stat.S_IMODE(enc_path.stat().st_mode), 0o600)
        self.assertNotIn("secret-do-not-store-plain", enc_path.read_text())
        self.assertNotIn("secret-do-not-store-plain", Path(main.AUDIT_LOG_PATH).read_text())
        st = self.client.get(f"/vault/intakes/{intake_id}", headers=AGENT_A).json()
        self.assertEqual(st["status"], "saved")
        self.assertNotIn("csrf_token", st)
        self.assertNotIn("intake_token", st)
        self.assertNotIn("secret-do-not-store-plain", json.dumps(st))
        listing = self.client.get("/vault/secrets", headers=AGENT_A).json()
        self.assertEqual(listing["secrets"][0]["name"], "penana-sec")
        self.assertNotIn("secret-do-not-store-plain", json.dumps(listing))

        # AAD tamper check: decrypting under a different name must fail
        env = json.loads(enc_path.read_text())
        with self.assertRaises(main.HTTPException) as ctx:
            main._vault_decrypt("other-name", env["nonce_b64"], env["ciphertext_b64"])
        self.assertEqual(ctx.exception.status_code, 500)

    def test_expired_intake_returns_410(self):
        r = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": "penana-exp", "label": "Expired", "allowed_origins": ["https://www.penana.com"], "ttl_seconds": 60},
        )
        token = r.json()["intake_url"].rsplit("/", 1)[1]
        intake_id = r.json()["intake_id"]
        main._vault_intakes[token]["expires_at_ts"] = (datetime.now(timezone.utc) - timedelta(seconds=1)).timestamp()
        self.assertEqual(self.client.get(f"/vault/intake/{token}", headers=HUMAN).status_code, 410)
        self.assertEqual(self.client.get(f"/vault/intakes/{intake_id}", headers=AGENT_A).json()["status"], "expired")

    def test_fill_security_guards_and_happy_path(self):
        # Verify real WS URL rewriting pins host/port to the pod's internal URL
        self.assertEqual(
            main._cdp_ws_url_for_pod("chrome-vnc-0", "ws://evil.example:9999/devtools/page/1"),
            f"ws://127.0.0.1:{self.cdp.http_port}/devtools/page/1",
        )
        orig_ws_fn = main._cdp_ws_url_for_pod
        main._cdp_ws_url_for_pod = lambda pod, raw: f"ws://127.0.0.1:{self.cdp.ws_port}/devtools/page/1"
        self.addCleanup(setattr, main, "_cdp_ws_url_for_pod", orig_ws_fn)

        self._create_and_save(password="ultra-secret-pw-7766", username="writer@example.com")
        acq = self.client.post("/acquire", headers=AGENT_A, json={"ttl": 60})
        self.assertEqual(acq.status_code, 200)
        lease_id = acq.json()["lease_id"]

        # Lease owned by AGENT_A cannot be filled by AGENT_B
        r_owner = self.client.post(
            "/vault/fill",
            headers=AGENT_B,
            json={"lease_id": lease_id, "name": "penana-main", "password_selector": "#pw"},
        )
        self.assertEqual(r_owner.status_code, 403)
        self.assertEqual(r_owner.json()["detail"]["error"], "lease_not_owned")

        # Origin mismatch at /json/list blocks BEFORE opening WebSocket
        self.cdp.page_url = "https://phishing.example/login.php"
        r_orig = self.client.post(
            "/vault/fill",
            headers=AGENT_A,
            json={"lease_id": lease_id, "name": "penana-main", "password_selector": "#pw"},
        )
        self.assertEqual(r_orig.status_code, 403)
        self.assertEqual(r_orig.json()["detail"]["error"], "origin_mismatch")
        self.assertEqual(self.cdp.ws_connections, 0)

        # Redirect TOCTOU mismatch at live location.origin blocks BEFORE insertText
        self.cdp.page_url = "https://www.penana.com/login.php"
        self.cdp.live_origin = "https://evil-redirect.example"
        r_toctou = self.client.post(
            "/vault/fill",
            headers=AGENT_A,
            json={"lease_id": lease_id, "name": "penana-main", "password_selector": "#pw"},
        )
        self.assertEqual(r_toctou.status_code, 403)
        self.assertEqual(self.cdp.inserted_texts, [])

        # password_selector targeting non-password input fails closed
        self.cdp.live_origin = "https://www.penana.com"
        self.cdp.password_type = "text"
        r_type = self.client.post(
            "/vault/fill",
            headers=AGENT_A,
            json={"lease_id": lease_id, "name": "penana-main", "password_selector": "#pw"},
        )
        self.assertEqual(r_type.status_code, 400)
        self.assertEqual(r_type.json()["detail"]["error"], "target_not_password_input")
        self.assertEqual(self.cdp.inserted_texts, [])

        # Happy path: fills username + password via CDP Input.insertText and clicks submit
        self.cdp.password_type = "password"
        r_ok = self.client.post(
            "/vault/fill",
            headers=AGENT_A,
            json={
                "lease_id": lease_id,
                "name": "penana-main",
                "tab_url": "https://www.penana.com/login.php",
                "username_selector": "#user",
                "password_selector": "#pw",
                "submit_selector": "button[type=submit]",
            },
        )
        self.assertEqual(r_ok.status_code, 200, r_ok.text)
        body = r_ok.json()
        self.assertEqual(body, {"ok": True, "name": "penana-main", "origin": "https://www.penana.com", "filled": ["username", "password"], "submitted": True})
        self.assertEqual(self.cdp.inserted_texts, ["writer@example.com", "ultra-secret-pw-7766"])
        self.assertEqual(self.cdp.clicked_selectors, ["button[type=submit]"])
        self.assertNotIn("ultra-secret-pw-7766", json.dumps(body))
        self.assertNotIn("ultra-secret-pw-7766", Path(main.AUDIT_LOG_PATH).read_text())

        # Ephemeral identity rejected
        self.assertEqual(self.client.get("/vault/secrets", headers=EPH).status_code, 403)

    def test_human_manage_and_delete(self):
        self._create_and_save(name="penana-del")
        m = self.client.get("/vault/manage", headers=HUMAN)
        self.assertEqual(m.status_code, 200)
        self.assertIn("penana-del", m.text)
        csrf = re.search(r"name='csrf_token' value='([^']+)'", m.text).group(1)
        d = self.client.post(
            "/vault/manage/delete",
            headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded", "Origin": "http://testserver"},
            content=urlencode({"name": "penana-del", "csrf_token": csrf}),
            follow_redirects=False,
        )
        self.assertEqual(d.status_code, 303)
        self.assertFalse((main.VAULT_DIR / "penana-del.enc").exists())
        self.assertEqual(self.client.get("/vault/secrets", headers=AGENT_A).json()["secrets"], [])

    def test_bilingual_ui_defaults_english_and_switches_chinese(self):
        r1 = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": "i18n-zh", "label": "Penana ZH", "allowed_origins": ["https://www.penana.com"]},
        )
        self.assertEqual(r1.status_code, 201)
        tok1 = r1.json()["intake_url"].rsplit("/", 1)[1]
        id1 = r1.json()["intake_id"]

        g_en = self.client.get(f"/vault/intake/{tok1}", headers=HUMAN)
        self.assertEqual(g_en.status_code, 200)
        self.assertIn("<html lang='en'>", g_en.text)
        self.assertIn("Encrypt &amp; Save", g_en.text)
        self.assertIn("Allowed origins:", g_en.text)
        self.assertIn("?lang=zh", g_en.text)

        g_zh = self.client.get(f"/vault/intake/{tok1}?lang=zh", headers=HUMAN)
        self.assertEqual(g_zh.status_code, 200)
        self.assertIn("<html lang='zh-Hant'>", g_zh.text)
        self.assertIn("加密儲存", g_zh.text)
        self.assertIn("只准填入網站:", g_zh.text)
        self.assertIn("?lang=en", g_zh.text)
        self.assertEqual(self.client.get(f"/vault/intakes/{id1}", headers=AGENT_A).json()["status"], "pending")

        csrf1 = re.search(r"name='csrf_token' value='([^']+)'", g_zh.text).group(1)
        p_zh = self.client.post(
            f"/vault/intake/{tok1}",
            headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded", "Origin": "http://testserver"},
            content=urlencode({"csrf_token": csrf1, "lang": "zh", "username": "u1", "password": "p1"}),
        )
        self.assertEqual(p_zh.status_code, 200)
        self.assertIn("已安全儲存", p_zh.text)

        r2 = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": "i18n-en", "label": "Penana EN", "allowed_origins": ["https://www.penana.com"]},
        )
        self.assertEqual(r2.status_code, 201)
        tok2 = r2.json()["intake_url"].rsplit("/", 1)[1]
        g2 = self.client.get(f"/vault/intake/{tok2}", headers=HUMAN)
        csrf2 = re.search(r"name='csrf_token' value='([^']+)'", g2.text).group(1)
        p_en = self.client.post(
            f"/vault/intake/{tok2}",
            headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded", "Origin": "http://testserver"},
            content=urlencode({"csrf_token": csrf2, "username": "u2", "password": "p2"}),
        )
        self.assertEqual(p_en.status_code, 200)
        self.assertIn("Saved Securely", p_en.text)

        m_en = self.client.get("/vault/manage", headers=HUMAN)
        self.assertEqual(m_en.status_code, 200)
        self.assertIn("<html lang='en'>", m_en.text)
        self.assertIn("Manage Secure Store", m_en.text)
        self.assertIn(">Delete</button>", m_en.text)

        m_zh = self.client.get("/vault/manage?lang=zh", headers=HUMAN)
        self.assertEqual(m_zh.status_code, 200)
        self.assertIn("<html lang='zh-Hant'>", m_zh.text)
        self.assertIn("Secure Store 管理", m_zh.text)
        self.assertIn(">刪除</button>", m_zh.text)

        csrf_del_zh = re.search(r"name='name' value='i18n-zh'><input type='hidden' name='csrf_token' value='([^']+)'", m_zh.text).group(1)
        d_zh = self.client.post(
            "/vault/manage/delete",
            headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded", "Origin": "http://testserver"},
            content=urlencode({"name": "i18n-zh", "csrf_token": csrf_del_zh, "lang": "zh"}),
            follow_redirects=False,
        )
        self.assertEqual(d_zh.status_code, 303)
        self.assertEqual(d_zh.headers.get("location"), "/vault/manage?lang=zh")

        csrf_del_en = re.search(r"name='name' value='i18n-en'><input type='hidden' name='csrf_token' value='([^']+)'", m_en.text).group(1)
        d_en = self.client.post(
            "/vault/manage/delete",
            headers={**HUMAN, "Content-Type": "application/x-www-form-urlencoded", "Origin": "http://testserver"},
            content=urlencode({"name": "i18n-en", "csrf_token": csrf_del_en}),
            follow_redirects=False,
        )
        self.assertEqual(d_en.status_code, 303)
        self.assertEqual(d_en.headers.get("location"), "/vault/manage")

    def test_trusted_tailscale_proxy_auth_and_forgery_rejected(self):
        proxy_secret = secrets.token_hex(32)
        os.environ["VAULT_TRUSTED_PROXY_SECRET"] = proxy_secret
        self.addCleanup(os.environ.pop, "VAULT_TRUSTED_PROXY_SECRET", None)

        r = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": "ts-proxy-test", "label": "TS Proxy Demo", "allowed_origins": ["https://www.penana.com"]},
        )
        self.assertEqual(r.status_code, 201)
        token = r.json()["intake_url"].rsplit("/", 1)[1]

        # Forged/missing secret rejected on all 4 human routes
        for bad_hdrs in (
            {"X-Vault-Human-Actor": "iphone194 (Tailscale)"},
            {"X-Vault-Proxy-Secret": "wrong" * 16, "X-Vault-Human-Actor": "iphone194 (Tailscale)"},
        ):
            self.assertEqual(self.client.get(f"/vault/intake/{token}", headers=bad_hdrs).status_code, 403)
            self.assertEqual(self.client.post(f"/vault/intake/{token}", headers=bad_hdrs, content="x=1").status_code, 403)
            self.assertEqual(self.client.get("/vault/manage", headers=bad_hdrs).status_code, 403)
            self.assertEqual(self.client.post("/vault/manage/delete", headers=bad_hdrs, content="x=1").status_code, 403)

        proxy_hdrs = {
            "X-Vault-Proxy-Secret": proxy_secret,
            "X-Vault-Human-Actor": "iphone194 (Tailscale)",
            "X-Forwarded-Proto": "https",
            "X-Forwarded-Host": "proxmox.tail0992b0.ts.net:8443",
        }
        g = self.client.get(f"/vault/intake/{token}", headers=proxy_hdrs)
        self.assertEqual(g.status_code, 200)
        csrf = re.search(r"name='csrf_token' value='([^']+)'", g.text).group(1)

        # Wrong Origin rejected even with valid proxy secret
        bad_origin = self.client.post(
            f"/vault/intake/{token}",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "https://evil.example"},
            content=urlencode({"csrf_token": csrf, "username": "u", "password": "p"}),
        )
        self.assertEqual(bad_origin.status_code, 403)

        # Valid Origin + proxy secret saves cleanly
        ok_save = self.client.post(
            f"/vault/intake/{token}",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "https://proxmox.tail0992b0.ts.net:8443"},
            content=urlencode({"csrf_token": csrf, "username": "u", "password": "synthetic-ts-pw"}),
        )
        self.assertEqual(ok_save.status_code, 200)
        self.assertIn("Saved Securely", ok_save.text)

        # Manage page displays Tailscale actor and delete works with matching Origin + CSRF
        m = self.client.get("/vault/manage", headers=proxy_hdrs)
        self.assertEqual(m.status_code, 200)
        self.assertIn("Signed in as iphone194 (Tailscale)", m.text)
        csrf_del = re.search(r"name='name' value='ts-proxy-test'><input type='hidden' name='csrf_token' value='([^']+)'", m.text).group(1)
        d = self.client.post(
            "/vault/manage/delete",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "https://proxmox.tail0992b0.ts.net:8443"},
            content=urlencode({"name": "ts-proxy-test", "csrf_token": csrf_del}),
            follow_redirects=False,
        )
        self.assertEqual(d.status_code, 303)
        self.assertEqual(d.headers.get("location"), "/vault/manage")

        # Unsetting VAULT_TRUSTED_PROXY_SECRET disables proxy auth immediately
        os.environ.pop("VAULT_TRUSTED_PROXY_SECRET", None)
        self.assertEqual(self.client.get("/vault/manage", headers=proxy_hdrs).status_code, 403)

    def test_safari_same_origin_referrer_policy_and_null_origin_guard(self):
        proxy_secret = secrets.token_hex(32)
        os.environ["VAULT_TRUSTED_PROXY_SECRET"] = proxy_secret
        self.addCleanup(os.environ.pop, "VAULT_TRUSTED_PROXY_SECRET", None)

        r = self.client.post(
            "/vault/intakes",
            headers=AGENT_A,
            json={"name": "safari-null-test", "label": "Safari Origin Demo", "allowed_origins": ["https://www.penana.com"]},
        )
        self.assertEqual(r.status_code, 201)
        token = r.json()["intake_url"].rsplit("/", 1)[1]

        proxy_hdrs = {
            "X-Vault-Proxy-Secret": proxy_secret,
            "X-Vault-Human-Actor": "macbook-air-1 (Tailscale)",
            "X-Forwarded-Proto": "https",
            "X-Forwarded-Host": "proxmox-1-1.tail0992b0.ts.net:8443",
        }
        g = self.client.get(f"/vault/intake/{token}", headers=proxy_hdrs)
        self.assertEqual(g.status_code, 200)
        self.assertEqual(g.headers.get("referrer-policy"), "same-origin")
        csrf = re.search(r"name='csrf_token' value='([^']+)'", g.text).group(1)

        m0 = self.client.get("/vault/manage", headers=proxy_hdrs)
        self.assertEqual(m0.status_code, 200)
        self.assertEqual(m0.headers.get("referrer-policy"), "same-origin")

        # Cross-site null origin rejected
        bad_cross = self.client.post(
            f"/vault/intake/{token}",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "null", "Sec-Fetch-Site": "cross-site"},
            content=urlencode({"csrf_token": csrf, "username": "u", "password": "p"}),
        )
        self.assertEqual(bad_cross.status_code, 403)
        self.assertEqual(bad_cross.json()["detail"]["error"], "origin_mismatch")

        # Evil origin rejected
        bad_evil = self.client.post(
            f"/vault/intake/{token}",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "https://evil.example"},
            content=urlencode({"csrf_token": csrf, "username": "u", "password": "p"}),
        )
        self.assertEqual(bad_evil.status_code, 403)
        self.assertEqual(bad_evil.json()["detail"]["error"], "origin_mismatch")

        # Same-origin null origin with invalid CSRF hits CSRF check (not origin_mismatch)
        bad_csrf = self.client.post(
            f"/vault/intake/{token}",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "null", "Sec-Fetch-Site": "same-origin"},
            content=urlencode({"csrf_token": "wrong", "username": "u", "password": "p"}),
        )
        self.assertEqual(bad_csrf.status_code, 403)
        self.assertIn("Security Check Failed", bad_csrf.text)
        self.assertNotIn("origin_mismatch", bad_csrf.text)

        # Same-origin null origin with valid CSRF saves cleanly
        ok_save = self.client.post(
            f"/vault/intake/{token}",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "null", "Sec-Fetch-Site": "same-origin"},
            content=urlencode({"csrf_token": csrf, "username": "u", "password": "synthetic-safari-pw"}),
        )
        self.assertEqual(ok_save.status_code, 200)
        self.assertIn("Saved Securely", ok_save.text)

        # Same-origin null origin delete with valid CSRF succeeds
        m1 = self.client.get("/vault/manage", headers=proxy_hdrs)
        self.assertEqual(m1.status_code, 200)
        csrf_del = re.search(r"name='name' value='safari-null-test'><input type='hidden' name='csrf_token' value='([^']+)'", m1.text).group(1)
        d = self.client.post(
            "/vault/manage/delete",
            headers={**proxy_hdrs, "Content-Type": "application/x-www-form-urlencoded", "Origin": "null", "Sec-Fetch-Site": "same-origin"},
            content=urlencode({"name": "safari-null-test", "csrf_token": csrf_del}),
            follow_redirects=False,
        )
        self.assertEqual(d.status_code, 303)
        self.assertEqual(d.headers.get("location"), "/vault/manage")


if __name__ == "__main__":
    unittest.main(verbosity=2)
