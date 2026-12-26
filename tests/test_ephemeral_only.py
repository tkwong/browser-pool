"""Focused tests for the ephemeral-only CF Access identity policy.

No allocator, cluster, network, real profile, or credential is touched. The app
runs in-process with a synthetic identity JWT and a temporary profile store.
"""

import base64
import importlib
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
TEMP = Path(tempfile.mkdtemp(prefix="browser-pool-ephemeral-test-"))

for key in list(os.environ):
    if key.startswith(("CF_ACCESS_", "CONTROL_URL_", "POD_", "CDP_URL_", "TIER_", "VIEW_URL_")):
        os.environ.pop(key, None)
for key in (
    "ALLOCATOR_SERVICE_TOKEN", "POOL_PODS", "DEFAULT_TIER", "PROFILES_DIR",
    "AUDIT_LOG_PATH", "EPHEMERAL_ONLY_IDENTITIES", "QUICK_TUNNEL_ENABLED",
    "MAX_LEASES_PER_TOKEN",
):
    os.environ.pop(key, None)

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
    }
)

sys.path.insert(0, str(REPO / "allocator"))
main = importlib.import_module("main")
from fastapi.testclient import TestClient

client = TestClient(main.app)
EPHEMERAL = "huihui-bot.access"
EXISTING = "existing-agent.access"
PROFILE_BODY = {"cookies": [], "origins": []}
PASSKEY_BODY = {
    "credentials": [
        {"credentialId": "synthetic-id", "privateKey": "synthetic-not-a-real-key", "rpId": "example.com"}
    ]
}
TRASH_ID = "20261104T000000Z-test-abc123"


def headers(identity):
    payload = base64.urlsafe_b64encode(json.dumps({"common_name": identity}).encode()).rstrip(b"=").decode()
    return {"Cf-Access-Jwt-Assertion": f"e30.{payload}.synthetic"}


EPH = headers(EPHEMERAL)
OLD = headers(EXISTING)
PASS = FAIL = 0


def eq(label, got, want):
    global PASS, FAIL
    if got == want:
        PASS += 1
        print(f"  ok  {label}: {got!r}")
    else:
        FAIL += 1
        print(f"  FAIL {label}: got {got!r}, want {want!r}")


def call(method, path, identity, **kwargs):
    return client.request(method, path, headers=identity, **kwargs)


# External side effects are stubbed at the network/filesystem boundary. All
# routing, identity parsing, status codes, and profile-store operations are real.
main._cdp_health = lambda pod: "healthy"
main._spawn_quick_tunnel = lambda pod, lease_id: (None, None)
main._inject_profile_into_pod = lambda pod, profile: {"cookies": len(profile.get("cookies", []))}
main._sidecar_viewers = lambda pod: 0
main._sidecar_status = lambda pod: {"chromium_alive": True}
main._sidecar_tabs = lambda pod: []
main._bin_profile_before_wipe = lambda *args, **kwargs: None
main._wipe_pod_profile = lambda pod: True
main._snapshot_profile_from_pod = lambda pod, include_service_worker=False: (
    b"synthetic-tar", {"sha256": "synthetic", "paths": []}
)
main._audit = lambda *args, **kwargs: None
main._track_exhausted = lambda kind: None

(TEMP / "passkeys").mkdir(parents=True)
(TEMP / "trash").mkdir()
(TEMP / "example.json").write_text(json.dumps(PROFILE_BODY))
(TEMP / "passkeys" / "example.json").write_text(json.dumps(PASSKEY_BODY))


def reset_trash():
    (TEMP / "trash" / f"{TRASH_ID}.tar.gz").write_bytes(b"synthetic-tar")
    (TEMP / "trash" / f"{TRASH_ID}.meta.json").write_text("{}")


reset_trash()

print("== ephemeral identity: every saved-state route is denied ==")
route_cases = [
    ("GET", "/profiles", {}),
    ("GET", "/profiles/example", {}),
    ("PUT", "/profiles/ephemeral-new", {"json": PROFILE_BODY}),
    ("DELETE", "/profiles/example", {}),
    ("GET", "/passkeys", {}),
    ("GET", "/passkeys/example", {}),
    ("PUT", "/passkeys/ephemeral-new", {"json": PASSKEY_BODY}),
    ("DELETE", "/passkeys/example", {}),
    ("GET", "/trash", {}),
    ("POST", f"/trash/{TRASH_ID}/restore", {"json": {"name": "ephemeral-rescue"}}),
    ("DELETE", f"/trash/{TRASH_ID}", {}),
    ("GET", "/admin/status", {}),
    ("GET", "/admin/log", {}),
    ("GET", "/vault/secrets", {}),
    ("POST", "/vault/intakes", {"json": {"name": "ephemeral-secret", "label": "Blocked", "allowed_origins": ["https://example.com"]}}),
    ("POST", "/vault/fill", {"json": {"lease_id": "nonexistent", "name": "ephemeral-secret", "password_selector": "input[type=password]"}}),
]
for method, path, kwargs in route_cases:
    response = call(method, path, EPH, **kwargs)
    eq(f"ephemeral {method} {path}", response.status_code, 403)
    eq("deny code", response.json().get("detail", {}).get("error"), "ephemeral_only")

print("== existing identity: the same routes keep working ==")
# The unguarded RED run may have deleted the deny fixtures; restore them so the
# allow checks are independent of the implementation being tested.
(TEMP / "example.json").write_text(json.dumps(PROFILE_BODY))
(TEMP / "passkeys" / "example.json").write_text(json.dumps(PASSKEY_BODY))
reset_trash()
for path in ("/profiles", "/profiles/example", "/passkeys", "/passkeys/example", "/trash", "/admin/status", "/admin/log"):
    response = call("GET", path, OLD)
    eq(f"existing GET {path}", response.status_code, 200)
eq("existing PUT profile", call("PUT", "/profiles/old-new", OLD, json=PROFILE_BODY).status_code, 200)
eq("existing DELETE profile", call("DELETE", "/profiles/old-new", OLD).status_code, 200)
eq("existing PUT passkeys", call("PUT", "/passkeys/old-new", OLD, json=PASSKEY_BODY).status_code, 200)
eq("existing DELETE passkeys", call("DELETE", "/passkeys/old-new", OLD).status_code, 200)
reset_trash()
eq("existing restore trash", call("POST", f"/trash/{TRASH_ID}/restore", OLD, json={"name": "old-rescue"}).status_code, 200)
reset_trash()
eq("existing delete trash", call("DELETE", f"/trash/{TRASH_ID}", OLD).status_code, 200)

print("== public status hides live lease links only from ephemeral identity ==")
eq("ephemeral GET /status", call("GET", "/status", EPH).status_code, 403)
eq("existing GET /status", call("GET", "/status", OLD).status_code, 200)
eq("anonymous GET /status unchanged", call("GET", "/status", {}).status_code, 200)

print("== empty policy keeps every caller unchanged ==")
saved_policy = main.EPHEMERAL_ONLY_IDENTITIES
try:
    main.EPHEMERAL_ONLY_IDENTITIES = set()
    eq("empty policy GET /profiles", call("GET", "/profiles", EPH).status_code, 200)
finally:
    main.EPHEMERAL_ONLY_IDENTITIES = saved_policy

print("== acquire and release: ephemeral browsing only ==")
response = call("POST", "/acquire", EPH, json={"ttl": 60})
eq("ephemeral acquire without profile", response.status_code, 200)
lease_id = response.json()["lease_id"]
response = call("POST", "/release", EPH, json={"lease_id": lease_id, "save_as": "forbidden"})
eq("ephemeral release save_as", response.status_code, 403)
if response.status_code != 403:
    # RED behaviour already released the first lease; acquire a fresh one for
    # the independent no-save_as check. GREEN keeps the original lease alive.
    response = call("POST", "/acquire", EPH, json={"ttl": 60})
    lease_id = response.json()["lease_id"]
response = call("POST", "/release", EPH, json={"lease_id": lease_id})
eq("ephemeral release without save_as", response.status_code, 200)
response = call("POST", "/acquire", EPH, json={"ttl": 60, "profile": "example"})
eq("ephemeral acquire with profile", response.status_code, 403)
if response.status_code != 403:
    # A missing profile leaves a lease allocated by design; clean up only the
    # RED run so it cannot consume the pool before the existing-identity case.
    call("POST", "/release", EPH, json={"lease_id": response.json()["lease_id"]})

(TEMP / "example.json").write_text(json.dumps(PROFILE_BODY))
response = call("POST", "/acquire", OLD, json={"ttl": 60, "profile": "example"})
eq("existing acquire with profile", response.status_code, 200)
lease_id = response.json()["lease_id"]
response = call("POST", "/release", OLD, json={"lease_id": lease_id, "save_as": "old-snapshot"})
eq("existing release save_as", response.status_code, 200)
eq("existing snapshot format", response.json().get("saved_format"), "tar")

shutil.rmtree(TEMP)
print(f"\nPASS: {PASS}   FAIL: {FAIL}")
sys.exit(1 if FAIL else 0)
