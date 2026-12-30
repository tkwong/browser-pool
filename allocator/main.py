"""
browser-pool allocator
======================
Simple FastAPI lease broker for a fixed pool of chrome-vnc browser pods.

State: in-memory (per pod: idle | leased{lease_id, expires_at}).
Reaper thread force-releases expired leases every REAPER_INTERVAL seconds.

API:
  POST /acquire   -> 200 {lease_id, pod, pod_url, expires_at} | 423 pool_exhausted
  POST /release   -> 200 {released, pod}                       | 404 lease_not_found
  GET  /status    -> {pool_size, free, leased[]}
  GET  /healthz   -> {ok, pool}

Auth (optional): if ALLOCATOR_SERVICE_TOKEN is set, every mutating call must
present `Authorization: Bearer <token>`.
"""

import base64
import hashlib
import hmac
import html
import json
import logging
import os
import re
import secrets
import shutil
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

import httpx
from fastapi import FastAPI, Depends, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, Field

# --------------------------------------------------------------------------- #
# Config (env-driven so the same image runs in any environment)               #
# --------------------------------------------------------------------------- #
POOL = [p.strip() for p in os.environ.get("POOL_PODS", "chrome-vnc-0").split(",") if p.strip()]
POD_URL_TPL = os.environ.get("POD_URL_TEMPLATE", "")
POD_INTERNAL_URL_TPL = os.environ.get(
    "POD_INTERNAL_URL_TEMPLATE",
    "http://{pod}.chrome-vnc.browser-pool.svc.cluster.local:9223",
)
# CDP URL handed to agents (e.g. playwright-mcp via browser-pool-mcp). For the
# chrome-vnc tier this is the PUBLIC CF Tunnel hostname (cdp-<pod>.cartforge.net,
# gated by CF Access) so remote agents NOT on the operator's tailnet can reach
# it. NEVER hand agents the Tailscale NodePort (100.x) — that was the v2.5 fix,
# 2026-05-31, after a remote EC2 timed out on the tailnet-only CDP URL. The
# nginx sidecar relays to chromium (which binds CDP to 127.0.0.1 only). Per-pod
# CDP_URL_{POD} env overrides take priority over the global template; in prod
# they are set to the CF Tunnel hostnames in k8s/20-allocator.yaml.
CDP_URL_TPL = os.environ.get("CDP_URL_TEMPLATE", "")  # global fallback; prod sets per-pod CDP_URL_CHROME_VNC_{0,1}=https://cdp-chrome-vnc-{0,1}.cartforge.net
DEFAULT_TIER = os.environ.get("DEFAULT_TIER", "chrome-vnc")
# DNS hostname template the Quick Tunnel cloudflared resolves. chrome-vnc pods
# sit behind a headless Service named "chrome-vnc".
POD_UPSTREAM_HOST_TPL = os.environ.get(
    "POD_UPSTREAM_HOST_TEMPLATE",
    "{pod}.chrome-vnc.browser-pool.svc.cluster.local",
)
# Control sidecar URL template. POST /wipe on release. Empty/None disables.
CONTROL_URL_TPL = os.environ.get(
    "CONTROL_URL_TEMPLATE",
    "http://{pod}.chrome-vnc.browser-pool.svc.cluster.local:9224",
)
CONTROL_WIPE_TIMEOUT = int(os.environ.get("CONTROL_WIPE_TIMEOUT_SECONDS", "45"))
CONTROL_PROFILE_TIMEOUT = int(os.environ.get("CONTROL_PROFILE_TIMEOUT_SECONDS", "60"))
# /snapshot and /restore stop Chromium, move ~8 MB of profile, and wait for the
# s6 watchdog to relaunch it. Measured end-to-end well under 30s, but the wait
# for a relaunch is capped at 90s sidecar-side, so allow more than that here.
CONTROL_SNAPSHOT_TIMEOUT = int(os.environ.get("CONTROL_SNAPSHOT_TIMEOUT_SECONDS", "150"))

# --------------------------------------------------------------------------- #
# Per-pod overrides                                                            #
# --------------------------------------------------------------------------- #
# Every template above assumes a pod inside the cluster, reachable by its
# headless-Service DNS name. That holds for chrome-vnc-{0..5} and nothing else.
# A node like `ml110` (a bare-metal box with a real GPU, on a different subnet)
# is leased exactly like a pod but every URL to it is different and must come in
# over CF Tunnel. So each template gains a per-pod escape hatch, named after the
# pod in caps with dashes as underscores — the same shape CDP_URL_CHROME_VNC_0
# has used since v2.5. Unset means "use the template", so in-cluster pods are
# untouched.
#
#   CONTROL_URL_ML110          https://control-ml110.cartforge.net
#   POD_INTERNAL_URL_ML110     https://cdp-ml110.cartforge.net
#   CDP_URL_ML110              https://cdp-ml110.cartforge.net
#   POD_URL_ML110              https://ml110.cartforge.net
#   VIEW_URL_ML110             https://view-ml110.cartforge.net
#   CF_ACCESS_CLIENT_ID_ML110  / CF_ACCESS_CLIENT_SECRET_ML110
def _pod_env(prefix: str, pod: str) -> Optional[str]:
    """Per-pod env override, e.g. CONTROL_URL_ML110 for pod 'ml110'."""
    return os.environ.get(f"{prefix}_{pod.upper().replace('-', '_')}")


def _control_url(pod: str) -> str:
    """Control sidecar base URL. Empty string disables wipe/snapshot for the pod."""
    override = _pod_env("CONTROL_URL", pod)
    if override is not None:
        return override
    return CONTROL_URL_TPL.format(pod=pod) if CONTROL_URL_TPL else ""


def _pod_internal_url(pod: str) -> str:
    """CDP relay URL the ALLOCATOR uses for its own health probe."""
    return _pod_env("POD_INTERNAL_URL", pod) or (
        POD_INTERNAL_URL_TPL.format(pod=pod) if POD_INTERNAL_URL_TPL else ""
    )


def _pod_url(pod: str) -> str:
    return _pod_env("POD_URL", pod) or (POD_URL_TPL.format(pod=pod) if POD_URL_TPL else "")


def _cdp_url(pod: str) -> Optional[str]:
    """CDP URL handed to the AGENT. Per-pod override > global template > none."""
    return _pod_env("CDP_URL", pod) or (CDP_URL_TPL.format(pod=pod) if CDP_URL_TPL else None)


def _static_view_url(pod: str) -> Optional[str]:
    """A node with its own permanent viewer hostname needs no Quick Tunnel.

    Quick Tunnels exist because a pod's noVNC has no public name of its own and
    the allocator can reach it in-cluster to proxy. Neither is true off-cluster:
    the allocator cannot dial an external node's noVNC port, so a node that is
    already published brings its own URL and we skip the spawn entirely.

    This is deliberately a single-trusted-principal boundary, NOT per-lease
    viewer isolation: ML110's viewer Access app allows Benjamin's email only
    (no shared agent service token). Keep CDP/control service tokens on their
    separate apps; adding one to the viewer would reopen cross-lease access.
    """
    return _pod_env("VIEW_URL", pod)


def _pod_headers(pod: str) -> dict:
    """CF Access service-token headers for a pod whose control plane is public.

    In-cluster pods talk plaintext over the Service network and get {}. An
    external node's control sidecar is only reachable through CF Tunnel, which
    must sit behind CF Access — so the allocator has to authenticate like any
    other service. Needs a `non_identity` policy on the Access app; an
    allow-only policy silently 302s service tokens.
    """
    cid = _pod_env("CF_ACCESS_CLIENT_ID", pod)
    sec = _pod_env("CF_ACCESS_CLIENT_SECRET", pod)
    if not cid or not sec:
        return {}
    return {"CF-Access-Client-Id": cid, "CF-Access-Client-Secret": sec}


def _cf_access_required(pod: str) -> bool:
    return (_pod_env("CF_ACCESS_REQUIRED", pod) or "").lower() in ("1", "true", "yes")


def _cf_access_configured(pod: str) -> bool:
    return bool(_pod_env("CF_ACCESS_CLIENT_ID", pod) and _pod_env("CF_ACCESS_CLIENT_SECRET", pod))


def _pod_tier(pod: str) -> str:
    """A pod with no explicit tier belongs to the default chrome-vnc pool."""
    return _pod_env("TIER", pod) or "chrome-vnc"


def _eligible_pods(tier: str) -> list[str]:
    """Only the requested tier is leasable; real hardware is never overflow."""
    return [pod for pod in POOL if _pod_tier(pod) == tier]
# A pod whose wipe did not verify clean is quarantined instead of going back in
# the free list, and re-wiped every WIPE_RETRY_INTERVAL until it does. Set
# WIPE_QUARANTINE=false to fall back to the old best-effort behaviour (free the
# pod regardless) if this ever misfires in prod — it trades a leak risk for
# capacity, so change it deliberately.
WIPE_QUARANTINE = os.environ.get("WIPE_QUARANTINE", "true").lower() in ("1", "true", "yes")
WIPE_RETRY_INTERVAL = int(os.environ.get("WIPE_RETRY_INTERVAL_SECONDS", "60"))

# Named-profile store (Phase 2). One JSON file per profile, name-validated to
# prevent path traversal. Lives on a PVC mounted at this path so it survives
# allocator pod restarts. Empty/None disables the feature.
PROFILES_DIR = Path(os.environ.get("PROFILES_DIR", "/profiles"))
_PROFILE_NAME_RE = re.compile(r"^[a-zA-Z0-9._-]{1,64}$")

# Passkey store. A subdirectory of the profile PVC on purpose: the profile
# listing globs PROFILES_DIR/*.json non-recursively, so these never show up as
# phantom profiles. Keyed by the SAME name as a profile, so `google-tkwong`
# means one account's cookies AND its passkeys.
PASSKEYS_DIR = PROFILES_DIR / "passkeys"
# Encrypted web-login credential vault (Option B). Isolated from Vaultwarden
# and profiles; zero plaintext GET endpoints. Files live under 0700 vault dir
# as 0600 AES-256-GCM envelopes keyed by VAULT_ENCRYPTION_KEY.
VAULT_DIR = PROFILES_DIR / "vault"
VAULT_PUBLIC_BASE_URL = os.environ.get("VAULT_PUBLIC_BASE_URL", "https://allocator.cartforge.net").rstrip("/")
VAULT_INTAKE_TTL_SECONDS = int(os.environ.get("VAULT_INTAKE_TTL_SECONDS", "900"))
_vault_lock = threading.Lock()
_vault_intakes: dict[str, dict[str, Any]] = {}       # intake_token -> record
_vault_intake_by_id: dict[str, str] = {}             # intake_id -> intake_token

# Profile trash — a grace period before a wiped profile is gone for good.
# /release and the TTL reaper both wipe the pod, which is right (the next
# leaseholder must never inherit a login) but unforgiving: forget `save_as` and
# the session is unrecoverable. So both paths bin a full snapshot here first and
# a GC thread deletes it after TRASH_TTL_SECONDS. The pod is still wiped
# immediately — this buys the OPERATOR a window to promote a forgotten session
# into a named profile, it does not leave anything behind on the pod.
# TRASH_TTL_SECONDS=0 disables the feature entirely.
TRASH_DIR = PROFILES_DIR / "trash"
TRASH_TTL = int(os.environ.get("TRASH_TTL_SECONDS", "1800"))          # 30 min
TRASH_GC_INTERVAL = int(os.environ.get("TRASH_GC_INTERVAL_SECONDS", "120"))
# Second bound, so a burst of short leases cannot fill the PVC even inside the
# TTL window. Oldest entries go first.
TRASH_MAX_ENTRIES = int(os.environ.get("TRASH_MAX_ENTRIES", "200"))
_TRASH_ID_RE = re.compile(r"^[0-9]{8}T[0-9]{6}Z-[a-zA-Z0-9._-]{1,64}-[a-zA-Z0-9]{1,32}$")

# Audit log — JSONL on the same PVC as profiles. Append-only; one record per
# acquire / release / exhausted / wipe / inject / dump. Keeps forever; rotate
# manually if needed.
AUDIT_LOG_PATH = Path(os.environ.get("AUDIT_LOG_PATH", str(PROFILES_DIR / "audit.log")))
# Rolling 5-minute exhaustion counters for the admin queue view.
_RECENT_EXHAUSTED: list[tuple[float, str]] = []   # (ts, "423"|"429")
_RECENT_LOCK = threading.Lock()

# Per-token rate limit. Quota key is the CF-Access-Client-Id header (preserved
# by CF Access untouched; falls back to "anonymous" if absent for dev).
# MAX_LEASES_PER_TOKEN caps concurrent active leases for one token —
# prevents a single agent looping acquire+release from starving others.
# Default 0 = disabled (dev). Production sets via k8s env, currently 1.
MAX_LEASES_PER_TOKEN = int(os.environ.get("MAX_LEASES_PER_TOKEN", "0"))
DEFAULT_TTL = int(os.environ.get("DEFAULT_TTL_SECONDS", "600"))   # 10 min
MAX_TTL = int(os.environ.get("MAX_TTL_SECONDS", "3600"))          # 1 hour
REAPER_INTERVAL = int(os.environ.get("REAPER_INTERVAL_SECONDS", "10"))
# Absolute ceiling on one lease's life, however many times it is extended or
# deferred for a watching human. The backstop that guarantees a pod always comes
# back even if a client heartbeats forever.
MAX_SESSION = int(os.environ.get("MAX_SESSION_SECONDS", "14400"))     # 4 hours
# While a human has the viewer open on an already-expired lease, re-check this
# often instead of asking the sidecar every REAPER_INTERVAL.
VIEWER_HOLD_GRACE = int(os.environ.get("VIEWER_HOLD_GRACE_SECONDS", "60"))
SERVICE_TOKEN = os.environ.get("ALLOCATOR_SERVICE_TOKEN", "")
# Comma-separated CF Access identities allowed to browse ephemerally but never
# read/write saved login state. Empty by default: every existing caller keeps
# its current behaviour until an operator explicitly opts an identity in.
EPHEMERAL_ONLY_IDENTITIES = {
    item.strip()
    for item in os.environ.get("EPHEMERAL_ONLY_IDENTITIES", "").split(",")
    if item.strip()
}

# Quick Tunnel (CF Cloudflare Tunnel "trycloudflare.com" mode) — per-lease
# magic-link viewer URL. The cloudflared subprocess is spawned on acquire and
# killed on release; the random subdomain URL dies with it.
CLOUDFLARED_BIN = os.environ.get("CLOUDFLARED_BIN", "/usr/local/bin/cloudflared")
QUICK_TUNNEL_ENABLED = os.environ.get("QUICK_TUNNEL_ENABLED", "true").lower() == "true"
QUICK_TUNNEL_READY_TIMEOUT = int(os.environ.get("QUICK_TUNNEL_READY_TIMEOUT", "30"))  # seconds to wait for URL in stdout
QUICK_TUNNEL_TARGET_PORT = int(os.environ.get("QUICK_TUNNEL_TARGET_PORT", "80"))   # 80=UI sidecar, 3000=raw API
_QT_URL_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com")

# --------------------------------------------------------------------------- #
app = FastAPI(title="browser-pool allocator", version="0.1.0")
log = logging.getLogger("allocator")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

_lock = threading.Lock()
_state: dict[str, Optional[dict]] = {pod: None for pod in POOL}   # pod -> None or {lease_id, expires_at, leased_at, qt_proc, view_url}
_lease_to_pod: dict[str, str] = {}
# Pods whose lease is gone but whose profile is still on disk. Both teardown
# paths mark the pod free under the lock and only THEN do their (slow, network)
# save/snapshot/wipe off-lock — a snapshot stops Chromium and waits for s6, so
# that gap is up to CONTROL_SNAPSHOT_TIMEOUT wide. Acquire must not hand out a
# pod inside it or the next leaseholder inherits the last one's login.
_reaping: set[str] = set()
# Pods whose wipe did NOT verify clean — the previous lease's tabs/storage may
# still be on them. Held out of the free list (unlike _reaping this is not
# transient) until the retry thread wipes one clean. pod -> {since, reason,
# attempts}.
_dirty: dict[str, dict] = {}


def _leases_state_path() -> Optional[Path]:
    raw = os.environ.get("LEASES_STATE_PATH", "").strip()
    return Path(raw) if raw else None


def _persist_leases_locked() -> None:
    """Persist active lease metadata so an allocator rollout preserves live sessions."""
    path = _leases_state_path()
    if path is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        items = []
        for pod, st in _state.items():
            if st is None:
                continue
            items.append({
                "pod": pod,
                "lease_id": st["lease_id"],
                "expires_at": st["expires_at"].isoformat(),
                "leased_at": st["leased_at"].isoformat() if st.get("leased_at") else None,
                "view_url": st.get("view_url"),
                "quota_key": st.get("quota_key", "anonymous"),
                "source_ip": st.get("source_ip", "unknown"),
                "profile": st.get("profile"),
                "extends": st.get("extends", 0),
                "viewer_held": st.get("viewer_held", 0),
            })
        fd, tmp = tempfile.mkstemp(prefix=".leases-", dir=str(path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump({"leases": items}, fh)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, str(path))
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
    except Exception as exc:                                              # noqa: BLE001
        log.warning("failed to persist active leases: %s", exc)


def _load_persisted_leases() -> None:
    path = _leases_state_path()
    if path is None or not path.exists():
        return
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
        items = body.get("leases", [])
        if not isinstance(items, list):
            return
        restored = 0
        with _lock:
            for item in items:
                pod = item.get("pod")
                lid = item.get("lease_id")
                exp_raw = item.get("expires_at")
                if not pod or pod not in _state or not lid or not exp_raw:
                    continue
                exp = datetime.fromisoformat(exp_raw.replace("Z", "+00:00"))
                lat_raw = item.get("leased_at")
                lat = datetime.fromisoformat(lat_raw.replace("Z", "+00:00")) if lat_raw else _now()
                remote_or_static_viewer = (_pod_env("REMOTE_VIEWER", pod) == "true") or bool(_static_view_url(pod))
                _state[pod] = {
                    "lease_id": lid,
                    "expires_at": exp,
                    "leased_at": lat,
                    "qt_proc": None,
                    "view_url": item.get("view_url") if remote_or_static_viewer else None,
                    "quota_key": item.get("quota_key", "anonymous"),
                    "source_ip": item.get("source_ip", "unknown"),
                    "profile": item.get("profile"),
                    "extends": int(item.get("extends", 0)),
                    "viewer_held": int(item.get("viewer_held", 0)),
                }
                _lease_to_pod[lid] = pod
                restored += 1
        if restored:
            log.info("restored %d active lease(s) from %s", restored, path)
    except Exception as exc:                                              # noqa: BLE001
        log.warning("failed to load persisted leases from %s: %s", path, exc)


# --------------------------------------------------------------------------- #
# Quick Tunnel helpers                                                         #
# --------------------------------------------------------------------------- #
def _spawn_quick_tunnel(pod: str, lease_id: str) -> tuple[Optional[subprocess.Popen], Optional[str]]:
    """Spawn a per-lease cloudflared Quick Tunnel pointing at the pod.

    Returns (proc, view_url). On failure returns (None, None) and logs.
    The cloudflared process is daemonless: when we kill it the trycloudflare.com
    subdomain stops resolving / proxying (the magic-link dies with the lease).
    """
    if _pod_env("REMOTE_VIEWER", pod) == "true":
        started = time.monotonic()
        status = None
        try:
            with httpx.Client(timeout=QUICK_TUNNEL_READY_TIMEOUT) as client:
                response = client.post(f"{_control_url(pod)}/viewer", headers=_pod_headers(pod))
                status = response.status_code
                response.raise_for_status()
                view_url = response.json().get("view_url")
            if not isinstance(view_url, str) or not _QT_URL_RE.fullmatch(view_url):
                raise ValueError("native worker returned an invalid viewer URL")
            return (None, view_url)
        except httpx.HTTPStatusError as error:
            reason = "viewer_http_error"
            try:
                reported = error.response.json().get("reason")
            except (ValueError, AttributeError):
                reported = None
            if reported in (
                "tunnel_process_exited", "tunnel_registration_timeout", "tunnel_io_error",
                "worker_busy", "worker_lifecycle_failed", "worker_http_error", "viewer_sidecar_error",
            ):
                reason = reported
        except httpx.TimeoutException:
            reason = "viewer_request_timeout"
        except httpx.HTTPError:
            reason = "viewer_transport_error"
        except (ValueError, AttributeError):
            reason = "viewer_invalid_response"
        log.warning("remote viewer unavailable pod=%s lease=%s reason=%s http_status=%s elapsed_ms=%d",
                    pod, lease_id, reason, status, (time.monotonic() - started) * 1000)
        return (None, None)

    # An external node already has a permanent viewer hostname of its own, and
    # the allocator cannot reach its noVNC port to proxy anyway. Hand back the
    # static URL with no process to babysit: nothing to kill on release, so the
    # link stays valid across leases (the wipe, not the tunnel, is what ends a
    # session there).
    static = _static_view_url(pod)
    if static:
        return (None, static)
    if not QUICK_TUNNEL_ENABLED:
        return (None, None)
    if not shutil.which(CLOUDFLARED_BIN) and not os.path.exists(CLOUDFLARED_BIN):
        log.warning("cloudflared not found at %s; view_url disabled", CLOUDFLARED_BIN)
        return (None, None)

    upstream_host = _pod_env("POD_UPSTREAM_HOST", pod) or POD_UPSTREAM_HOST_TPL.format(pod=pod)
    upstream = f"http://{upstream_host}:{QUICK_TUNNEL_TARGET_PORT}"
    cmd = [
        CLOUDFLARED_BIN, "tunnel",
        "--url", upstream,
        # NOTE: do NOT set --http-host-header here. Forwarding the real Host
        # (e.g. xxx.trycloudflare.com) is required so the UI sidecar's nginx
        # sub_filter can rewrite session URLs to `wss://<real-host>/api/`.
        # Chrome's anti-DNS-rebinding check is satisfied INSIDE Steel API's
        # internal proxy to port 9223 (it sends Host: localhost there), not
        # at this hop, so we don't need to override Host here in v1.5.
        "--no-autoupdate",
        "--logfile", "/dev/stderr",
    ]
    log.info("spawning quick tunnel for %s: %s", pod, " ".join(cmd))
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,                        # line-buffered
        )
    except Exception as e:                                            # noqa: BLE001
        log.error("failed to spawn cloudflared for %s: %s", pod, e)
        return (None, None)

    # Phase 1: wait for the trycloudflare URL to be assigned.
    deadline = time.time() + QUICK_TUNNEL_READY_TIMEOUT
    url: Optional[str] = None
    while time.time() < deadline:
        if proc.poll() is not None:                                   # exited early
            break
        line = proc.stdout.readline() if proc.stdout else ""
        if not line:
            time.sleep(0.2)
            continue
        m = _QT_URL_RE.search(line)
        if m:
            url = m.group(0)
            break
    if not url:
        log.error("quick tunnel for %s: URL not found in %ss; killing", pod, QUICK_TUNNEL_READY_TIMEOUT)
        try:
            proc.terminate()
        except Exception:                                             # noqa: BLE001
            pass
        return (None, None)

    # Phase 2: wait for the connector to actually register with CF edge. Without
    # this, ~20% of the time the URL is dead because cloudflared logged the URL
    # before the connection completed. The "Registered tunnel connection" log
    # line is the reliable readiness signal.
    registered = False
    while time.time() < deadline:
        if proc.poll() is not None:
            break
        line = proc.stdout.readline() if proc.stdout else ""
        if not line:
            time.sleep(0.2)
            continue
        if "Registered tunnel connection" in line:
            registered = True
            break
    if not registered:
        log.warning(
            "quick tunnel for %s: URL %s assigned but no 'Registered tunnel connection' within %ds — URL may be dead",
            pod, url, QUICK_TUNNEL_READY_TIMEOUT,
        )

    # detach a thread to drain stdout (otherwise pipe fills and cloudflared blocks)
    def _drain():
        try:
            for _ in iter(proc.stdout.readline, ""):                  # type: ignore[union-attr]
                pass
        except Exception:                                             # noqa: BLE001
            pass
    threading.Thread(target=_drain, daemon=True, name=f"qt-drain-{pod}").start()

    log.info("quick tunnel for %s ready: %s (pid=%s, registered=%s)", pod, url, proc.pid, registered)
    return (proc, url)


def _kill_quick_tunnel(state_entry: dict) -> None:
    proc = state_entry.get("qt_proc")
    if proc is None:
        return
    try:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
    except Exception as e:                                            # noqa: BLE001
        log.warning("kill quick tunnel failed: %s", e)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _check_auth(authz: Optional[str]) -> None:
    if not SERVICE_TOKEN:
        return
    if not authz or not authz.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="missing bearer token")
    if authz[7:].strip() != SERVICE_TOKEN:
        raise HTTPException(status_code=401, detail="invalid bearer token")


# --------------------------------------------------------------------------- #
# Named-profile helpers                                                        #
# --------------------------------------------------------------------------- #
# --------------------------------------------------------------------------- #
# Request identity                                                            #
# --------------------------------------------------------------------------- #
# CF Access consumes CF-Access-Client-Id/Secret at the edge — they do NOT reach
# the origin. Instead Access forwards a signed JWT in `Cf-Access-Jwt-Assertion`
# whose `common_name` claim is the service-token client_id (or `email` for SSO).
# CF-Connecting-IP is also absent over this tunnel; the real client IP arrives
# in `X-Forwarded-For`. Verified live 2026-06-19 via /admin/whoami.
def _decode_cf_identity(jwt_assertion: Optional[str]) -> Optional[str]:
    """Pull the caller identity from the CF Access JWT. We do NOT verify the
    signature — Access already validated it at the edge before forwarding; we
    only need a stable bucket key for quota + audit. Returns None if absent."""
    if not jwt_assertion:
        return None
    try:
        payload_b64 = jwt_assertion.split(".")[1]
        payload_b64 += "=" * (-len(payload_b64) % 4)            # restore padding
        payload = json.loads(base64.urlsafe_b64decode(payload_b64))
        return payload.get("common_name") or payload.get("email") or payload.get("sub")
    except Exception:                                                 # noqa: BLE001
        return None


def _caller_identity(
    cf_jwt: Optional[str],
    cf_access_client_id: Optional[str],
    x_forwarded_for: Optional[str],
    cf_connecting_ip: Optional[str],
) -> tuple[str, str]:
    """Returns (quota_key, source_ip). quota_key buckets the rate-limit and
    labels audit rows; source_ip is the real visitor IP."""
    quota_key = (
        _decode_cf_identity(cf_jwt)
        or cf_access_client_id            # if a future tunnel does forward it
        or "anonymous"
    )
    source_ip = "unknown"
    if x_forwarded_for:
        source_ip = x_forwarded_for.split(",")[0].strip()   # first hop = client
    elif cf_connecting_ip:
        source_ip = cf_connecting_ip
    return quota_key, source_ip


def _forbid_ephemeral(quota_key: str) -> None:
    if quota_key in EPHEMERAL_ONLY_IDENTITIES:
        raise HTTPException(status_code=403, detail={"error": "ephemeral_only"})


def _ephemeral_guard(
    authorization: Optional[str] = Header(default=None),
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
    cf_access_client_id: Optional[str] = Header(default=None, alias="CF-Access-Client-Id"),
) -> None:
    """Authenticate first, then reject saved-state access for opted-in callers."""
    _check_auth(authorization)
    quota_key, _ = _caller_identity(cf_jwt, cf_access_client_id, None, None)
    _forbid_ephemeral(quota_key)


# --------------------------------------------------------------------------- #
# Audit log                                                                   #
# --------------------------------------------------------------------------- #
def _audit(action: str, **fields: Any) -> None:
    """Append one JSONL audit record. Never raises (best-effort)."""
    try:
        AUDIT_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        entry = {"ts": _now().isoformat(timespec="seconds"), "action": action, **fields}
        with AUDIT_LOG_PATH.open("a") as fh:
            fh.write(json.dumps(entry, separators=(",", ":")) + "\n")
    except Exception as e:                                            # noqa: BLE001
        log.warning("audit write failed: %s", e)


def _track_exhausted(kind: str) -> None:
    """Slide a 5-min window of exhaustion events for the queue widget."""
    now = time.time()
    cutoff = now - 300
    with _RECENT_LOCK:
        _RECENT_EXHAUSTED.append((now, kind))
        # Drop entries older than 5 min
        while _RECENT_EXHAUSTED and _RECENT_EXHAUSTED[0][0] < cutoff:
            _RECENT_EXHAUSTED.pop(0)


def _recent_exhausted_summary() -> dict[str, int]:
    cutoff = time.time() - 300
    with _RECENT_LOCK:
        items = [k for ts, k in _RECENT_EXHAUSTED if ts >= cutoff]
    return {
        "exhausted_attempts_5min": len(items),
        "recent_423_pool_5min": items.count("423"),
        "recent_429_quota_5min": items.count("429"),
    }


# --------------------------------------------------------------------------- #
# Profile helpers                                                              #
# --------------------------------------------------------------------------- #
def _profile_path(name: str) -> Path:
    if not _PROFILE_NAME_RE.match(name):
        raise HTTPException(status_code=400, detail="invalid profile name")
    return PROFILES_DIR / f"{name}.json"


def _profile_tar_path(name: str) -> Path:
    """Full on-disk profile tarball — the format that carries IndexedDB.

    Two formats coexist in the store, and `<name>` may exist as either:

      <name>.tar.gz   full profile (cookies + localStorage + IndexedDB + more)
      <name>.json     legacy CDP dump (cookies + localStorage ONLY)

    Acquire prefers the tarball. The JSON format is kept because it is the only
    one that can be domain-filtered (`save_domain_filter`) or hand-edited, and
    because profiles saved before 2026-08-24 are all in it.
    """
    if not _PROFILE_NAME_RE.match(name):
        raise HTTPException(status_code=400, detail="invalid profile name")
    return PROFILES_DIR / f"{name}.tar.gz"


def _write_release_profile(path: Path, data: bytes) -> None:
    """Commit a release snapshot without truncating an existing named profile."""
    temporary = None
    try:
        # NamedTemporaryFile creates a unique 0600 file on the same filesystem.
        with tempfile.NamedTemporaryFile(
            mode="wb", prefix=f".{path.name}.", suffix=".tmp",
            dir=path.parent, delete=False,
        ) as output:
            temporary = Path(output.name)
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _profiles_enabled() -> bool:
    try:
        PROFILES_DIR.mkdir(parents=True, exist_ok=True)
        return True
    except Exception:                                                 # noqa: BLE001
        return False


def _passkey_path(name: str) -> Path:
    """Where one account's WebAuthn credentials live.

    A pod has no Bluetooth and no TPM, so the hybrid ("passkey from another
    device") flow and any real platform authenticator are both impossible —
    see memory/passkey-in-pool.md. What IS possible is a CDP virtual
    authenticator, whose credentials export with their private key. Storing
    them here rather than in the profile tarball is deliberate: a virtual
    authenticator lives in the browser process, not on disk, so a profile dump
    would never contain it.
    """
    if not _PROFILE_NAME_RE.match(name):
        raise HTTPException(status_code=400, detail="invalid passkey set name")
    return PASSKEYS_DIR / f"{name}.json"


def _passkeys_enabled() -> bool:
    try:
        PASSKEYS_DIR.mkdir(parents=True, exist_ok=True)
        return True
    except Exception:                                                 # noqa: BLE001
        return False


def _inject_profile_into_pod(pod: str, profile: dict) -> dict:
    url = f"{_control_url(pod)}/inject-profile"
    with httpx.Client(timeout=CONTROL_PROFILE_TIMEOUT) as c:
        r = c.post(url, json=profile, headers=_pod_headers(pod))
        r.raise_for_status()
        return r.json()


def _dump_profile_from_pod(pod: str, domain_filter: Optional[str] = None) -> dict:
    url = f"{_control_url(pod)}/dump-profile"
    body: dict = {}
    if domain_filter:
        body["domain_filter"] = domain_filter
    with httpx.Client(timeout=CONTROL_PROFILE_TIMEOUT) as c:
        r = c.post(url, json=body, headers=_pod_headers(pod))
        r.raise_for_status()
        return r.json()


def _snapshot_profile_from_pod(pod: str, include_service_worker: bool = False) -> tuple[bytes, dict]:
    """Ask the pod's sidecar for a full-profile tarball. Returns (bytes, meta)."""
    url = f"{_control_url(pod)}/snapshot"
    with httpx.Client(timeout=CONTROL_SNAPSHOT_TIMEOUT) as c:
        r = c.post(url, json={"include_service_worker": include_service_worker},
                   headers=_pod_headers(pod))
        r.raise_for_status()
        data = r.json()
    blob = base64.b64decode(data.pop("tar_b64"))
    if not blob:
        raise RuntimeError("sidecar returned an empty tarball")
    return blob, data


def _restore_profile_into_pod(pod: str, blob: bytes) -> dict:
    url = f"{_control_url(pod)}/restore"
    with httpx.Client(timeout=CONTROL_SNAPSHOT_TIMEOUT) as c:
        r = c.post(url, json={"tar_b64": base64.b64encode(blob).decode("ascii")},
                   headers=_pod_headers(pod))
        r.raise_for_status()
        return r.json()


def _wipe_pod_profile(pod: str) -> bool:
    """POST to the pod's control sidecar to wipe Chromium profile.

    Default behaviour on /release: ephemeral. Prevents the next leaseholder
    (potentially a different user / friend) from seeing the previous one's
    login state. For sticky session reuse, dump the profile BEFORE /release
    via scripts/dump-profile.mjs (Phase 1 — manual) or pass save_as=name
    when Phase 2 named profiles land.

    Returns True ONLY for a wipe the sidecar reports as clean. Transport error,
    non-200, unparseable body, or `clean: false` (tabs left open, origins that
    refused to clear) all return False, and the caller must keep the pod out of
    the free list.

    This used to return None and swallow every failure into a log.warning, on
    the theory that a flaky control plane should not pin pods in leased state.
    2026-09-15 showed what that trade actually costs: chrome-vnc-0 was reaped at
    the MAX_SESSION ceiling, freed on an unverified wipe, and the next
    leaseholder inherited the previous session's tab. A pod short of the pool is
    cheap; handing someone else's logged-in browser out is not.
    """
    if not _control_url(pod):
        return True                    # wipe not configured — nothing to verify
    url = f"{_control_url(pod)}/wipe"
    try:
        with httpx.Client(timeout=CONTROL_WIPE_TIMEOUT) as c:
            r = c.post(url, headers=_pod_headers(pod))
    except Exception as e:                                            # noqa: BLE001
        log.error("wipe pod=%s FAILED (sidecar unreachable): %s", pod, e)
        return False
    body = r.text[:500]
    if r.status_code != 200:
        log.error("wipe pod=%s FAILED status=%s body=%s", pod, r.status_code, body)
        return False
    try:
        data = r.json()
    except Exception:                                                 # noqa: BLE001
        log.error("wipe pod=%s FAILED (unparseable body): %s", pod, body)
        return False
    # `clean` only exists on a sidecar new enough to measure it. An older one
    # cannot tell us either way, so fall back to its own claim rather than
    # quarantining the whole fleet through a rolling sidecar upgrade.
    if not data.get("clean", data.get("wiped") is True):
        log.error("wipe pod=%s NOT CLEAN pages_after=%s pages_left=%s tabs_failed=%s origins_failed=%s",
                  pod, data.get("pages_after"), data.get("pages_left"),
                  data.get("tabs_failed"), data.get("origins_failed"))
        return False
    log.info("wipe pod=%s clean status=%s body=%s", pod, r.status_code, body)
    return True


def _mark_dirty(pod: str, reason: str) -> None:
    """Quarantine a pod whose wipe did not verify clean."""
    if not WIPE_QUARANTINE:
        log.error("wipe pod=%s failed (%s) but WIPE_QUARANTINE is off — "
                  "pod returns to the free list DIRTY", pod, reason)
        return
    with _lock:
        prev = _dirty.get(pod) or {}
        entry = {
            "since": prev.get("since") or _now().isoformat(),
            "reason": reason,
            "attempts": prev.get("attempts", 0) + 1,
        }
        _dirty[pod] = entry
    log.error("QUARANTINE pod=%s attempt=%d — %s; held out of the free list "
              "until a retry wipes it clean", pod, entry["attempts"], reason)
    _audit("wipe_failed", pod=pod, reason=reason, attempts=entry["attempts"])


def _retry_dirty_pods() -> None:
    """Re-wipe quarantined pods so a transient sidecar failure self-heals.

    Runs on its own thread, not the reaper's: an unreachable sidecar costs
    CONTROL_WIPE_TIMEOUT per pod, and six of those serially inside the reaper
    loop would stop leases expiring altogether.
    """
    with _lock:
        pods = [p for p in _dirty if _state.get(p) is None]
    for pod in pods:
        if _wipe_pod_profile(pod):
            with _lock:
                info = _dirty.pop(pod, None) or {}
            log.info("QUARANTINE CLEARED pod=%s after %s attempt(s) — back in the free list",
                     pod, info.get("attempts", "?"))
            _audit("wipe_recovered", pod=pod, attempts=info.get("attempts"))
        else:
            with _lock:
                if pod in _dirty:
                    _dirty[pod]["attempts"] = _dirty[pod].get("attempts", 0) + 1


def _dirty_retry_loop() -> None:
    while True:
        time.sleep(WIPE_RETRY_INTERVAL)
        try:
            _retry_dirty_pods()
        except Exception as e:                                        # noqa: BLE001
            log.warning("dirty-retry loop: %s", e)


# --------------------------------------------------------------------------- #
# Profile trash                                                                #
# --------------------------------------------------------------------------- #
def _trash_enabled() -> bool:
    if TRASH_TTL <= 0:
        return False
    try:
        TRASH_DIR.mkdir(parents=True, exist_ok=True)
        return True
    except Exception as e:                                            # noqa: BLE001
        log.warning("trash dir unavailable (%s) — nothing will be binned", e)
        return False


def _trash_tar_path(entry_id: str) -> Path:
    if not _TRASH_ID_RE.match(entry_id):
        raise HTTPException(status_code=400, detail="invalid trash id")
    return TRASH_DIR / f"{entry_id}.tar.gz"


def _trash_meta_path(entry_id: str) -> Path:
    if not _TRASH_ID_RE.match(entry_id):
        raise HTTPException(status_code=400, detail="invalid trash id")
    return TRASH_DIR / f"{entry_id}.meta.json"


def _bin_profile_before_wipe(pod: str, lease_id: str, reason: str,
                             tabs: Optional[list] = None,
                             quota_key: str = "anonymous") -> Optional[str]:
    """Snapshot the pod's profile into the trash so the caller can wipe freely.

    Best-effort in exactly the way `save_as` is: a sidecar that is slow, down or
    returns nothing must NEVER stop the wipe, because a profile that survives on
    the pod leaks a login to the next leaseholder. Returns the entry id or None.
    """
    if not _trash_enabled():
        return None
    entry_id = "%s-%s-%s" % (_now().strftime("%Y%m%dT%H%M%SZ"), pod,
                             (lease_id or "unknown")[:8])
    try:
        blob, meta = _snapshot_profile_from_pod(pod)
        _trash_tar_path(entry_id).write_bytes(blob)
        _trash_meta_path(entry_id).write_text(json.dumps({
            "id": entry_id,
            "pod": pod,
            "lease_id": lease_id,
            "reason": reason,
            "quota_key": quota_key,
            "binned_at": _now().isoformat(),
            "size": len(blob),
            "sha256": meta.get("sha256"),
            # The only field that lets a human tell two anonymous tarballs apart.
            "tabs": [{"url": t.get("url"), "title": t.get("title")}
                     for t in (tabs or [])[:10] if isinstance(t, dict)],
        }, indent=2))
        log.info("binned profile pod=%s lease=%s reason=%s bytes=%d id=%s",
                 pod, lease_id, reason, len(blob), entry_id)
        return entry_id
    except Exception as e:                                            # noqa: BLE001
        log.warning("trash snapshot pod=%s lease=%s failed (wipe continues): %s",
                    pod, lease_id, e)
        return None


def _trash_entries() -> list[dict]:
    """Newest first. A tarball whose meta is missing or corrupt still lists —
    losing the metadata must not hide a recoverable login."""
    items: list[dict[str, Any]] = []
    if not TRASH_DIR.is_dir():
        return items
    now = time.time()
    for path in TRASH_DIR.glob("*.tar.gz"):
        entry_id = path.name[: -len(".tar.gz")]
        try:
            stat = path.stat()
        except Exception:                                             # noqa: BLE001
            continue
        meta: dict[str, Any] = {}
        meta_path = TRASH_DIR / f"{entry_id}.meta.json"
        if meta_path.exists():
            try:
                meta = json.loads(meta_path.read_text())
            except Exception:                                         # noqa: BLE001
                meta = {}
        age = max(0, int(now - stat.st_mtime))
        tabs = meta.get("tabs") or []
        items.append({
            "id": entry_id,
            "pod": meta.get("pod"),
            "lease_id": meta.get("lease_id"),
            "reason": meta.get("reason"),
            "quota_key": meta.get("quota_key"),
            "size": stat.st_size,
            "binned_at": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
            "age_s": age,
            "expires_in_s": max(0, TRASH_TTL - age) if TRASH_TTL > 0 else None,
            "urls": [t.get("url") for t in tabs
                     if isinstance(t, dict) and t.get("url")][:5],
        })
    items.sort(key=lambda i: i["binned_at"], reverse=True)
    return items


def _trash_gc_once() -> int:
    """Delete entries past TRASH_TTL, then trim the survivors to
    TRASH_MAX_ENTRIES (oldest first). Returns how many entries went."""
    entries = _trash_entries()                      # newest first
    doomed = [e["id"] for e in entries if TRASH_TTL > 0 and e["age_s"] > TRASH_TTL]
    doomed_set = set(doomed)
    survivors = [e["id"] for e in entries if e["id"] not in doomed_set]
    if TRASH_MAX_ENTRIES > 0 and len(survivors) > TRASH_MAX_ENTRIES:
        doomed.extend(survivors[TRASH_MAX_ENTRIES:])
    for entry_id in doomed:
        for path in (TRASH_DIR / f"{entry_id}.tar.gz",
                     TRASH_DIR / f"{entry_id}.meta.json"):
            try:
                if path.exists():
                    path.unlink()
            except Exception as e:                                    # noqa: BLE001
                log.warning("trash gc could not unlink %s: %s", path, e)
    if doomed:
        log.info("trash gc removed=%d remaining=%d", len(doomed),
                 len(entries) - len(doomed))
    return len(doomed)


def _trash_gc() -> None:
    while True:
        time.sleep(TRASH_GC_INTERVAL)
        if TRASH_TTL <= 0:
            continue
        try:
            _trash_gc_once()
        except Exception as e:                                        # noqa: BLE001
            log.warning("trash gc pass failed: %s", e)


# --------------------------------------------------------------------------- #
# Schemas                                                                     #
# --------------------------------------------------------------------------- #
class AcquireReq(BaseModel):
    ttl: Optional[int] = Field(default=None, ge=10, le=MAX_TTL, description=f"seconds, default {DEFAULT_TTL}, max {MAX_TTL}")
    tier: Optional[str] = Field(default=None, description=f"Browser tier, default '{DEFAULT_TIER}'. With the native GPU default, legacy chrome-vnc and real-gpu requests select native workers. CPU fallback is operator-controlled.")
    profile: Optional[str] = Field(default=None, description="Named profile to load into the lease. A tarball profile (the default format) restores cookies + localStorage + IndexedDB; a legacy JSON profile restores cookies + localStorage only. 404 if not found.")


class AcquireResp(BaseModel):
    lease_id: str
    pod: str
    pod_url: str
    expires_at: str
    view_url: Optional[str] = None    # per-lease Quick Tunnel for pods; a trusted-principal static viewer for external nodes
    cdp_url: Optional[str] = None     # Chrome DevTools Protocol endpoint (chrome-vnc tier)
    tier: str = DEFAULT_TIER
    profile_injected: Optional[dict] = None   # populated when AcquireReq.profile was honoured


class ReleaseReq(BaseModel):
    lease_id: str
    save_as: Optional[str] = Field(default=None, description="Save the pod's profile as /profiles/<name>.tar.gz before wiping — cookies + localStorage + IndexedDB. Supersedes any same-named legacy .json.")
    save_domain_filter: Optional[str] = Field(default=None, description="Limit save_as to cookies whose domain contains this substring (e.g. 'facebook.com'). Forces the legacy JSON format, which cannot carry IndexedDB.")
    save_service_worker: bool = Field(default=False, description="Include the Service Worker cache in the saved tarball (+15MB). Off by default: a stale registration alongside fresh IndexedDB tends to confuse sites more than it helps.")
    force: bool = Field(default=False, description="Release even if a human currently has the pod's noVNC viewer open. Off by default: releasing wipes the profile and kills the viewer tunnel, which destroys a login the operator is in the middle of.")


class ExtendReq(BaseModel):
    lease_id: str
    ttl: Optional[int] = Field(default=None, ge=10, le=MAX_TTL, description=f"seconds from NOW, default {DEFAULT_TTL}, max {MAX_TTL}. Each call restarts the window: a heartbeating client lives on, a silent one still dies within its last granted ttl.")


# --------------------------------------------------------------------------- #
# Routes                                                                      #
# --------------------------------------------------------------------------- #
def _maintenance_pods() -> set[str]:
    path = PROFILES_DIR / '.operator' / 'maintenance.json'
    try:
        body = json.loads(path.read_text())
        pods = body['pods']
        if not isinstance(pods, list) or any(not isinstance(pod, str) or pod not in POOL for pod in pods):
            raise ValueError('invalid maintenance pod list')
        return set(pods)
    except FileNotFoundError:
        return set()
    except Exception as exc:
        log.error('maintenance configuration unavailable: %s', exc)
        return set(POOL)


def _cdp_health(pod: str) -> str:
    """Classify CDP reachability without hiding configuration failures as load."""
    if _cf_access_required(pod) and not _cf_access_configured(pod):
        return "missing_credentials"
    try:
        r = httpx.get(f"{_pod_internal_url(pod)}/json/version", timeout=2.0,
                      headers=_pod_headers(pod))
        if r.status_code == 200:
            return "healthy"
        if r.status_code in (301, 302, 401, 403):
            return "access_denied"
        return "unhealthy"
    except Exception:                                                    # noqa: BLE001
        return "unreachable"


@app.post("/acquire", response_model=AcquireResp)
def acquire(
    req: AcquireReq,
    authorization: Optional[str] = Header(default=None),
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
    cf_access_client_id: Optional[str] = Header(default=None, alias="CF-Access-Client-Id"),
    x_forwarded_for: Optional[str] = Header(default=None, alias="X-Forwarded-For"),
    cf_connecting_ip: Optional[str] = Header(default=None, alias="CF-Connecting-IP"),
):
    _check_auth(authorization)
    ttl = req.ttl or DEFAULT_TTL
    tier = req.tier or DEFAULT_TIER
    # 現存 MCP processes 仍會傳舊 tier，唔可以只靠改預設值。
    if DEFAULT_TIER == "native-gpu" and tier in ("chrome-vnc", "real-gpu"):
        tier = "native-gpu"
    eligible_pods = _eligible_pods(tier)
    if not eligible_pods:
        return JSONResponse(
            status_code=400,
            content={
                "error": "unknown_tier",
                "tier": tier,
                "known_tiers": sorted({_pod_tier(pod) for pod in POOL}),
            },
        )
    quota_key, source_ip = _caller_identity(cf_jwt, cf_access_client_id, x_forwarded_for, cf_connecting_ip)
    if req.profile:
        _forbid_ephemeral(quota_key)
    # Atomically check per-token quota + claim a pod slot. quota check is
    # inside the lock so a burst of concurrent acquires from one token can't
    # all slip through.
    claimed_pod: Optional[str] = None
    health_failures: list[tuple[str, str]] = []
    lease_id = str(uuid.uuid4())
    exp = _now() + timedelta(seconds=ttl)
    with _lock:
        if MAX_LEASES_PER_TOKEN > 0:
            active_for_token = sum(
                1 for st in _state.values()
                if st is not None and st.get("quota_key") == quota_key
            )
            if active_for_token >= MAX_LEASES_PER_TOKEN:
                _track_exhausted("429")
                _audit("exhausted_429", quota_key=quota_key, source_ip=source_ip,
                       active_leases=active_for_token, max=MAX_LEASES_PER_TOKEN)
                return JSONResponse(
                    status_code=429,
                    headers={"Retry-After": "30"},
                    content={
                        "error": "token_quota_exceeded",
                        "retry_after": 30,
                        "active_leases": active_for_token,
                        "max_leases_per_token": MAX_LEASES_PER_TOKEN,
                    },
                )
        maintenance = _maintenance_pods()
        for pod in eligible_pods:
            if _state[pod] is None and pod not in _reaping and pod not in _dirty and pod not in maintenance:
                health = _cdp_health(pod)
                if health != "healthy":
                    health_failures.append((pod, health))
                    log.warning("acquire: skip pod=%s — CDP %s", pod, health)
                    continue
                claimed_pod = pod
                _state[pod] = {
                    "lease_id": lease_id,
                    "expires_at": exp,
                    "leased_at": _now(),
                    "qt_proc": None,
                    "view_url": None,
                    "quota_key": quota_key,
                }
                # Track source for the admin view (not used for auth)
                _state[pod]["source_ip"] = source_ip
                _state[pod]["profile"] = req.profile
                _lease_to_pod[lease_id] = pod
                _persist_leases_locked()
                break

    if claimed_pod is None:
        config_failure = next(
            (reason for pod, reason in health_failures
             if reason in ("missing_credentials", "access_denied")),
            None,
        )
        if config_failure:
            _audit("tier_unavailable", quota_key=quota_key, source_ip=source_ip,
                   tier=tier, reason=config_failure)
            return JSONResponse(
                status_code=503,
                content={"error": "tier_unavailable", "tier": tier, "reason": config_failure},
            )
        _track_exhausted("423")
        _audit("exhausted_423", quota_key=quota_key, source_ip=source_ip,
               pool_size=len(eligible_pods))
        return JSONResponse(
            status_code=423,
            headers={"Retry-After": "30"},
            content={"error": "pool_exhausted", "retry_after": 30, "pool_size": len(eligible_pods)},
        )

    # Best-effort quick tunnel spawn (failure does not block the acquire — agent
    # just gets view_url=null and can fall back to allocator-mediated viewing).
    qt_proc, view_url = _spawn_quick_tunnel(claimed_pod, lease_id)
    with _lock:
        st = _state.get(claimed_pod)
        if st is not None and st.get("lease_id") == lease_id:
            st["qt_proc"] = qt_proc
            st["view_url"] = view_url
            _persist_leases_locked()

    cdp_url = _cdp_url(claimed_pod)

    # Named-profile injection (Phase 2). If the file is missing we 404 but
    # leave the lease intact so the agent can retry without a fresh acquire.
    injected: Optional[dict] = None
    if req.profile:
        if not _profiles_enabled():
            raise HTTPException(status_code=503, detail="profiles store unavailable")
        # Prefer the full tarball: it is the only format carrying IndexedDB, so
        # it is the only one that restores a WhatsApp-Web-class login. Fall back
        # to the legacy JSON dump for profiles saved before 2026-08-24 and for
        # domain-filtered ones, which have no tarball by construction.
        tar_path = _profile_tar_path(req.profile)
        json_path = _profile_path(req.profile)
        if tar_path.exists():
            try:
                injected = _restore_profile_into_pod(claimed_pod, tar_path.read_bytes())
                injected["format"] = "tar"
                log.info("restored profile=%s (tar, %d bytes) into pod=%s result=%s",
                         req.profile, tar_path.stat().st_size, claimed_pod, injected)
            except Exception as e:                                    # noqa: BLE001
                log.error("restore profile=%s pod=%s failed: %s", req.profile, claimed_pod, e)
                raise HTTPException(status_code=502, detail=f"restore failed: {e}") from e
        elif json_path.exists():
            try:
                profile = json.loads(json_path.read_text())
                injected = _inject_profile_into_pod(claimed_pod, profile)
                injected["format"] = "json"
                log.info("injected profile=%s into pod=%s result=%s", req.profile, claimed_pod, injected)
            except HTTPException:
                raise
            except Exception as e:                                    # noqa: BLE001
                log.error("inject profile=%s pod=%s failed: %s", req.profile, claimed_pod, e)
                raise HTTPException(status_code=502, detail=f"inject failed: {e}") from e
        else:
            raise HTTPException(status_code=404, detail=f"profile not found: {req.profile}")

    _audit("acquire", lease_id=lease_id, pod=claimed_pod,
           quota_key=quota_key, source_ip=source_ip,
           ttl=ttl, profile=req.profile,
           injected_cookies=(injected or {}).get("cookies") if injected else None)
    log.info("acquired pod=%s lease=%s tier=%s ttl=%s view_url=%s cdp_url=%s profile=%s",
             claimed_pod, lease_id, tier, ttl, view_url or "(none)", cdp_url or "(none)", req.profile or "(none)")
    return AcquireResp(
        lease_id=lease_id,
        pod=claimed_pod,
        pod_url=_pod_url(claimed_pod),
        expires_at=exp.isoformat(),
        view_url=view_url,
        cdp_url=cdp_url,
        tier=tier,
        profile_injected=injected,
    )


@app.post("/release")
def release(
    req: ReleaseReq,
    authorization: Optional[str] = Header(default=None),
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
    cf_access_client_id: Optional[str] = Header(default=None, alias="CF-Access-Client-Id"),
    x_forwarded_for: Optional[str] = Header(default=None, alias="X-Forwarded-For"),
    cf_connecting_ip: Optional[str] = Header(default=None, alias="CF-Connecting-IP"),
):
    _check_auth(authorization)
    rel_quota_key, rel_source_ip = _caller_identity(cf_jwt, cf_access_client_id, x_forwarded_for, cf_connecting_ip)
    if req.save_as is not None:
        _forbid_ephemeral(rel_quota_key)

    # Viewer guard. Release wipes the profile and kills the quick tunnel, so
    # doing it while the operator is mid-login destroys their work — that is the
    # 2026-08-24 buyee incident. Checked BEFORE the lease is popped so a refusal
    # leaves the lease intact. The TTL reaper does not come through here, so the
    # hard backstop is unaffected; -1 (unknown) never blocks.
    if not req.force:
        with _lock:
            peek_pod = _lease_to_pod.get(req.lease_id)
        if peek_pod:
            n_viewers = _sidecar_viewers(peek_pod)
            if n_viewers > 0:
                log.info("release refused pod=%s lease=%s viewers=%d", peek_pod, req.lease_id, n_viewers)
                raise HTTPException(status_code=409, detail={
                    "error": "viewer_attached",
                    "pod": peek_pod,
                    "viewers": n_viewers,
                    "hint": "a human has the noVNC viewer open — wait for them, or retry with force=true",
                })

    with _lock:
        pod = _lease_to_pod.pop(req.lease_id, None)
        if not pod:
            raise HTTPException(status_code=404, detail="lease_not_found")
        old_state = _state[pod]
        _state[pod] = None
        _persist_leases_locked()
        # Hold the pod out of the free list until its profile is really gone:
        # everything below is off-lock and a snapshot can take a Chromium
        # restart, so without this acquire could hand the pod to someone else
        # while the last session's login is still on disk.
        _reaping.add(pod)

    saved_to: Optional[str] = None
    saved_format: Optional[str] = None
    trashed: Optional[str] = None
    tabs: list = []
    wiped_clean = False
    save_failed = False
    try:
        # Order: save_as BEFORE wipe (else there's nothing to dump).
        if req.save_as is not None:
            try:
                if not _profiles_enabled():
                    raise RuntimeError("profiles store unavailable")
                if req.save_domain_filter:
                    # Domain filtering only exists in the CDP dump — a profile
                    # tarball is all-or-nothing on disk. Caller opted into the
                    # narrower format, so IndexedDB is not captured.
                    path = _profile_path(req.save_as)
                    profile = _dump_profile_from_pod(pod, req.save_domain_filter)
                    # Evaluate metadata before commit: malformed sidecar data
                    # must not report save failure after replacing the old file.
                    cookie_count = len(profile.get("cookies", []))
                    origin_count = len(profile.get("origins", []))
                    _write_release_profile(path, json.dumps(profile, indent=2).encode("utf-8"))
                    saved_to = str(path)
                    saved_format = "json"   # narrower: no IndexedDB
                    log.info("saved profile=%s pod=%s format=json cookies=%d origins=%d → %s",
                             req.save_as, pod, cookie_count, origin_count, path)
                else:
                    path = _profile_tar_path(req.save_as)
                    blob, meta = _snapshot_profile_from_pod(pod, req.save_service_worker)
                    byte_count = len(blob)
                    sha_prefix = meta.get("sha256", "?")[:12]
                    path_count = len(meta.get("paths", []))
                    stale = _profile_path(req.save_as)
                    _write_release_profile(path, blob)
                    saved_to = str(path)
                    saved_format = "tar"
                    # The tar is committed and acquire prefers it. Removing an
                    # older JSON is best-effort, not another save commit gate.
                    try:
                        if stale.exists():
                            stale.unlink()
                            log.info("removed superseded json profile=%s", req.save_as)
                    except OSError as e:
                        log.warning("saved tar profile=%s but stale JSON cleanup failed: %s",
                                    req.save_as, e)
                    log.info("saved profile=%s pod=%s format=tar bytes=%d sha256=%s paths=%d → %s",
                             req.save_as, pod, byte_count, sha_prefix, path_count, path)
            except Exception as e:                                        # noqa: BLE001
                save_failed = True
                # Restore both indexes atomically, retaining expiry and quota.
                # This is not a dirty pod: a retry must never wipe this lease.
                with _lock:
                    _state[pod] = old_state
                    _lease_to_pod[req.lease_id] = pod
                    _persist_leases_locked()
                log.error("save_as=%s pod=%s failed: %s — lease preserved", req.save_as, pod, e)
                raise HTTPException(status_code=409, detail={
                    "error": "profile_save_failed",
                    "lease_preserved": True,
                    "pod": pod,
                }) from e

        # Snapshot tabs + nav history BEFORE wipe (wipe navigates tabs to about:blank).
        tabs = _sidecar_tabs(pod)
        # Forgot save_as? The profile goes to the trash instead of nowhere. Skipped
        # when a full tarball was just saved: /snapshot stops Chromium and waits for
        # s6 to relaunch it, so a second pass would cost another restart for a copy
        # the caller already has.
        trashed = None
        if saved_format != "tar":
            trashed = _bin_profile_before_wipe(
                pod, req.lease_id, "release", tabs,
                (old_state or {}).get("quota_key", "anonymous"))
        if old_state:
            _kill_quick_tunnel(old_state)
        wiped_clean = _wipe_pod_profile(pod)
    finally:
        # A failed save restored the live lease; never enqueue it for wiping.
        # Otherwise quarantine BEFORE the pod leaves _reaping, including when
        # another release step raised before wipe could run.
        if not save_failed and not wiped_clean:
            _mark_dirty(pod, "wipe not verified clean on release")
        with _lock:
            _reaping.discard(pod)

    duration = None
    if old_state and old_state.get("leased_at"):
        duration = int((_now() - old_state["leased_at"]).total_seconds())
    _audit("release", lease_id=req.lease_id, pod=pod,
           quota_key=(rel_quota_key if rel_quota_key != "anonymous"
                      else (old_state or {}).get("quota_key", "anonymous")),
           source_ip=rel_source_ip,
           save_as=req.save_as, duration_s=duration, tabs=tabs,
           forced=req.force or None, trashed=trashed)
    log.info("released pod=%s lease=%s save_as=%s", pod, req.lease_id, req.save_as or "(none)")
    # saved_format is returned so a caller can see it got the thin JSON dump
    # (save_domain_filter) instead of the full tarball, rather than finding out
    # later when the restored profile is missing IndexedDB.
    return {"released": True, "pod": pod, "saved_to": saved_to,
            "saved_format": saved_format, "trashed": trashed,
            "trash_ttl_seconds": TRASH_TTL if trashed else None}


@app.post("/extend")
def extend(
    req: ExtendReq,
    authorization: Optional[str] = Header(default=None),
):
    """Push an active lease's expiry out — the heartbeat that lets a session
    outlive MAX_TTL.

    Until this existed the only lever was the one-shot ttl handed to /acquire,
    capped at MAX_TTL, so any human-in-the-loop session (login, 2FA, captcha)
    running past the hour was killed mid-flight by the reaper — the 2026-08-27
    OCBC incident. Extension is a rolling window: the client checks in and the
    deadline moves; the client goes quiet and the lease dies within its last
    granted ttl. MAX_SESSION is the ceiling no heartbeat can raise.
    """
    _check_auth(authorization)
    ttl = req.ttl or DEFAULT_TTL
    with _lock:
        pod = _lease_to_pod.get(req.lease_id)
        st = _state.get(pod) if pod else None
        if not pod or not st or st["lease_id"] != req.lease_id:
            raise HTTPException(status_code=404, detail="lease_not_found")
        leased_at = st.get("leased_at")
        age = (_now() - leased_at).total_seconds() if leased_at else 0.0
        if age >= MAX_SESSION:
            raise HTTPException(status_code=409, detail={
                "error": "max_session_exceeded",
                "pod": pod,
                "age_seconds": int(age),
                "max_session_seconds": MAX_SESSION,
                "hint": "release and acquire a fresh lease — one lease cannot be held past this ceiling",
            })
        new_exp = _now() + timedelta(seconds=ttl)
        if leased_at:                       # a heartbeat must not outrun the ceiling
            new_exp = min(new_exp, leased_at + timedelta(seconds=MAX_SESSION))
        st["expires_at"] = new_exp
        st["extends"] = st.get("extends", 0) + 1
        extends = st["extends"]
        _persist_leases_locked()
    # Deliberately not _audit()ed: a 30s heartbeat would drown the audit log.
    # The running count is on /admin/status; announce only the first check-in.
    if extends == 1:
        log.info("lease heartbeating pod=%s lease=%s ttl=%ds", pod, req.lease_id, ttl)
    return {
        "lease_id": req.lease_id,
        "pod": pod,
        "expires_at": new_exp.isoformat(),
        "ttl": ttl,
        "extends": extends,
        "age_seconds": int(age),
        "max_session_seconds": MAX_SESSION,
    }


@app.get("/viewers/{lease_id}")
def viewers(
    lease_id: str,
    authorization: Optional[str] = Header(default=None),
):
    """Is a human watching this lease's pod right now?

    Preflight for clients that tear their local browser down before calling
    /release: closing the browser first and *then* discovering the release is
    refused would already have destroyed the operator's session. `viewers: -1`
    means unknown — treat it as "not blocking".
    """
    _check_auth(authorization)
    with _lock:
        pod = _lease_to_pod.get(lease_id)
    if not pod:
        raise HTTPException(status_code=404, detail="lease_not_found")
    n = _sidecar_viewers(pod)
    return {"lease_id": lease_id, "pod": pod, "viewers": n, "known": n >= 0}


# --------------------------------------------------------------------------- #
# Named profiles                                                              #
# --------------------------------------------------------------------------- #
@app.get("/profiles", dependencies=[Depends(_ephemeral_guard)])
def list_profiles(authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _profiles_enabled():
        raise HTTPException(status_code=503, detail="profiles store unavailable")
    items: list[dict[str, Any]] = []
    # Two formats share the store; `covers` is what actually differs and is the
    # only thing that explains why a restored profile is still logged out.
    for pattern, fmt, covers in (
        ("*.tar.gz", "tar", ["cookies", "localStorage", "indexedDB"]),
        ("*.json", "json", ["cookies", "localStorage"]),
    ):
        for p in sorted(PROFILES_DIR.glob(pattern)):
            try:
                stat = p.stat()
                items.append({
                    "name": p.name[: -len(".tar.gz")] if fmt == "tar" else p.stem,
                    "format": fmt,
                    "covers": covers,
                    "size": stat.st_size,
                    "modified": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
                })
            except Exception:                                         # noqa: BLE001
                continue
    return {"profiles": items}


@app.get("/profiles/{name}", dependencies=[Depends(_ephemeral_guard)])
def get_profile(name: str, authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _profiles_enabled():
        raise HTTPException(status_code=503, detail="profiles store unavailable")
    tar_path = _profile_tar_path(name)
    if tar_path.exists():
        stat = tar_path.stat()
        # A tarball is binary and up to ~8 MB; return its shape, not its bytes.
        # Nothing consumes the body except humans — acquire reads the file
        # directly off the PVC.
        return {
            "name": name,
            "format": "tar",
            "covers": {"cookies": True, "localStorage": True, "indexedDB": True},
            "size": stat.st_size,
            "modified": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
        }
    path = _profile_path(name)
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"profile not found: {name}")
    return json.loads(path.read_text())


@app.put("/profiles/{name}", dependencies=[Depends(_ephemeral_guard)])
def put_profile(name: str, profile: dict, authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _profiles_enabled():
        raise HTTPException(status_code=503, detail="profiles store unavailable")
    if not isinstance(profile.get("cookies"), list):
        raise HTTPException(status_code=400, detail="profile.cookies must be a list")
    path = _profile_path(name)
    existed = path.exists()
    path.write_text(json.dumps(profile, indent=2))
    log.info("uploaded profile=%s cookies=%d origins=%d existed=%s",
             name, len(profile.get("cookies", [])), len(profile.get("origins", [])), existed)
    return {"saved": True, "name": name, "replaced": existed}


@app.delete("/profiles/{name}", dependencies=[Depends(_ephemeral_guard)])
def delete_profile(name: str, authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _profiles_enabled():
        raise HTTPException(status_code=503, detail="profiles store unavailable")
    removed = []
    for path, fmt in ((_profile_tar_path(name), "tar"), (_profile_path(name), "json")):
        if path.exists():
            path.unlink()
            removed.append(fmt)
    if not removed:
        raise HTTPException(status_code=404, detail=f"profile not found: {name}")
    log.info("deleted profile=%s formats=%s", name, ",".join(removed))
    return {"deleted": True, "name": name, "formats": removed}


@app.get("/trash", dependencies=[Depends(_ephemeral_guard)])
def list_trash(authorization: Optional[str] = Header(default=None)):
    """Profiles binned on the last few releases/expiries, newest first."""
    _check_auth(authorization)
    return {
        "trash": _trash_entries(),
        "enabled": TRASH_TTL > 0,
        "ttl_seconds": TRASH_TTL,
        "max_entries": TRASH_MAX_ENTRIES,
    }


@app.post("/trash/{entry_id}/restore", dependencies=[Depends(_ephemeral_guard)])
def restore_trash(entry_id: str, body: dict,
                  authorization: Optional[str] = Header(default=None)):
    """Promote a binned profile to a named one — the forgotten-save_as rescue."""
    _check_auth(authorization)
    if not _profiles_enabled():
        raise HTTPException(status_code=503, detail="profiles store unavailable")
    name = (body or {}).get("name")
    if not isinstance(name, str) or not name:
        raise HTTPException(status_code=400,
                            detail="body.name (target profile name) is required")
    src = _trash_tar_path(entry_id)
    if not src.exists():
        raise HTTPException(status_code=404, detail=f"trash entry not found: {entry_id}")
    dest = _profile_tar_path(name)              # validates the name
    replaced = dest.exists()
    shutil.copyfile(src, dest)
    # Same reason as save_as: a stale JSON of the same name would otherwise win
    # acquire's tar-then-json fallback if the tarball is later removed by hand.
    stale = _profile_path(name)
    if stale.exists():
        stale.unlink()
    size = dest.stat().st_size
    log.info("restored trash=%s -> profile=%s bytes=%d replaced=%s",
             entry_id, name, size, replaced)
    _audit("trash_restore", trash_id=entry_id, name=name, replaced=replaced, size=size)
    return {"restored": True, "id": entry_id, "name": name, "format": "tar",
            "replaced": replaced, "size": size}


@app.delete("/trash/{entry_id}", dependencies=[Depends(_ephemeral_guard)])
def delete_trash(entry_id: str, authorization: Optional[str] = Header(default=None)):
    """Purge one entry now instead of waiting out the TTL."""
    _check_auth(authorization)
    src = _trash_tar_path(entry_id)
    if not src.exists():
        raise HTTPException(status_code=404, detail=f"trash entry not found: {entry_id}")
    src.unlink()
    meta = _trash_meta_path(entry_id)
    if meta.exists():
        meta.unlink()
    log.info("purged trash=%s", entry_id)
    return {"deleted": True, "id": entry_id}


# --------------------------------------------------------------------------- #
# Passkeys                                                                     #
# --------------------------------------------------------------------------- #
# Credentials are stored verbatim in the shape CDP hands them over
# (WebAuthn.getCredentials -> WebAuthn.addCredential), so a saved set round-trips
# with no translation: credentialId / rpId / privateKey / userHandle / signCount,
# all base64. privateKey is a real secret — same trust boundary as the session
# cookies already in this PVC.
def _passkey_summary(creds: list) -> dict:
    rp_ids = sorted({c.get("rpId") for c in creds if isinstance(c, dict) and c.get("rpId")})
    return {"count": len(creds), "rp_ids": rp_ids}


@app.get("/passkeys", dependencies=[Depends(_ephemeral_guard)])
def list_passkeys(authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _passkeys_enabled():
        raise HTTPException(status_code=503, detail="passkey store unavailable")
    items: list[dict[str, Any]] = []
    for path in sorted(PASSKEYS_DIR.glob("*.json")):
        try:
            stat = path.stat()
            creds = json.loads(path.read_text()).get("credentials", [])
            items.append({
                "name": path.stem,
                **_passkey_summary(creds),
                "size": stat.st_size,
                "modified": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
            })
        except Exception:                                             # noqa: BLE001
            continue
    return {"passkeys": items}


@app.get("/passkeys/{name}", dependencies=[Depends(_ephemeral_guard)])
def get_passkeys(name: str, authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _passkeys_enabled():
        raise HTTPException(status_code=503, detail="passkey store unavailable")
    path = _passkey_path(name)
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"passkeys not found: {name}")
    return json.loads(path.read_text())


@app.put("/passkeys/{name}", dependencies=[Depends(_ephemeral_guard)])
def put_passkeys(name: str, body: dict, authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _passkeys_enabled():
        raise HTTPException(status_code=503, detail="passkey store unavailable")
    creds = body.get("credentials")
    if not isinstance(creds, list):
        raise HTTPException(status_code=400, detail="body.credentials must be a list")
    for c in creds:
        if not isinstance(c, dict) or not c.get("credentialId") or not c.get("privateKey"):
            raise HTTPException(
                status_code=400,
                detail="each credential needs credentialId and privateKey (CDP WebAuthn.getCredentials shape)",
            )
    path = _passkey_path(name)
    existed = path.exists()
    path.write_text(json.dumps({"credentials": creds}, indent=2))
    summary = _passkey_summary(creds)
    log.info("saved passkeys=%s count=%d rps=%s replaced=%s",
             name, summary["count"], ",".join(summary["rp_ids"]), existed)
    return {"saved": True, "name": name, "replaced": existed, **summary}


@app.delete("/passkeys/{name}", dependencies=[Depends(_ephemeral_guard)])
def delete_passkeys(name: str, authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not _passkeys_enabled():
        raise HTTPException(status_code=503, detail="passkey store unavailable")
    path = _passkey_path(name)
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"passkeys not found: {name}")
    path.unlink()
    log.info("deleted passkeys=%s", name)
    return {"deleted": True, "name": name}


@app.get("/status")
def status(
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
    cf_access_client_id: Optional[str] = Header(default=None, alias="CF-Access-Client-Id"),
):
    quota_key, _ = _caller_identity(cf_jwt, cf_access_client_id, None, None)
    _forbid_ephemeral(quota_key)
    with _lock:
        maintenance = _maintenance_pods()
        leased: list[dict] = []
        free = 0
        for pod, st in _state.items():
            if st is None:
                # A pod mid-teardown is not free yet — counting it as such is
                # how a caller concludes the pool has capacity it does not have.
                if pod not in _reaping and pod not in _dirty and pod not in maintenance:
                    free += 1
            else:
                leased.append(
                    {
                        "pod": pod,
                        "lease_id": st["lease_id"],
                        "expires_at": st["expires_at"].isoformat(),
                        "leased_at": st["leased_at"].isoformat(),
                        "view_url": st.get("view_url"),
                    }
                )
        return {"pool_size": len(POOL), "free": free, "leased": leased,
                "reaping": sorted(_reaping),
                "maintenance": sorted(maintenance),
                # Quarantined: a wipe that did not verify clean. Not free, not
                # coming back until the retry thread clears it.
                "dirty": {p: dict(v) for p, v in _dirty.items()}}


@app.get("/healthz")
def healthz():
    return {"ok": True, "pool": POOL}


@app.get("/admin/whoami")
def whoami(request: Request, authorization: Optional[str] = Header(default=None)):
    """Operator probe: echo the CF/identity-relevant request headers the origin
    actually receives, so we can wire quota_key/source_ip to the right source.
    Values are truncated; never returns full secrets."""
    _check_auth(authorization)
    interesting = {}
    for k, v in request.headers.items():
        kl = k.lower()
        if kl.startswith("cf-") or kl.startswith("x-forwarded") or kl in ("true-client-ip",):
            # Truncate long values (JWTs) so we see presence + shape, not full token
            interesting[kl] = v if len(v) <= 48 else f"{v[:24]}…({len(v)} chars)"
    return {"client_host": request.client.host if request.client else None,
            "cf_headers": interesting}


# --------------------------------------------------------------------------- #
# Admin                                                                        #
# --------------------------------------------------------------------------- #
def _sidecar_status(pod: str) -> dict[str, Any]:
    """Best-effort fetch of the sidecar's /status (live chromium counters)."""
    if not _control_url(pod):
        return {}
    url = f"{_control_url(pod)}/status"
    try:
        with httpx.Client(timeout=3.0) as c:
            r = c.get(url, headers=_pod_headers(pod))
            if r.status_code != 200:
                return {}
            return r.json()
    except Exception:                                                 # noqa: BLE001
        return {}


def _sidecar_viewers(pod: str) -> int:
    """How many humans have the pod's noVNC viewer open right now.

    The sidecar counts durable ESTABLISHED sockets on the viewer ports (it
    samples twice so the kubelet's tcpSocket probe can't false-positive).
    Returns -1 when the answer is unknown — an old sidecar without /viewers, or
    an unreachable one. Callers must treat -1 as "don't block", so a sidecar
    outage can never strand a lease.
    """
    if not _control_url(pod):
        return -1
    url = f"{_control_url(pod)}/viewers"
    try:
        with httpx.Client(timeout=4.0) as c:
            r = c.get(url, headers=_pod_headers(pod))
            if r.status_code != 200:
                return -1
            return int(r.json().get("viewers", -1))
    except Exception:                                                 # noqa: BLE001
        return -1


def _sidecar_tabs(pod: str) -> list[dict]:
    """Best-effort snapshot of the pod's open tabs + per-tab nav history, taken
    BEFORE wipe so the audit log records where the lease went. Tolerant of an
    old sidecar without /tabs (404 -> []). Size-capped to keep audit lines sane.
    """
    if not _control_url(pod):
        return []
    url = f"{_control_url(pod)}/tabs"
    try:
        with httpx.Client(timeout=8.0) as c:
            r = c.get(url, headers=_pod_headers(pod))
            if r.status_code != 200:
                return []
            tabs = r.json().get("tabs", [])
    except Exception:                                                 # noqa: BLE001
        return []
    # Cap: at most 20 tabs, each history at most 25 most-recent URLs.
    out = []
    for t in tabs[:20]:
        hist = [u for u in (t.get("history") or []) if u][-25:]
        out.append({"url": t.get("url"), "title": (t.get("title") or "")[:120], "history": hist})
    return out


@app.get("/admin/status", dependencies=[Depends(_ephemeral_guard)])
def admin_status(authorization: Optional[str] = Header(default=None)):
    """Detailed pool snapshot: per-pod lease + chromium sidecar info + queue.
    Reused by both the HTML dashboard and direct API users."""
    _check_auth(authorization)
    with _lock:
        snap = {pod: (st.copy() if st else None) for pod, st in _state.items()}
        reaping = set(_reaping)          # same instant as snap, else the two disagree
        dirty = {p: dict(v) for p, v in _dirty.items()}
    pods = []
    for pod, st in snap.items():
        side = _sidecar_status(pod)
        if st is None:
            pods.append({
                "pod": pod, "free": pod not in reaping and pod not in dirty,
                "reaping": pod in reaping or None,
                "dirty": dirty.get(pod),
                "chromium": side,
            })
        else:
            age = int((_now() - st["leased_at"]).total_seconds()) if st.get("leased_at") else None
            pods.append({
                "pod": pod, "free": False,
                "lease_id": st["lease_id"],
                "leased_at": st["leased_at"].isoformat(),
                "expires_at": st["expires_at"].isoformat(),
                "age_seconds": age,
                "quota_key": st.get("quota_key"),
                "source_ip": st.get("source_ip"),
                "profile": st.get("profile"),
                "view_url": st.get("view_url"),
                "extends": st.get("extends", 0),
                "viewer_held": st.get("viewer_held", 0),
                "chromium": side,
            })
    return {
        "pool_size": len(POOL),
        "free": sum(1 for p in pods if p["free"]),
        "pods": pods,
        "queue": _recent_exhausted_summary(),
        "max_leases_per_token": MAX_LEASES_PER_TOKEN,
        "max_session_seconds": MAX_SESSION,
        "wipe_quarantine": WIPE_QUARANTINE,
        "dirty": dirty,
    }


@app.get("/admin/log", dependencies=[Depends(_ephemeral_guard)])
def admin_log(
    limit: int = 200,
    action: Optional[str] = None,
    authorization: Optional[str] = Header(default=None),
):
    """Tail of the JSONL audit log. Newest first. Optional action= filter."""
    _check_auth(authorization)
    if not AUDIT_LOG_PATH.exists():
        return {"entries": []}
    # Cheap-ish: read up to N*512 bytes from end, parse last N entries.
    cap = max(1, min(limit, 2000))
    raw = AUDIT_LOG_PATH.read_text().splitlines()
    entries: list[dict] = []
    for line in reversed(raw):
        try:
            e = json.loads(line)
            if action and e.get("action") != action:
                continue
            entries.append(e)
            if len(entries) >= cap:
                break
        except Exception:                                             # noqa: BLE001
            continue
    return {"entries": entries, "total_in_file": len(raw)}


_ADMIN_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>browser-pool · admin</title>
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <style>
    :root {
      --bg:#0c0e10; --bg2:#15181c; --bg3:#1d2126;
      --fg:#e6e8eb; --muted:#9aa0a6; --border:#2a2f36;
      --green:#34d399; --yellow:#fbbf24; --red:#f87171; --blue:#60a5fa;
      --mono:ui-monospace,SFMono-Regular,Menlo,monospace;
    }
    *{box-sizing:border-box}
    body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.4 -apple-system,system-ui,Inter,sans-serif}
    header{display:flex;justify-content:space-between;align-items:center;padding:14px 22px;border-bottom:1px solid var(--border)}
    header h1{margin:0;font-size:14px;font-weight:600;letter-spacing:.02em}
    header .meta{color:var(--muted);font-size:12px}
    .stat-row{display:flex;gap:10px;padding:14px 22px;border-bottom:1px solid var(--border);background:var(--bg2)}
    .stat{flex:1;padding:10px 14px;background:var(--bg3);border-radius:6px;border:1px solid var(--border)}
    .stat .label{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.06em}
    .stat .val{font-size:22px;font-weight:600;margin-top:4px;font-family:var(--mono)}
    .stat.green .val{color:var(--green)}
    .stat.yellow .val{color:var(--yellow)}
    .stat.red .val{color:var(--red)}
    nav.tabs{display:flex;border-bottom:1px solid var(--border);padding:0 22px;background:var(--bg)}
    nav.tabs button{background:transparent;color:var(--muted);border:none;padding:14px 18px;cursor:pointer;font:inherit;border-bottom:2px solid transparent}
    nav.tabs button.active{color:var(--fg);border-bottom-color:var(--fg)}
    main{padding:18px 22px}
    table{width:100%;border-collapse:collapse;font-size:13px}
    th,td{text-align:left;padding:10px 12px;border-bottom:1px solid var(--border)}
    th{color:var(--muted);font-weight:500;font-size:11px;text-transform:uppercase;letter-spacing:.06em;background:var(--bg2)}
    td.mono{font-family:var(--mono);font-size:12px}
    td .badge{display:inline-block;padding:2px 8px;border-radius:4px;font-size:11px;font-family:var(--mono)}
    .badge.live{background:rgba(52,211,153,.15);color:var(--green)}
    .badge.free{background:var(--bg3);color:var(--muted)}
    .badge.dirty{background:rgba(248,113,113,.15);color:var(--red)}
    .badge.release{background:var(--bg3);color:var(--muted)}
    .badge.expire{background:rgba(248,113,113,.15);color:var(--red)}
    .badge.exhausted{background:rgba(251,191,36,.15);color:var(--yellow)}
    .badge.acquire{background:rgba(96,165,250,.15);color:var(--blue)}
    .badge.wipe,.badge.inject,.badge.dump{background:var(--bg3);color:var(--muted)}
    a{color:var(--blue);text-decoration:none}
    a:hover{text-decoration:underline}
    .empty{color:var(--muted);padding:24px;text-align:center}
    .pill{padding:1px 6px;background:var(--bg3);border-radius:3px;font-family:var(--mono);font-size:11px}
    /* keep long site lists from blowing out the table width */
    td.sites{max-width:320px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:12px;color:var(--muted)}
    .subtabs{display:flex;gap:6px;margin-bottom:12px}
    .subtabs button{background:var(--bg3);color:var(--muted);border:1px solid var(--border);border-radius:5px;padding:5px 12px;cursor:pointer;font:inherit;font-size:12px}
    .subtabs button.active{color:var(--fg);border-color:var(--fg)}
    .status-dot{display:inline-block;width:7px;height:7px;border-radius:50%;margin-right:6px;vertical-align:middle}
    .status-dot.active{background:var(--green)} .status-dot.released{background:var(--muted)} .status-dot.expired{background:var(--red)}
    tr.grp{cursor:pointer} tr.grp:hover{background:var(--bg2)}
    .caret{display:inline-block;width:12px;color:var(--muted);font-size:10px}
    tr.detail>td{background:var(--bg);padding:0}
    .detailwrap{padding:12px 16px 14px 38px;border-left:2px solid var(--blue);margin:2px 0 6px}
    .detailwrap .tl{color:var(--muted);font-size:12px;font-family:var(--mono);margin-bottom:10px}
    .tabrow{margin:6px 0}
    .tabhead{display:block;color:var(--fg);font-size:12px;margin-bottom:2px}
    .chain{font-family:var(--mono);font-size:12px;color:var(--muted);word-break:break-all;line-height:1.6}
    .chain .arrow{color:var(--blue);padding:0 2px}
  </style>
</head>
<body>
<header>
  <h1>🪴 browser-pool · admin</h1>
  <div class="meta">refreshes every 5 s · <span id="meta">…</span></div>
</header>
<div class="stat-row" id="stats"></div>
<nav class="tabs">
  <button data-tab="live" class="active">Live Sessions</button>
  <button data-tab="all">All Sessions</button>
  <button data-tab="settings">Settings</button>
</nav>
<main id="content"></main>
<script>
const $ = s => document.querySelector(s);
let cur = 'live';
let allView = 'grouped';   // All Sessions sub-view: grouped-by-session | flat
let expanded = new Set();  // lease_ids whose per-session detail is drilled open
const fmtAge = s => {
  if (s == null) return '—';
  if (s < 60) return s + 's';
  if (s < 3600) return Math.floor(s/60) + 'm ' + (s%60) + 's';
  return Math.floor(s/3600) + 'h ' + Math.floor((s%3600)/60) + 'm';
};
const tail10 = s => s ? s.slice(-10) : '—';
const fmtDate = ts => new Date(ts).toLocaleString();
const short = id => id ? id.slice(0,8) : '—';
const sitesSummary = tabs => {
  if (!Array.isArray(tabs) || !tabs.length) return '—';
  const hosts = new Set();
  for (const t of tabs) {
    const urls = [t.url, ...(t.history || [])];
    for (const u of urls) {
      try { const h = new URL(u).hostname; if (h) hosts.add(h); } catch {}
    }
  }
  if (!hosts.size) return '—';
  const arr = [...hosts];
  const shown = arr.slice(0, 4).join(', ');
  return arr.length > 4 ? shown + ` +${arr.length - 4}` : shown;
};

async function fetchStatus() {
  const r = await fetch('/admin/status', {credentials:'include'});
  return r.json();
}
async function fetchLog(limit=100) {
  const r = await fetch('/admin/log?limit=' + limit, {credentials:'include'});
  return r.json();
}

function renderStats(s) {
  const q = s.queue || {};
  $('#stats').innerHTML = `
    <div class="stat green"><div class="label">Free / Pool</div><div class="val">${s.free} / ${s.pool_size}</div></div>
    <div class="stat"><div class="label">Quota cap (per token)</div><div class="val">${s.max_leases_per_token || '∞'}</div></div>
    <div class="stat yellow"><div class="label">Pool exhaustions (5 min)</div><div class="val">${q.recent_423_pool_5min || 0}</div></div>
    <div class="stat yellow"><div class="label">Quota rejections (5 min)</div><div class="val">${q.recent_429_quota_5min || 0}</div></div>
  `;
}

function renderLive(s) {
  if (!s.pods.length) return '<div class="empty">no pods</div>';
  const rows = s.pods.map(p => {
    const c = p.chromium || {};
    return `<tr>
      <td class="mono">${p.pod}</td>
      <td>${p.dirty ? '<span class="badge dirty" title="' + esc(p.dirty.reason || '') + ' (' + (p.dirty.attempts||0) + ' attempt(s))">dirty</span>'
                    : p.free ? '<span class="badge free">free</span>' : '<span class="badge live">live</span>'}</td>
      <td class="mono">${short(p.lease_id)}</td>
      <td class="mono"><span class="pill">${tail10(p.quota_key)}</span></td>
      <td class="mono">${p.source_ip || '—'}</td>
      <td>${p.profile || '—'}</td>
      <td class="mono">${fmtAge(p.age_seconds)}</td>
      <td class="mono">${c.chromium_alive ? '✓' : '✗'} ${c.cookie_count != null ? c.cookie_count + 'c' : ''} ${c.target_count != null ? c.target_count + 't' : ''}</td>
      <td>${p.view_url ? '<a href="' + p.view_url + '" target="_blank">open</a>' : '—'}</td>
    </tr>`;
  }).join('');
  return `<table>
    <thead><tr>
      <th>Pod</th><th>Status</th><th>Lease ID</th><th>Token</th><th>Source IP</th>
      <th>Profile</th><th>Age</th><th>Chromium</th><th>Viewer</th>
    </tr></thead><tbody>${rows}</tbody></table>`;
}

function setAllView(v){ allView = v; refresh(); }
function toggleExpand(lid){ if (expanded.has(lid)) expanded.delete(lid); else expanded.add(lid); refresh(); }
function esc(s){ return String(s==null?'':s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c])); }

// Per-session drill-down: the lease's timeline + every tab's FULL URL chain
// (untruncated, unlike the Sites column). Data is already in the audit rows.
function renderDetail(r){
  const a = r.a, end = r.end;
  let tl = 'acquired ' + fmtDate(a.ts);
  if (a.ttl) tl += ' · ttl ' + a.ttl + 's';
  if (end) tl += ' · ' + (end.action === 'expire' ? 'expired' : 'released') + ' ' + fmtDate(end.ts) + ' · ' + fmtAge(r.dur);
  else tl += ' · still active';
  if (end && end.save_as) tl += ' · saved as ' + esc(end.save_as);
  const tabs = r.tabs || [];
  const body = tabs.length ? tabs.map((t,i) => {
    const chain = ((t.history && t.history.length) ? t.history : [t.url]).filter(Boolean);
    return `<div class="tabrow"><span class="tabhead">tab ${i+1}${t.title ? ' · ' + esc(t.title) : ''}</span>`
      + `<div class="chain">${chain.map(esc).join(' <span class="arrow">→</span> ')}</div></div>`;
  }).join('') : '<div class="chain">no tab history captured for this session</div>';
  return `<div class="detailwrap"><div class="tl">${tl}</div>${body}</div>`;
}
function subtabsBar(){
  return `<div class="subtabs">
    <button class="${allView==='grouped'?'active':''}" onclick="setAllView('grouped')">Grouped by session</button>
    <button class="${allView==='flat'?'active':''}" onclick="setAllView('flat')">Flat log</button>
  </div>`;
}
const sitesCell = tabs => `<td class="sites" title="${(tabs||[]).flatMap(t=>[t.url,...(t.history||[])]).filter(Boolean).join('\\n')}">${sitesSummary(tabs)}</td>`;

function renderAll(log){ return allView === 'flat' ? renderFlat(log) : renderGrouped(log); }

// One row per lease_id: collapse acquire + release/expire into a single
// session line. Concurrent sessions no longer interleave. Rejected acquires
// (no lease_id) are summarised at the bottom.
function renderGrouped(log) {
  const entries = log.entries || [];
  if (!entries.length) return subtabsBar() + '<div class="empty">no audit entries yet</div>';
  const groups = new Map();
  let rejects = 0;
  for (const e of entries) {
    if (!e.lease_id) { if ((e.action||'').startsWith('exhausted')) rejects++; continue; }
    if (!groups.has(e.lease_id)) groups.set(e.lease_id, {});
    const g = groups.get(e.lease_id);
    if (e.action === 'acquire') g.acquire = e;
    else if (e.action === 'release' || e.action === 'expire') g.end = e;
    g.last = e;
  }
  const rows = [...groups.entries()].map(([lid, g]) => {
    const a = g.acquire || g.last, end = g.end;
    const status = end ? (end.action === 'expire' ? 'expired' : 'released') : 'active';
    const dur = end ? end.duration_s : Math.floor((Date.now() - Date.parse(a.ts))/1000);
    return { lid, a, end, status, startTs: a.ts, dur, tabs: end ? end.tabs : null };
  }).sort((x,y) => Date.parse(y.startTs) - Date.parse(x.startTs));
  const trs = rows.map(r => {
    const open = expanded.has(r.lid);
    const main = `<tr class="grp" onclick="toggleExpand('${r.lid}')">
      <td><span class="caret">${open?'▾':'▸'}</span><span class="status-dot ${r.status}"></span>${r.status}</td>
      <td class="mono">${fmtDate(r.startTs)}</td>
      <td class="mono">${short(r.lid)}</td>
      <td class="mono">${r.a.pod || '—'}</td>
      <td class="mono"><span class="pill">${tail10(r.a.quota_key)}</span></td>
      <td class="mono">${r.a.source_ip || '—'}</td>
      <td class="mono">${r.dur != null ? fmtAge(r.dur) : '—'}</td>
      ${sitesCell(r.tabs)}
      <td>${r.a.profile || (r.end && r.end.save_as) || '—'}</td>
    </tr>`;
    const detail = open ? `<tr class="detail"><td colspan="9">${renderDetail(r)}</td></tr>` : '';
    return main + detail;
  }).join('');
  const rej = rejects ? `<div class="empty">+ ${rejects} rejected acquire attempt(s) (quota / pool full) in this window</div>` : '';
  return subtabsBar() + `<table><thead><tr>
      <th>Status</th><th>Started</th><th>Lease</th><th>Pod</th><th>Token</th>
      <th>Source IP</th><th>Duration</th><th>Sites</th><th>Profile</th>
    </tr></thead><tbody>${trs}</tbody></table>
    <div class="empty">${rows.length} session(s) · grouped by lease · hover Sites for full URLs</div>${rej}`;
}

function renderFlat(log) {
  const entries = log.entries || [];
  if (!entries.length) return subtabsBar() + '<div class="empty">no audit entries yet</div>';
  const rows = entries.map(e => `<tr>
    <td class="mono">${fmtDate(e.ts)}</td>
    <td><span class="badge ${e.action.split('_')[0]}">${e.action}</span></td>
    <td class="mono">${short(e.lease_id)}</td>
    <td class="mono">${e.pod || '—'}</td>
    <td class="mono"><span class="pill">${tail10(e.quota_key)}</span></td>
    <td class="mono">${e.source_ip || '—'}</td>
    <td class="mono">${e.duration_s != null ? fmtAge(e.duration_s) : '—'}</td>
    ${sitesCell(e.tabs)}
    <td>${e.profile || e.save_as || '—'}</td>
  </tr>`).join('');
  return subtabsBar() + `<table>
    <thead><tr>
      <th>When</th><th>Action</th><th>Lease ID</th><th>Pod</th>
      <th>Token</th><th>Source IP</th><th>Duration</th><th>Sites</th><th>Profile</th>
    </tr></thead><tbody>${rows}</tbody></table>
    <div class="empty">showing ${entries.length} of ${log.total_in_file} total entries · hover Sites for full URLs</div>`;
}

function renderSettings(s) {
  return `<div class="empty">
    <p>Read-only snapshot for v1.</p>
    <table style="max-width:600px;margin:0 auto">
      <tr><td>Pool size</td><td class="mono">${s.pool_size}</td></tr>
      <tr><td>MAX_LEASES_PER_TOKEN</td><td class="mono">${s.max_leases_per_token || 'disabled'}</td></tr>
    </table>
    <p style="margin-top:24px">Future: profile mgmt UI, lease force-release, rate-limit tune, alert rules.</p>
  </div>`;
}

async function refresh() {
  try {
    const s = await fetchStatus();
    renderStats(s);
    if (cur === 'live') $('#content').innerHTML = renderLive(s);
    else if (cur === 'all') $('#content').innerHTML = renderAll(await fetchLog(200));
    else $('#content').innerHTML = renderSettings(s);
    $('#meta').textContent = 'updated ' + new Date().toLocaleTimeString();
  } catch (e) {
    $('#meta').textContent = 'ERR: ' + e.message;
  }
}

document.querySelectorAll('nav.tabs button').forEach(b => {
  b.onclick = () => {
    document.querySelectorAll('nav.tabs button').forEach(x => x.classList.remove('active'));
    b.classList.add('active');
    cur = b.dataset.tab;
    refresh();
  };
});
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>"""


@app.get("/admin")
def admin_html():
    return HTMLResponse(_ADMIN_HTML)


# --------------------------------------------------------------------------- #
# Encrypted web-login vault (Option B: human intake + server-side CDP fill)   #
# --------------------------------------------------------------------------- #
_VAULT_HTML_HEADERS = {
    "Cache-Control": "no-store",
    "Pragma": "no-cache",
    "X-Frame-Options": "DENY",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'",
}
_VAULT_CSS = """
*{box-sizing:border-box}
body{margin:0;padding:24px 16px;background:#0f172a;color:#e2e8f0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;line-height:1.45}
.card{max-width:440px;margin:24px auto;background:#1e293b;border:1px solid #334155;border-radius:14px;padding:22px;box-shadow:0 12px 32px rgba(0,0,0,.35)}
h1{font-size:19px;margin:0 0 6px;color:#f8fafc}
.sub{font-size:13px;color:#94a3b8;margin:0 0 14px}
.meta{background:#0f172a;border:1px solid #334155;border-radius:10px;padding:10px 12px;margin:0 0 14px;font-size:12px;word-break:break-all}
.meta b{color:#cbd5e1}
.warn{background:#451a03;border:1px solid #b45309;color:#fde68a;border-radius:10px;padding:9px 12px;font-size:12px;margin:0 0 16px}
label{display:block;font-size:13px;color:#cbd5e1;margin:0 0 5px}
input[type=text],input[type=password]{width:100%;padding:12px;border-radius:10px;border:1px solid #475569;background:#0f172a;color:#f8fafc;font-size:16px;margin:0 0 14px}
button{width:100%;padding:13px;border:0;border-radius:10px;background:#16a34a;color:#fff;font-size:16px;font-weight:600;cursor:pointer}
button.danger{background:#dc2626;padding:8px 12px;font-size:13px;width:auto}
.item{background:#0f172a;border:1px solid #334155;border-radius:10px;padding:12px;margin:10px 0;font-size:13px}
.row{display:flex;justify-content:space-between;align-items:center;gap:8px}
.muted{color:#94a3b8;font-size:12px}
.hdr{display:flex;justify-content:space-between;align-items:center;gap:10px;margin:0 0 6px}
.hdr h1{margin:0}
.lang{display:inline-flex;gap:4px;background:#0f172a;border:1px solid #334155;border-radius:8px;padding:2px;flex-shrink:0}
.lang a{padding:4px 8px;border-radius:6px;font-size:12px;color:#94a3b8;text-decoration:none;font-weight:600}
.lang a.on{background:#334155;color:#f8fafc}
"""

_VAULT_I18N: dict[str, dict[str, str]] = {
    "en": {
        "html_lang": "en",
        "title_store": "Secure Store",
        "item": "Item:",
        "origins": "Allowed origins:",
        "expires": "Expires:",
        "warn": "Do not enter bank, brokerage, master passwords, or TOTP seeds (Tier 0). Values are encrypted on save and never revealed to agents.",
        "username": "Username / Email",
        "password": "Password",
        "save_btn": "Encrypt &amp; Save",
        "manage_link": "Manage saved credentials",
        "saved_title": "Saved",
        "saved_h1": "Saved Securely",
        "saved_body_tpl": "{label} (<code>{name}</code>) has been encrypted and stored in Secure Store. Agents can only fill it server-side and can never read the plaintext.",
        "saved_sub": "This one-time link is now expired. You may close this tab.",
        "manage_title": "Manage Secure Store",
        "manage_h1": "Manage Secure Store",
        "signed_in_tpl": "Signed in as {email}",
        "delete_btn": "Delete",
        "empty": "No credentials saved yet.",
        "meta_origins": "Origins:",
        "meta_updated": "Updated:",
        "err_invalid_title": "Link Invalid",
        "err_invalid_h1": "Link Invalid",
        "err_invalid_sub": "This secure input link could not be found.",
        "err_used_title": "Link Used or Expired",
        "err_used_h1": "Link Used or Expired",
        "err_used_sub": "Ask the agent to generate a new link.",
        "err_csrf_title": "Security Check Failed",
        "err_csrf_h1": "Security Check Failed",
        "err_csrf_sub": "Please reopen the link and try again.",
        "err_empty_title": "Missing Input",
        "err_empty_h1": "Please enter at least a username or password",
        "err_large_title": "Payload Too Large",
        "err_large_h1": "Submitted content is too large",
    },
    "zh": {
        "html_lang": "zh-Hant",
        "title_store": "Secure Store",
        "item": "項目:",
        "origins": "只准填入網站:",
        "expires": "有效至:",
        "warn": "唔好入銀行、券商、master password 或 TOTP seed（Tier 0）。提交後內容會直接加密儲存，agent 永遠睇唔到原文。",
        "username": "Username / Email",
        "password": "Password",
        "save_btn": "加密儲存",
        "manage_link": "管理已儲存帳密",
        "saved_title": "已安全儲存",
        "saved_h1": "已安全儲存",
        "saved_body_tpl": "{label}（<code>{name}</code>）已經加密存入 Secure Store，agent 只可透過底層代填使用，睇唔到原文。",
        "saved_sub": "呢條輸入連結已經失效，可以關閉呢個分頁。",
        "manage_title": "Secure Store 管理",
        "manage_h1": "Secure Store 管理",
        "signed_in_tpl": "登入帳號：{email}",
        "delete_btn": "刪除",
        "empty": "目前未有儲存任何帳密。",
        "meta_origins": "只准網站:",
        "meta_updated": "更新時間:",
        "err_invalid_title": "連結無效",
        "err_invalid_h1": "連結無效",
        "err_invalid_sub": "搵唔到呢條安全輸入連結。",
        "err_used_title": "連結已過期或已使用",
        "err_used_h1": "連結已過期或已使用",
        "err_used_sub": "請叫 agent 重新發一條新連結。",
        "err_csrf_title": "安全驗證失敗",
        "err_csrf_h1": "安全驗證失敗",
        "err_csrf_sub": "請重新開連結再試。",
        "err_empty_title": "缺少輸入",
        "err_empty_h1": "請至少輸入 Username 或 Password",
        "err_large_title": "內容過長",
        "err_large_h1": "提交內容過長",
    },
}


def _vault_lang(raw: Optional[str]) -> str:
    return "zh" if (raw or "").strip().lower() in ("zh", "zh-hk", "zh-hant", "zh-tw") else "en"


def _vault_lang_switcher(base_path: str, lang: str) -> str:
    en_cls = " class='on'" if lang == "en" else ""
    zh_cls = " class='on'" if lang == "zh" else ""
    p = html.escape(base_path, quote=True)
    return f"<div class='lang'><a href='{p}?lang=en'{en_cls}>EN</a><a href='{p}?lang=zh'{zh_cls}>中文</a></div>"


def _vault_manage_url(lang: str) -> str:
    return "/vault/manage?lang=zh" if lang == "zh" else "/vault/manage"


class VaultIntakeReq(BaseModel):
    name: str
    label: str
    allowed_origins: list[str]
    ttl_seconds: Optional[int] = None


class VaultFillReq(BaseModel):
    lease_id: str
    name: str
    tab_url: Optional[str] = None
    username_selector: Optional[str] = None
    password_selector: Optional[str] = None
    submit_selector: Optional[str] = None
    press_enter: bool = False
    allow_non_password_input: bool = False


def _vault_key() -> bytes:
    raw = os.environ.get("VAULT_ENCRYPTION_KEY", "").strip()
    if not re.fullmatch(r"[0-9a-fA-F]{64}", raw):
        raise HTTPException(status_code=503, detail={"error": "vault_not_configured"})
    return bytes.fromhex(raw)


def _vault_path(name: str) -> Path:
    if not _PROFILE_NAME_RE.match(name or ""):
        raise HTTPException(status_code=400, detail={"error": "invalid_secret_name"})
    return VAULT_DIR / f"{name}.enc"


def _vault_ensure_dir() -> None:
    VAULT_DIR.mkdir(parents=True, exist_ok=True)
    os.chmod(VAULT_DIR, 0o700)


def _normalize_origin(raw: str) -> str:
    if not isinstance(raw, str) or not raw.strip() or "*" in raw:
        raise HTTPException(status_code=400, detail={"error": "invalid_origin"})
    s = raw.strip()
    parsed = urlparse(s)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if (
        not scheme
        or not host
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in ("", "/")
        or parsed.params
        or parsed.query
        or parsed.fragment
    ):
        raise HTTPException(status_code=400, detail={"error": "invalid_origin"})
    allow_local = os.environ.get("VAULT_ALLOW_LOCALHOST_ORIGINS", "false").lower() in ("1", "true", "yes")
    if scheme == "https":
        default_port = 443
    elif scheme == "http" and allow_local and host in ("127.0.0.1", "localhost"):
        default_port = 80
    else:
        raise HTTPException(status_code=400, detail={"error": "invalid_origin"})
    try:
        port = parsed.port
    except ValueError:
        raise HTTPException(status_code=400, detail={"error": "invalid_origin"}) from None
    netloc = f"{host}:{port}" if port is not None and port != default_port else host
    return f"{scheme}://{netloc}"


def _extract_url_origin(url: str) -> str:
    parsed = urlparse(url or "")
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if not scheme or not host:
        return ""
    try:
        port = parsed.port
    except ValueError:
        return ""
    if (scheme == "https" and port == 443) or (scheme == "http" and port == 80) or port is None:
        return f"{scheme}://{host}"
    return f"{scheme}://{host}:{port}"


def _require_human_sso(cf_jwt: Optional[str], request: Optional[Request] = None) -> str:
    proxy_secret = os.environ.get("VAULT_TRUSTED_PROXY_SECRET", "").strip()
    if request is not None and len(proxy_secret) >= 32:
        got_secret = request.headers.get("x-vault-proxy-secret", "")
        actor = (request.headers.get("x-vault-human-actor") or "").strip()
        if got_secret and actor and hmac.compare_digest(got_secret, proxy_secret):
            if len(actor) <= 128 and all(32 <= ord(c) < 127 for c in actor):
                return actor
    if not cf_jwt:
        raise HTTPException(status_code=403, detail={"error": "human_sso_required"})
    try:
        parts = cf_jwt.split(".")
        if len(parts) < 2:
            raise ValueError("malformed jwt")
        payload_b64 = parts[1] + ("=" * (-len(parts[1]) % 4))
        payload = json.loads(base64.urlsafe_b64decode(payload_b64))
    except Exception:                                                 # noqa: BLE001
        raise HTTPException(status_code=403, detail={"error": "human_sso_required"}) from None
    email = payload.get("email")
    if not isinstance(email, str) or "@" not in email or not email.strip():
        raise HTTPException(status_code=403, detail={"error": "human_sso_required"})
    email = email.strip().lower()
    allowed_raw = os.environ.get("VAULT_ALLOWED_EMAILS", "")
    allowed = {e.strip().lower() for e in allowed_raw.split(",") if e.strip()}
    if allowed and email not in allowed:
        raise HTTPException(status_code=403, detail={"error": "human_sso_required"})
    return email


def _check_same_origin(request: Request) -> None:
    origin_hdr = request.headers.get("origin")
    if not origin_hdr:
        return
    if origin_hdr.strip().lower() == "null":
        sfs = (request.headers.get("sec-fetch-site") or "").strip().lower()
        if sfs != "cross-site":
            return
        raise HTTPException(status_code=403, detail={"error": "origin_mismatch"})
    try:
        got = _normalize_origin(origin_hdr)
    except HTTPException:
        # Handle localhost tests cleanly even when allow_local is off
        got = _extract_url_origin(origin_hdr)
    proto = (request.headers.get("x-forwarded-proto") or request.url.scheme or "https").split(",")[0].strip().lower()
    host = (request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc or "").split(",")[0].strip()
    expected = _extract_url_origin(f"{proto}://{host}")
    if not expected or got != expected:
        raise HTTPException(status_code=403, detail={"error": "origin_mismatch"})


def _vault_encrypt(name: str, payload: dict[str, Any]) -> tuple[str, str]:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    key = _vault_key()
    nonce = os.urandom(12)
    aad = f"browser-pool-vault-v1:{name}".encode("utf-8")
    plaintext = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    ciphertext = AESGCM(key).encrypt(nonce, plaintext, aad)
    return base64.b64encode(nonce).decode("ascii"), base64.b64encode(ciphertext).decode("ascii")


def _vault_decrypt(name: str, nonce_b64: str, ciphertext_b64: str) -> dict[str, Any]:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    key = _vault_key()
    aad = f"browser-pool-vault-v1:{name}".encode("utf-8")
    try:
        nonce = base64.b64decode(nonce_b64)
        ciphertext = base64.b64decode(ciphertext_b64)
        plaintext = AESGCM(key).decrypt(nonce, ciphertext, aad)
        data = json.loads(plaintext.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("invalid payload")
        return data
    except Exception:                                                 # noqa: BLE001
        raise HTTPException(status_code=500, detail={"error": "vault_decrypt_failed"}) from None


def _vault_write_envelope(name: str, label: str, allowed_origins: list[str], username: str, password: str) -> dict[str, Any]:
    _vault_ensure_dir()
    path = _vault_path(name)
    now_iso = _now().isoformat()
    created_at = now_iso
    if path.exists():
        try:
            created_at = json.loads(path.read_text(encoding="utf-8")).get("created_at") or now_iso
        except Exception:                                             # noqa: BLE001
            pass
    nonce_b64, ciphertext_b64 = _vault_encrypt(name, {"username": username, "password": password})
    envelope = {
        "schema": "browser-pool-vault-v1",
        "name": name,
        "label": label,
        "allowed_origins": allowed_origins,
        "has_username": bool(username),
        "has_password": bool(password),
        "created_at": created_at,
        "updated_at": now_iso,
        "nonce_b64": nonce_b64,
        "ciphertext_b64": ciphertext_b64,
    }
    raw = json.dumps(envelope, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".vault-", suffix=".tmp", dir=str(VAULT_DIR))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, str(path))
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return {k: v for k, v in envelope.items() if k not in ("nonce_b64", "ciphertext_b64")}


def _vault_read_meta(path: Path) -> dict[str, Any]:
    env = json.loads(path.read_text(encoding="utf-8"))
    return {
        "name": env.get("name") or path.stem,
        "label": env.get("label") or path.stem,
        "allowed_origins": env.get("allowed_origins") or [],
        "has_username": bool(env.get("has_username")),
        "has_password": bool(env.get("has_password")),
        "created_at": env.get("created_at"),
        "updated_at": env.get("updated_at"),
    }


def _vault_delete_csrf(email: str, name: str) -> str:
    return hmac.new(
        _vault_key(),
        f"delete:{email}:{name}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _vault_sweep_expired_locked(now_ts: float) -> None:
    for tok, rec in list(_vault_intakes.items()):
        if rec["status"] == "pending" and now_ts >= rec["expires_at_ts"]:
            rec["status"] = "expired"
            rec["csrf_token"] = ""
        # Drop terminal records older than 24h to bound memory.
        if rec["status"] != "pending" and now_ts - rec["expires_at_ts"] > 86400:
            _vault_intakes.pop(tok, None)
            _vault_intake_by_id.pop(rec["intake_id"], None)


def _vault_html_page(title: str, body_html: str, status_code: int = 200, html_lang: str = "en") -> HTMLResponse:
    doc = (
        f"<!doctype html><html lang='{html.escape(html_lang, quote=True)}'><head>"
        f"<meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>"
        f"<title>{html.escape(title, quote=True)}</title>"
        f"<style>{_VAULT_CSS}</style></head><body><div class='card'>{body_html}</div></body></html>"
    )
    return HTMLResponse(content=doc, status_code=status_code, headers=_VAULT_HTML_HEADERS)


def _vault_match_page_target(targets: list[dict[str, Any]], tab_url: Optional[str]) -> dict[str, Any]:
    pages = [t for t in targets if isinstance(t, dict) and t.get("type") == "page" and t.get("webSocketDebuggerUrl")]
    if tab_url:
        exact = [t for t in pages if t.get("url") == tab_url]
        if len(exact) == 1:
            return exact[0]
        if len(exact) > 1:
            raise HTTPException(status_code=409, detail={"error": "ambiguous_target"})
        want_p = urlparse(tab_url)
        want_key = (_extract_url_origin(tab_url), want_p.path or "/")
        by_op = [
            t for t in pages
            if (_extract_url_origin(t.get("url", "")), urlparse(t.get("url", "")).path or "/") == want_key
        ]
        if len(by_op) == 1:
            return by_op[0]
        raise HTTPException(status_code=409, detail={"error": "ambiguous_target"})
    http_pages = [t for t in pages if (t.get("url") or "").startswith(("http://", "https://"))]
    if len(http_pages) == 1:
        return http_pages[0]
    raise HTTPException(status_code=409, detail={"error": "ambiguous_target"})


def _cdp_ws_url_for_pod(pod: str, raw_ws_url: str) -> str:
    ws_parts = urlparse(raw_ws_url or "")
    if not ws_parts.path.startswith("/devtools/"):
        raise HTTPException(status_code=502, detail={"error": "invalid_cdp_target"})
    base_parts = urlparse(_pod_internal_url(pod))
    if not base_parts.scheme or not base_parts.netloc:
        raise HTTPException(status_code=502, detail={"error": "invalid_pod_url"})
    ws_scheme = "wss" if base_parts.scheme == "https" else "ws"
    return f"{ws_scheme}://{base_parts.netloc}{base_parts.path.rstrip('/')}{ws_parts.path}"


def _cdp_call(ws, msg_id: list[int], method: str, params: dict[str, Any]) -> dict[str, Any]:
    msg_id[0] += 1
    cur = msg_id[0]
    ws.send(json.dumps({"id": cur, "method": method, "params": params}))
    while True:
        raw = ws.recv(timeout=10)
        msg = json.loads(raw)
        if msg.get("id") == cur:
            if "error" in msg:
                raise HTTPException(status_code=502, detail={"error": "cdp_command_failed", "method": method})
            return msg.get("result") or {}


def _cdp_eval_value(ws, msg_id: list[int], expression: str) -> Any:
    res = _cdp_call(ws, msg_id, "Runtime.evaluate", {"expression": expression, "returnByValue": True})
    if res.get("exceptionDetails"):
        raise HTTPException(status_code=400, detail={"error": "selector_eval_failed"})
    return (res.get("result") or {}).get("value")


def _cdp_fill_secret(pod: str, secret_data: dict[str, Any], allowed_origins: list[str], req: VaultFillReq) -> dict[str, Any]:
    from websockets.sync.client import connect as ws_connect

    base_url = _pod_internal_url(pod)
    headers = _pod_headers(pod)
    try:
        with httpx.Client(timeout=6.0) as c:
            r = c.get(f"{base_url.rstrip('/')}/json/list", headers=headers)
    except Exception:                                                 # noqa: BLE001
        raise HTTPException(status_code=502, detail={"error": "pod_cdp_unreachable"}) from None
    if r.status_code != 200:
        raise HTTPException(status_code=502, detail={"error": "pod_cdp_unreachable"})
    target = _vault_match_page_target(r.json(), req.tab_url)
    page_origin = _extract_url_origin(target.get("url", ""))
    if not page_origin or page_origin not in allowed_origins:
        raise HTTPException(
            status_code=403,
            detail={"error": "origin_mismatch", "page_origin": page_origin, "allowed_origins": allowed_origins},
        )
    ws_url = _cdp_ws_url_for_pod(pod, target.get("webSocketDebuggerUrl", ""))
    filled: list[str] = []
    submitted = False
    msg_id = [0]
    try:
        with ws_connect(ws_url, additional_headers=headers or None, open_timeout=8, close_timeout=4) as ws:
            live_origin_raw = _cdp_eval_value(ws, msg_id, "location.origin")
            live_origin = _extract_url_origin(str(live_origin_raw or ""))
            if not live_origin or live_origin not in allowed_origins:
                raise HTTPException(
                    status_code=403,
                    detail={"error": "origin_mismatch", "page_origin": live_origin, "allowed_origins": allowed_origins},
                )
            fields = [
                ("username", req.username_selector, secret_data.get("username") or "", False),
                ("password", req.password_selector, secret_data.get("password") or "", not req.allow_non_password_input),
            ]
            for field_name, selector, value, require_password in fields:
                if not selector or not value:
                    continue
                sel_js = json.dumps(selector)
                prep_js = (
                    "(() => {"
                    f" const el = document.querySelector({sel_js});"
                    " if (!el) return { ok: false, error: 'selector_not_found' };"
                    " if (el.disabled || el.readOnly) return { ok: false, error: 'input_disabled' };"
                    " const st = getComputedStyle(el);"
                    " const rect = el.getBoundingClientRect();"
                    " if (st.visibility === 'hidden' || st.display === 'none' || (rect.width === 0 && rect.height === 0 && el.getClientRects().length === 0))"
                    "   return { ok: false, error: 'input_not_visible' };"
                    f" if ({'true' if require_password else 'false'} && !(el.tagName === 'INPUT' && (el.type || '').toLowerCase() === 'password'))"
                    "   return { ok: false, error: 'target_not_password_input' };"
                    " el.focus();"
                    " const proto = el.tagName === 'TEXTAREA' ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;"
                    " const desc = Object.getOwnPropertyDescriptor(proto, 'value');"
                    " if (desc && desc.set) desc.set.call(el, ''); else el.value = '';"
                    " el.dispatchEvent(new Event('input', { bubbles: true }));"
                    " return { ok: true };"
                    "})()"
                )
                prep = _cdp_eval_value(ws, msg_id, prep_js)
                if not isinstance(prep, dict) or not prep.get("ok"):
                    err_code = prep.get("error") if isinstance(prep, dict) else "selector_not_found"
                    raise HTTPException(status_code=400, detail={"error": err_code, "field": field_name})
                _cdp_call(ws, msg_id, "Input.insertText", {"text": value})
                verify_js = (
                    "(() => {"
                    f" const el = document.querySelector({sel_js});"
                    " if (!el) return false;"
                    " el.dispatchEvent(new Event('change', { bubbles: true }));"
                    " return (el.value || '').length > 0;"
                    "})()"
                )
                ok_len = _cdp_eval_value(ws, msg_id, verify_js)
                if not ok_len:
                    raise HTTPException(status_code=502, detail={"error": "fill_verification_failed", "field": field_name})
                filled.append(field_name)

            if not filled:
                raise HTTPException(status_code=400, detail={"error": "no_matching_secret_fields"})

            if req.submit_selector:
                sub_js = (
                    "(() => {"
                    f" const el = document.querySelector({json.dumps(req.submit_selector)});"
                    " if (!el) return false;"
                    " el.click(); return true;"
                    "})()"
                )
                if not _cdp_eval_value(ws, msg_id, sub_js):
                    raise HTTPException(status_code=400, detail={"error": "submit_selector_not_found"})
                submitted = True
            elif req.press_enter:
                _cdp_call(ws, msg_id, "Input.dispatchKeyEvent", {
                    "type": "rawKeyDown", "key": "Enter", "code": "Enter",
                    "windowsVirtualKeyCode": 13, "nativeVirtualKeyCode": 13,
                })
                _cdp_call(ws, msg_id, "Input.dispatchKeyEvent", {
                    "type": "keyUp", "key": "Enter", "code": "Enter",
                    "windowsVirtualKeyCode": 13, "nativeVirtualKeyCode": 13,
                })
                submitted = True
    except HTTPException:
        raise
    except Exception:                                                 # noqa: BLE001
        raise HTTPException(status_code=502, detail={"error": "cdp_fill_failed"}) from None
    return {"origin": live_origin, "filled": filled, "submitted": submitted}


@app.get("/vault/secrets", dependencies=[Depends(_ephemeral_guard)])
def vault_list_secrets(authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    if not VAULT_DIR.exists():
        return {"secrets": []}
    items = []
    for path in sorted(VAULT_DIR.glob("*.enc")):
        try:
            items.append(_vault_read_meta(path))
        except Exception:                                             # noqa: BLE001
            continue
    return {"secrets": items}


@app.post("/vault/intakes", status_code=201, dependencies=[Depends(_ephemeral_guard)])
def vault_create_intake(
    req: VaultIntakeReq,
    authorization: Optional[str] = Header(default=None),
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
    cf_access_client_id: Optional[str] = Header(default=None, alias="CF-Access-Client-Id"),
):
    _check_auth(authorization)
    _vault_key()
    _vault_path(req.name)
    label = (req.label or "").strip()
    if not 1 <= len(label) <= 120 or any(ord(ch) < 32 or ord(ch) == 127 for ch in label):
        raise HTTPException(status_code=400, detail={"error": "invalid_label"})
    if not req.allowed_origins or len(req.allowed_origins) > 10:
        raise HTTPException(status_code=400, detail={"error": "invalid_allowed_origins"})
    origins: list[str] = []
    for raw_origin in req.allowed_origins:
        norm = _normalize_origin(raw_origin)
        if norm not in origins:
            origins.append(norm)
    ttl = req.ttl_seconds if req.ttl_seconds is not None else VAULT_INTAKE_TTL_SECONDS
    if not 60 <= ttl <= 3600:
        raise HTTPException(status_code=400, detail={"error": "invalid_ttl"})
    quota_key, _ = _caller_identity(cf_jwt, cf_access_client_id, None, None)
    now_dt = _now()
    now_ts = now_dt.timestamp()
    expires_dt = now_dt + timedelta(seconds=ttl)
    with _vault_lock:
        _vault_sweep_expired_locked(now_ts)
        pending_count = sum(1 for r in _vault_intakes.values() if r["status"] == "pending")
        if pending_count >= 50:
            raise HTTPException(status_code=429, detail={"error": "too_many_pending_intakes"})
        intake_id = str(uuid.uuid4())
        intake_token = secrets.token_urlsafe(32)
        csrf_token = secrets.token_urlsafe(24)
        rec = {
            "intake_id": intake_id,
            "name": req.name,
            "label": label,
            "allowed_origins": origins,
            "status": "pending",
            "created_at": now_dt.isoformat(),
            "expires_at": expires_dt.isoformat(),
            "expires_at_ts": expires_dt.timestamp(),
            "saved_at": None,
            "has_username": False,
            "has_password": False,
            "csrf_token": csrf_token,
        }
        _vault_intakes[intake_token] = rec
        _vault_intake_by_id[intake_id] = intake_token
    base_url = os.environ.get("VAULT_PUBLIC_BASE_URL", VAULT_PUBLIC_BASE_URL).rstrip("/")
    _audit("vault_intake_created", quota_key=quota_key, intake_id=intake_id,
           name=req.name, allowed_origins=origins)
    return {
        "intake_id": intake_id,
        "name": req.name,
        "label": label,
        "allowed_origins": origins,
        "intake_url": f"{base_url}/vault/intake/{intake_token}",
        "expires_at": expires_dt.isoformat(),
    }


@app.get("/vault/intakes/{intake_id}", dependencies=[Depends(_ephemeral_guard)])
def vault_get_intake_status(intake_id: str, authorization: Optional[str] = Header(default=None)):
    _check_auth(authorization)
    now_ts = _now().timestamp()
    with _vault_lock:
        _vault_sweep_expired_locked(now_ts)
        tok = _vault_intake_by_id.get(intake_id)
        rec = _vault_intakes.get(tok) if tok else None
        if not rec:
            raise HTTPException(status_code=404, detail={"error": "intake_not_found"})
        return {
            "intake_id": rec["intake_id"],
            "status": rec["status"],
            "name": rec["name"],
            "label": rec["label"],
            "allowed_origins": rec["allowed_origins"],
            "expires_at": rec["expires_at"],
            "saved_at": rec["saved_at"],
            "has_username": rec["has_username"],
            "has_password": rec["has_password"],
        }


@app.post("/vault/fill", dependencies=[Depends(_ephemeral_guard)])
def vault_fill_secret(
    req: VaultFillReq,
    authorization: Optional[str] = Header(default=None),
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
    cf_access_client_id: Optional[str] = Header(default=None, alias="CF-Access-Client-Id"),
):
    _check_auth(authorization)
    if not req.username_selector and not req.password_selector:
        raise HTTPException(status_code=400, detail={"error": "missing_selector"})
    for sel in (req.username_selector, req.password_selector, req.submit_selector):
        if sel is not None and not 1 <= len(sel) <= 512:
            raise HTTPException(status_code=400, detail={"error": "invalid_selector"})
    quota_key, _ = _caller_identity(cf_jwt, cf_access_client_id, None, None)
    with _lock:
        pod = _lease_to_pod.get(req.lease_id)
        st = _state.get(pod) if pod else None
        if not pod or not st:
            raise HTTPException(status_code=404, detail={"error": "lease_not_found"})
        if st.get("quota_key") != quota_key:
            raise HTTPException(status_code=403, detail={"error": "lease_not_owned"})
    path = _vault_path(req.name)
    if not path.exists():
        raise HTTPException(status_code=404, detail={"error": "secret_not_found"})
    envelope = json.loads(path.read_text(encoding="utf-8"))
    allowed_origins = list(envelope.get("allowed_origins") or [])
    if not allowed_origins:
        raise HTTPException(status_code=500, detail={"error": "vault_invalid_envelope"})
    secret_data = _vault_decrypt(req.name, envelope["nonce_b64"], envelope["ciphertext_b64"])
    try:
        res = _cdp_fill_secret(pod, secret_data, allowed_origins, req)
    finally:
        secret_data.clear()
    _audit(
        "vault_fill",
        quota_key=quota_key,
        lease_id=req.lease_id,
        pod=pod,
        name=req.name,
        origin=res["origin"],
        fields=res["filled"],
        submitted=res["submitted"],
    )
    return {
        "ok": True,
        "name": req.name,
        "origin": res["origin"],
        "filled": res["filled"],
        "submitted": res["submitted"],
    }


@app.get("/vault/intake/{token}")
def vault_intake_form(
    token: str,
    request: Request,
    lang: Optional[str] = None,
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
):
    _require_human_sso(cf_jwt, request)
    cur_lang = _vault_lang(lang)
    t = _VAULT_I18N[cur_lang]
    switcher = _vault_lang_switcher(f"/vault/intake/{token}", cur_lang)
    now_ts = _now().timestamp()
    with _vault_lock:
        _vault_sweep_expired_locked(now_ts)
        rec = _vault_intakes.get(token)
        if not rec:
            return _vault_html_page(
                t["err_invalid_title"],
                f"<div class='hdr'><h1>{t['err_invalid_h1']}</h1>{switcher}</div><p class='sub'>{t['err_invalid_sub']}</p>",
                404,
                html_lang=t["html_lang"],
            )
        if rec["status"] != "pending":
            return _vault_html_page(
                t["err_used_title"],
                f"<div class='hdr'><h1>{t['err_used_h1']}</h1>{switcher}</div><p class='sub'>{t['err_used_sub']}</p>",
                410,
                html_lang=t["html_lang"],
            )
        label = html.escape(rec["label"], quote=True)
        name = html.escape(rec["name"], quote=True)
        origins_html = ", ".join(html.escape(o, quote=True) for o in rec["allowed_origins"])
        csrf = html.escape(rec["csrf_token"], quote=True)
        exp = html.escape(rec["expires_at"], quote=True)
    manage_href = _vault_manage_url(cur_lang)
    body = (
        f"<div class='hdr'><h1>{t['title_store']}</h1>{switcher}</div>"
        f"<p class='sub'>{label}</p>"
        f"<div class='meta'><b>{t['item']}</b> {name}<br><b>{t['origins']}</b> {origins_html}<br><b>{t['expires']}</b> {exp}</div>"
        f"<div class='warn'>{t['warn']}</div>"
        f"<form method='post' autocomplete='on'>"
        f"<input type='hidden' name='csrf_token' value='{csrf}'>"
        f"<input type='hidden' name='lang' value='{cur_lang}'>"
        f"<label for='u'>{t['username']}</label>"
        f"<input id='u' name='username' type='text' autocomplete='username' autocapitalize='none' spellcheck='false'>"
        f"<label for='p'>{t['password']}</label>"
        f"<input id='p' name='password' type='password' autocomplete='current-password'>"
        f"<button type='submit'>{t['save_btn']}</button>"
        f"</form>"
        f"<p class='muted' style='margin-top:14px'><a href='{manage_href}' style='color:#93c5fd'>{t['manage_link']}</a></p>"
    )
    return _vault_html_page(t["title_store"], body, 200, html_lang=t["html_lang"])


@app.post("/vault/intake/{token}")
async def vault_intake_submit(
    token: str,
    request: Request,
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
):
    human_email = _require_human_sso(cf_jwt, request)
    _check_same_origin(request)
    q_lang = request.query_params.get("lang")
    raw = await request.body()
    if len(raw) > 16384:
        cur_lang = _vault_lang(q_lang)
        t = _VAULT_I18N[cur_lang]
        return _vault_html_page(t["err_large_title"], f"<h1>{t['err_large_h1']}</h1>", 413, html_lang=t["html_lang"])
    form = parse_qs(raw.decode("utf-8", errors="replace"), keep_blank_values=True)
    cur_lang = _vault_lang((form.get("lang") or [q_lang or ""])[0])
    t = _VAULT_I18N[cur_lang]
    submitted_csrf = (form.get("csrf_token") or [""])[0]
    username = (form.get("username") or [""])[0].strip()
    password = (form.get("password") or [""])[0]
    now_dt = _now()
    with _vault_lock:
        _vault_sweep_expired_locked(now_dt.timestamp())
        rec = _vault_intakes.get(token)
        if not rec:
            return _vault_html_page(t["err_invalid_title"], f"<h1>{t['err_invalid_h1']}</h1>", 404, html_lang=t["html_lang"])
        if rec["status"] != "pending":
            return _vault_html_page(t["err_used_title"], f"<h1>{t['err_used_h1']}</h1>", 410, html_lang=t["html_lang"])
        if not submitted_csrf or not hmac.compare_digest(submitted_csrf, rec["csrf_token"]):
            return _vault_html_page(
                t["err_csrf_title"],
                f"<h1>{t['err_csrf_h1']}</h1><p class='sub'>{t['err_csrf_sub']}</p>",
                403,
                html_lang=t["html_lang"],
            )
        if not username and not password:
            return _vault_html_page(t["err_empty_title"], f"<h1>{t['err_empty_h1']}</h1>", 400, html_lang=t["html_lang"])
        meta = _vault_write_envelope(rec["name"], rec["label"], rec["allowed_origins"], username, password)
        rec["status"] = "saved"
        rec["saved_at"] = now_dt.isoformat()
        rec["has_username"] = bool(username)
        rec["has_password"] = bool(password)
        rec["csrf_token"] = ""
    del username, password
    _audit(
        "vault_save",
        actor=human_email,
        name=meta["name"],
        allowed_origins=meta["allowed_origins"],
        has_username=meta["has_username"],
        has_password=meta["has_password"],
    )
    saved_body = t["saved_body_tpl"].format(
        label=html.escape(meta["label"], quote=True),
        name=html.escape(meta["name"], quote=True),
    )
    manage_href = _vault_manage_url(cur_lang)
    return _vault_html_page(
        t["saved_title"],
        f"<h1>{t['saved_h1']}</h1><p class='sub'>{saved_body}</p>"
        f"<p class='muted'>{t['saved_sub']}</p>"
        f"<p class='muted' style='margin-top:14px'><a href='{manage_href}' style='color:#93c5fd'>{t['manage_link']}</a></p>",
        200,
        html_lang=t["html_lang"],
    )


@app.get("/vault/manage")
def vault_manage_html(
    request: Request,
    lang: Optional[str] = None,
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
):
    human_email = _require_human_sso(cf_jwt, request)
    cur_lang = _vault_lang(lang)
    t = _VAULT_I18N[cur_lang]
    switcher = _vault_lang_switcher("/vault/manage", cur_lang)
    items = []
    if VAULT_DIR.exists():
        for path in sorted(VAULT_DIR.glob("*.enc")):
            try:
                items.append(_vault_read_meta(path))
            except Exception:                                         # noqa: BLE001
                continue
    rows = []
    for item in items:
        nm = html.escape(item["name"], quote=True)
        lbl = html.escape(item["label"], quote=True)
        origins = ", ".join(html.escape(o, quote=True) for o in item["allowed_origins"])
        upd = html.escape(str(item.get("updated_at") or ""), quote=True)
        csrf = html.escape(_vault_delete_csrf(human_email, item["name"]), quote=True)
        rows.append(
            f"<div class='item'><div class='row'><div><b>{lbl}</b><br><span class='muted'>{nm}</span></div>"
            f"<form method='post' action='/vault/manage/delete'>"
            f"<input type='hidden' name='name' value='{nm}'>"
            f"<input type='hidden' name='csrf_token' value='{csrf}'>"
            f"<input type='hidden' name='lang' value='{cur_lang}'>"
            f"<button class='danger' type='submit'>{t['delete_btn']}</button></form></div>"
            f"<div class='muted' style='margin-top:6px'>{t['meta_origins']} {origins}<br>{t['meta_updated']} {upd}</div></div>"
        )
    content = "".join(rows) if rows else f"<p class='sub'>{t['empty']}</p>"
    signed_in = t["signed_in_tpl"].format(email=html.escape(human_email, quote=True))
    return _vault_html_page(
        t["manage_title"],
        f"<div class='hdr'><h1>{t['manage_h1']}</h1>{switcher}</div><p class='sub'>{signed_in}</p>{content}",
        200,
        html_lang=t["html_lang"],
    )


@app.post("/vault/manage/delete")
async def vault_manage_delete(
    request: Request,
    cf_jwt: Optional[str] = Header(default=None, alias="Cf-Access-Jwt-Assertion"),
):
    human_email = _require_human_sso(cf_jwt, request)
    _check_same_origin(request)
    raw = await request.body()
    form = parse_qs(raw.decode("utf-8", errors="replace"), keep_blank_values=True)
    cur_lang = _vault_lang((form.get("lang") or [request.query_params.get("lang") or ""])[0])
    t = _VAULT_I18N[cur_lang]
    name = (form.get("name") or [""])[0]
    submitted_csrf = (form.get("csrf_token") or [""])[0]
    path = _vault_path(name)
    expected_csrf = _vault_delete_csrf(human_email, name)
    if not submitted_csrf or not hmac.compare_digest(submitted_csrf, expected_csrf):
        return _vault_html_page(t["err_csrf_title"], f"<h1>{t['err_csrf_h1']}</h1>", 403, html_lang=t["html_lang"])
    if path.exists():
        path.unlink()
        _audit("vault_delete", actor=human_email, name=name)
    return RedirectResponse(url=_vault_manage_url(cur_lang), status_code=303, headers=_VAULT_HTML_HEADERS)


# --------------------------------------------------------------------------- #
# Background reaper                                                           #
# --------------------------------------------------------------------------- #
def _viewer_hold(pod: str, snap: dict) -> bool:
    """Should this expired lease be spared because a human is watching it?

    /release has had a viewer guard since 2026-08-24, but the TTL reaper does not
    go through /release, so nothing protected it: on 2026-08-27 an operator was
    mid-login in the noVNC viewer at the exact moment the hour ran out and the
    reaper wiped the pod under them. Socket presence is the same deliberately
    conservative signal /release uses — a false "someone is watching" only delays
    the wipe, a false "nobody is watching" destroys a live login. MAX_SESSION
    still caps it, and -1 (unknown) never holds, so a sidecar outage cannot
    strand a pod.
    """
    leased_at = snap.get("leased_at")
    if leased_at and (_now() - leased_at).total_seconds() >= MAX_SESSION:
        log.info("reaper: MAX_SESSION reached pod=%s lease=%s — expiring despite any viewer",
                 pod, snap["lease_id"])
        return False
    n = _sidecar_viewers(pod)
    if n <= 0:
        return False
    with _lock:
        cur = _state.get(pod)
        if not cur or cur["lease_id"] != snap["lease_id"]:
            return False                     # released/re-acquired while we asked
        cur["expires_at"] = _now() + timedelta(seconds=VIEWER_HOLD_GRACE)
        cur["viewer_held"] = cur.get("viewer_held", 0) + 1
        held = cur["viewer_held"]
        _persist_leases_locked()
    log.info("reaper: expiry deferred pod=%s lease=%s viewers=%d hold=%d",
             pod, snap["lease_id"], n, held)
    return True


def _reaper() -> None:
    while True:
        time.sleep(REAPER_INTERVAL)
        # Phase 1 (locked): choose candidates only — no mutation, and no I/O,
        # since _sidecar_viewers() below is a network call that must never run
        # while holding _lock.
        with _lock:
            now = _now()
            candidates = [(pod, st.copy()) for pod, st in _state.items()
                          if st and st["expires_at"] <= now]
        expired: list[tuple[str, dict]] = []
        for pod, snap in candidates:
            if _viewer_hold(pod, snap):
                continue
            # Phase 2 (locked): re-validate. While we were off-lock the lease may
            # have been released, the pod re-acquired by someone else, or the
            # deadline pushed out by /extend.
            with _lock:
                st = _state.get(pod)
                if not st or st["lease_id"] != snap["lease_id"]:
                    continue
                if st["expires_at"] > _now():
                    continue
                log.info("expiring lease pod=%s lease=%s", pod, st["lease_id"])
                _lease_to_pod.pop(st["lease_id"], None)
                _state[pod] = None
                _persist_leases_locked()
                _reaping.add(pod)      # unacquirable until the wipe below lands
                expired.append((pod, st))
        for pod, st in expired:
            wiped_clean = False
            try:
                tabs = _sidecar_tabs(pod)           # before wipe
                # The reaper has no save_as at all, so this path is the only
                # chance an idle-reaped or expired session ever gets.
                trashed = _bin_profile_before_wipe(
                    pod, st["lease_id"], "expire", tabs,
                    st.get("quota_key", "anonymous"))
                _kill_quick_tunnel(st)
                wiped_clean = _wipe_pod_profile(pod)
            finally:
                if not wiped_clean:
                    _mark_dirty(pod, "wipe not verified clean on expire")
                with _lock:
                    _reaping.discard(pod)
            duration = int((_now() - st["leased_at"]).total_seconds()) if st.get("leased_at") else None
            _audit("expire", lease_id=st["lease_id"], pod=pod,
                   quota_key=st.get("quota_key", "anonymous"),
                   source_ip=st.get("source_ip", "unknown"),
                   duration_s=duration, tabs=tabs, trashed=trashed,
                   extends=st.get("extends", 0), viewer_held=st.get("viewer_held", 0))


_load_persisted_leases()
threading.Thread(target=_reaper, daemon=True, name="reaper").start()
threading.Thread(target=_trash_gc, daemon=True, name="trash-gc").start()
threading.Thread(target=_dirty_retry_loop, daemon=True, name="dirty-retry").start()
