"""
Unit test for the per-pod env overrides in allocator/main.py.

Every URL the allocator uses to reach a pod used to come from one global
template (`CONTROL_URL_TEMPLATE` etc.), which silently assumes the pod is
inside the cluster and addressable by its headless-Service DNS name. ml110 is
an HP ML110 on a different subnet: real GPU, real fingerprint, but every URL to
it has to be a public CF Tunnel hostname instead.

The refactor that made that possible touched every allocator→pod call site, so
the thing worth testing is not ml110 — it is that the six in-cluster pods come
out **byte-identical** to the old template output when no override is set.

Pure logic: imports main.py with a synthetic env and calls the helpers. No
allocator, no cluster, no network. Complements tests/smoke.py (REST surface)
and clients/mcp/test-integration.mjs (real CDP).

Usage:
    make unit
    # or, matching the smoke recipe (system python3 has no fastapi):
    uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
        python tests/test_pod_overrides.py
"""

import copy
import importlib
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

# Isolate the synthetic config from whichever allocator environment the caller
# has (especially a real service token, which would make direct acquire 401).
for key in list(os.environ):
    if key == "ALLOCATOR_SERVICE_TOKEN" or key.startswith(
        (
            "CONTROL_URL_",
            "POD_INTERNAL_URL_",
            "POD_URL_",
            "POD_UPSTREAM_HOST_",
            "CDP_URL_",
            "VIEW_URL_",
            "TIER_",
            "CF_ACCESS_CLIENT_",
            "CF_ACCESS_REQUIRED_",
        )
    ):
        os.environ.pop(key, None)
os.environ.pop("POOL_PODS", None)
os.environ.pop("DEFAULT_TIER", None)

# Must be set before main.py is imported — it reads these at module scope.
os.environ.update(
    {
        # The deployed in-cluster config, verbatim from k8s/20-allocator.yaml.
        "POOL_PODS": "chrome-vnc-0,chrome-vnc-1,ml110",
        "POD_URL_TEMPLATE": "https://{pod}.cartforge.net",
        "POD_INTERNAL_URL_TEMPLATE": "http://{pod}.chrome-vnc.browser-pool.svc.cluster.local:9223",
        "POD_UPSTREAM_HOST_TEMPLATE": "{pod}.chrome-vnc.browser-pool.svc.cluster.local",
        "CONTROL_URL_TEMPLATE": "http://{pod}.chrome-vnc.browser-pool.svc.cluster.local:9224",
        "CDP_URL_CHROME_VNC_0": "https://cdp-chrome-vnc-0.cartforge.net",
        # ...and the ml110 overrides, also verbatim.
        "CONTROL_URL_ML110": "https://control-ml110.cartforge.net",
        "POD_INTERNAL_URL_ML110": "https://cdp-ml110.cartforge.net",
        "CDP_URL_ML110": "https://cdp-ml110.cartforge.net",
        "POD_URL_ML110": "https://ml110.cartforge.net",
        "VIEW_URL_ML110": "https://view-ml110.cartforge.net",
        "TIER_ML110": "real-gpu",
        "CF_ACCESS_REQUIRED_ML110": "true",
        "CF_ACCESS_CLIENT_ID_ML110": "id.access",
        "CF_ACCESS_CLIENT_SECRET_ML110": "sec",
        # A dash in the pod name must map to an underscore in the env key.
        "CONTROL_URL_CHROME_VNC_3": "http://override.example",
    }
)

sys.path.insert(0, str(REPO / "allocator"))
main = importlib.import_module("main")

PASS = FAIL = 0


def eq(label, got, want):
    global PASS, FAIL
    if got == want:
        PASS += 1
        print(f"  ok  {label}: {got!r}")
    else:
        FAIL += 1
        print(f"  FAIL {label}: got {got!r}, want {want!r}")


POD = "chrome-vnc-0"
SVC = "chrome-vnc-0.chrome-vnc.browser-pool.svc.cluster.local"

print("== in-cluster pod: must equal the OLD template output ==")
eq("_control_url", main._control_url(POD), f"http://{SVC}:9224")
eq("_pod_internal_url", main._pod_internal_url(POD), f"http://{SVC}:9223")
eq("_pod_url", main._pod_url(POD), "https://chrome-vnc-0.cartforge.net")
eq("_cdp_url", main._cdp_url(POD), "https://cdp-chrome-vnc-0.cartforge.net")
# No VIEW_URL_* => the allocator still spawns a per-lease Quick Tunnel.
eq("_static_view_url", main._static_view_url(POD), None)
# In-cluster traffic is plaintext over the Service network: no CF Access.
eq("_pod_headers", main._pod_headers(POD), {})

print("== a pod with no CDP_URL_* set: None, as before ==")
eq("_cdp_url(chrome-vnc-1)", main._cdp_url("chrome-vnc-1"), None)

print("== ml110: every override wins ==")
eq("_control_url", main._control_url("ml110"), "https://control-ml110.cartforge.net")
eq("_pod_internal_url", main._pod_internal_url("ml110"), "https://cdp-ml110.cartforge.net")
eq("_pod_url", main._pod_url("ml110"), "https://ml110.cartforge.net")
eq("_cdp_url", main._cdp_url("ml110"), "https://cdp-ml110.cartforge.net")
eq("_static_view_url", main._static_view_url("ml110"), "https://view-ml110.cartforge.net")
eq(
    "_pod_headers",
    main._pod_headers("ml110"),
    {"CF-Access-Client-Id": "id.access", "CF-Access-Client-Secret": "sec"},
)

print("== dash->underscore mapping ==")
eq("_control_url(chrome-vnc-3)", main._control_url("chrome-vnc-3"), "http://override.example")

print("== tiers: real GPU is opt-in, never an overflow pod ==")
pod_tier = getattr(main, "_pod_tier", lambda pod: "missing")
eligible_pods = getattr(main, "_eligible_pods", lambda tier: [])
eq("default pod tier", pod_tier("chrome-vnc-0"), "chrome-vnc")
eq("ml110 tier override", pod_tier("ml110"), "real-gpu")
eq("default candidates", eligible_pods("chrome-vnc"), ["chrome-vnc-0", "chrome-vnc-1"])
eq("real-gpu candidates", eligible_pods("real-gpu"), ["ml110"])


def call_acquire(tier, chrome_busy, health="healthy", cf_mode="configured"):
    """Exercise the real route with only network/process/audit edges stubbed."""
    saved = {
        "state": copy.deepcopy(main._state),
        "leases": copy.deepcopy(main._lease_to_pod),
        "healthy": getattr(main, "_cdp_healthy", None),
        "health": getattr(main, "_cdp_health", None),
        "spawn": main._spawn_quick_tunnel,
        "audit": main._audit,
        "track": main._track_exhausted,
        "cid": os.environ.get("CF_ACCESS_CLIENT_ID_ML110"),
        "secret": os.environ.get("CF_ACCESS_CLIENT_SECRET_ML110"),
    }
    try:
        for pod in main.POOL:
            main._state[pod] = (
                {"lease_id": f"busy-{pod}"} if chrome_busy and pod != "ml110" else None
            )
        main._lease_to_pod.clear()
        if cf_mode == "missing":
            os.environ.pop("CF_ACCESS_CLIENT_ID_ML110", None)
            os.environ.pop("CF_ACCESS_CLIENT_SECRET_ML110", None)
        elif saved["health"] is not None:
            main._cdp_health = lambda pod: health
        else:
            main._cdp_healthy = lambda pod: health == "healthy"
        main._spawn_quick_tunnel = lambda pod, lease_id: (None, None)
        main._audit = lambda *args, **kwargs: None
        main._track_exhausted = lambda kind: None
        return main.acquire(
            main.AcquireReq(tier=tier),
            authorization=None,
            cf_jwt=None,
            cf_access_client_id=None,
            x_forwarded_for=None,
            cf_connecting_ip=None,
        )
    finally:
        main._state = saved["state"]
        main._lease_to_pod = saved["leases"]
        if saved["healthy"] is not None:
            main._cdp_healthy = saved["healthy"]
        if saved["health"] is not None:
            main._cdp_health = saved["health"]
        main._spawn_quick_tunnel = saved["spawn"]
        main._audit = saved["audit"]
        main._track_exhausted = saved["track"]
        for key, value in (
            ("CF_ACCESS_CLIENT_ID_ML110", saved["cid"]),
            ("CF_ACCESS_CLIENT_SECRET_ML110", saved["secret"]),
        ):
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def response_json(response):
    return json.loads(response.body) if hasattr(response, "body") else {}


print("== acquire route enforces the tier ==")
default_response = call_acquire(None, chrome_busy=True)
eq(
    "default request cannot overflow onto ml110",
    getattr(default_response, "status_code", 200),
    423,
)
gpu_response = call_acquire("real-gpu", chrome_busy=False)
eq("explicit real-gpu request selects ml110", getattr(gpu_response, "pod", None), "ml110")
eq("real-gpu response tier", getattr(gpu_response, "tier", None), "real-gpu")
eq("default tier capacity", response_json(default_response).get("pool_size"), 2)

unknown_response = call_acquire("no-such-tier", chrome_busy=False)
eq("unknown tier is a client error", getattr(unknown_response, "status_code", 200), 400)
eq("unknown tier error", response_json(unknown_response).get("error"), "unknown_tier")
eq("unknown tier is not retryable", "retry-after" in {k.lower() for k in unknown_response.headers}, False)

missing_response = call_acquire("real-gpu", chrome_busy=False, cf_mode="missing")
eq("missing ML110 credentials are unavailable", getattr(missing_response, "status_code", 200), 503)
eq("missing credential error", response_json(missing_response).get("error"), "tier_unavailable")
denied_response = call_acquire("real-gpu", chrome_busy=False, health="access_denied")
eq("invalid ML110 credentials are unavailable", getattr(denied_response, "status_code", 200), 503)
eq("invalid credential error", response_json(denied_response).get("error"), "tier_unavailable")

print("== an explicitly empty control override disables control ==")
saved_control = os.environ.get("CONTROL_URL_ML110")
try:
    os.environ["CONTROL_URL_ML110"] = ""
    eq("empty control override", main._control_url("ml110"), "")
finally:
    if saved_control is None:
        os.environ.pop("CONTROL_URL_ML110", None)
    else:
        os.environ["CONTROL_URL_ML110"] = saved_control

print(f"\nPASS: {PASS}   FAIL: {FAIL}")
sys.exit(1 if FAIL else 0)
