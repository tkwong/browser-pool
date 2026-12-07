import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient


class LeasePersistenceTests(unittest.TestCase):
    def _load_allocator(self):
        source = Path(__file__).resolve().parents[1] / "allocator/main.py"
        name = f"allocator_persist_{id(self)}_{os.urandom(4).hex()}"
        spec = importlib.util.spec_from_file_location(name, source)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module._cdp_health = lambda pod: "healthy"
        module._sidecar_viewers = lambda pod: 0
        module._sidecar_tabs = lambda pod: []
        module._bin_profile_before_wipe = lambda *a, **k: None
        module._wipe_pod_profile = lambda pod: True
        return module

    def test_persisted_remote_viewer_lease_survives_allocator_restart(self):
        with tempfile.TemporaryDirectory(prefix="bp-lease-persist-") as tmp:
            leases_file = f"{tmp}/.operator/leases.json"
            env = {
                "POOL_PODS": "pve1-native-1,ml110-native-2",
                "DEFAULT_TIER": "native-gpu",
                "TIER_PVE1_NATIVE_1": "native-gpu",
                "REMOTE_VIEWER_PVE1_NATIVE_1": "true",
                "TIER_ML110_NATIVE_2": "native-gpu",
                "REMOTE_VIEWER_ML110_NATIVE_2": "true",
                "PROFILES_DIR": tmp,
                "LEASES_STATE_PATH": leases_file,
                "AUDIT_LOG_PATH": f"{tmp}/audit.log",
                "MAX_LEASES_PER_TOKEN": "3",
                "BROWSER_TOKEN": "",
            }
            with patch.dict(os.environ, env, clear=False):
                m1 = self._load_allocator()
                m1._spawn_quick_tunnel = lambda pod, lid: (
                    None,
                    "https://synthetic-persisted.trycloudflare.com",
                )
                with TestClient(m1.app) as c1:
                    # Occupy pve1-native-1 temporarily so lease lands on ml110-native-2
                    m1._state["pve1-native-1"] = {"lease_id": "temp", "expires_at": m1._now()}
                    acq = c1.post("/acquire", json={"ttl": 900})
                    self.assertEqual(acq.status_code, 200)
                    lease_id = acq.json()["lease_id"]
                    self.assertEqual(acq.json()["pod"], "ml110-native-2")
                    m1._state["pve1-native-1"] = None
                    m1._persist_leases_locked()

                # Simulate fresh allocator pod startup reading LEASES_STATE_PATH
                m2 = self._load_allocator()
                m2._spawn_quick_tunnel = lambda pod, lid: (
                    None,
                    "https://synthetic-new.trycloudflare.com",
                )
                with TestClient(m2.app) as c2:
                    st = c2.get("/status").json()
                    self.assertEqual(len(st["leased"]), 1)
                    self.assertEqual(st["leased"][0]["lease_id"], lease_id)
                    self.assertEqual(st["leased"][0]["pod"], "ml110-native-2")
                    self.assertEqual(
                        st["leased"][0]["view_url"],
                        "https://synthetic-persisted.trycloudflare.com",
                    )

                    # New acquire picks pve1-native-1 while preserved lease stays active
                    acq2 = c2.post("/acquire", json={"ttl": 300})
                    self.assertEqual(acq2.status_code, 200)
                    self.assertEqual(acq2.json()["pod"], "pve1-native-1")

                    # Restored lease can extend and release cleanly
                    ext = c2.post("/extend", json={"lease_id": lease_id, "ttl": 900})
                    self.assertEqual(ext.status_code, 200)
                    rel = c2.post("/release", json={"lease_id": lease_id})
                    self.assertEqual(rel.status_code, 200)
                    self.assertTrue(rel.json()["released"])

    def test_unset_leases_state_path_writes_no_operator_dir(self):
        with tempfile.TemporaryDirectory(prefix="bp-no-persist-") as tmp:
            env = {
                "POOL_PODS": "pve1-native-1",
                "DEFAULT_TIER": "native-gpu",
                "TIER_PVE1_NATIVE_1": "native-gpu",
                "PROFILES_DIR": tmp,
                "LEASES_STATE_PATH": "",
                "AUDIT_LOG_PATH": f"{tmp}/audit.log",
                "MAX_LEASES_PER_TOKEN": "0",
                "BROWSER_TOKEN": "",
            }
            with patch.dict(os.environ, env, clear=False):
                m = self._load_allocator()
                m._spawn_quick_tunnel = lambda pod, lid: (None, None)
                with TestClient(m.app) as c:
                    acq = c.post("/acquire", json={"ttl": 300}).json()
                    c.post("/release", json={"lease_id": acq["lease_id"]})
                self.assertFalse((Path(tmp) / ".operator").exists())


if __name__ == "__main__":
    unittest.main()
