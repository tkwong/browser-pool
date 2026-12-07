import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient


class MaintenanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='bp-maintenance-test-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = patch.dict(os.environ, {
            'POOL_PODS': 'cpu-0,cpu-1', 'DEFAULT_TIER': 'chrome-vnc',
            'PROFILES_DIR': str(self.root), 'MAX_LEASES_PER_TOKEN': '0',
            'BROWSER_TOKEN': '', 'AUDIT_LOG_PATH': str(self.root / 'audit.log'),
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        source = Path(__file__).resolve().parents[1] / 'allocator/main.py'
        spec = importlib.util.spec_from_file_location('maintenance_candidate', source)
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.module._cdp_health = lambda pod: 'healthy'
        self.module._spawn_quick_tunnel = lambda pod, lease_id: (None, None)
        self.client = TestClient(self.module.app)
        self.addCleanup(self.client.close)
        self.path = self.root / '.operator' / 'maintenance.json'
        self.path.parent.mkdir()

    def drain(self, pods):
        self.path.write_text(json.dumps({'pods': pods}))

    def test_missing_file_keeps_existing_allocation(self):
        response = self.client.post('/acquire', json={'ttl': 300})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['pod'], 'cpu-0')

    def test_drained_pod_is_not_allocated(self):
        self.drain(['cpu-0'])
        response = self.client.post('/acquire', json={'ttl': 300})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['pod'], 'cpu-1')

    def test_status_excludes_maintenance_from_free_capacity(self):
        self.drain(['cpu-1'])
        status = self.client.get('/status').json()
        self.assertEqual(status['free'], 1)
        self.assertEqual(status['maintenance'], ['cpu-1'])

    def test_all_drained_is_exhausted_without_claiming_a_pod(self):
        self.drain(['cpu-0', 'cpu-1'])
        response = self.client.post('/acquire', json={'ttl': 300})
        self.assertEqual(response.status_code, 423)
        self.assertTrue(all(value is None for value in self.module._state.values()))

    def test_invalid_file_fails_closed(self):
        for body in ['{', '{}', '{"pods":"cpu-0"}', '{"pods":["unknown"]}', '{"pods":[1]}']:
            with self.subTest(body=body):
                self.path.write_text(body)
                self.assertEqual(self.client.post('/acquire', json={'ttl': 300}).status_code, 423)
                self.assertTrue(all(value is None for value in self.module._state.values()))

    def test_drain_preserves_an_existing_lease_and_renewal(self):
        first = self.client.post('/acquire', json={'ttl': 300}).json()
        self.drain(['cpu-0'])
        renewed = self.client.post('/extend', json={'lease_id': first['lease_id'], 'ttl': 600})
        self.assertEqual(renewed.status_code, 200)
        self.assertEqual(self.module._state['cpu-0']['lease_id'], first['lease_id'])
        second = self.client.post('/acquire', json={'ttl': 300}).json()
        self.assertEqual(second['pod'], 'cpu-1')

    def test_removing_file_restores_allocation_without_restart(self):
        self.drain(['cpu-0', 'cpu-1'])
        self.assertEqual(self.client.post('/acquire', json={'ttl': 300}).status_code, 423)
        self.path.unlink()
        response = self.client.post('/acquire', json={'ttl': 300})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['pod'], 'cpu-0')


if __name__ == '__main__':
    unittest.main()
