import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient


class GpuDefaultTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='bp-gpu-default-')
        self.addCleanup(self.temp.cleanup)
        self.env = patch.dict(os.environ, {
            'POOL_PODS': 'cpu-0,cpu-1,native-1,native-2',
            'DEFAULT_TIER': 'native-gpu', 'TIER_CPU_0': 'cpu-fallback', 'TIER_CPU_1': 'cpu-fallback',
            'TIER_NATIVE_1': 'native-gpu', 'TIER_NATIVE_2': 'native-gpu',
            'PROFILES_DIR': self.temp.name, 'AUDIT_LOG_PATH': self.temp.name + '/audit.log',
            'MAX_LEASES_PER_TOKEN': '0', 'BROWSER_TOKEN': '',
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        source = Path(__file__).resolve().parents[1] / 'allocator/main.py'
        spec = importlib.util.spec_from_file_location('gpu_default_candidate', source)
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.module._cdp_health = lambda pod: 'healthy'
        self.module._spawn_quick_tunnel = lambda pod, lease_id: (None, None)
        self.client = TestClient(self.module.app)
        self.addCleanup(self.client.close)

    def test_omitted_tier_uses_native_gpu(self):
        response = self.client.post('/acquire', json={'ttl': 300})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['pod'], 'native-1')
        self.assertEqual(response.json()['tier'], 'native-gpu')

    def test_existing_cpu_client_request_uses_native_gpu(self):
        response = self.client.post('/acquire', json={'ttl': 300, 'tier': 'chrome-vnc'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['pod'], 'native-1')
        self.assertEqual(response.json()['tier'], 'native-gpu')

    def test_retired_fixed_gpu_tier_uses_native_worker(self):
        response = self.client.post('/acquire', json={'ttl': 300, 'tier': 'real-gpu'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['pod'], 'native-1')

    def test_gpu_exhaustion_never_overflows_to_cpu(self):
        for _ in range(2):
            self.assertEqual(self.client.post('/acquire', json={'ttl': 300}).status_code, 200)
        response = self.client.post('/acquire', json={'ttl': 300, 'tier': 'chrome-vnc'})
        self.assertEqual(response.status_code, 423)
        self.assertEqual(response.json()['pool_size'], 2)
        self.assertIsNone(self.module._state['cpu-0'])
        self.assertIsNone(self.module._state['cpu-1'])

    def test_unlabelled_pod_does_not_become_gpu_when_request_default_changes(self):
        with patch.dict(os.environ):
            os.environ.pop('TIER_CPU_1')
            self.assertEqual(self.module._pod_tier('cpu-1'), 'chrome-vnc')
            self.assertNotIn('cpu-1', self.module._eligible_pods('native-gpu'))

    def test_unrelated_unknown_tier_still_fails(self):
        response = self.client.post('/acquire', json={'tier': 'not-a-tier'})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.json()['error'], 'unknown_tier')

    def test_non_gpu_default_keeps_existing_explicit_tier_behavior(self):
        self.module.DEFAULT_TIER = 'cpu-fallback'
        response = self.client.post('/acquire', json={'tier': 'native-gpu', 'ttl': 300})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['pod'], 'native-1')


if __name__ == '__main__':
    unittest.main()
