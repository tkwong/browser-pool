import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx


ROOT = Path(__file__).resolve().parents[1]


class RemoteViewerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='bp-remote-viewer-')
        self.addCleanup(self.temp.cleanup)
        self.env = patch.dict(os.environ, {
            'POOL_PODS': 'native-test', 'QUICK_TUNNEL_ENABLED': 'false',
            'PROFILES_DIR': self.temp.name, 'AUDIT_LOG_PATH': self.temp.name + '/audit',
            'REMOTE_VIEWER_NATIVE_TEST': 'true',
            'CONTROL_URL_NATIVE_TEST': 'https://control.example.test/native/1',
            'CF_ACCESS_CLIENT_ID_NATIVE_TEST': 'synthetic-id',
            'CF_ACCESS_CLIENT_SECRET_NATIVE_TEST': 'synthetic-secret',
        }, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        source = ROOT / 'allocator/main.py'
        spec = importlib.util.spec_from_file_location('remote_viewer_allocator', source)
        self.main = importlib.util.module_from_spec(spec)
        with patch('threading.Thread.start'):
            spec.loader.exec_module(self.main)

    def call_with(self, handler):
        client = httpx.Client(transport=httpx.MockTransport(handler))
        with patch.object(self.main.httpx, 'Client', return_value=client), patch.object(self.main.subprocess, 'Popen') as spawn:
            result = self.main._spawn_quick_tunnel('native-test', 'synthetic-lease')
        spawn.assert_not_called()
        return result

    def test_remote_viewer_uses_control_endpoint_and_service_credentials(self):
        seen = []
        def handler(request):
            seen.append(request)
            return httpx.Response(200, json={'view_url': 'https://synthetic-view.trycloudflare.com'})
        self.assertEqual(self.call_with(handler), (None, 'https://synthetic-view.trycloudflare.com'))
        self.assertEqual(len(seen), 1)
        self.assertEqual(str(seen[0].url), 'https://control.example.test/native/1/viewer')
        self.assertEqual(seen[0].method, 'POST')
        self.assertEqual(seen[0].headers['CF-Access-Client-Id'], 'synthetic-id')
        self.assertEqual(seen[0].headers['CF-Access-Client-Secret'], 'synthetic-secret')

    def test_remote_viewer_failure_keeps_the_lease_without_a_broken_link(self):
        self.assertEqual(self.call_with(lambda request: httpx.Response(503, json={'error': 'unavailable'})), (None, None))

    def test_failure_diagnostics_correlate_the_lease_without_logging_upstream_data(self):
        private = 'https://synthetic-private.trycloudflare.com'
        for supplied, expected in [('tunnel_process_exited', 'tunnel_process_exited'), (private, 'viewer_http_error')]:
            with self.subTest(supplied=supplied), self.assertLogs('allocator', level='WARNING') as logs:
                self.assertEqual(self.call_with(lambda request: httpx.Response(500, json={
                    'reason': supplied, 'error': private,
                })), (None, None))
            message = '\n'.join(logs.output)
            self.assertIn(f'reason={expected}', message)
            self.assertIn('lease=synthetic-lease', message)
            self.assertRegex(message, r'elapsed_ms=\d+')
            self.assertNotIn(private, message)

    def test_remote_viewer_rejects_unexpected_destinations(self):
        for value in ['http://synthetic-view.trycloudflare.com', 'https://example.test',
                      'https://valid.trycloudflare.com.example.test',
                      'https://valid.trycloudflare.com/path', None]:
            with self.subTest(value=value):
                self.assertEqual(self.call_with(lambda request: httpx.Response(200, json={'view_url': value})), (None, None))

    def test_remote_viewer_rejects_non_json(self):
        self.assertEqual(self.call_with(lambda request: httpx.Response(200, text='not json')), (None, None))

    def test_static_viewer_is_unchanged_when_remote_mode_is_absent(self):
        os.environ.pop('REMOTE_VIEWER_NATIVE_TEST')
        os.environ['VIEW_URL_NATIVE_TEST'] = 'https://view.example.test'
        seen = []
        def handler(request):
            seen.append(request)
            return httpx.Response(500)
        self.assertEqual(self.call_with(handler), (None, 'https://view.example.test'))
        self.assertEqual(seen, [])


if __name__ == '__main__':
    unittest.main()
