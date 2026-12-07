import http.client
import http.server
import functools
import urllib.request
import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock


SOURCE = Path(__file__).resolve().parents[1] / 'scripts/native-worker.py'
worker_module = None
if SOURCE.exists():
    spec = importlib.util.spec_from_file_location('native_worker', SOURCE)
    worker_module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = worker_module
    spec.loader.exec_module(worker_module)


class Backend:
    def __init__(self):
        self.running = False
        self.ready = True
        self.graceful = True
        self.clean = True
        self.fail_start = False
        self.fail_stop = False
        self.starts = 0
        self.tunnel = None

    def ensure_viewer(self):
        return self.tunnel.get(timeout=2)

    def start_stack(self):
        if self.fail_start:
            raise RuntimeError('synthetic start failure')
        self.running = True
        self.starts += 1

    def stop_stack(self):
        if self.fail_stop:
            raise RuntimeError('synthetic stop failure')
        if self.tunnel:
            self.tunnel.stop()
        self.running = False

    def close_chrome(self):
        if not self.graceful:
            raise RuntimeError('synthetic Browser.close failure')
        self.running = False

    def launch_chrome(self):
        self.running = True
        self.starts += 1

    def wait_chrome_ready(self):
        if not self.ready:
            raise RuntimeError('synthetic CDP unavailable')

    def chrome_alive(self):
        return self.running

    def supports_alive(self):
        return True

    def sweep_shm(self):
        return 0

    def verify_blank(self):
        if not self.clean:
            raise RuntimeError('synthetic dirty browser')


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__('localhost', timeout=3)
        self.path = str(path)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


class NativeWorkerTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(worker_module, 'native worker implementation missing')
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.state = self.root / 'dedicated-state'
        self.runtime = self.root / 'dedicated-runtime'
        self.state.mkdir(mode=0o700)
        self.runtime.mkdir(mode=0o700)
        self.paths = worker_module.WorkerPaths(self.state, self.runtime, 1)
        self.backend = Backend()
        self.worker = worker_module.NativeWorker(self.paths, self.backend)

    def start(self):
        self.worker.start()
        return self.state / 'home/profile'

    def test_third_worker_reset_keeps_first_worker_state_intact(self):
        first_profile = self.start()
        (first_profile / 'first-marker').write_text('keep')
        state = self.root / 'third-state'
        runtime = self.root / 'third-runtime'
        state.mkdir(mode=0o700)
        runtime.mkdir(mode=0o700)
        paths = worker_module.WorkerPaths(state, runtime, 3)
        worker = worker_module.NativeWorker(paths, Backend())
        worker.start()
        self.addCleanup(worker.shutdown)
        (paths.profile / 'third-marker').write_text('remove')
        self.assertEqual(paths.owner()['worker_id'], 3)
        worker.reset()
        self.assertFalse((paths.profile / 'third-marker').exists())
        self.assertEqual((first_profile / 'first-marker').read_text(), 'keep')

    def test_worker_ids_outside_three_supported_instances_are_rejected(self):
        for worker_id in (0, 4, -1):
            with self.subTest(worker_id=worker_id), self.assertRaises(ValueError):
                worker_module.WorkerPaths(self.state, self.runtime, worker_id)

    def test_start_sweeps_dead_shared_memory_before_starting_the_stack(self):
        orphaned = True
        states_at_start = []
        original_start = self.backend.start_stack

        def sweep():
            nonlocal orphaned
            orphaned = False
            return 1

        def start_after_cleanup():
            states_at_start.append(orphaned)
            original_start()

        self.backend.sweep_shm = sweep
        self.backend.start_stack = start_after_cleanup
        self.start()
        self.assertEqual(states_at_start, [False])
        self.assertTrue(self.backend.running)
        self.assertFalse(self.worker.paused)

    def test_start_preserves_existing_state_on_restart(self):
        profile = self.start()
        (profile / 'saved-login').write_text('synthetic')
        self.worker.shutdown()
        second = worker_module.NativeWorker(worker_module.WorkerPaths(self.state, self.runtime, 1), Backend())
        second.start()
        self.assertEqual((profile / 'saved-login').read_text(), 'synthetic')
        second.shutdown()

    def test_pause_requires_graceful_close_and_leaves_profile_intact(self):
        profile = self.start()
        (profile / 'saved-login').write_text('synthetic')
        self.assertEqual(self.worker.pause(), {'paused': True, 'chrome_down': True})
        self.assertFalse(self.backend.running)
        self.assertEqual((profile / 'saved-login').read_text(), 'synthetic')
        self.worker.watchdog_tick()
        self.assertFalse(self.backend.running)

    def test_failed_pause_is_not_reported_as_success_or_restarted(self):
        self.start()
        self.backend.graceful = False
        with self.assertRaises(RuntimeError):
            self.worker.pause()
        before = self.backend.starts
        self.worker.watchdog_tick()
        self.assertEqual(self.backend.starts, before)

    def test_failed_pause_followed_by_crash_is_not_a_verified_pause(self):
        self.start()
        self.backend.graceful = False
        with self.assertRaises(RuntimeError):
            self.worker.pause()
        self.backend.running = False
        with self.assertRaises(RuntimeError):
            self.worker.pause()

    def test_watchdog_failed_cdp_readiness_remains_paused(self):
        self.start()
        self.backend.running = False
        self.backend.ready = False
        with self.assertRaises(RuntimeError):
            self.worker.watchdog_tick()
        self.assertTrue(self.worker.paused)

    def test_resume_waits_for_cdp_and_stays_paused_on_failure(self):
        self.start()
        self.worker.pause()
        self.backend.ready = False
        with self.assertRaises(RuntimeError):
            self.worker.resume()
        self.assertTrue(self.worker.paused)
        self.backend.ready = True
        self.assertEqual(self.worker.resume(), {'ready': True})
        self.assertFalse(self.worker.paused)

    def test_failed_resume_preserves_state_until_explicit_reset(self):
        profile = self.start()
        marker = profile / 'saved-login'
        marker.write_text('synthetic')
        self.worker.pause()
        self.backend.ready = False
        with self.assertRaises(RuntimeError):
            self.worker.resume()
        self.assertEqual(marker.read_text(), 'synthetic')
        starts = self.backend.starts
        self.worker.watchdog_tick()
        self.assertEqual(self.backend.starts, starts)
        self.assertTrue(marker.exists())
        self.backend.ready = True
        self.assertEqual(self.worker.reset(), {'clean': True, 'wiped': True, 'generation': 1})
        self.assertFalse(marker.exists())
        self.assertFalse(self.worker.reset_failed)
        self.assertFalse(self.worker.paused)

    def test_failed_pause_preserves_state_until_explicit_reset(self):
        profile = self.start()
        marker = profile / 'saved-login'
        marker.write_text('synthetic')
        self.backend.graceful = False
        with self.assertRaises(RuntimeError):
            self.worker.pause()
        self.worker.watchdog_tick()
        self.assertEqual(marker.read_text(), 'synthetic')
        self.backend.graceful = True
        self.assertEqual(self.worker.reset()['generation'], 1)
        self.assertFalse(marker.exists())
        self.assertFalse(self.worker.reset_failed)

    def test_failed_resume_reset_revalidates_owner_before_deletion(self):
        profile = self.start()
        (profile / 'keep').write_text('synthetic')
        self.worker.pause()
        self.backend.ready = False
        with self.assertRaises(RuntimeError):
            self.worker.resume()
        owner_path = self.state / worker_module.WorkerPaths.MARKER
        owner = json.loads(owner_path.read_text())
        owner['worker_id'] = 2
        owner_path.write_text(json.dumps(owner))
        self.backend.ready = True
        with self.assertRaises(ValueError):
            self.worker.reset()
        self.assertEqual((profile / 'keep').read_text(), 'synthetic')

    def test_watchdog_restarts_crashed_chrome_without_wiping_state(self):
        profile = self.start()
        (profile / 'saved-login').write_text('synthetic')
        self.backend.running = False
        self.worker.watchdog_tick()
        self.assertTrue(self.backend.running)
        self.assertEqual((profile / 'saved-login').read_text(), 'synthetic')

    def test_reset_deletes_all_state_and_increments_only_after_verified_clean(self):
        profile = self.start()
        (profile / 'saved-login').write_text('synthetic')
        (self.state / 'download').write_text('synthetic')
        result = self.worker.reset()
        self.assertEqual(result, {'clean': True, 'wiped': True, 'generation': 1})
        self.assertFalse((profile / 'saved-login').exists())
        self.assertFalse((self.state / 'download').exists())
        self.assertTrue(profile.is_dir())

    def test_reset_rejects_while_snapshot_pause_is_active(self):
        profile = self.start()
        (profile / 'saved-login').write_text('synthetic')
        self.worker.pause()
        with self.assertRaises(worker_module.WorkerBusy):
            self.worker.reset()
        self.assertTrue((profile / 'saved-login').exists())

    def test_reset_stop_failure_does_not_delete_state(self):
        profile = self.start()
        (profile / 'saved-login').write_text('synthetic')
        self.backend.fail_stop = True
        with self.assertRaises(RuntimeError):
            self.worker.reset()
        self.assertTrue((profile / 'saved-login').exists())
        self.assertEqual(self.worker.generation, 0)

    def test_reset_start_failure_remains_fail_closed(self):
        self.start()
        self.backend.fail_start = True
        with self.assertRaises(RuntimeError):
            self.worker.reset()
        self.assertTrue(self.worker.paused)
        self.assertEqual(self.worker.generation, 0)

    def test_reset_dirty_verification_does_not_advance_generation(self):
        self.start()
        self.backend.clean = False
        with self.assertRaises(RuntimeError):
            self.worker.reset()
        self.assertTrue(self.worker.paused)
        self.assertEqual(self.worker.generation, 0)
        self.assertFalse(self.backend.running)

    def test_each_reset_failure_can_retry_full_reset_on_same_supervisor(self):
        phases = [('backend', 'stop_stack'), ('backend', 'sweep_shm'), ('paths', 'clear_session'),
                  ('paths', 'clear_state'), ('backend', 'start_stack'), ('backend', 'wait_chrome_ready'),
                  ('backend', 'verify_blank'), ('paths', 'write_owner')]
        for index, (kind, operation) in enumerate(phases):
            with self.subTest(operation=operation):
                state, runtime = self.root / ('state-%d' % index), self.root / ('runtime-%d' % index)
                state.mkdir(mode=0o700)
                runtime.mkdir(mode=0o700)
                paths = worker_module.WorkerPaths(state, runtime, 1)
                backend = Backend()
                worker = worker_module.NativeWorker(paths, backend)
                worker.start()
                (paths.profile / 'old-session').write_text('synthetic')
                target = backend if kind == 'backend' else paths
                with mock.patch.object(target, operation, side_effect=RuntimeError('synthetic reset failure')):
                    with self.assertRaises(RuntimeError):
                        worker.reset()
                self.assertTrue(worker.paused)
                self.assertEqual(worker.generation, 0)
                self.assertEqual(worker.reset(), {'clean': True, 'wiped': True, 'generation': 1})
                self.assertFalse((paths.profile / 'old-session').exists())
                self.assertFalse(worker.paused)
                self.assertFalse(worker.reset_failed)
                worker.shutdown()

    def test_reset_failure_cannot_be_bypassed_by_resume_pause_or_watchdog(self):
        self.start()
        self.backend.fail_start = True
        with self.assertRaises(RuntimeError):
            self.worker.reset()
        self.backend.fail_start = False
        count = self.backend.starts
        with self.assertRaises(worker_module.WorkerBusy):
            self.worker.resume()
        with self.assertRaises(worker_module.WorkerBusy):
            self.worker.pause()
        with self.assertRaises(worker_module.WorkerBusy):
            self.worker.viewer()
        self.worker.watchdog_tick()
        self.assertEqual(self.backend.starts, count)
        self.assertFalse(self.backend.running)
        self.assertEqual(self.worker.reset()['generation'], 1)

    def test_partial_clear_failure_keeps_owner_identity_for_safe_retry(self):
        self.start()
        original_iterdir = Path.iterdir
        original_rmtree = worker_module.shutil.rmtree
        def owner_first(path):
            entries = list(original_iterdir(path))
            if path == self.state:
                entries.sort(key=lambda entry: entry.name != worker_module.WorkerPaths.MARKER)
            return iter(entries)
        def fail_home(path, *args, **kwargs):
            if Path(path) == self.paths.home:
                raise OSError('synthetic filesystem failure')
            return original_rmtree(path, *args, **kwargs)
        with mock.patch.object(Path, 'iterdir', owner_first), mock.patch.object(worker_module.shutil, 'rmtree', fail_home):
            with self.assertRaises(OSError):
                self.worker.reset()
        self.assertEqual(self.paths.owner()['generation'], 0)
        self.assertEqual(self.worker.reset(), {'clean': True, 'wiped': True, 'generation': 1})

    def test_retry_revalidates_owner_before_deleting_any_state(self):
        profile = self.start()
        (profile / 'keep').write_text('synthetic')
        self.backend.fail_stop = True
        with self.assertRaises(RuntimeError):
            self.worker.reset()
        self.backend.fail_stop = False
        marker = self.state / worker_module.WorkerPaths.MARKER
        owner = json.loads(marker.read_text())
        owner['worker_id'] = 2
        marker.write_text(json.dumps(owner))
        with self.assertRaises(ValueError):
            self.worker.reset()
        self.assertEqual((profile / 'keep').read_text(), 'synthetic')

    def test_http_reset_failure_then_retry_reports_clean_only_after_success(self):
        self.start()
        server = worker_module.control_server(self.worker, self.runtime / 'control.sock')
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        def post(path):
            connection = UnixConnection(self.runtime / 'control.sock')
            connection.request('POST', path)
            response = connection.getresponse()
            data = json.loads(response.read())
            code = response.status
            connection.close()
            return code, data
        self.backend.fail_start = True
        code, body = post('/reset')
        self.assertEqual(code, 503)
        self.assertIs(body['clean'], False)
        self.backend.fail_start = False
        self.assertEqual(post('/resume')[0], 409)
        code, body = post('/reset')
        self.assertEqual(code, 200)
        self.assertEqual(body, {'clean': True, 'wiped': True, 'generation': 1})

    def test_shutdown_preserves_state_but_removes_session_files(self):
        profile = self.start()
        (profile / 'saved-login').write_text('synthetic')
        session = self.runtime / 'session'
        session.mkdir(exist_ok=True)
        (session / 'synthetic-key').write_text('synthetic')
        self.worker.shutdown()
        self.assertTrue((profile / 'saved-login').exists())
        self.assertFalse(session.exists())

    def test_occupied_cdp_port_is_rejected_before_spawning_worker_processes(self):
        listener = socket.socket()
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        self.addCleanup(listener.close)
        env = {'NATIVE_WORKER_ID': '1', 'STATE_DIRECTORY': str(self.state), 'RUNTIME_DIRECTORY': str(self.runtime),
               'WESTON_ROOT': str(self.root / 'absent-weston'), 'CHROME_BIN': '/absent-chrome',
               'NODE_BIN': '/absent-node', 'CONTROL_SIDECAR': '/absent-sidecar',
               'CDP_PORT': str(listener.getsockname()[1]), 'VNC_PORT': '50012', 'VIEWER_PORT': '50013', 'CONTROL_PORT': '50014'}
        config = worker_module.Config(env)
        processes = worker_module.ManagedProcesses()
        backend = worker_module.BrowserStack(config, processes)
        with self.assertRaisesRegex(RuntimeError, 'occupied'):
            backend.start_stack()
        self.assertFalse(processes.children)
        self.assertGreater(listener.fileno(), -1)

    def test_stop_signal_race_does_not_turn_normal_shutdown_into_failure(self):
        self.start()
        stopping = threading.Event()
        def support_dies_with_stop():
            stopping.set()
            return False
        self.backend.supports_alive = support_dies_with_stop
        worker_module.monitor(self.worker, stopping, interval=0.001)

    def test_support_failure_without_stop_signal_remains_failure(self):
        self.start()
        self.backend.supports_alive = lambda: False
        with self.assertRaises(RuntimeError):
            worker_module.monitor(self.worker, threading.Event(), interval=0.001)

    def test_generic_state_paths_are_rejected(self):
        for path in ('/', '/tmp', '/home', '/root', '/var', '/var/lib', '/run', '/opt'):
            with self.subTest(path=path), self.assertRaises(ValueError):
                worker_module.WorkerPaths(Path(path), self.runtime, 1)

    def test_state_symlink_and_overlapping_roots_are_rejected(self):
        link = self.root / 'link'
        link.symlink_to(self.state, target_is_directory=True)
        with self.assertRaises(ValueError):
            worker_module.WorkerPaths(link, self.runtime, 1)
        with self.assertRaises(ValueError):
            worker_module.WorkerPaths(self.state, self.state / 'runtime', 1)

    def test_existing_nonempty_unowned_state_is_not_adopted_or_deleted(self):
        (self.state / 'unrelated').write_text('keep')
        with self.assertRaises(ValueError):
            self.worker.start()
        self.assertEqual((self.state / 'unrelated').read_text(), 'keep')

    def test_reset_does_not_follow_symlinks_outside_state(self):
        profile = self.start()
        outside = self.root / 'outside'
        outside.mkdir()
        (outside / 'keep').write_text('synthetic')
        (profile / 'link').symlink_to(outside, target_is_directory=True)
        self.worker.reset()
        self.assertEqual((outside / 'keep').read_text(), 'synthetic')

    def test_replaced_state_root_is_rejected_before_delete(self):
        self.start()
        original = self.root / 'original'
        self.state.rename(original)
        outside = self.root / 'outside'
        outside.mkdir()
        (outside / 'keep').write_text('synthetic')
        self.state.symlink_to(outside, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.worker.reset()
        self.assertEqual((outside / 'keep').read_text(), 'synthetic')

    def test_reset_failure_is_http_non200_and_never_clean_true(self):
        self.start()
        self.backend.clean = False
        server = worker_module.control_server(self.worker, self.runtime / 'control.sock')
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.assertEqual((self.runtime / 'control.sock').stat().st_mode & 0o777, 0o600)
        connection = UnixConnection(self.runtime / 'control.sock')
        connection.request('POST', '/reset')
        response = connection.getresponse()
        body = json.loads(response.read())
        connection.close()
        self.assertGreaterEqual(response.status, 400)
        self.assertIs(body['clean'], False)

    def test_paused_reset_is_http_conflict(self):
        self.start()
        self.worker.pause()
        server = worker_module.control_server(self.worker, self.runtime / 'control.sock')
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        connection = UnixConnection(self.runtime / 'control.sock')
        connection.request('POST', '/reset')
        response = connection.getresponse()
        response.read()
        connection.close()
        self.assertEqual(response.status, 409)

    def test_lifecycle_lock_prevents_watchdog_during_pause(self):
        self.start()
        entered, release = threading.Event(), threading.Event()
        original = self.backend.close_chrome
        def delayed_close():
            entered.set()
            release.wait(2)
            original()
        self.backend.close_chrome = delayed_close
        pause = threading.Thread(target=self.worker.pause)
        pause.start()
        self.assertTrue(entered.wait(1))
        watchdog = threading.Thread(target=self.worker.watchdog_tick)
        watchdog.start()
        release.set()
        pause.join(2)
        watchdog.join(2)
        self.assertFalse(self.backend.running)
        self.assertEqual(self.backend.starts, 1)

    def tunnel(self, lines, hold=True):
        binary = self.root / 'fake-cloudflared'
        code = '#!' + sys.executable + '\nimport os,signal,sys\n'
        code += "assert sys.argv[1]=='tunnel' and sys.argv[sys.argv.index('--url')+1]=='http://127.0.0.1:8765'\n"
        for line in lines:
            code += 'print(' + repr(line) + '.replace("PID",str(os.getpid())),flush=True)\n'
        if hold:
            code += 'while True:signal.pause()\n'
        binary.write_text(code)
        binary.chmod(0o755)
        processes = worker_module.ManagedProcesses()
        self.addCleanup(processes.stop_all)
        tunnel = worker_module.QuickTunnel(processes, str(binary), 8765, dict(os.environ))
        return tunnel, processes

    def test_viewer_http_preserves_sanitized_tunnel_failure_reason(self):
        private = 'https://synthetic-private.trycloudflare.com'
        server = worker_module.control_server(self.worker, self.runtime / 'control.sock')
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        connection = UnixConnection(self.runtime / 'control.sock')
        self.addCleanup(connection.close)
        for hold, reason in [(False, 'tunnel_process_exited'), (True, 'tunnel_registration_timeout')]:
            with self.subTest(hold=hold):
                tunnel, _ = self.tunnel([private], hold=hold)
                self.backend.ensure_viewer = lambda: tunnel.get(timeout=1)
                connection.request('POST', '/viewer')
                response = connection.getresponse()
                body = response.read()
                self.assertEqual(response.status, 503)
                self.assertEqual(json.loads(body).get('reason'), reason)
                self.assertNotIn(private.encode(), body)

    def test_viewer_waits_for_registered_connection_and_reuses_live_process(self):
        tunnel, processes = self.tunnel(['https://synthetic-PID.trycloudflare.com', 'Registered tunnel connection'])
        first = tunnel.get(timeout=2)
        pid = processes.children['tunnel'].pid
        self.assertEqual(first, 'https://synthetic-%d.trycloudflare.com' % pid)
        self.assertEqual(tunnel.get(timeout=2), first)
        self.assertEqual(processes.children['tunnel'].pid, pid)

    def test_viewer_url_without_registration_times_out_and_stops_child(self):
        tunnel, processes = self.tunnel(['https://synthetic-PID.trycloudflare.com'])
        with self.assertRaises(TimeoutError):
            tunnel.get(timeout=1)
        self.assertFalse(processes.alive('tunnel'))
        self.assertIsNone(tunnel.url)

    def test_viewer_rejects_non_trycloudflare_origin(self):
        tunnel, processes = self.tunnel(['https://synthetic.trycloudflare.com.evil.invalid', 'Registered tunnel connection'])
        with self.assertRaises(TimeoutError):
            tunnel.get(timeout=1)
        self.assertFalse(processes.alive('tunnel'))

    def test_viewer_does_not_accept_a_partial_url_line(self):
        tunnel, processes = self.tunnel([])
        Path(tunnel.binary).write_text('#!' + sys.executable + '\nimport sys,signal,threading\nprint("Registered tunnel connection",flush=True)\nsys.stdout.write("https://synthetic.trycloudflare.com");sys.stdout.flush()\nthreading.Event().wait(1)\nprint(".evil.invalid",flush=True)\nwhile True:signal.pause()\n')
        with self.assertRaises(TimeoutError):
            tunnel.get(timeout=2)
        self.assertFalse(processes.alive('tunnel'))

    def test_viewer_process_exit_is_not_success(self):
        tunnel, processes = self.tunnel(['https://synthetic.trycloudflare.com'], hold=False)
        with self.assertRaises(RuntimeError):
            tunnel.get(timeout=2)
        self.assertFalse(processes.alive('tunnel'))

    def test_pause_resume_keeps_viewer_but_reset_replaces_it(self):
        self.start()
        tunnel, processes = self.tunnel(['https://synthetic-PID.trycloudflare.com', 'Registered tunnel connection'])
        self.backend.tunnel = tunnel
        first = self.worker.viewer()
        self.worker.pause()
        self.assertEqual(self.worker.viewer(), first)
        self.worker.resume()
        self.assertEqual(self.worker.viewer(), first)
        self.worker.reset()
        self.assertFalse(processes.alive('tunnel'))
        self.assertNotEqual(self.worker.viewer(), first)
        self.worker.shutdown()
        self.assertFalse(processes.alive('tunnel'))

    def test_viewer_webroot_serves_redirect_and_assets_without_changing_source(self):
        assets = self.root / 'novnc-assets'
        assets.mkdir()
        (assets / 'index.html').write_text('original index')
        (assets / 'vnc.html').write_text('synthetic noVNC asset')
        webroot = worker_module.make_viewer_webroot(self.runtime / 'session', assets)
        handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(webroot))
        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = 'http://127.0.0.1:%d' % server.server_port
        with urllib.request.urlopen(base + '/') as response:
            body = response.read().decode()
        self.assertIn('/vnc.html?autoconnect=1&amp;resize=scale', body)
        with urllib.request.urlopen(base + '/vnc.html') as response:
            self.assertEqual(response.read().decode(), 'synthetic noVNC asset')
        self.assertEqual((assets / 'index.html').read_text(), 'original index')

    def test_viewer_webroot_rejects_symlink_escape(self):
        assets = self.root / 'assets'
        assets.mkdir()
        (assets / 'vnc.html').write_text('synthetic')
        outside = self.root / 'outside'
        outside.mkdir()
        (outside / 'index.html').write_text('keep')
        session = self.runtime / 'session'
        session.mkdir()
        (session / 'viewer-web').symlink_to(outside, target_is_directory=True)
        with self.assertRaises(ValueError):
            worker_module.make_viewer_webroot(session, assets)
        self.assertEqual((outside / 'index.html').read_text(), 'keep')

    @unittest.skipUnless(sys.platform.startswith('linux'), 'Linux child subreaper test')
    def test_orphan_cleanup_drains_newly_adopted_grandchildren(self):
        program = r'''
import ctypes,importlib.util,json,os,pathlib,signal,subprocess,sys,tempfile,threading,time
spec=importlib.util.spec_from_file_location('worker',sys.argv[1]);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
assert ctypes.CDLL(None).prctl(36,1,0,0,0)==0
with tempfile.TemporaryDirectory() as directory:
 marker=pathlib.Path(directory)/'pid'
 tree="import os,signal,sys,pathlib\nif os.fork():os._exit(0)\nchild=os.fork()\nif child:pathlib.Path(sys.argv[1]).write_text(str(child))\nwhile True:signal.pause()"
 managed=module.ManagedProcesses();parent=managed.spawn('tree',[sys.executable,'-c',tree,str(marker)],dict(os.environ));parent.wait(timeout=3)
 deadline=time.monotonic()+3
 while not marker.exists() and time.monotonic()<deadline:threading.Event().wait(.01)
 pid=int(marker.read_text());managed.stop('tree');managed.reap_orphans()
 try:os.kill(pid,0);alive=True
 except ProcessLookupError:alive=False
 if alive:
  os.kill(pid,signal.SIGKILL)
  try:os.waitpid(pid,0)
  except ChildProcessError:pass
 print(json.dumps({'orphan_alive':alive}))
'''
        result = subprocess.run([sys.executable, '-I', '-c', program, str(SOURCE)], text=True, capture_output=True, timeout=12)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(json.loads(result.stdout)['orphan_alive'])

    def test_managed_processes_cleanup_after_partial_start_and_preserve_foreign_process(self):
        foreign = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])
        self.addCleanup(lambda: foreign.poll() is None and foreign.kill())
        self.addCleanup(lambda: foreign.poll() is None and foreign.terminate())
        managed = worker_module.ManagedProcesses()
        child = None
        try:
            with managed:
                child = managed.spawn('synthetic', [sys.executable, '-c', 'import time; time.sleep(30)'], dict(os.environ))
                managed.spawn('missing', ['/path/does/not/exist'], dict(os.environ))
        except FileNotFoundError:
            pass
        self.assertIsNotNone(child)
        self.assertIsNotNone(child.poll())
        self.assertIsNone(foreign.poll())
        foreign.terminate()
        foreign.wait(timeout=3)

    def _browser_stack(self):
        env = {'NATIVE_WORKER_ID': '1', 'STATE_DIRECTORY': str(self.state), 'RUNTIME_DIRECTORY': str(self.runtime),
               'WESTON_ROOT': str(self.root / 'absent-weston'), 'CHROME_BIN': '/absent-chrome',
               'NODE_BIN': '/absent-node', 'CONTROL_SIDECAR': '/absent-sidecar',
               'CDP_PORT': '50011', 'VNC_PORT': '50012', 'VIEWER_PORT': '50013', 'CONTROL_PORT': '50014'}
        return worker_module.BrowserStack(worker_module.Config(env), worker_module.ManagedProcesses())

    def test_xwayland_args_includes_geometry_when_supported_on_stderr(self):
        backend = self._browser_stack()
        env = backend.environment()
        help_result = subprocess.CompletedProcess(['/usr/bin/Xwayland', '-help'], 0, stdout='',
                                                stderr='-geometry WxH          set Xwayland window size when rootful\n')
        with mock.patch.object(worker_module.subprocess, 'run', return_value=help_result) as run_mock:
            args = backend.xwayland_args(env)
        run_mock.assert_called_once()
        self.assertEqual(args, ['/usr/bin/Xwayland', ':81', '-auth', env['XAUTHORITY'],
                                '-nolisten', 'tcp', '-noreset', '-geometry', '1366x768'])

    def test_xwayland_args_omits_geometry_when_unsupported_or_probe_fails(self):
        backend = self._browser_stack()
        env = backend.environment()
        legacy_help = subprocess.CompletedProcess(['/usr/bin/Xwayland', '-help'], 1, stdout='',
                                                stderr='-rootless              run rootless, requires wm support\n')
        with mock.patch.object(worker_module.subprocess, 'run', return_value=legacy_help):
            self.assertEqual(backend.xwayland_args(env),
                             ['/usr/bin/Xwayland', ':81', '-auth', env['XAUTHORITY'], '-nolisten', 'tcp', '-noreset'])
        with mock.patch.object(worker_module.subprocess, 'run', side_effect=OSError('missing')):
            self.assertEqual(backend.xwayland_args(env),
                             ['/usr/bin/Xwayland', ':81', '-auth', env['XAUTHORITY'], '-nolisten', 'tcp', '-noreset'])

    def test_launch_chrome_positions_window_at_origin(self):
        backend = self._browser_stack()
        backend.paths.prepare()
        with mock.patch.object(backend.processes, 'stop'), \
             mock.patch.object(backend.processes, 'reap_orphans'), \
             mock.patch.object(backend, 'require_free_port'), \
             mock.patch.object(backend.processes, 'spawn') as spawn_mock:
            backend.launch_chrome()
        spawn_mock.assert_called_once()
        role, args, _ = spawn_mock.call_args[0]
        self.assertEqual(role, 'chrome')
        self.assertIn('--window-position=0,0', args)
        self.assertIn('--window-size=1366,768', args)


if __name__ == '__main__':
    unittest.main()
