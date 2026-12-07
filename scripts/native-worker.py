#!/usr/bin/env python3
import ctypes
import fcntl
import http.server
import json
import os
import re
import select
from pathlib import Path
import shutil
import signal
import socket
import socketserver
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request


class WorkerBusy(RuntimeError):
    pass


class ViewerTunnelExited(RuntimeError):
    pass


def wait_until(check, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        threading.Event().wait(0.1)
    raise TimeoutError('Worker readiness deadline exceeded')


class WorkerPaths:
    MARKER = '.native-worker-owner.json'

    def __init__(self, state, runtime, worker_id):
        self.state = Path(state)
        self.runtime = Path(runtime)
        self.worker_id = worker_id
        if worker_id not in (1, 2, 3):
            raise ValueError('Worker ID must be 1, 2 or 3')
        for path in (self.state, self.runtime):
            self.validate(path)
        if self.state == self.runtime or self.state in self.runtime.parents or self.runtime in self.state.parents:
            raise ValueError('State and runtime directories must be disjoint')
        self.home = self.state / 'home'
        self.profile = self.home / 'profile'
        self.session = self.runtime / 'session'

    @staticmethod
    def validate(path):
        forbidden = {'/', '/tmp', '/var/tmp', '/home', '/root', '/var', '/var/lib', '/run', '/opt', '/usr', '/etc'}
        if not path.is_absolute() or str(path) in forbidden or path == Path.home():
            raise ValueError('A dedicated absolute directory is required')
        if '..' in path.parts or path.resolve() != path:
            raise ValueError('Directory symlinks and parent traversal are forbidden')
        if len(path.parts) == 3 and path.parts[1] == 'home':
            raise ValueError('A user home is not a dedicated worker directory')
        if not path.is_dir() or path.stat().st_uid != os.getuid():
            raise ValueError('Worker directory must exist and belong to its UID')
        if path.stat().st_mode & 0o077:
            raise ValueError('Worker directory must be private to its UID')

    def metadata(self):
        return {'worker_id': self.worker_id, 'uid': os.getuid(), 'state': str(self.state)}

    def owner(self):
        self.validate(self.state)
        marker = self.state / self.MARKER
        if marker.is_symlink():
            raise ValueError('Ownership marker must not be a symlink')
        data = json.loads(marker.read_text())
        if any(data.get(key) != value for key, value in self.metadata().items()):
            raise ValueError('Worker state ownership mismatch')
        generation = data.get('generation')
        if not isinstance(generation, int) or generation < 0:
            raise ValueError('Invalid worker generation')
        return data

    def write_owner(self, generation):
        self.validate(self.state)
        data = dict(self.metadata(), generation=generation)
        fd, temporary = tempfile.mkstemp(prefix='.owner-', dir=str(self.state))
        try:
            with os.fdopen(fd, 'w') as handle:
                json.dump(data, handle)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, str(self.state / self.MARKER))
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    def prepare(self):
        self.validate(self.state)
        self.validate(self.runtime)
        if (self.state / self.MARKER).exists():
            generation = self.owner()['generation']
        else:
            if any(self.state.iterdir()):
                raise ValueError('Refusing to adopt nonempty unowned state')
            generation = 0
            self.write_owner(generation)
        for path in (self.home, self.profile, self.home / 'Downloads', self.session):
            if path.resolve() != path:
                raise ValueError('Worker data path escapes through a symlink')
            path.mkdir(mode=0o700, exist_ok=True)
        return generation

    @staticmethod
    def remove_contents(path, preserve=()):
        for entry in path.iterdir():
            if entry.name in preserve:
                continue
            if entry.is_symlink() or not entry.is_dir():
                entry.unlink()
            else:
                shutil.rmtree(str(entry))

    def clear_state(self):
        self.owner()
        self.remove_contents(self.state, preserve=(self.MARKER,))
        self.prepare()

    def clear_session(self):
        self.validate(self.runtime)
        if self.session.is_symlink():
            raise ValueError('Session directory must not be a symlink')
        if self.session.exists():
            shutil.rmtree(str(self.session))


class NativeWorker:
    def __init__(self, paths, backend):
        self.paths = paths
        self.backend = backend
        self.lock = threading.RLock()
        self.paused = True
        self.pause_verified = False
        self.reset_failed = False
        self.stopping = False
        self.generation = 0

    def start(self):
        with self.lock:
            self.generation = self.paths.prepare()
            try:
                self.backend.sweep_shm()
                self.backend.start_stack()
                self.backend.wait_chrome_ready()
            except Exception:
                self.backend.stop_stack()
                raise
            self.paused = False

    def pause(self):
        with self.lock:
            if self.stopping or self.reset_failed:
                raise WorkerBusy('Worker requires reset or is stopping')
            if self.paused and self.pause_verified and not self.backend.chrome_alive():
                return {'paused': True, 'chrome_down': True}
            self.paused = True
            self.pause_verified = False
            self.backend.close_chrome()
            if self.backend.chrome_alive():
                raise RuntimeError('Chromium did not exit')
            self.pause_verified = True
            return {'paused': True, 'chrome_down': True}

    def resume(self):
        with self.lock:
            if self.stopping or self.reset_failed:
                raise WorkerBusy('Worker requires reset or is stopping')
            self.paths.owner()
            self.paused = True
            self.pause_verified = False
            if not self.backend.chrome_alive():
                self.backend.launch_chrome()
            self.backend.wait_chrome_ready()
            self.paused = False
            return {'ready': True}

    def reset(self):
        with self.lock:
            if self.stopping or (self.paused and self.pause_verified):
                raise WorkerBusy('Worker is paused or stopping')
            self.paths.owner()
            self.paused = True
            self.pause_verified = False
            self.reset_failed = True
            try:
                self.backend.stop_stack()
                self.backend.sweep_shm()
                self.paths.clear_session()
                self.paths.clear_state()
                self.backend.start_stack()
                self.backend.wait_chrome_ready()
                self.backend.verify_blank()
                self.paths.write_owner(self.generation + 1)
            except Exception:
                try:
                    self.backend.stop_stack()
                except Exception:
                    pass
                raise
            self.generation += 1
            self.reset_failed = False
            self.paused = False
            return {'clean': True, 'wiped': True, 'generation': self.generation}

    def watchdog_tick(self):
        with self.lock:
            if self.paused or self.reset_failed or self.stopping:
                return
            if not self.backend.supports_alive():
                raise RuntimeError('A worker support process exited')
            if not self.backend.chrome_alive():
                self.paused = True
                self.pause_verified = False
                self.backend.launch_chrome()
                self.backend.wait_chrome_ready()
                self.paused = False

    def viewer(self):
        with self.lock:
            if self.stopping or self.reset_failed:
                raise WorkerBusy('Worker requires reset or is stopping')
            return {'view_url': self.backend.ensure_viewer()}

    def shutdown(self):
        with self.lock:
            self.stopping = True
            self.paused = True
            self.backend.stop_stack()
            self.backend.sweep_shm()
            self.paths.clear_session()


class ManagedProcesses:
    def __init__(self):
        self.children = {}

    def __enter__(self):
        return self

    def __exit__(self, kind, value, trace):
        self.stop_all()

    def spawn(self, name, args, env, capture=False):
        if name in self.children:
            self.stop(name)
        child = subprocess.Popen(args, env=env, cwd='/', stdin=subprocess.DEVNULL,
                                 stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                                 stderr=subprocess.STDOUT if capture else subprocess.DEVNULL,
                                 bufsize=0, start_new_session=True)
        self.children[name] = child
        return child

    def alive(self, name):
        child = self.children.get(name)
        return child is not None and child.poll() is None

    def stop(self, name, timeout=4):
        child = self.children.pop(name, None)
        if child is None:
            return
        if child.poll() is None:
            try:
                os.killpg(child.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                child.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=timeout)
        if child.stdout is not None:
            child.stdout.close()

    def stop_all(self):
        for name in list(self.children)[::-1]:
            self.stop(name)

    def reap_orphans(self):
        path = Path('/proc/self/task/%d/children' % os.getpid())
        if not path.exists():
            return
        tracked = {child.pid for child in self.children.values() if child.poll() is None}
        started = time.monotonic()
        while time.monotonic() - started < 5:
            children = {int(raw) for raw in path.read_text().split()} - tracked
            if not children:
                return
            for pid in children:
                try:
                    if not os.waitpid(pid, os.WNOHANG)[0]:
                        os.kill(pid, signal.SIGTERM if time.monotonic() - started < 2 else signal.SIGKILL)
                except (ProcessLookupError, ChildProcessError):
                    pass
            threading.Event().wait(0.05)
        raise RuntimeError('Adopted worker descendants did not exit')


class QuickTunnel:
    URL = re.compile(r'https://[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.trycloudflare\.com(?=[\s/|]|$)')

    def __init__(self, processes, binary, port, env):
        self.processes = processes
        self.binary = binary
        self.port = port
        self.env = env
        self.url = None

    @staticmethod
    def discard(stream):
        try:
            while stream.read(4096):
                pass
        except (OSError, ValueError):
            pass

    def get(self, timeout=25):
        if self.url and self.processes.alive('tunnel'):
            return self.url
        attempts = 2 if timeout >= 10 else 1
        deadline = time.monotonic() + min(timeout, 25)
        for attempt in range(attempts):
            self.stop()
            process = self.processes.spawn('tunnel', [self.binary, 'tunnel', '--url',
                'http://127.0.0.1:%d' % self.port, '--no-autoupdate'], self.env, capture=True)
            buffer = ''
            candidate = None
            registered = False
            try:
                while time.monotonic() < deadline:
                    if process.poll() is not None:
                        raise ViewerTunnelExited('Viewer tunnel exited before registration')
                    readable, _, _ = select.select([process.stdout], [], [], min(0.1, max(0, deadline - time.monotonic())))
                    if readable:
                        chunk = os.read(process.stdout.fileno(), 4096)
                        buffer = (buffer + chunk.decode('utf-8', 'replace'))[-16384:]
                        while '\n' in buffer:
                            line, buffer = buffer.split('\n', 1)
                            match = self.URL.search(line)
                            if match:
                                candidate = match.group(0)
                            registered = registered or 'Registered tunnel connection' in line
                        if candidate and registered and process.poll() is None:
                            self.url = candidate
                            threading.Thread(target=self.discard, args=(process.stdout,), daemon=True).start()
                            return self.url
                raise TimeoutError('Viewer tunnel registration deadline exceeded')
            except ViewerTunnelExited:
                self.stop()
                if attempt + 1 < attempts and time.monotonic() + 3 < deadline:
                    threading.Event().wait(1.2)
                    continue
                raise
            except Exception:
                self.stop()
                raise

    def stop(self):
        self.url = None
        self.processes.stop('tunnel')


def make_viewer_webroot(session, source=Path('/usr/share/novnc')):
    webroot = session / 'viewer-web'
    if webroot.resolve() != webroot or (webroot / 'index.html').is_symlink():
        raise ValueError('Viewer webroot must not escape through a symlink')
    webroot.mkdir(mode=0o700, parents=True, exist_ok=True)
    (webroot / 'index.html').write_text('<!doctype html><meta http-equiv="refresh" content="0;url=/vnc.html?autoconnect=1&amp;resize=scale">')
    for asset in source.iterdir():
        if asset.name == 'index.html':
            continue
        target = webroot / asset.name
        if not target.exists() and not target.is_symlink():
            target.symlink_to(asset)
    return webroot


class Config:
    def __init__(self, env):
        self.worker_id = int(env['NATIVE_WORKER_ID'])
        self.paths = WorkerPaths(Path(env['STATE_DIRECTORY']), Path(env['RUNTIME_DIRECTORY']), self.worker_id)
        self.weston = Path(env['WESTON_ROOT'])
        self.chrome = env['CHROME_BIN']
        self.node = env['NODE_BIN']
        self.sidecar = env['CONTROL_SIDECAR']
        self.cloudflared = env.get('CLOUDFLARED_BIN', '/usr/local/bin/cloudflared')
        self.ports = {name: int(env[name]) for name in ('CDP_PORT', 'VNC_PORT', 'VIEWER_PORT', 'CONTROL_PORT')}
        if len(set(self.ports.values())) != 4 or not all(1024 <= value <= 65535 for value in self.ports.values()):
            raise ValueError('Worker ports must be distinct unprivileged TCP ports')
        if not all(Path(value).is_absolute() for value in (str(self.weston), self.chrome, self.node, self.sidecar, self.cloudflared)):
            raise ValueError('Worker executable and source paths must be absolute')


class BrowserStack:
    ROLES = ('weston', 'xwayland', 'chrome', 'vnc', 'viewer')

    def __init__(self, config, processes):
        self.config = config
        self.paths = config.paths
        self.processes = processes
        self.display = ':%d' % (80 + config.worker_id)
        self.cdp = 'http://127.0.0.1:%d' % config.ports['CDP_PORT']
        self.xfiles = []
        self.tunnel = QuickTunnel(processes, config.cloudflared, config.ports['VIEWER_PORT'], self.environment())

    def ensure_viewer(self):
        if not self.processes.alive('viewer'):
            raise RuntimeError('Viewer origin is unavailable')
        return self.tunnel.get()

    def environment(self):
        env = dict(os.environ, HOME=str(self.paths.home), XDG_RUNTIME_DIR=str(self.paths.session / 'wayland'),
                   TMPDIR=str(self.paths.session / 'tmp'), DISPLAY=self.display,
                   XAUTHORITY=str(self.paths.session / '.Xauthority'))
        for key in ('LD_LIBRARY_PATH', 'LD_PRELOAD', 'WESTON_MODULE_MAP', 'WAYLAND_DISPLAY', 'DBUS_SESSION_BUS_ADDRESS'):
            env.pop(key, None)
        return env

    def get(self, path):
        with urllib.request.urlopen(self.cdp + path, timeout=2) as response:
            return json.load(response)

    def call(self, method, params=None, closing=False):
        import websocket
        target = self.get('/json/version')['webSocketDebuggerUrl']
        connection = websocket.create_connection(target, timeout=4, suppress_origin=True)
        try:
            connection.send(json.dumps({'id': 1, 'method': method, 'params': params or {}}))
            if closing:
                return
            while True:
                result = json.loads(connection.recv())
                if result.get('id') == 1:
                    if 'error' in result:
                        raise RuntimeError('CDP operation failed: ' + method)
                    return result['result']
        finally:
            connection.close()

    def wait_process(self, role, check):
        def poll():
            if not self.processes.alive(role):
                raise RuntimeError('Worker process exited: ' + role)
            return check()
        wait_until(poll)

    @staticmethod
    def xwayland_supports_geometry(binary='/usr/bin/Xwayland'):
        """Return whether Xwayland accepts `-geometry` for rootful display sizing."""
        try:
            response = subprocess.run([binary, '-help'], capture_output=True, text=True, timeout=5)
        except (OSError, subprocess.SubprocessError):
            return False
        return '-geometry' in ((response.stdout or '') + (response.stderr or ''))

    def xwayland_args(self, env, binary='/usr/bin/Xwayland'):
        """Build Xwayland argv, sizing rootful outputs when `-geometry` is supported."""
        args = [binary, self.display, '-auth', env['XAUTHORITY'], '-nolisten', 'tcp', '-noreset']
        if self.xwayland_supports_geometry(binary):
            args.extend(['-geometry', '1366x768'])
        return args

    def start_stack(self):
        for name, port in self.config.ports.items():
            if name != 'CONTROL_PORT' or not self.processes.alive('sidecar'):
                self.require_free_port(port)
        self.paths.prepare()
        env = self.environment()
        for key in ('XDG_RUNTIME_DIR', 'TMPDIR'):
            Path(env[key]).mkdir(mode=0o700, exist_ok=True)
        root = self.config.weston
        lib = root / 'lib/x86_64-linux-gnu'
        config = self.paths.session / 'weston.ini'
        weston_env = dict(env, WAYLAND_DISPLAY='wayland-worker')
        weston_env.pop('DISPLAY', None)
        if (lib / 'libweston-8').is_dir():
            config.write_text('[shell]\nclient=' + str(lib / 'weston-desktop-shell') +
                              '\nlocking=false\npanel-position=none\n[input-method]\npath=' + str(lib / 'weston-keyboard') + '\n')
            weston_env['LD_LIBRARY_PATH'] = str(lib) + ':' + str(lib / 'weston')
            modules = {'headless-backend.so': lib / 'libweston-8/headless-backend.so',
                       'gl-renderer.so': lib / 'libweston-8/gl-renderer.so', 'desktop-shell.so': lib / 'weston/desktop-shell.so'}
            weston_env['WESTON_MODULE_MAP'] = ';'.join(name + '=' + str(path) for name, path in modules.items())
            weston_args = [str(root / 'bin/weston'), '--backend=headless-backend.so',
                           '--shell=desktop-shell.so', '--use-gl', '--width=1366', '--height=768',
                           '--idle-time=0', '--socket=wayland-worker', '--config=' + str(config)]
        else:
            config.write_text('[shell]\nlocking=false\npanel-position=none\n')
            weston_args = [str(root / 'bin/weston'), '--backend=headless',
                           '--renderer=gl', '--width=1366', '--height=768',
                           '--idle-time=0', '--socket=wayland-worker', '--config=' + str(config)]
        try:
            self.processes.spawn('weston', weston_args, weston_env)
            self.wait_process('weston', lambda: (Path(env['XDG_RUNTIME_DIR']) / 'wayland-worker').exists())
            xfiles = [Path('/tmp/.X11-unix/X%d' % (80 + self.config.worker_id)), Path('/tmp/.X%d-lock' % (80 + self.config.worker_id))]
            if any(path.exists() or path.is_symlink() for path in xfiles):
                raise RuntimeError('Worker X display is already occupied')
            response = subprocess.run(['/usr/bin/xauth', '-f', env['XAUTHORITY'], 'add', self.display, '.', os.urandom(16).hex()],
                                      env=env, capture_output=True, timeout=5)
            if response.returncode:
                raise RuntimeError('Could not create worker Xauthority')
            self.processes.spawn('xwayland', self.xwayland_args(env), dict(env, WAYLAND_DISPLAY='wayland-worker'))
            self.wait_process('xwayland', lambda: xfiles[0].exists())
            self.xfiles = [(path, path.lstat().st_ino) for path in xfiles if path.exists()]
            self.launch_chrome()
            self.wait_chrome_ready()
            self.processes.spawn('vnc', ['/usr/bin/x11vnc', '-display', self.display, '-auth', env['XAUTHORITY'],
                '-listen', '127.0.0.1', '-localhost', '-nopw', '-shared', '-forever', '-noxdamage',
                '-rfbport', str(self.config.ports['VNC_PORT'])], dict(env, X11VNC_AVOID_WINDOWS='never'))
            self.wait_process('vnc', lambda: self.port_ready(self.config.ports['VNC_PORT']))
            webroot = make_viewer_webroot(self.paths.session)
            self.processes.spawn('viewer', ['/usr/bin/websockify', '--web', str(webroot),
                '127.0.0.1:%d' % self.config.ports['VIEWER_PORT'], '127.0.0.1:%d' % self.config.ports['VNC_PORT']], env)
            self.wait_process('viewer', lambda: self.port_ready(self.config.ports['VIEWER_PORT']))
        except Exception:
            self.stop_stack()
            raise

    @staticmethod
    def require_free_port(port):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                probe.bind(('127.0.0.1', port))
            except OSError:
                raise RuntimeError('Worker port is occupied: %d' % port)

    @staticmethod
    def port_ready(port):
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=0.2):
                return True
        except OSError:
            return False

    def launch_chrome(self):
        self.paths.owner()
        self.processes.stop('chrome')
        self.processes.reap_orphans()
        self.require_free_port(self.config.ports['CDP_PORT'])
        for name in ('SingletonLock', 'SingletonCookie', 'SingletonSocket'):
            path = self.paths.profile / name
            if path.is_symlink() or path.is_file():
                path.unlink()
        self.processes.spawn('chrome', [self.config.chrome, '--ozone-platform=x11',
            '--user-data-dir=' + str(self.paths.profile), '--remote-debugging-address=127.0.0.1',
            '--remote-debugging-port=%d' % self.config.ports['CDP_PORT'], '--no-first-run',
            '--no-default-browser-check', '--ignore-gpu-blocklist', '--hide-crash-restore-bubble',
            '--window-position=0,0', '--window-size=1366,768', 'about:blank'], self.environment())

    def wait_chrome_ready(self):
        def poll():
            if not self.chrome_alive():
                raise RuntimeError('Chromium exited before CDP readiness')
            try:
                return bool(self.get('/json/version').get('webSocketDebuggerUrl'))
            except (OSError, ValueError):
                return False
        wait_until(poll)

    def chrome_alive(self):
        return self.processes.alive('chrome')

    def close_chrome(self):
        child = self.processes.children.get('chrome')
        if child is None or child.poll() is not None:
            raise RuntimeError('Chromium was not alive for graceful pause')
        self.call('Browser.close', closing=True)
        wait_until(lambda: child.poll() is not None and not self.port_ready(self.config.ports['CDP_PORT']), timeout=20)
        if child.returncode != 0:
            raise RuntimeError('Chromium did not exit cleanly')
        self.processes.stop('chrome')
        self.processes.reap_orphans()

    def supports_alive(self):
        names = ('weston', 'xwayland', 'vnc', 'viewer')
        if 'sidecar' in self.processes.children:
            names += ('sidecar',)
        return all(self.processes.alive(name) for name in names)

    def stop_stack(self):
        self.tunnel.stop()
        for name in ('viewer', 'vnc'):
            self.processes.stop(name)
        if self.chrome_alive():
            try:
                self.close_chrome()
            except Exception:
                self.processes.stop('chrome')
        for name in ('chrome', 'xwayland', 'weston'):
            self.processes.stop(name)
        self.processes.reap_orphans()
        for path, inode in self.xfiles:
            try:
                info = path.lstat()
                if info.st_uid == os.getuid() and info.st_ino == inode:
                    path.unlink()
            except FileNotFoundError:
                pass
        self.xfiles = []

    def sweep_shm(self):
        path = Path('/proc/sysvipc/shm')
        if not path.exists():
            return 0
        lines = path.read_text().splitlines()
        fields = lines[0].split()
        removed = 0
        libc = ctypes.CDLL(None, use_errno=True)
        for line in lines[1:]:
            item = dict(zip(fields, line.split()))
            if int(item['uid']) != os.getuid() or int(item['nattch']) != 0:
                continue
            try:
                os.kill(int(item['cpid']), 0)
                continue
            except PermissionError:
                continue
            except ProcessLookupError:
                pass
            if libc.shmctl(int(item['shmid']), 0, None) != 0:
                raise OSError(ctypes.get_errno(), 'Could not remove orphan worker shared memory')
            removed += 1
        return removed

    def verify_blank(self):
        pages = [page for page in self.get('/json/list') if page.get('type') == 'page']
        cookies = self.call('Storage.getCookies').get('cookies')
        if len(pages) != 1 or pages[0].get('url') != 'about:blank' or cookies != []:
            raise RuntimeError('Fresh worker state verification failed')

    def start_sidecar(self):
        env = dict(self.environment(), CONTROL_HOST='127.0.0.1', CONTROL_PORT=str(self.config.ports['CONTROL_PORT']),
                   CDP_BASE=self.cdp, PROFILE_ROOT=str(self.paths.profile), HOMEPAGE_URL='about:blank',
                   VIEWER_PORTS=str(self.config.ports['VIEWER_PORT']), X11_SOCKET='/tmp/.X11-unix/X%d' % (80 + self.config.worker_id),
                   WORKER_CONTROL_SOCKET=str(self.paths.runtime / 'control.sock'))
        self.processes.spawn('sidecar', [self.config.node, self.config.sidecar], env)
        self.wait_process('sidecar', lambda: self.port_ready(self.config.ports['CONTROL_PORT']))


class UnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


def control_server(worker, path):
    if path.exists() or path.is_symlink():
        if path.is_symlink() or not stat.S_ISSOCK(path.stat().st_mode):
            raise ValueError('Control socket path is not a stale socket')
        path.unlink()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            operations = {'/pause': worker.pause, '/resume': worker.resume, '/reset': worker.reset, '/viewer': worker.viewer}
            if self.path not in operations:
                code, result = 404, {'error': 'not_found'}
            else:
                try:
                    result = operations[self.path]()
                    code = 200
                except WorkerBusy:
                    code, result = 409, {'clean': False, 'error': 'worker_busy'}
                    if self.path == '/viewer':
                        result['reason'] = 'worker_busy'
                except Exception as error:
                    code, result = 503, {'clean': False, 'error': 'worker_lifecycle_failed'}
                    if self.path == '/viewer':
                        if isinstance(error, ViewerTunnelExited):
                            result['reason'] = 'tunnel_process_exited'
                        elif isinstance(error, TimeoutError):
                            result['reason'] = 'tunnel_registration_timeout'
                        elif isinstance(error, OSError):
                            result['reason'] = 'tunnel_io_error'
                        else:
                            result['reason'] = 'worker_lifecycle_failed'
            body = json.dumps(result).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = UnixHTTPServer(str(path), Handler)
    os.chmod(str(path), 0o600)
    return server


def monitor(worker, stopping, interval=0.5):
    while not stopping.wait(interval):
        try:
            worker.watchdog_tick()
        except Exception:
            if stopping.wait(0.1):
                return
            raise


def main():
    if os.geteuid() == 0:
        raise RuntimeError('Native worker must run as a dedicated nonroot UID')
    os.umask(0o077)
    config = Config(os.environ)
    lock_fd = os.open(str(config.paths.runtime / '.supervisor.lock'), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'Could not become a child subreaper')
    stopping = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda signum, frame: stopping.set())
    server = None
    with ManagedProcesses() as processes:
        backend = BrowserStack(config, processes)
        worker = NativeWorker(config.paths, backend)
        try:
            worker.start()
            server = control_server(worker, config.paths.runtime / 'control.sock')
            threading.Thread(target=server.serve_forever, daemon=True).start()
            backend.start_sidecar()
            print(json.dumps({'ready': True, 'worker': config.worker_id, 'generation': worker.generation}), flush=True)
            monitor(worker, stopping)
        finally:
            if server is not None:
                server.shutdown()
                server.server_close()
            worker.shutdown()
            processes.stop('sidecar')
            processes.reap_orphans()
            socket_path = config.paths.runtime / 'control.sock'
            if socket_path.exists():
                socket_path.unlink()
            os.close(lock_fd)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        detail = ': ' + str(error) if isinstance(error, (RuntimeError, ValueError)) else ''
        print('native worker failed: ' + type(error).__name__ + detail, file=sys.stderr)
        raise SystemExit(1)
