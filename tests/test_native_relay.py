#!/usr/bin/env python3
import argparse
import base64
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


PORT_NAMES = (
    "NATIVE_CONTROL_PORT_1", "NATIVE_CDP_PORT_1",
    "NATIVE_CONTROL_PORT_2", "NATIVE_CDP_PORT_2",
    "NATIVE_CONTROL_PORT_3", "NATIVE_CDP_PORT_3",
)
PUBLIC_HOST = "cdp-ml110.cartforge.net"


def render_template(template, ports):
    placeholders = re.findall(r"\$\{(NATIVE_[A-Z0-9_]+)\}", template)
    if set(placeholders) != set(PORT_NAMES) or len(placeholders) != len(PORT_NAMES):
        raise ValueError("Expected exactly the six NATIVE_* port placeholders")
    if set(ports) != set(PORT_NAMES):
        raise ValueError("All six ports must be supplied, with no extra keys")
    rendered = template
    for name in PORT_NAMES:
        port = ports[name]
        if isinstance(port, bool) or not re.fullmatch(r"[1-9][0-9]{0,4}", str(port)):
            raise ValueError("Invalid port for " + name)
        if not 1 <= int(port) <= 65535:
            raise ValueError("Port out of range for " + name)
        rendered = rendered.replace("${" + name + "}", str(port))
    if "NATIVE_" in rendered:
        raise ValueError("Unresolved native placeholder")
    return rendered


def recv_exact(sock, length):
    result = b""
    while len(result) < length:
        chunk = sock.recv(length - len(result))
        if not chunk:
            raise ConnectionError("WebSocket closed before frame completed")
        result += chunk
    return result


def read_frame(sock):
    first, second = recv_exact(sock, 2)
    length = second & 127
    if length == 126:
        length = struct.unpack("!H", recv_exact(sock, 2))[0]
    elif length == 127:
        length = struct.unpack("!Q", recv_exact(sock, 8))[0]
    if length > 65536:
        raise ValueError("Synthetic frame unexpectedly large")
    mask = recv_exact(sock, 4) if second & 128 else None
    payload = recv_exact(sock, length)
    if mask:
        payload = bytes(value ^ mask[i % 4] for i, value in enumerate(payload))
    return first & 15, payload


def send_frame(sock, opcode, payload):
    length = len(payload)
    header = bytes([128 | opcode, length]) if length < 126 else bytes([128 | opcode, 126]) + struct.pack("!H", length)
    sock.sendall(header + payload)


def fixture_handler(worker, role, requests):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def do_GET(self):
            self.handle_request()

        def do_POST(self):
            self.handle_request()

        def handle_request(self):
            self.connection.settimeout(3)
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            request = {
                "worker": worker, "role": role, "path": self.path,
                "method": self.command, "host": self.headers.get("Host"),
                "upgrade": self.headers.get("Upgrade"),
                "connection": self.headers.get("Connection"),
                "accept_encoding": self.headers.get("Accept-Encoding", ""),
                "body_length": len(body),
                "body_sha256": hashlib.sha256(body).hexdigest(),
            }
            requests.append(request)
            if self.headers.get("Upgrade", "").lower() == "websocket":
                key = self.headers["Sec-WebSocket-Key"]
                accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
                self.send_response(101)
                self.send_header("Upgrade", "websocket")
                self.send_header("Connection", "Upgrade")
                self.send_header("Sec-WebSocket-Accept", accept)
                self.end_headers()
                self.wfile.flush()
                try:
                    while True:
                        opcode, payload = read_frame(self.connection)
                        if opcode == 8:
                            send_frame(self.connection, 8, payload)
                            break
                        send_frame(self.connection, opcode, ("worker-%d:" % worker).encode() + payload)
                except (ConnectionError, OSError):
                    pass
                self.close_connection = True
                return
            response = dict(request)
            if role == "cdp":
                host = self.headers["Host"]
                response.update({
                    "webSocketDebuggerUrl": "ws://" + host + "/devtools/browser/synthetic-%d" % worker,
                    "pageWebSocketDebuggerUrl": "ws://" + host + "/devtools/page/synthetic-%d" % worker,
                    "devtoolsFrontendUrl": "http://" + host + "/devtools/inspector.html",
                    "defaultWebSocketUrl": "ws://" + host + "/",
                    "defaultHttpUrl": "http://" + host + "/",
                    "unrelatedUrl": "http://unrelated.invalid/unchanged",
                })
            elif body:
                response["marker"] = json.loads(body)["marker"]
            encoded = json.dumps(response).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    return Handler


def make_config(prefix, listen_port, include_path):
    # maps 同 root route 只屬既有 server fixture，唔會寫入 production include。
    return '''worker_processes 1;
daemon off;
master_process off;
pid "%(prefix)s/nginx.pid";
error_log "%(prefix)s/error.log" notice;
events { worker_connections 64; }
http {
    access_log off;
    client_body_temp_path "%(prefix)s/client-body";
    proxy_temp_path "%(prefix)s/proxy-temp";
    map $http_x_forwarded_proto $cdp_ws_scheme { default ws; https wss; }
    map $http_x_forwarded_proto $cdp_http_scheme { default http; https https; }
    map $http_x_forwarded_proto $cdp_pub_host {
        default $http_host;
        https cdp-ml110.cartforge.net;
    }
    server {
        listen 127.0.0.1:%(port)s;
        server_name _;
        include "%(include)s";
        location / {
            default_type application/json;
            return 200 '{"fixture":"original-root"}';
        }
    }
}
''' % {"prefix": prefix, "port": listen_port, "include": include_path}


def run(template_path, nginx, evidence):
    started = time.monotonic()
    prefix = None
    process = None
    servers = []
    threads = []
    ports = []
    requests = []

    def check(name, condition, detail=None):
        result = {"name": name, "passed": bool(condition)}
        if detail is not None:
            result["detail"] = detail
        evidence["checks"].append(result)
        if not condition:
            raise AssertionError(name + (": " + str(detail) if detail is not None else ""))

    def rejects(name, template, values):
        try:
            render_template(template, values)
        except ValueError:
            check(name, True)
        else:
            check(name, False)

    def command(args, **kwargs):
        result = subprocess.run(args, capture_output=True, text=True, timeout=5, **kwargs)
        evidence["commands"].append({"argv": args, "returncode": result.returncode, "stdout": result.stdout, "stderr": result.stderr})
        check("command: " + " ".join(args), result.returncode == 0)
        return result

    def request_http(path, host, forwarded=None, method="GET", body=None):
        connection = http.client.HTTPConnection("127.0.0.1", ports[-1], timeout=3)
        headers = {"Host": host, "Accept-Encoding": "gzip"}
        if forwarded:
            headers["X-Forwarded-Proto"] = forwarded
        if body is not None:
            headers["Content-Type"] = "application/json"
        try:
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            raw = response.read()
            check(method + " " + path + " returns 200", response.status == 200, {"status": response.status})
            return json.loads(raw)
        finally:
            connection.close()

    def deadline(_signum, _frame):
        raise TimeoutError("50s test deadline reached; remaining 10s reserved for cleanup")

    previous_alarm = signal.signal(signal.SIGALRM, deadline)
    signal.alarm(50)
    try:
        template = template_path.read_text()
        synthetic_ports = dict(zip(PORT_NAMES, (31001, 31002, 31003, 31004, 31005, 31006)))
        rendered = render_template(template, synthetic_ports)
        check("all port placeholders replaced", "NATIVE_" not in rendered)
        for variable in ("$cdp_ws_scheme", "$cdp_http_scheme", "$cdp_pub_host", "$http_upgrade"):
            check("nginx variable preserved: " + variable, variable in rendered)
        for invalid in (0, -1, 65536, True, None, "", "01", "9222 ", " 9222", "1.0", "9222; return 200", "${NATIVE_CDP_PORT_1}"):
            for key in PORT_NAMES:
                rejects("reject invalid port %s=%r" % (key, invalid), template, {**synthetic_ports, key: invalid})
        rejects("reject missing port value", template, {key: value for key, value in synthetic_ports.items() if key != PORT_NAMES[0]})
        rejects("reject extra port value", template, {**synthetic_ports, "OTHER": 12345})
        rejects("reject unresolved placeholder", template + "\n${NATIVE_UNKNOWN_PORT}\n", synthetic_ports)
        rejects("reject bare unresolved placeholder", template + "\n$NATIVE_UNKNOWN_PORT\n", synthetic_ports)
        rejects("reject omitted placeholder", template.replace("${NATIVE_CDP_PORT_1}", "9222"), synthetic_ports)
        rejects("reject duplicated placeholder", template + "\n${NATIVE_CDP_PORT_1}\n", synthetic_ports)

        import websocket

        prefix = Path(tempfile.mkdtemp(prefix="native-relay-probe."))
        evidence["prefix"] = str(prefix)
        port_values = {}
        for worker in (1, 2, 3):
            for role in ("control", "cdp"):
                server = ThreadingHTTPServer(("127.0.0.1", 0), fixture_handler(worker, role, requests))
                server.daemon_threads = True
                servers.append(server)
                port = server.server_address[1]
                ports.append(port)
                port_values["NATIVE_%s_PORT_%d" % (role.upper(), worker)] = port
                thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
                threads.append(thread)
                thread.start()
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            ports.append(reservation.getsockname()[1])
        check("all listeners use distinct high ports", len(set(ports)) == 7 and all(port > 1024 for port in ports), ports)
        include_path = prefix / "locations.conf"
        include_path.write_text(render_template(template, port_values))
        config_path = prefix / "nginx.conf"
        config_path.write_text(make_config(prefix, ports[-1], include_path))
        args = [nginx, "-p", str(prefix) + "/", "-c", str(config_path)]
        command(args + ["-t"])
        # 獨立前景 process，唔使用會影響其他 nginx 嘅 reload／stop 命令。
        with (prefix / "process.log").open("w") as log:
            process = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        evidence["commands"].append({"argv": args, "pid": process.pid})
        until = time.monotonic() + 3
        while True:
            if process.poll() is not None:
                raise RuntimeError("isolated nginx exited during startup")
            with socket.socket() as probe:
                probe.settimeout(0.1)
                if probe.connect_ex(("127.0.0.1", ports[-1])) == 0:
                    break
            if time.monotonic() >= until:
                raise TimeoutError("isolated nginx did not start")
            time.sleep(0.025)

        for worker in (1, 2, 3):
            base = "/native/%d/" % worker
            modes = (
                ("public", PUBLIC_HOST, "https", "wss", "https", PUBLIC_HOST),
                ("cf-localhost", "localhost", "https", "wss", "https", PUBLIC_HOST),
                ("cf-untrusted-host", "untrusted.invalid:9999", "https", "wss", "https", PUBLIC_HOST),
                ("operator", "127.0.0.1:%d" % ports[-1], None, "ws", "http", "127.0.0.1:%d" % ports[-1]),
            )
            for mode, host, forwarded, ws_scheme, http_scheme, expected_host in modes:
                for suffix in ("json/version", "json/list?synthetic=1", ""):
                    result = request_http(base + suffix, host, forwarded)
                    label = "worker %d %s %s" % (worker, mode, suffix or "default-root")
                    check(label + " strips exact prefix", result["path"] == "/" + suffix, result["path"])
                    check(label + " reaches correct CDP", result["worker"] == worker and result["role"] == "cdp")
                    check(label + " upstream Host localhost", result["host"] == "localhost")
                    check(label + " clears Accept-Encoding", result["accept_encoding"] == "")
                    ws_base = ws_scheme + "://" + expected_host + base
                    http_base = http_scheme + "://" + expected_host + base
                    check(label + " rewrites browser WebSocket URL", result["webSocketDebuggerUrl"] == ws_base + "devtools/browser/synthetic-%d" % worker)
                    check(label + " rewrites multiple WebSocket URLs", result["pageWebSocketDebuggerUrl"] == ws_base + "devtools/page/synthetic-%d" % worker)
                    check(label + " rewrites HTTP URL", result["devtoolsFrontendUrl"] == http_base + "devtools/inspector.html")
                    check(label + " default suffix has one slash", result["defaultWebSocketUrl"] == ws_base and result["defaultHttpUrl"] == http_base)
                    check(label + " leaves unrelated host alone", result["unrelatedUrl"] == "http://unrelated.invalid/unchanged")

            for suffix in ("", "health?synthetic=1", "profile/load"):
                body = json.dumps({"marker": "worker-%d" % worker, "padding": "x" * (1024 * 1024 + 1) if suffix else ""}).encode()
                before = len(requests)
                result = request_http(base + "control/" + suffix, "localhost", "https", method="POST", body=body)
                label = "worker %d control %s" % (worker, suffix or "default-root")
                check(label + " beats CDP prefix", result["role"] == "control" and result["worker"] == worker)
                check(label + " strips control prefix", result["path"] == "/" + suffix)
                check(label + " preserves POST", result["method"] == "POST")
                check(label + " preserves JSON body (%d bytes)" % len(body), result["marker"] == "worker-%d" % worker and result["body_sha256"] == hashlib.sha256(body).hexdigest() and result["body_length"] == len(body))
                check(label + " never visits CDP upstream", len(requests) == before + 1 and requests[-1]["role"] == "control")

            for host, forwarded in (("localhost", "https"), ("127.0.0.1:%d" % ports[-1], None)):
                path = base + "devtools/page/synthetic-%d?echo=1" % worker
                headers = ["X-Forwarded-Proto: " + forwarded] if forwarded else []
                ws = websocket.create_connection("ws://127.0.0.1:%d%s" % (ports[-1], path), host=host, header=headers, timeout=3, http_no_proxy=["127.0.0.1"])
                try:
                    ws.send("synthetic-echo")
                    check("worker %d real WebSocket echo (%s)" % (worker, forwarded or "operator"), ws.recv() == "worker-%d:synthetic-echo" % worker)
                    request = requests[-1]
                    check("worker %d WebSocket routing and headers" % worker, request["role"] == "cdp" and request["worker"] == worker and request["path"] == "/devtools/page/synthetic-%d?echo=1" % worker and request["host"] == "localhost" and request["upgrade"].lower() == "websocket" and request["connection"].lower() == "upgrade")
                finally:
                    ws.close(timeout=1)

        for path in ("/", "/json/version", "/unmatched", "/native/4/json/version", "/native/10/json/version"):
            before = len(requests)
            result = request_http(path, "localhost", "https")
            check("original root retained for " + path, result == {"fixture": "original-root"} and len(requests) == before)
        evidence["status"] = "passed"
    except Exception as exc:
        evidence["status"] = "failed"
        evidence["error"] = type(exc).__name__ + ": " + str(exc)
    finally:
        signal.alarm(0)
        cleanup = {"nginx_reaped": True, "listeners_closed": [], "fixture_threads_stopped": True}
        if process is not None:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)
            cleanup["nginx_pid"] = process.pid
            cleanup["nginx_returncode"] = process.returncode
            try:
                os.kill(process.pid, 0)
                cleanup["nginx_reaped"] = False
            except ProcessLookupError:
                pass
        for server in servers:
            server.shutdown()
            server.server_close()
        for thread in threads:
            thread.join(timeout=0.2)
        cleanup["fixture_threads_stopped"] = all(not thread.is_alive() for thread in threads)
        for port in ports:
            with socket.socket() as probe:
                probe.settimeout(0.1)
                cleanup["listeners_closed"].append({"port": port, "closed": probe.connect_ex(("127.0.0.1", port)) != 0})
        if prefix is not None:
            for filename in ("error.log", "process.log"):
                log = prefix / filename
                evidence[filename] = log.read_text() if log.exists() else ""
            shutil.rmtree(prefix)
            cleanup["prefix_removed"] = not prefix.exists()
        cleanup["passed"] = cleanup["nginx_reaped"] and cleanup["fixture_threads_stopped"] and all(item["closed"] for item in cleanup["listeners_closed"]) and cleanup.get("prefix_removed", True)
        evidence["cleanup"] = cleanup
        evidence["elapsed_seconds"] = round(time.monotonic() - started, 3)
        if not cleanup["passed"] or evidence["elapsed_seconds"] >= 60:
            evidence["status"] = "failed"
            evidence.setdefault("error", "Cleanup failed or exceeded 60s total deadline")
        signal.signal(signal.SIGALRM, previous_alarm)


def main():
    parser = argparse.ArgumentParser(description='以獨立 nginx 驗證 native relay 路由')
    parser.add_argument("--template", type=Path, default=Path(__file__).resolve().parents[1] / "systemd/native-cdp-locations.conf.in")
    parser.add_argument("--nginx", default="/usr/sbin/nginx")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    evidence = {"invocation": sys.argv, "commands": [], "checks": [], "status": "not-run"}
    run(args.template, args.nginx, evidence)
    args.evidence.write_text(json.dumps(evidence, indent=2) + "\n")
    passed = sum(check["passed"] for check in evidence["checks"])
    print(json.dumps({"status": evidence["status"], "checks_passed": passed, "checks_total": len(evidence["checks"]), "cleanup": evidence["cleanup"], "elapsed_seconds": evidence["elapsed_seconds"], "error": evidence.get("error"), "evidence": str(args.evidence)}))
    return 0 if evidence["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
