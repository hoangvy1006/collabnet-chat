"""Kiểm tra nhanh một bản đóng gói: chạy server + hai client, đăng nhập, gửi tin nhắn riêng mã hoá đầu cuối.

    python packaging/smoke_test.py dist/collabnet-server dist/collabnet-client

Thoát với mã khác 0 nếu bất kỳ bước nào hỏng. Chỉ dùng thư viện chuẩn để chạy được trên máy CI chưa cài gì.
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request


def free_port(kind):
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def call(port, path, body=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"X-Requested-With": "collabnet", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read()


def wait_for(fn, what, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            out = fn()
            if out:
                return out
        except OSError:
            pass
        time.sleep(0.3)
    raise SystemExit(f"timed out waiting for {what}")


def main():
    server_exe, client_exe = (os.path.abspath(p) for p in sys.argv[1:3])
    tmp = tempfile.mkdtemp(prefix="collabnet-smoke-")
    sport = free_port(socket.SOCK_DGRAM)
    procs = [subprocess.Popen([server_exe, "--host", "127.0.0.1", "--port", str(sport), "--no-beacon"], cwd=tmp)]
    try:
        ports = []
        for name in ("alice", "bob"):
            p = free_port(socket.SOCK_STREAM)
            ports.append(p)
            procs.append(subprocess.Popen([client_exe, "--ui-port", str(p), "--server", f"127.0.0.1:{sport}",
                                           "--state-dir", os.path.join(tmp, name)], cwd=tmp))
        for p in ports:
            wait_for(lambda p=p: call(p, "/api/state"), f"client UI on {p}")
        page = call(ports[0], "/").decode()
        assert "i18n.js" in page and "app.js" in page, "web UI was not bundled"
        for p, name in zip(ports, ("alice", "bob"), strict=True):
            wait_for(lambda p=p, name=name: call(p, "/api/login", {"server": f"127.0.0.1:{sport}", "user": name,
                                                                  "pass": "smoke-test"}), f"{name} login")
        wait_for(lambda: json.loads(call(ports[0], "/api/state"))["e2e"]["peers"].get("bob"), "bob's E2E key")
        call(ports[0], "/api/send", {"to": "bob", "text": "smoke test"})

        def got():
            hist = json.loads(call(ports[1], "/api/state"))["history"]
            return [m for m in hist if m.get("text") == "smoke test" and m.get("e2e")]
        wait_for(got, "end-to-end encrypted message at bob")
        print("smoke test passed: server, two clients, web UI and an end-to-end encrypted message")
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
