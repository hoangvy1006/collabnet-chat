"""Chạy thử CollabNet bằng một lệnh: server + vài client đã đăng nhập sẵn, mở luôn trình duyệt.

    python demo.py                      # alice, bob, carol — mỗi người một tab
    python demo.py --users an,binh      # tên khác
    python demo.py --no-browser         # chỉ in địa chỉ
    python demo.py --lang en            # giao diện tiếng Anh

Dữ liệu demo nằm trong một thư mục tạm riêng và bị xoá khi thoát (Ctrl+C), nên không đụng tới tài khoản
hay lịch sử thật trong backend/server_data. Mọi tiến trình con được dừng khi thoát.
"""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import webbrowser

ROOT = os.path.dirname(os.path.abspath(__file__))
BACKEND = os.path.join(ROOT, "backend")
PASSWORD = "demo-password"


def free_port(kind=socket.SOCK_STREAM):
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def call(port, path, body=None, timeout=10):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"X-Requested-With": "collabnet", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read() or b"{}")


def wait_http(port, deadline):
    while time.time() < deadline:
        try:
            call(port, "/api/state", timeout=1)
            return True
        except OSError:
            time.sleep(0.2)
    return False


def main():
    ap = argparse.ArgumentParser(description="Chạy thử CollabNet: server + client đã đăng nhập sẵn")
    ap.add_argument("--users", default="alice,bob,carol", help="danh sách tên, cách nhau bởi dấu phẩy")
    ap.add_argument("--ui-port", type=int, default=8080, help="cổng giao diện của client đầu tiên (các client sau +1)")
    ap.add_argument("--no-browser", action="store_true", help="không tự mở trình duyệt")
    ap.add_argument("--lang", choices=["vi", "en"], default=None, help="ngôn ngữ giao diện khi mở trình duyệt")
    ap.add_argument("--keep-data", action="store_true", help="giữ lại thư mục dữ liệu demo khi thoát")
    args = ap.parse_args()

    users = [u.strip() for u in args.users.split(",") if u.strip()]
    data = tempfile.mkdtemp(prefix="collabnet-demo-")
    server_port = free_port(socket.SOCK_DGRAM)
    procs = []
    py = sys.executable
    try:
        procs.append(subprocess.Popen([py, "-m", "server.server", "--host", "127.0.0.1", "--port", str(server_port),
                                       "--data-dir", os.path.join(data, "server"), "--no-beacon"], cwd=BACKEND))
        ports = []
        for i, user in enumerate(users):
            port = args.ui_port + i
            ports.append(port)
            procs.append(subprocess.Popen([py, "-m", "client.main", "--ui-port", str(port),
                                           "--server", f"127.0.0.1:{server_port}",
                                           "--state-dir", os.path.join(data, user)], cwd=BACKEND))
        deadline = time.time() + 20
        for user, port in zip(users, ports, strict=True):
            if not wait_http(port, deadline):
                raise SystemExit(f"client UI on port {port} did not start (is the port already in use?)")
            for _attempt in range(20):
                try:
                    call(port, "/api/login", {"server": f"127.0.0.1:{server_port}", "user": user, "pass": PASSWORD})
                    break
                except OSError:
                    time.sleep(0.3)                    # server có thể chưa nghe kịp
            else:
                raise SystemExit(f"{user} could not sign in")
        print(f"\nCollabNet demo is running (server 127.0.0.1:{server_port}, data in {data})")
        for user, port in zip(users, ports, strict=True):
            url = f"http://127.0.0.1:{port}/" + (f"?lang={urllib.parse.quote(args.lang)}" if args.lang else "")
            print(f"  {user:<10} {url}")
            if not args.no_browser:
                webbrowser.open_new_tab(url)
        print("\nPress Ctrl+C to stop.")
        while all(p.poll() is None for p in procs):
            time.sleep(0.5)
        print("a process exited unexpectedly; stopping the demo")
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()
        if not args.keep_data:
            shutil.rmtree(data, ignore_errors=True)


if __name__ == "__main__":
    main()
