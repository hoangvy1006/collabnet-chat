"""Đóng gói server và client thành file chạy độc lập bằng PyInstaller (không cần cài Python).

    pip install pyinstaller
    python packaging/build.py            # kết quả: dist/collabnet-server[.exe], dist/collabnet-client[.exe]
"""
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SEP = ";" if os.name == "nt" else ":"


def build(name, entry, extra=()):
    cmd = [sys.executable, "-m", "PyInstaller", "--noconfirm", "--clean", "--onefile", "--name", name,
           "--paths", os.path.join(ROOT, "backend"), "--distpath", os.path.join(ROOT, "dist"),
           "--workpath", os.path.join(ROOT, "build"), "--specpath", os.path.join(ROOT, "build"),
           *extra, os.path.join(ROOT, "packaging", entry)]
    subprocess.check_call(cmd)


if __name__ == "__main__":
    build("collabnet-server", "collabnet_server.py", ["--hidden-import", "server.server"])
    build("collabnet-client", "collabnet_client.py",
          ["--hidden-import", "client.main", "--add-data", f"{os.path.join(ROOT, 'frontend')}{SEP}frontend"])
