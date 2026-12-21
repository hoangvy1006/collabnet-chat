"""Điểm vào cho bản đóng gói (PyInstaller) của server CollabNet."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "backend"))
from server.server import main  # noqa: E402

if __name__ == "__main__":
    main()
