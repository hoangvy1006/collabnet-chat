"""Điểm vào cho bản đóng gói (PyInstaller) của client CollabNet. Mở bằng double-click thì tự bật trình duyệt."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "backend"))
from client.main import main  # noqa: E402

if __name__ == "__main__":
    main()
