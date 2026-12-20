"""Lịch sử hội thoại phía server: người dùng đăng xuất / tắt máy rồi vào lại vẫn còn các đoạn chat cũ.

Server là nguồn lưu trữ duy nhất cho tin nhắn (client chỉ giữ bản trong RAM của phiên hiện tại): mỗi tin
đã định tuyến — kể cả tin gửi khi người nhận đang offline — được ghi vào `history.json` và gửi lại ngay
sau khi xác thực. File vẫn đi P2P; server chỉ lưu thẻ mô tả (tên, kích thước, SHA-256), không lưu byte.

Ghi đĩa được gom lại (debounce 1 giây) nên một đợt chat nhanh không tạo ra hàng loạt lần ghi, và luôn ghi
nguyên tử (`atomic_write_json`) để mất điện giữa chừng không làm hỏng file.
"""
import json
import logging

from common.fsutil import atomic_write_json

log = logging.getLogger("collabnet.history")

MAX_RECORDS = 4000               # tổng số tin giữ lại trên đĩa (cũ nhất bị bỏ khi vượt)
MAX_REPLAY = 300                 # số tin tối đa gửi lại cho một người khi đăng nhập
MAX_REPLAY_BYTES = 512 * 1024    # chặn payload HISTORY quá lớn (một thông điệp JSON tối đa 1 MB)


class HistoryStore:
    """Kho lịch sử tin nhắn: nạp một lần khi server khởi động, thêm dần khi có tin mới, ghi đĩa có debounce."""

    def __init__(self, path, loop):
        self.path, self.loop = path, loop
        self.records: list[dict] = []
        self.by_id: dict[str, dict] = {}       # id -> bản ghi (trả lời, thả cảm xúc, thu hồi, ghim tra theo id)
        self._save_handle = None
        self._load()
        self.by_id = {str(r["id"]): r for r in self.records}

    def _load(self):
        try:
            with open(self.path, encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, ValueError):
            return                        # chưa có file (lần chạy đầu) hoặc file hỏng: bắt đầu với lịch sử rỗng
        if isinstance(data, list):
            self.records = [r for r in data
                            if isinstance(r, dict) and r.get("id") and r.get("from") and r.get("to")]

    def add(self, rec: dict):
        """Ghi một tin đã định tuyến xong; việc ghi đĩa diễn ra sau (gom nhiều tin vào một lần ghi)."""
        self.records.append(rec)
        self.by_id[str(rec["id"])] = rec
        if len(self.records) > MAX_RECORDS:
            for old in self.records[:len(self.records) - MAX_RECORDS]:
                self.by_id.pop(str(old["id"]), None)
            del self.records[:len(self.records) - MAX_RECORDS]
        self.touch()

    def get(self, rid) -> dict | None:
        return self.by_id.get(str(rid))

    def touch(self):
        """Bản ghi vừa bị sửa tại chỗ (cảm xúc, thu hồi, ghim): hẹn một lần ghi đĩa."""
        if self._save_handle is None:
            self._save_handle = self.loop.call_later(1.0, self.save)

    def for_user(self, user: str, since: float = 0.0, groups: set | None = None) -> list[dict]:
        """Tin chung, tin `user` đã gửi và tin gửi riêng cho `user` — cũ nhất trước, giới hạn số lượng/dung lượng.

        `since` là thời điểm tài khoản được tạo: tin CHUNG cũ hơn mốc đó không được trả lại, để tài khoản mới
        đăng ký không nhận được hội thoại chung đã diễn ra trước khi nó tồn tại. Tin riêng không cần lọc vì
        chúng chỉ có thể phát sinh sau khi tài khoản đã tồn tại.
        """
        picked, total = [], 0
        for rec in reversed(self.records):
            if rec.get("to") == "*":
                if since:
                    try:
                        if float(rec.get("ts") or 0) < since:
                            continue
                    except (TypeError, ValueError):
                        continue                          # mốc giờ hỏng: bỏ qua cho an toàn
            elif str(rec.get("to", "")).startswith("#"):
                if rec.get("to") not in groups:
                    continue
            elif rec.get("from") != user and rec.get("to") != user:
                continue
            total += len(rec.get("text") or "") + len(rec.get("name") or "") + 128
            total += sum(len(u) + 6 for us in (rec.get("reactions") or {}).values() for u in us)
            total += len((rec.get("rq") or {}).get("text") or "")
            if picked and (total > MAX_REPLAY_BYTES or len(picked) >= MAX_REPLAY):
                break
            picked.append(rec)
        picked.reverse()
        return picked

    def save(self):
        if self._save_handle is not None:
            self._save_handle.cancel()
            self._save_handle = None
        try:
            atomic_write_json(self.path, self.records)
        except OSError:
            log.exception("cannot write chat history to %s", self.path)

    def close(self):
        self.save()
