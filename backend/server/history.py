"""Lịch sử hội thoại phía server, lưu trong SQLite (`history.db`).

Server là nguồn lưu trữ duy nhất cho tin nhắn (client chỉ giữ bản trong RAM của phiên hiện tại): mỗi tin
đã định tuyến — kể cả tin gửi khi người nhận đang offline — được ghi lại và gửi lại ngay sau khi xác thực.
File vẫn đi P2P; server chỉ lưu thẻ mô tả (tên, kích thước, SHA-256), không lưu byte.

Mỗi tin là một dòng: vài cột để lọc / sắp xếp (người gửi, nơi nhận, giờ, đã ghim) + toàn bộ bản ghi dạng
JSON. Sửa một tin (cảm xúc, thu hồi, ghim) chỉ ghi lại đúng dòng đó, khác với bản cũ phải ghi lại cả file
JSON. WAL + `synchronous=NORMAL`: mỗi lần ghi là một giao dịch nhỏ, mất điện không làm hỏng cơ sở dữ liệu.

Lần đầu chạy, nếu còn `history.json` của phiên bản cũ thì tự chuyển sang rồi đổi tên file cũ thành
`history.json.migrated`.
"""
import json
import logging
import os
import sqlite3

log = logging.getLogger("collabnet.history")

MAX_REPLAY = 300                 # số tin tối đa gửi lại cho một người khi đăng nhập
MAX_REPLAY_BYTES = 512 * 1024    # chặn payload HISTORY quá lớn (một thông điệp JSON tối đa 1 MB)
DB_NAME = "history.db"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    seq    INTEGER PRIMARY KEY AUTOINCREMENT,   -- thứ tự server nhận tin
    id     TEXT NOT NULL UNIQUE,
    ts     REAL NOT NULL,
    frm    TEXT NOT NULL,
    dest   TEXT NOT NULL,                       -- "*", "#nhóm" hoặc tên người nhận
    pinned INTEGER NOT NULL DEFAULT 0,
    data   TEXT NOT NULL                        -- toàn bộ bản ghi (JSON)
);
CREATE INDEX IF NOT EXISTS messages_dest ON messages(dest, seq);
CREATE INDEX IF NOT EXISTS messages_frm ON messages(frm, seq);
CREATE INDEX IF NOT EXISTS messages_pinned ON messages(pinned) WHERE pinned = 1;
"""


class HistoryStore:
    """Kho lịch sử tin nhắn trên SQLite. `get` trả về một bản sao: sửa xong thì gọi `update(rec)` để lưu."""

    def __init__(self, data_dir):
        self.path = os.path.join(data_dir, DB_NAME)
        self.db = sqlite3.connect(self.path, isolation_level=None)   # autocommit: mỗi câu lệnh là một giao dịch
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(_SCHEMA)
        self._migrate_json(os.path.join(data_dir, "history.json"))

    def _migrate_json(self, path):
        if not os.path.exists(path):
            return
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, ValueError):
            data = []
        recs = [r for r in data if isinstance(r, dict) and r.get("id") and r.get("from") and r.get("to")] \
            if isinstance(data, list) else []
        self.db.execute("BEGIN")
        try:
            for rec in recs:
                self._insert(rec, ignore=True)
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise
        os.replace(path, path + ".migrated")
        log.info("migrated %d messages from %s into %s", len(recs), path, self.path)

    @staticmethod
    def _row(rec):
        try:
            ts = float(rec.get("ts") or 0)
        except (TypeError, ValueError):
            ts = 0.0
        return (str(rec["id"]), ts, str(rec["from"]), str(rec["to"]), 1 if rec.get("pinned") else 0,
                json.dumps(rec, ensure_ascii=False))

    def _insert(self, rec, ignore=False):
        verb = "INSERT OR IGNORE" if ignore else "INSERT"
        self.db.execute(f"{verb} INTO messages (id, ts, frm, dest, pinned, data) VALUES (?, ?, ?, ?, ?, ?)",
                        self._row(rec))

    def add(self, rec: dict):
        """Ghi một tin đã định tuyến xong."""
        self._insert(rec)

    def get(self, rid) -> dict | None:
        row = self.db.execute("SELECT data FROM messages WHERE id = ?", (str(rid),)).fetchone()
        return json.loads(row[0]) if row else None

    def update(self, rec: dict):
        """Lưu lại một bản ghi vừa sửa (cảm xúc, thu hồi, ghim)."""
        _, ts, _, _, pinned, data = self._row(rec)
        self.db.execute("UPDATE messages SET pinned = ?, data = ? WHERE id = ?", (pinned, data, str(rec["id"])))

    def pinned(self) -> list[dict]:
        """Mọi tin đang được ghim (server lọc tiếp theo cuộc trò chuyện)."""
        return [json.loads(r[0]) for r in self.db.execute("SELECT data FROM messages WHERE pinned = 1")]

    def count(self) -> int:
        return self.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]

    def for_user(self, user: str, since: float = 0.0, groups: set | None = None) -> list[dict]:
        """Tin chung, tin nhóm của `user`, tin `user` đã gửi và tin gửi riêng cho `user` — cũ nhất trước.

        `since` là thời điểm tài khoản được tạo: tin CHUNG cũ hơn mốc đó không được trả lại, để tài khoản mới
        đăng ký không nhận được hội thoại chung đã diễn ra trước khi nó tồn tại. Tin riêng không cần lọc vì
        chúng chỉ có thể phát sinh sau khi tài khoản đã tồn tại. Giới hạn cả số tin lẫn dung lượng.
        """
        groups = sorted(groups or ())
        marks = ",".join("?" * len(groups))
        # Tin nhóm chỉ trả lại khi `user` còn là thành viên (kể cả tin chính họ gửi trước khi rời nhóm).
        where = "(dest = '*' AND ts >= ?) OR (dest != '*' AND dest NOT LIKE '#%' AND (frm = ? OR dest = ?))"
        if groups:
            where += f" OR dest IN ({marks})"
        rows = self.db.execute(f"SELECT data FROM messages WHERE {where} ORDER BY seq DESC LIMIT ?",
                               (since or 0.0, user, user, *groups, MAX_REPLAY))
        picked, total = [], 0
        for (data,) in rows:
            total += len(data) + 32
            if picked and total > MAX_REPLAY_BYTES:
                break
            picked.append(json.loads(data))
        picked.reverse()
        return picked

    def close(self):
        self.db.close()
