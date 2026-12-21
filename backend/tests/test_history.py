"""Kiểm thử kho lịch sử SQLite: lọc theo người dùng / nhóm / thời điểm tạo tài khoản, sửa tại chỗ,
tin đã ghim, giới hạn số tin gửi lại và tự chuyển dữ liệu từ history.json của phiên bản cũ.
"""
import json
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from server import history as hmod
from server.history import HistoryStore


def rec(i, frm, to, ts=None, **kw):
    return {"id": f"m{i}", "from": frm, "to": to, "text": f"tin {i}", "ts": ts if ts is not None else float(i), **kw}


class HistoryStoreTests(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.h = HistoryStore(self.dir)

    def tearDown(self):
        self.h.close()

    def test_visibility(self):
        self.h.add(rec(1, "alice", "*", ts=10))           # tin chung trước khi carol có tài khoản
        self.h.add(rec(2, "alice", "*", ts=50))
        self.h.add(rec(3, "alice", "bob"))                 # tin riêng alice -> bob
        self.h.add(rec(4, "bob", "#g1"))                   # nhóm g1
        self.h.add(rec(5, "carol", "#g2"))                 # nhóm g2 (carol đã rời)
        ids = lambda items: [r["id"] for r in items]
        self.assertEqual(ids(self.h.for_user("bob", 0, {"#g1"})), ["m1", "m2", "m3", "m4"])
        self.assertEqual(ids(self.h.for_user("carol", 20, set())), ["m2"])
        self.assertEqual(ids(self.h.for_user("alice", 0, set())), ["m1", "m2", "m3"])

    def test_update_pinned_and_duplicates(self):
        self.h.add(rec(1, "alice", "bob"))
        r = self.h.get("m1")
        r["pinned"] = {"by": "bob", "ts": 1.0}
        r["reactions"] = {"❤️": ["bob"]}
        self.h.update(r)
        self.assertEqual(self.h.get("m1")["reactions"], {"❤️": ["bob"]})
        self.assertEqual([p["id"] for p in self.h.pinned()], ["m1"])
        r.pop("pinned")
        self.h.update(r)
        self.assertEqual(self.h.pinned(), [])
        with self.assertRaises(sqlite3.IntegrityError):
            self.h.add(rec(1, "alice", "bob"))             # id trùng bị cơ sở dữ liệu từ chối
        self.assertIsNone(self.h.get("không-có"))

    def test_replay_limits(self):
        for i in range(hmod.MAX_REPLAY + 50):
            self.h.add(rec(i, "alice", "*"))
        got = self.h.for_user("bob")
        self.assertEqual(len(got), hmod.MAX_REPLAY)
        self.assertEqual(got[-1]["id"], f"m{hmod.MAX_REPLAY + 49}")   # giữ phần MỚI nhất, cũ nhất đứng trước
        self.assertEqual(self.h.count(), hmod.MAX_REPLAY + 50)        # không còn giới hạn tổng số tin lưu

    def test_survives_restart_and_migrates_json(self):
        self.h.add(rec(1, "alice", "*"))
        self.h.close()
        legacy = [rec(2, "bob", "*"), rec(1, "alice", "*"), {"rác": True}]
        with open(os.path.join(self.dir, "history.json"), "w", encoding="utf-8") as fh:
            json.dump(legacy, fh)
        self.h = HistoryStore(self.dir)
        self.assertEqual(sorted(r["id"] for r in self.h.for_user("x")), ["m1", "m2"])
        self.assertFalse(os.path.exists(os.path.join(self.dir, "history.json")))
        self.assertTrue(os.path.exists(os.path.join(self.dir, "history.json.migrated")))


if __name__ == "__main__":
    unittest.main()
