"""Kiểm thử mã hoá đầu cuối (E2E) cho tin nhắn riêng.

Điều cần chứng minh: server chuyển và lưu tin riêng nhưng KHÔNG đọc được nội dung (kể cả đoạn trích khi
trả lời), hai người trong cuộc vẫn đọc được — cả lúc online, lúc nhận tin offline và sau khi đăng nhập lại;
server sửa bản mã thì bị phát hiện; khoá của một người đổi thì người kia được cảnh báo.
"""
import json
import os
import shutil
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import e2e

from tests.test_e2e import E2EBase

SECRET = "mật khẩu wifi là hoa-sen-2026"


class E2EEncryptionTests(E2EBase):

    def _server_sees(self, text):
        """Văn bản có xuất hiện ở đâu trong dữ liệu server giữ (mọi bản ghi + byte thô của file SQLite) không."""
        rows = self.server.history.db.execute("SELECT data FROM messages").fetchall()
        if any(text in json.loads(d)["text"] or text in d for (d,) in rows):
            return True
        needle = text.encode()
        for name in ("history.db", "history.db-wal"):
            path = os.path.join(self.tmp, "srv", name)
            if os.path.exists(path):
                with open(path, "rb") as fh:
                    if needle in fh.read():
                        return True
        return False

    async def test_direct_message_is_opaque_to_server(self):
        alice, ca = await self.client("alice")
        bob, cb = await self.client("bob")
        await ca.wait("peers", lambda d: len(d["peers"]) == 2)
        mid = alice.send_message("bob", SECRET)
        m = await cb.wait("msg", lambda d: d["id"] == mid)
        self.assertEqual(m["text"], SECRET)
        self.assertTrue(m["e2e"])
        await ca.wait("sent", lambda d: d["ref"] == mid)
        rec = self.server.history.get(mid)
        self.assertEqual(rec["text"], "")
        self.assertTrue(e2e.valid_blob(rec["e2e"]))
        self.assertFalse(self._server_sees(SECRET))

        # trả lời có trích dẫn: server gắn bản mã của tin gốc, client tự giải đoạn trích
        rid = bob.send_message("alice", "ok, cảm ơn", reply=mid)
        r = await ca.wait("msg", lambda d: d["id"] == rid)
        self.assertEqual((r["text"], r["rq"]["text"]), ("ok, cảm ơn", SECRET))
        self.assertFalse(self._server_sees(SECRET))

        # mã bảo mật hai bên giống nhau
        self.assertEqual(alice.e2e_state()["peers"]["bob"], bob.e2e_state()["peers"]["alice"])

        # chat chung và nhóm KHÔNG mã hoá đầu cuối (server cần đọc để phát cho mọi người)
        pid = alice.send_message("*", "chào cả nhà")
        p = await cb.wait("msg", lambda d: d["id"] == pid)
        self.assertNotIn("e2e", p)
        await ca.wait("sent", lambda d: d["ref"] == pid)
        self.assertEqual(self.server.history.get(pid)["text"], "chào cả nhà")
        self.assertTrue(self._server_sees("chào cả nhà"))   # bộ dò thấy được tin rõ -> phép thử trên có nghĩa

        # đăng nhập lại: lịch sử (kể cả tin mình gửi) vẫn giải được
        await alice.logout()
        await alice.login("127.0.0.1", self.server.port, "alice", "secret")
        hist = {h["id"]: h for h in (await ca.wait("history", lambda d: d["items"]))["items"]}
        self.assertEqual(hist[mid]["text"], SECRET)
        self.assertEqual(hist[rid]["rq"]["text"], SECRET)

    async def test_offline_recipient_and_recall(self):
        carol, cc_ = await self.client("carol")
        await carol.logout()                       # carol đã có tài khoản + khoá trên server, đang offline
        alice, ca = await self.client("alice")
        mid = alice.send_message("carol", SECRET)
        s = await ca.wait("sent", lambda d: d["ref"] == mid)
        self.assertEqual(s["n"], 0)
        self.assertFalse(self._server_sees(SECRET))
        await carol.login("127.0.0.1", self.server.port, "carol", "secret")
        hist = {h["id"]: h for h in (await cc_.wait("history", lambda d: d["items"]))["items"]}
        self.assertEqual(hist[mid]["text"], SECRET)

        alice.recall(mid)
        await cc_.wait("patch", lambda d: d["id"] == mid and d.get("recalled"))
        self.assertNotIn("e2e", self.server.history.get(mid))

    async def test_tampering_and_unknown_keys_are_rejected(self):
        alice, ca = await self.client("alice")
        bob, cb = await self.client("bob")
        await ca.wait("peers", lambda d: len(d["peers"]) == 2)
        mid = alice.send_message("bob", SECRET)
        await cb.wait("msg", lambda d: d["id"] == mid)
        blob = dict(self.server.history.get(mid)["e2e"])

        # server (hoặc kẻ chiếm server) sửa bản mã -> AES-GCM phát hiện
        bad = dict(blob, c=blob["c"][:-4] + ("AAAA" if not blob["c"].endswith("AAAA") else "BBBB"))
        with self.assertRaises(e2e.E2EError):
            e2e.open_blob(bob.e2e_priv, bad, mid, "alice", "bob", "bob", {blob["s"]})
        # đổi chỗ bản mã sang một tin / cuộc trò chuyện khác -> AAD không khớp
        with self.assertRaises(e2e.E2EError):
            e2e.open_blob(bob.e2e_priv, blob, "other-id", "alice", "bob", "bob", {blob["s"]})
        # server tự sinh khoá rồi giả làm alice -> khoá người gửi không nằm trong danh sách đã ghim
        mallory = e2e.load_or_create_key(os.path.join(self.tmp, "mallory.key"))
        forged = e2e.seal(mallory, bob.e2e_pub, "f1", "alice", "bob", "chuyển tiền gấp")
        with self.assertRaises(e2e.E2EError):
            bob._open(forged, "f1", "alice", "bob")

    async def test_key_change_warns_peer(self):
        alice, ca = await self.client("alice")
        bob, cb = await self.client("bob")
        await ca.wait("peers", lambda d: len(d["peers"]) == 2)
        old = alice.peer_keys["bob"]
        await bob.logout()
        shutil.rmtree(os.path.join(self.tmp, "bob", "e2e"))      # bob cài lại máy: khoá mới
        bob.e2e_priv = None
        await bob.login("127.0.0.1", self.server.port, "bob", "secret")
        n = await ca.wait("notice", lambda d: "bob" in d.get("text", "") and "key" in d["text"])
        self.assertEqual(n["level"], "warn")
        self.assertNotEqual(alice.peer_keys["bob"], old)
        self.assertEqual(alice.key_pins["bob"], [old, alice.peer_keys["bob"]])
        # tin mới tới bob dùng khoá mới và bob đọc được
        mid = alice.send_message("bob", "khoá mới vẫn ổn")
        m = await cb.wait("msg", lambda d: d["id"] == mid)
        self.assertEqual(m["text"], "khoá mới vẫn ổn")


if __name__ == "__main__":
    unittest.main()
