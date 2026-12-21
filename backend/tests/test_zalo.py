"""Kiểm thử các tính năng kiểu Zalo: trả lời, cảm xúc, thu hồi, ghim, đang soạn tin, đã xem,
truy cập lần cuối, nhóm chat tự tạo (tạo / đổi tên / thêm / xoá / rời) và chuyển tiếp file.
"""
import asyncio
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from tests.test_e2e import E2EBase, chunked


class ZaloFeatureTests(E2EBase):

    async def test_reply_react_recall_pin(self):
        alice, ca = await self.client("alice")
        bob, cb = await self.client("bob")
        mid = alice.send_message("bob", "ăn trưa không?")
        await cb.wait("msg", lambda d: d["id"] == mid)
        rid = bob.send_message("alice", "đi luôn", reply=mid)
        m = await ca.wait("msg", lambda d: d["id"] == rid)
        self.assertEqual((m["rq"]["id"], m["rq"]["from"], m["rq"]["text"]), (mid, "alice", "ăn trưa không?"))

        # cảm xúc: thả, đổi, gỡ — cả hai bên đều thấy
        bob.react(mid, "❤️")
        d = await ca.wait("patch", lambda d: d["id"] == mid and d.get("reactions"))
        self.assertEqual(d["reactions"], {"❤️": ["bob"]})
        bob.react(mid, "😆")
        d = await ca.wait("patch", lambda d: d["id"] == mid and "😆" in (d.get("reactions") or {}))
        self.assertEqual(d["reactions"], {"😆": ["bob"]})
        bob.react(mid, "😆")
        d = await cb.wait("patch", lambda d: d["id"] == mid and d.get("reactions") == {})
        # biểu tượng ngoài danh sách bị server từ chối (đóng kết nối vi phạm giao thức) -> không thử ở đây

        # ghim: tối đa 3 tin, ghim thêm thì tin cũ nhất bị bỏ
        ids = [mid] + [alice.send_message("bob", f"tin {i}") for i in range(3)]
        for i in ids[1:]:
            await ca.wait("sent", lambda d, i=i: d["ref"] == i)
        for i in ids:
            alice.pin(i)
            await cb.wait("patch", lambda d, i=i: d["id"] == i and d.get("pinned"))
        await cb.wait("patch", lambda d: d["id"] == mid and d.get("pinned") is None)

        # thu hồi: chỉ người gửi; người kia nhận RECALL
        bob.recall(mid)
        e = await cb.wait("error", lambda d: d["ref"] == mid)
        self.assertIn("own messages", e["text"])
        alice.recall(mid)
        await cb.wait("patch", lambda d: d["id"] == mid and d.get("recalled"))
        self.assertEqual([h for h in bob.history if h["id"] == mid][0]["text"], "")

        # lịch sử sau khi đăng nhập lại giữ trạng thái thu hồi, ghim và trích dẫn
        await bob.logout()
        await bob.login("127.0.0.1", self.server.port, "bob", "secret")
        hist = {h["id"]: h for h in (await cb.wait("history", lambda d: d["items"]))["items"]}
        self.assertTrue(hist[mid]["recalled"])
        self.assertEqual(hist[mid]["text"], "")
        self.assertEqual(hist[rid]["rq"]["id"], mid)
        self.assertEqual(sum(1 for h in hist.values() if h.get("pinned")), 3)

    async def test_typing_seen_last_seen(self):
        alice, ca = await self.client("alice")
        bob, cb = await self.client("bob")
        alice.typing("bob")
        t = await cb.wait("typing")
        self.assertEqual((t["user"], t["conv"]), ("alice", "alice"))
        mid = alice.send_message("bob", "xem chưa?")
        sent = await ca.wait("sent", lambda d: d["ref"] == mid)
        bob.mark_seen("alice", sent["ts"])
        s = await ca.wait("seen")
        self.assertEqual((s["user"], s["conv"], s["ts"]), ("bob", "bob", sent["ts"]))
        # đăng nhập lại: mốc của mình (đếm chưa đọc) và của người khác được trả lại
        await alice.logout()
        await alice.login("127.0.0.1", self.server.port, "alice", "secret")
        sa = await ca.wait("seen_all", lambda d: d["others"])     # bỏ qua sự kiện rỗng của lần đăng nhập đầu
        self.assertEqual(sa["others"]["bob"]["bob"], sent["ts"])
        await bob.logout()
        await ca.wait("peers", lambda d: len(d["peers"]) == 1 and alice.known.get("bob"))
        self.assertGreater(alice.known["bob"], time.time() - 30)      # "Truy cập vài giây trước"

    async def test_groups(self):
        alice, ca = await self.client("alice")
        bob, cb = await self.client("bob")
        carol, cc_ = await self.client("carol")
        gid = await alice.create_group("Nhóm dự án", ["bob"])
        self.assertTrue(gid.startswith("#"))
        await cb.wait("group", lambda d: d["group"]["gid"] == gid)
        mid = bob.send_message(gid, "chào cả nhóm")
        m = await ca.wait("msg", lambda d: d["id"] == mid)
        self.assertEqual(m["to"], gid)
        # carol không phải thành viên: không nhận, không gửi được
        await asyncio.sleep(0.3)
        self.assertFalse([e for e in cc_.events if e[0] == "msg" and e[1].get("to") == gid])
        bad = carol.send_message(gid, "cho vào với")
        self.assertIn("not a member", (await cc_.wait("error", lambda d: d["ref"] == bad))["text"])
        # thêm carol, đổi tên; carol thấy lịch sử nhóm
        await bob.edit_group(gid, name="Dự án mạng", add=["carol"])
        g = await cc_.wait("group", lambda d: d["group"]["gid"] == gid and d["group"]["name"] == "Dự án mạng")
        self.assertEqual(sorted(g["group"]["members"]), ["alice", "bob", "carol"])
        # chỉ trưởng nhóm được xoá thành viên
        with self.assertRaises(ConnectionError):
            await bob.edit_group(gid, remove=["carol"])
        # file nhóm đi P2P tới từng thành viên đang online
        data = os.urandom(50_000)
        await alice.send_file(gid, "slide.pdf", len(data), chunked(data))
        r1 = await cb.wait("file_received")
        await cc_.wait("file_received")
        self.assertEqual([f for f in bob.files if f["id"] == r1["id"]][0]["to"], gid)
        # bob chuyển tiếp file đã nhận cho carol (file riêng)
        await bob.forward_file("carol", r1["id"])
        await cc_.wait("file_received", lambda d: d["from"] == "bob")
        # alice (trưởng nhóm) xoá carol -> carol nhận GROUP_GONE, không thấy lịch sử nhóm nữa
        await alice.edit_group(gid, remove=["carol"])
        await cc_.wait("group_gone", lambda d: d["gid"] == gid)
        await carol.logout()
        await carol.login("127.0.0.1", self.server.port, "carol", "secret")
        hist = await cc_.wait("history")
        self.assertFalse([h for h in hist["items"] if h["to"] == gid])
        # trưởng nhóm rời đi -> bob lên làm trưởng nhóm
        alice.leave_group(gid)
        await ca.wait("group_gone", lambda d: d["gid"] == gid)
        g = await cb.wait("group", lambda d: d["group"]["gid"] == gid and d["group"]["owner"] == "bob")
        self.assertEqual(g["group"]["members"], ["bob"])
        # dòng hệ thống được ghi lại trong lịch sử nhóm
        kinds = [h.get("sys") for h in bob.history if h.get("to") == gid and h.get("kind") == "sys"]
        for k in ("create", "rename", "add", "remove", "leave"):
            self.assertIn(k, kinds)


if __name__ == "__main__":
    unittest.main(verbosity=2)
