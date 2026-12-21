"""Server CollabNet: xác thực, theo dõi presence, định tuyến tin nhắn, lưu lịch sử chat.

Chạy:  python -m server.server --port 9000

server làm các việc sau (asyncio, không thread). Trước tiên client bắt tay TCP (HELLO -> HELLO_ACK) cùng số cổng,
sau đó mọi trao đổi đi trên một socket UDP duy nhất:
  1. Xác thực (AUTH) và đăng ký tài khoản mới ở lần đăng nhập đầu; mật khẩu lưu dạng PBKDF2 có muối.
  2. Theo dõi presence: ai đang online, IP/port và cổng + khoá P2P nào, phát danh sách PEERS khi có thay đổi.
  3. Định tuyến tin nhắn (broadcast "*" hoặc riêng tư), mỗi tin một stream nên không bị chặn bởi file lớn.
     Tin riêng gửi khi người nhận đang offline vẫn được lưu và trả lại lúc họ đăng nhập.
  4. Lưu lịch sử hội thoại (SQLite, history.db) và gửi lại cho client ngay sau khi đăng nhập: đăng xuất / tắt máy
     rồi vào lại vẫn còn tin chung, tin riêng, và thẻ file đã gửi trong lúc họ vắng mặt.
Chuyển file KHÔNG đi qua server: byte đi P2P (chat chung = một kết nối trực tiếp tới từng người đang online).
Server chỉ lưu thẻ FILE_LOG (tên, kích thước, SHA-256) để người offline thấy file khi đăng nhập lại.
"""
import argparse
import asyncio
import logging
import os
import socket
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import crypto, e2e
from common.discovery import Beacon
from common.protocol import (
    MAX_TEXT,
    PROTO_VERSION,
    TCP_HELLO_TIMEOUT,
    USERNAME_RE,
    MsgBuffer,
    ProtocolError,
    pack,
    safe_filename,
)
from common.transport import Endpoint

from server.history import HistoryStore
from server.social import GroupStore, KeyStore, LastSeen, MarkStore, clean_group_name, data_paths, is_group
from server.users import UserStore

log = logging.getLogger("collabnet.server")

# Tính năng kiểu Zalo trên stream điều khiển (xem common/protocol.py):
REACTIONS = ("❤️", "👍", "😆", "😮", "😢", "😡")   # bộ cảm xúc cố định (như Zalo), chặn chuỗi tuỳ ý
RECALL_WINDOW = 24 * 3600                          # chỉ thu hồi được tin gửi trong 24 giờ
MAX_PINS = 3                                       # mỗi cuộc trò chuyện ghim tối đa 3 tin; ghim thêm thì bỏ tin cũ nhất
TYPING_MIN_GAP = 1.0                               # giây: chặn client spam TYPING
# Quy ước stream (xem common/protocol.py): client mở stream chẵn (0 = control), server mở stream lẻ (1 = control).


# `UserStore` nằm ở server/users.py; xuất lại ở đây để `from server.server import UserStore` vẫn chạy.
__all__ = ["Server", "Session", "StreamState", "UserStore", "amain", "main"]


class Session:
    """Trạng thái phía server của một kết nối client: danh tính, buffer control, các stream đang nhận."""

    def __init__(self, conn):
        self.conn, self.user, self.since = conn, None, time.time()
        self.addr = conn.peer_addr                # địa chỉ lúc chấp nhận (dùng cho log)
        self.p2p_port, self.p2p_fp = 0, ""        # nơi client khác kết nối trực tiếp (file P2P)
        self.ctrl = MsgBuffer()
        self.streams = {}
        self.auth_task = None                     # task xác thực đang chạy (chỉ cho phép một task mỗi kết nối)
        self.typing_at = {}                       # conv -> lần cuối chuyển tiếp TYPING (chống spam)
        self.ctrl_sid = conn.open_stream(0)      # stream điều khiển server->client (id 1)


class StreamState:
    """Trạng thái một stream đang nhận từ client: loại (msg/discard) và buffer phân tích header."""

    def __init__(self):
        self.kind, self.buf = None, MsgBuffer()


class Server:
    """Điều phối toàn bộ phía server; `by_user` ánh xạ tên người dùng -> Session đã xác thực (mỗi tên một phiên)."""

    def __init__(self, loop, host, port, data_dir, cc="cubic", sim_loss=0.0, sim_delay=0.0,
                 max_file_mb=512, beacon=True):
        os.makedirs(data_dir, exist_ok=True)
        self.loop, self.max_file = loop, max_file_mb * 1024 * 1024
        self.store = UserStore(os.path.join(data_dir, "users.json"))
        self.history = HistoryStore(data_dir)
        paths = data_paths(data_dir)
        self.groups = GroupStore(paths["groups.json"], loop)
        self.seen = MarkStore(paths["seen.json"], loop)
        self.last_seen = LastSeen(paths["last_seen.json"], loop)
        self.keys = KeyStore(paths["e2e_keys.json"], loop)
        identity = crypto.load_or_create_identity(os.path.join(data_dir, "server_identity.key"))
        self.fingerprint = crypto.fingerprint(crypto.public_bytes(identity))
        self.ep = Endpoint(loop, (host, port), identity=identity, cc=cc, sim_loss=sim_loss, sim_delay=sim_delay)
        self.ep.on_accept = self._on_accept
        self.port = self.ep.addr[1]
        self.by_user: dict[str, Session] = {}
        self.tcp = self._open_tcp(host, self.port)
        self._tcp_task = loop.create_task(self._tcp_accept_loop())
        self.beacon = Beacon(loop, self.port, "CollabNet") if beacon else None
        log.info("listening on TCP+UDP %s:%d, server key fingerprint %s", host, self.port, self.fingerprint)

    def close(self):
        self._tcp_task.cancel()
        self.tcp.close()
        if self.beacon:
            self.beacon.close()
        self.history.close()
        for store in (self.groups, self.seen, self.last_seen, self.keys):
            store.close()
        self.ep.close()

    # ------------------------------------------------------------ bắt tay TCP (trước mọi gói UDP)
    @staticmethod
    def _open_tcp(host, port):
        """Socket TCP thô cùng số cổng với UDP: client kết nối, gửi HELLO và nhận HELLO_ACK trước khi dùng UDP."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name != "nt":                          # trên Windows SO_REUSEADDR cho phép chiếm cổng của tiến trình khác
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((host, port))
            sock.listen(64)
        except OSError:
            sock.close()
            raise
        sock.setblocking(False)
        return sock

    async def _tcp_accept_loop(self):
        """Nhận kết nối TCP liên tục; mỗi kết nối được phục vụ bởi một task riêng nên không chặn nhau."""
        while True:
            try:
                conn, addr = await self.loop.sock_accept(self.tcp)
            except asyncio.CancelledError:
                raise
            except OSError:
                if self.tcp.fileno() < 0:
                    return                           # server đã đóng
                await asyncio.sleep(0.05)            # lỗi tạm thời (hết file descriptor...): thử lại
                continue
            self.loop.create_task(self._tcp_hello(conn, addr))

    async def _tcp_hello(self, conn, addr):
        """HELLO -> HELLO_ACK. Báo cho client biết server sống, phiên bản giao thức, cổng UDP và fingerprint khoá.

        Fingerprint ở đây chỉ để hiển thị/kiểm tra sớm; xác thực thật vẫn là chữ ký Ed25519 trong bắt tay UDP.
        Mọi lỗi (timeout, ngắt giữa chừng, dữ liệu rác) chỉ đóng kết nối TCP đó, không ảnh hưởng server.
        """
        conn.setblocking(False)
        try:
            buf = MsgBuffer()

            async def read_hello():
                while (m := buf.pop()) is None:
                    data = await self.loop.sock_recv(conn, 4096)
                    if not data:
                        raise ConnectionError("client closed before HELLO")
                    buf.feed(data)
                return m
            m = await asyncio.wait_for(read_hello(), TCP_HELLO_TIMEOUT)
            if m["t"] != "HELLO":
                raise ProtocolError(f"expected HELLO, got {m['t']}")
            if m.get("proto") != PROTO_VERSION:
                await self.loop.sock_sendall(conn, pack({"t": "HELLO_FAIL", "msg": "unsupported protocol version"}))
                return
            await self.loop.sock_sendall(conn, pack({"t": "HELLO_ACK", "proto": PROTO_VERSION, "udp_port": self.port,
                                                     "fp": self.fingerprint, "ts": time.time()}))
            log.info("TCP handshake from %s:%d -> ACK", *addr)
        except (OSError, ConnectionError, ProtocolError, asyncio.TimeoutError) as exc:
            log.info("TCP handshake from %s:%d failed: %s", addr[0], addr[1], exc or type(exc).__name__)
        finally:
            conn.close()

    # ------------------------------------------------------------ sessions
    def _on_accept(self, conn):
        s = Session(conn)
        conn.on_stream_data = lambda c, sid, data, fin: self._on_data(s, sid, data, fin)
        conn.on_close = lambda c, reason: self._on_close(s, reason)
        self.loop.call_later(10, lambda: (not s.user and not conn.closed) and conn.close(4, "auth timeout"))
        log.info("connection from %s:%d", *s.addr)

    def _on_close(self, s, reason):
        # Chỉ gỡ khỏi `by_user` nếu đó vẫn là session hiện hành của user (đăng nhập nơi khác có thể đã thay thế).
        log.info("connection %s:%d (%s) closed: %s", s.addr[0], s.addr[1], s.user, reason)
        if s.user and self.by_user.get(s.user) is s:
            del self.by_user[s.user]
            self.last_seen.stamp(s.user)          # "Truy cập X phút trước"
            self._broadcast_peers()

    def _peers(self):
        # Dùng địa chỉ hiện tại của kết nối (có thể đã đổi nếu client chuyển mạng / NAT rebinding)
        # Kèm cổng + fingerprint P2P để hai client kết nối trực tiếp với nhau (server không thấy nội dung file).
        return [{"user": u, "ip": s.conn.peer_addr[0], "port": s.conn.peer_addr[1], "since": s.since,
                 "p2p_port": s.p2p_port, "p2p_fp": s.p2p_fp}
                for u, s in self.by_user.items()]

    def _send_ctrl(self, s, obj):
        if not s.conn.closed:
            s.conn.send(s.ctrl_sid, pack(obj))

    def _known(self):
        """Danh bạ: mọi tài khoản đã đăng ký kèm lần cuối online (0 = chưa rõ) — để tạo nhóm, nhắn người offline."""
        with self.store.lock:
            names = list(self.store.users)
        return {u: self.last_seen.data.get(u, 0) for u in names}

    def _peers_msg(self):
        return {"t": "PEERS", "peers": self._peers(), "known": self._known(), "keys": self.keys.data}

    def _broadcast_peers(self):
        msg = self._peers_msg()
        for s in list(self.by_user.values()):
            self._send_ctrl(s, msg)

    # ------------------------------------------------------------ ai thấy cuộc trò chuyện nào
    def _can_see(self, user, to, frm=None) -> bool:
        """`user` có thuộc cuộc trò chuyện có trường `to` (và người gửi `frm`, với tin riêng) hay không."""
        if to == "*":
            return True
        if is_group(to):
            return self.groups.is_member(to, user)
        return user in (frm, to)

    def _audience(self, to, frm):
        """Các session đang online thuộc cuộc trò chuyện: chat chung, thành viên nhóm, hoặc hai người nhắn riêng."""
        if to == "*":
            return list(self.by_user.items())
        if is_group(to):
            g = self.groups.get(to)
            users = g["members"] if g else []
        else:
            users = {frm, to}
        return [(u, self.by_user[u]) for u in users if u in self.by_user]

    @staticmethod
    def _view(to, frm, viewer):
        """Khoá cuộc trò chuyện theo góc nhìn của `viewer` (tin riêng: tên người bên kia)."""
        if to == "*" or is_group(to):
            return to
        return frm if viewer == to else to

    def _fanout(self, to, frm, make, skip=None):
        for u, d in self._audience(to, frm):
            if u != skip:
                self._send_ctrl(d, make(u))

    def _deliver(self, dest, obj) -> bool:
        """Chuyển `obj` cho `dest`, mỗi tin một stream riêng (không bị HoL blocking). False nếu `dest` đã rớt.

        Có khoảng trễ ngắn giữa lúc kết nối bị đóng (`conn.closed`) và lúc `_on_close` gỡ session khỏi
        `by_user`; trong khoảng đó `conn.send` ném ConnectionError. Nếu để lỗi này lan ra `_on_data` thì
        server sẽ đóng nhầm kết nối của NGƯỜI GỬI với lý do "internal error".
        """
        if dest.conn.closed:
            return False
        sid = dest.conn.open_stream(0)
        dest.conn.send(sid, pack(obj), fin=True)
        return True

    # ------------------------------------------------------------ điểm vào dữ liệu
    def _on_data(self, s, sid, data, fin):
        # Điểm vào cho mọi dữ liệu stream: stream 0 là control; stream khác chỉ được dùng sau khi xác thực.
        # ProtocolError (client vi phạm giao thức) -> đóng kết nối; lỗi bất ngờ khác -> log + đóng, không làm sập server.
        try:
            if sid == 0:
                return self._on_ctrl(s, data)
            if not s.user:
                raise ProtocolError("not authenticated")
            return self._on_stream(s, sid, data, fin)
        except ProtocolError as exc:
            log.warning("protocol error from %s: %s", s.user or s.addr, exc)
            s.conn.close(5, str(exc))
        except Exception:
            log.exception("internal error")
            s.conn.close(1, "internal error")

    def _on_ctrl(self, s, data):
        s.ctrl.feed(data)
        while (m := s.ctrl.pop()) is not None:
            t = m["t"]
            if t == "AUTH" and not s.user:
                if s.auth_task is not None and not s.auth_task.done():
                    # Hai AUTH chồng nhau trên một kết nối sẽ gắn một session vào hai tên (user "ma" còn mãi
                    # trong `by_user` sau khi session đóng) hoặc tự đá chính mình khỏi `by_user`.
                    raise ProtocolError("authentication already in progress")
                s.auth_task = self.loop.create_task(self._auth(s, m))
            elif not s.user:
                raise ProtocolError("authenticate first")
            elif t == "LIST":
                self._send_ctrl(s, self._peers_msg())
            elif t == "FILE_LOG":
                self._log_file(s, m)
            elif t == "REACT":
                self._react(s, m)
            elif t == "RECALL":
                self._recall(s, m)
            elif t == "PIN":
                self._pin(s, m)
            elif t == "TYPING":
                self._typing(s, m)
            elif t == "SEEN":
                self._seen(s, m)
            elif t == "GROUP_CREATE":
                self._group_create(s, m)
            elif t == "GROUP_EDIT":
                self._group_edit(s, m)
            elif t == "GROUP_LEAVE":
                self._group_leave(s, m)
            elif t == "BYE":
                s.conn.close(0, "bye")
            else:
                raise ProtocolError(f"unknown control message {t}")

    async def _auth(self, s, m):
        """Xác thực một session; mọi lỗi bất ngờ được log và đóng kết nối (task chạy nền, không ai await)."""
        try:
            await self._do_auth(s, m)
        except Exception:
            log.exception("authentication failed unexpectedly for %s", s.addr)
            s.conn.close(1, "internal error")

    async def _do_auth(self, s, m):
        user, pw = str(m.get("user", "")), str(m.get("pass", ""))
        if not USERNAME_RE.match(user):
            ok, why = False, "invalid username (2-24 chars: letters, digits, _ . -)"
        else:
            ok, why = await self.loop.run_in_executor(None, self.store.check_or_register, user, pw)
        if s.conn.closed:
            return
        if not ok:
            log.info("auth failed for %r from %s: %s", user, s.addr, why)
            self._send_ctrl(s, {"t": "AUTH_FAIL", "msg": why})
            self.loop.call_later(0.5, s.conn.close, 6, "auth failed")
            return
        old = self.by_user.get(user)
        if old is not None:
            old.conn.close(7, "logged in from another place")
        try:
            p2p_port = int(m.get("p2p_port") or 0)
        except (TypeError, ValueError):
            p2p_port = 0
        fp = str(m.get("p2p_fp") or "")
        s.user = user
        s.p2p_port = p2p_port if 0 < p2p_port < 65536 else 0
        s.p2p_fp = fp if self._valid_fp(fp) else ""
        self.by_user[user] = s
        if e2e.valid_pub(m.get("e2e_pub")):
            self.keys.set(user, m["e2e_pub"])     # khoá công khai E2E; khoá đổi thì client của người khác cảnh báo
        log.info("user %s logged in from %s:%d (%s)", user, *s.addr, why)
        self._send_ctrl(s, {"t": "AUTH_OK", "user": user, "peers": self._peers(), "msg": why,
                            "max_file": self.max_file, "keys": self.keys.data})
        # Nhóm và mốc "đã xem" đi TRƯỚC lịch sử: client cần biết tên nhóm / ai đã xem khi dựng lại hội thoại.
        self._send_ctrl(s, {"t": "GROUPS", "groups": self.groups.of_user(user)})
        self._send_ctrl(s, self._seen_for(user))
        # Trả lại các đoạn chat cũ ngay sau khi xác thực: client vừa đăng nhập lại (kể cả sau khi tắt máy)
        # dựng lại được hội thoại mà không cần giữ gì trong RAM từ phiên trước. Tin CHUNG cũ hơn thời điểm
        # tài khoản được tạo không được trả lại (tài khoản mới không thấy hội thoại trước khi nó tồn tại).
        since = self.store.first_seen_of(user)
        self._send_ctrl(s, {"t": "HISTORY", "items": self.history.for_user(user, since, self.groups.ids_of(user))})
        self._broadcast_peers()

    @staticmethod
    def _valid_fp(fp: str) -> bool:
        """Fingerprint Ed25519 dạng "abcd:ef01:..." (32 ký tự hex + 7 dấu ':') do client công bố."""
        return len(fp) == 39 and all(c in "0123456789abcdef:" for c in fp)

    # ------------------------------------------------------------ các stream tin nhắn
    def _on_stream(self, s, sid, data, fin):
        # Stream tin nhắn: thông điệp đầu tiên phải là MSG. File KHÔNG đi qua server (P2P), nên nếu client cũ
        # còn gửi FILE thì server báo lỗi và bỏ phần thân — không chuyển tiếp một byte nào.
        st = s.streams.get(sid)
        if st is None:
            if len(s.streams) > 64:
                raise ProtocolError("too many open streams")
            st = s.streams[sid] = StreamState()
        if st.kind is None:
            st.buf.feed(data)
            hdr = st.buf.pop()
            if hdr is None:
                if fin:
                    raise ProtocolError("truncated message")
                return
            if hdr["t"] == "MSG":
                st.kind = "msg"
                self._route_msg(s, hdr)
            elif hdr["t"] == "FILE":
                st.kind = "discard"
                self._send_ctrl(s, {"t": "ERR", "ref": str(hdr.get("id", ""))[:64],
                                    "msg": "file transfer must be peer-to-peer"})
            else:
                raise ProtocolError(f"unexpected stream message {hdr['t']}")
        if st.kind == "discard":
            st.buf.take_all()                     # bỏ phần thân file khỏi RAM
        if fin:
            s.streams.pop(sid, None)

    def _route_msg(self, s, hdr):
        # Văn bản bị cắt ở MAX_TEXT; id do client đặt (<=64 ký tự) chỉ dùng để client đối chiếu SENT/ERR.
        # "ts" là giờ của server -> mọi người cùng sắp xếp hội thoại theo một đồng hồ chung.
        # Giới hạn độ dài tên người nhận: `to` được echo lại trong ERR, nếu không cắt thì một client có thể
        # buộc server gửi ngược một thông điệp gần 1 MB cho chính nó (khuếch đại lưu lượng).
        to = str(hdr.get("to", "*"))[:64]
        mid = str(hdr.get("id", ""))[:64]
        out = {"t": "MSG", "id": mid, "from": s.user, "to": to, "text": str(hdr.get("text", ""))[:MAX_TEXT],
               "ts": time.time()}
        if mid and self.history.get(mid) is not None:
            self._send_ctrl(s, {"t": "ERR", "ref": mid, "msg": "duplicate message id"})
            return
        rq = self._quote(s.user, to, hdr.get("reply"))
        if rq:
            out["rq"] = rq                                # trả lời (trích dẫn) một tin trong cùng cuộc trò chuyện
        if hdr.get("fwd"):
            out["fwd"] = True                             # tin được chuyển tiếp
        blob = hdr.get("e2e")
        if blob is not None:
            # Tin riêng mã hoá đầu cuối: server chỉ kiểm tra hình thức, lưu và chuyển nguyên bản mã.
            if to == "*" or is_group(to) or not e2e.valid_blob(blob):
                self._send_ctrl(s, {"t": "ERR", "ref": mid, "msg": "invalid end-to-end encrypted message"})
                return
            out["text"], out["e2e"] = "", blob
        if to == "*":
            targets = [d for u, d in self.by_user.items() if u != s.user]
        elif is_group(to):
            if not self.groups.is_member(to, s.user):
                self._send_ctrl(s, {"t": "ERR", "ref": mid, "msg": "you are not a member of this group"})
                return
            targets = [d for u, d in self._audience(to, s.user) if u != s.user]
        elif to != s.user and self.store.has_user(to):
            # Người nhận offline (hoặc vừa rớt, session chưa gỡ): vẫn lưu, trả lại khi họ đăng nhập.
            dest = self.by_user.get(to)
            targets = [dest] if dest is not None else []
        else:
            self._send_ctrl(s, {"t": "ERR", "ref": mid, "msg": f"user '{to}' is not online"})
            return
        delivered = sum(1 for d in targets if self._deliver(d, out))
        if mid:                                       # giữ lại cho lần đăng nhập sau (lịch sử chat)
            self.history.add({k: v for k, v in out.items() if k != "t"})
        self._send_ctrl(s, {"t": "SENT", "ref": mid, "ts": out["ts"], "n": delivered})

    def _log_file(self, s, m):
        """Ghi thẻ file vào lịch sử. Byte của file không đi qua đây — client tự chuyển P2P."""
        to = str(m.get("to", "*"))[:64]
        fid = str(m.get("id", ""))[:64]
        if not fid:
            raise ProtocolError("missing file id")
        try:
            size = int(m.get("size"))
        except (TypeError, ValueError):
            size = -1
        if size < 0 or (self.max_file and size > self.max_file):
            self._send_ctrl(s, {"t": "ERR", "ref": fid, "msg": "invalid or too large file"})
            return
        sha = str(m.get("sha256") or "")
        if len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha):
            self._send_ctrl(s, {"t": "ERR", "ref": fid, "msg": "invalid file checksum"})
            return
        if is_group(to):
            if not self.groups.is_member(to, s.user):
                self._send_ctrl(s, {"t": "ERR", "ref": fid, "msg": "you are not a member of this group"})
                return
        elif to != "*" and (to == s.user or not self.store.has_user(to)):
            self._send_ctrl(s, {"t": "ERR", "ref": fid, "msg": f"user '{to}' is not online"})
            return
        name = safe_filename(m.get("name", "file"))
        if self.history.get(fid) is not None:
            self._send_ctrl(s, {"t": "FILE_OK", "ref": fid, "ts": time.time()})
            return
        ts = time.time()
        self.history.add({"id": fid, "from": s.user, "to": to, "text": "", "kind": "file",
                          "name": name, "size": size, "sha256": sha, "ts": ts})
        self._send_ctrl(s, {"t": "FILE_OK", "ref": fid, "ts": ts})


    # ------------------------------------------------------------ tương tác tin nhắn (kiểu Zalo)
    def _quote(self, user, to, rid):
        """Đoạn trích của tin được trả lời; chỉ nhận tin cùng cuộc trò chuyện mà người gửi được phép thấy."""
        if not rid:
            return None
        rec = self.history.get(str(rid)[:64])
        if rec is None or rec.get("kind") == "sys" or not self._can_see(user, rec.get("to"), rec.get("from")):
            return None
        if self._view(rec.get("to"), rec.get("from"), user) != self._view(to, user, user):
            return None
        if rec.get("recalled"):
            text = ""
        elif rec.get("kind") == "file":
            text = str(rec.get("name") or "")
        else:
            text = str(rec.get("text") or "")
        q = {"id": rec["id"], "from": rec.get("from"), "text": text[:160], "kind": rec.get("kind") or "msg",
             "recalled": bool(rec.get("recalled"))}
        if rec.get("e2e") and not rec.get("recalled"):
            q["e2e"] = rec["e2e"]                         # server không đọc được: client tự giải đoạn trích
        return q

    def _target(self, s, m):
        """Bản ghi mà REACT / RECALL / PIN nhắm tới, sau khi kiểm tra quyền xem. None (kèm ERR) nếu không hợp lệ."""
        rid = str(m.get("id", ""))[:64]
        rec = self.history.get(rid)
        if rec is None or rec.get("kind") == "sys" or not self._can_see(s.user, rec.get("to"), rec.get("from")):
            self._send_ctrl(s, {"t": "ERR", "ref": rid, "msg": "message not found"})
            return None
        return rec

    def _react(self, s, m):
        rec = self._target(s, m)
        if rec is None or rec.get("recalled"):
            return
        emoji = str(m.get("e", ""))
        if emoji and emoji not in REACTIONS:
            raise ProtocolError("unsupported reaction")
        # Mỗi người một cảm xúc trên một tin: chọn lại cùng biểu tượng = gỡ, chọn biểu tượng khác = đổi.
        reactions = {e: [u for u in us if u != s.user] for e, us in (rec.get("reactions") or {}).items()}
        had = s.user in (rec.get("reactions") or {}).get(emoji, [])
        if emoji and not had:
            reactions.setdefault(emoji, []).append(s.user)
        rec["reactions"] = {e: us for e, us in reactions.items() if us}
        if not rec["reactions"]:
            del rec["reactions"]
        self.history.update(rec)
        out = {"t": "REACT", "id": rec["id"], "reactions": rec.get("reactions") or {}}
        self._fanout(rec["to"], rec["from"], lambda u: out)

    def _recall(self, s, m):
        rec = self._target(s, m)
        if rec is None:
            return
        if rec.get("from") != s.user:
            self._send_ctrl(s, {"t": "ERR", "ref": rec["id"], "msg": "you can only recall your own messages"})
            return
        if time.time() - float(rec.get("ts") or 0) > RECALL_WINDOW:
            self._send_ctrl(s, {"t": "ERR", "ref": rec["id"], "msg": "too late to recall this message"})
            return
        if rec.get("recalled"):
            return
        rec.update(recalled=True, text="")
        for k in ("reactions", "pinned", "rq", "e2e"):
            rec.pop(k, None)
        self.history.update(rec)
        out = {"t": "RECALL", "id": rec["id"]}
        self._fanout(rec["to"], rec["from"], lambda u: out)

    @staticmethod
    def _same_conv(a, b) -> bool:
        ta, tb = a.get("to"), b.get("to")
        if ta == "*" or is_group(ta) or tb == "*" or is_group(tb):
            return ta == tb
        return {a.get("from"), ta} == {b.get("from"), tb}

    def _pin(self, s, m):
        rec = self._target(s, m)
        if rec is None or rec.get("recalled"):
            return
        changed = []
        if m.get("on", True):
            if rec.get("pinned"):
                return
            rec["pinned"] = {"by": s.user, "ts": time.time()}
            changed.append(rec)
            pinned = sorted([r for r in self.history.pinned() if r["id"] != rec["id"] and self._same_conv(r, rec)]
                            + [rec], key=lambda r: r["pinned"].get("ts", 0))
            for old in pinned[:max(0, len(pinned) - MAX_PINS)]:
                old.pop("pinned", None)
                changed.append(old)
        elif rec.pop("pinned", None) is not None:
            changed.append(rec)
        if not changed:
            return
        for r in changed:
            self.history.update(r)
        for r in changed:
            out = {"t": "PIN", "id": r["id"], "pinned": r.get("pinned"), "by": s.user}
            self._fanout(r["to"], r["from"], lambda u, out=out: out)

    def _conv_ok(self, user, conv) -> bool:
        """`conv` (theo góc nhìn của `user`) là một cuộc trò chuyện hợp lệ mà `user` được tham gia."""
        if conv == "*":
            return True
        if is_group(conv):
            return self.groups.is_member(conv, user)
        return conv != user and self.store.has_user(conv)

    def _typing(self, s, m):
        conv = str(m.get("to", ""))[:64]
        if not self._conv_ok(s.user, conv):
            return                                         # tín hiệu tạm thời: bỏ qua lặng lẽ
        now = time.monotonic()
        if now - s.typing_at.get(conv, 0) < TYPING_MIN_GAP:
            return
        s.typing_at[conv] = now
        self._fanout(conv, s.user, lambda u: {"t": "TYPING", "from": s.user, "conv": self._view(conv, s.user, u)},
                     skip=s.user)

    def _seen(self, s, m):
        conv = str(m.get("conv", ""))[:64]
        if not self._conv_ok(s.user, conv):
            return
        try:
            ts = min(float(m.get("ts")), time.time())
        except (TypeError, ValueError):
            raise ProtocolError("invalid seen timestamp") from None
        if not self.seen.mark(s.user, conv, ts):
            return
        self._fanout(conv, s.user, lambda u: {"t": "SEEN", "user": s.user, "conv": self._view(conv, s.user, u),
                                              "ts": ts}, skip=s.user)

    def _seen_for(self, user):
        """Mốc "đã xem" cho một người vừa đăng nhập: của chính họ (khôi phục số tin chưa đọc) và của người khác."""
        gids = self.groups.ids_of(user)
        others = []
        for u, marks in self.seen.data.items():
            if u == user or not isinstance(marks, dict):
                continue
            for conv, ts in marks.items():
                if conv == "*" or conv in gids:
                    others.append({"user": u, "conv": conv, "ts": ts})
                elif conv == user:
                    others.append({"user": u, "conv": u, "ts": ts})
        return {"t": "SEEN_ALL", "mine": self.seen.of(user), "others": others[-5000:]}

    # ------------------------------------------------------------ nhóm chat tự tạo
    def _sys(self, gid, actor, kind, **args):
        """Ghi + phát một dòng hệ thống trong nhóm ("alice đã thêm bob vào nhóm")."""
        rec = {"id": uuid.uuid4().hex[:12], "from": actor, "to": gid, "text": "", "kind": "sys", "sys": kind,
               "ts": time.time(), **args}
        self.history.add(rec)
        for _u, d in self._audience(gid, actor):
            self._deliver(d, {"t": "MSG", **rec})

    def _push_group(self, gid):
        g = self.groups.public(gid)
        for _u, d in self._audience(gid, None):
            self._send_ctrl(d, {"t": "GROUP", "group": g})

    def _gone(self, gid, user):
        d = self.by_user.get(user)
        if d is not None:
            self._send_ctrl(d, {"t": "GROUP_GONE", "gid": gid})

    def _valid_users(self, names, limit=100):
        if not isinstance(names, list):
            return []
        return [n for n in (str(x)[:64] for x in names[:limit]) if USERNAME_RE.match(n) and self.store.has_user(n)]

    def _group_create(self, s, m):
        ref = str(m.get("ref", ""))[:64]
        name = clean_group_name(m.get("name"))
        members = [u for u in self._valid_users(m.get("members")) if u != s.user]
        if not name or not members:
            self._send_ctrl(s, {"t": "ERR", "ref": ref, "msg": "a group needs a name and at least one other member"})
            return
        try:
            gid = self.groups.create(s.user, name, members)
        except ValueError as exc:
            self._send_ctrl(s, {"t": "ERR", "ref": ref, "msg": str(exc)})
            return
        self._push_group(gid)
        self._send_ctrl(s, {"t": "GROUP_OK", "ref": ref, "gid": gid})
        self._sys(gid, s.user, "create", name=name, users=self.groups.get(gid)["members"][1:])

    def _group_edit(self, s, m):
        gid = str(m.get("gid", ""))[:64]
        ref = str(m.get("ref", ""))[:64]
        g = self.groups.get(gid)
        if g is None or s.user not in g["members"]:
            self._send_ctrl(s, {"t": "ERR", "ref": ref, "msg": "you are not a member of this group"})
            return
        if "name" in m:
            name = clean_group_name(m.get("name"))
            if name and name != g["name"]:
                self.groups.rename(gid, name)
                self._sys(gid, s.user, "rename", name=name)
        added = self.groups.add(gid, self._valid_users(m.get("add")))
        removed = []
        for u in self._valid_users(m.get("remove")):
            if u == s.user or u not in g["members"]:
                continue
            if g["owner"] != s.user:
                self._send_ctrl(s, {"t": "ERR", "ref": ref, "msg": "only the group owner can remove members"})
                break
            removed.append(u)
        if added:
            self._push_group(gid)                          # người mới cần biết nhóm trước khi thấy dòng "đã thêm"
            self._sys(gid, s.user, "add", users=added)
        if removed:
            self._sys(gid, s.user, "remove", users=removed)   # người bị xoá vẫn thấy dòng này trước khi rời
            for u in removed:
                self.groups.remove(gid, u)
                self._gone(gid, u)
        self._push_group(gid)
        self._send_ctrl(s, {"t": "GROUP_OK", "ref": ref, "gid": gid})

    def _group_leave(self, s, m):
        gid = str(m.get("gid", ""))[:64]
        if not self.groups.is_member(gid, s.user):
            return
        self._sys(gid, s.user, "leave")
        alive = self.groups.remove(gid, s.user)
        self._gone(gid, s.user)
        if alive:
            self._push_group(gid)


async def amain(args):
    """Dựng Server rồi chạy cho tới khi tiến trình bị dừng (Ctrl+C)."""
    loop = asyncio.get_running_loop()
    srv = Server(loop, args.host, args.port, args.data_dir, args.cc, args.sim_loss, args.sim_delay_ms / 1000,
                 args.max_file_mb, not args.no_beacon)
    print(f"CollabNet server on TCP+UDP port {srv.port} (TCP: HELLO/ACK, UDP: encrypted streams)"
          f" | congestion control: {args.cc}")
    print(f"Server key fingerprint (clients pin this on first use): {srv.fingerprint}")
    try:
        await asyncio.Event().wait()
    finally:
        srv.close()


def main():
    """Phân tích tham số dòng lệnh, cấu hình log rồi chạy vòng lặp asyncio của server."""
    ap = argparse.ArgumentParser(description="CollabNet server")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--data-dir", default="./server_data")
    ap.add_argument("--cc", choices=["cubic", "bbr"], default="cubic")
    ap.add_argument("--max-file-mb", type=int, default=512)
    ap.add_argument("--no-beacon", action="store_true", help="tắt quảng bá tìm server trong LAN")
    ap.add_argument("--sim-loss", type=float, default=0.0, help="tỉ lệ mất gói mô phỏng (để kiểm thử)")
    ap.add_argument("--sim-delay-ms", type=float, default=0.0, help="độ trễ một chiều mô phỏng, ms (để kiểm thử)")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    loop = asyncio.SelectorEventLoop()               # SelectorEventLoop cũng dùng được add_reader trên Windows
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(amain(args))
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
