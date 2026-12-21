"""Transport của CollabNet: truyền tin cậy, mã hoá, đa stream trên socket UDP thô.

Thiết kế (lấy cảm hứng từ QUIC / Valve GameNetworkingSocket):

* Tầng UDP chỉ chuyển *datagram*. Độ tin cậy nằm ở đây, trong không gian người dùng.
* Nhiều **stream** một chiều độc lập dùng chung một kết nối. Mỗi tin nhắn chat
  và mỗi file là một stream riêng, nên mất gói của file lớn không chặn
  tin nhắn chat (không bị head-of-line blocking giữa các stream).
* Mỗi gói mang **số thứ tự gói mới, tăng dần** (kể cả khi gửi lại). Frame ACK chứa
  các khoảng (SACK) -> chỉ các khoảng byte *còn thiếu* được gửi lại.
* Phát hiện mất gói: ngưỡng số gói (3) + ngưỡng thời gian (9/8 RTT) + timer PTO. Khi một gói đã bị coi là
  mất lại được ACK (gói chỉ đến sai thứ tự), hai ngưỡng tự nới ra và lần giảm tốc độ do nó gây ra được hoàn tác.
* Flow control: credit theo từng stream (MAX_STREAM_DATA) = cửa sổ nhận trượt.
* Điều khiển tắc nghẽn: CUBIC / BBR thay được + pacing.
* Bảo mật: bắt tay X25519 ký bằng khoá Ed25519 của bên nhận, AES-256-GCM từng gói.
* Chịu lỗi: PING keep-alive, idle timeout, đổi địa chỉ, gửi lại bắt tay.
"""
from __future__ import annotations

import asyncio
import bisect
import itertools
import logging
import random
import socket
import struct
from collections import OrderedDict

from . import crypto
from .congestion import RateSample, make_cc
from .packet import (
    HDR,
    HDR_LEN,
    MAX_PAYLOAD,
    PT_DATA,
    PT_HANDSHAKE,
    PT_INITIAL,
    STREAM_OVERHEAD,
    TAG_LEN,
    decode_frames,
    enc_ack,
    enc_close,
    enc_max_stream_data,
    enc_ping,
    enc_stream,
)
from .rangeset import RangeSet

log = logging.getLogger("collabnet.transport")

# Các hằng số điều chỉnh (đơn vị: byte / giây). Phần lớn lấy theo RFC 9002 (QUIC loss detection).
STREAM_WINDOW = 512 * 1024      # cửa sổ nhận ban đầu / trượt của mỗi stream
MAX_ACK_DELAY = 0.025
GRANULARITY = 0.001
# Pacing được phép bù phần thời gian timer thức dậy trễ, tối đa bằng mức này. Timer asyncio trên Windows chỉ
# chính xác ~15,6 ms: nếu chỉ bù 2 ms thì mỗi nhịp timer gửi được ~1 gói (~77 KB/s) và BBR đo lại chính tốc độ
# đó, tự hạ BtlBw và kẹt ở mức này. 20 ms phủ trọn một nhịp; cwnd vẫn giới hạn lượng byte đang bay.
PACING_MAX_CREDIT = 0.02
INITIAL_RTT = 0.25
IDLE_TIMEOUT = 20.0
KEEPALIVE_INTERVAL = 4.0
SEND_BUF_HIGH = 256 * 1024      # ứng dụng ghi nên chờ (drain) khi bộ đệm vượt mức này
SEND_BUF_LOW = 64 * 1024
MAX_RECV_STREAMS = 1024
PKT_THRESHOLD = 3
TIME_THRESHOLD = 9 / 8
# Giới hạn trên khi tự nới ngưỡng phát hiện mất gói sau mỗi lần mất gói giả (gói đến sai thứ tự).
MAX_PKT_THRESHOLD = 64
MAX_TIME_THRESHOLD = 2.0
LOST_MEMORY = 1024             # số gói đã tuyên bố mất được nhớ lại để nhận ra mất gói giả
MAX_ACK_RANGES = 6
MAX_TRACKED_RANGES = 64


# ====================================================================== các stream
class SendStream:
    """Phía gửi của một stream: bộ đệm byte + sổ sách gửi lại có chọn lọc.

    Giữ các byte chưa được ACK trong `data` (bắt đầu tại offset `base`). `next` là offset byte chưa từng gửi,
    `retx` là các khoảng byte đã bị coi là mất và cần gửi lại, `acked` là các khoảng đã được ACK (có thể
    ACK không theo thứ tự). Nhờ vậy chỉ phần thật sự thiếu mới bị gửi lại.
    """

    def __init__(self, sid: int, priority: int = 0):
        self.sid, self.priority, self.served = sid, priority, 0
        self.base = 0                    # offset của data[0] (mọi byte trước đó đã được ACK)
        self.data = bytearray()          # byte chưa ACK + chưa gửi
        self.next = 0                    # offset tiếp theo chưa từng gửi
        self.fin_offset: int | None = None
        self.fin_sent = self.fin_acked = False
        self.retx: list[tuple[int, int]] = []   # các khoảng byte bị coi là mất
        self.acked = RangeSet()
        self.max_data = STREAM_WINDOW    # giới hạn flow-control của bên kia
        self.waiters: list[asyncio.Future] = []
        self.drain_cbs: list[tuple] = []   # (callback, ngưỡng giải phóng)
        self.done: asyncio.Future | None = None

    @property
    def total(self) -> int:
        return self.base + len(self.data)

    def buffered(self) -> int:
        return len(self.data)

    def has_data(self) -> bool:
        # Bỏ các khoảng retx đã được ACK (có thể xảy ra khi gói gửi lại và ACK gốc về cùng lúc),
        # sau đó còn dữ liệu nếu có phần cần gửi lại, phần chưa gửi trong hạn flow-control, hoặc FIN chưa gửi.
        while self.retx and not self.acked.missing(*self.retx[0]):
            self.retx.pop(0)
        if self.retx:
            return True
        if self.next < min(self.total, self.max_data):
            return True
        return self.fin_offset is not None and not self.fin_sent and self.next >= self.fin_offset

    def next_frame(self, max_len: int):
        """Trả về (offset, bytes, fin) cho frame STREAM kế tiếp, hoặc None nếu không còn gì để gửi."""
        # Ưu tiên gửi lại phần bị mất (retx) trước, rồi mới gửi dữ liệu mới trong giới hạn flow-control `max_data`.
        while self.retx:
            s, e = self.retx.pop(0)
            pieces = self.acked.missing(s, e)
            if not pieces:
                continue
            self.retx = pieces[1:] + self.retx
            a, b = pieces[0]
            n = min(b - a, max_len)
            if a + n < b:
                self.retx.insert(0, (a + n, b))
            fin = self.fin_offset is not None and a + n == self.fin_offset
            return a, bytes(self.data[a - self.base:a - self.base + n]), fin
        limit = min(self.total, self.max_data)
        if self.next < limit:
            n = min(limit - self.next, max_len)
            off = self.next
            self.next += n
            fin = self.fin_offset is not None and self.next == self.fin_offset
            self.fin_sent = self.fin_sent or fin
            return off, bytes(self.data[off - self.base:off - self.base + n]), fin
        if self.fin_offset is not None and not self.fin_sent and self.next == self.fin_offset:
            self.fin_sent = True
            return self.next, b"", True
        return None

    def on_acked(self, off: int, ln: int, fin: bool):
        # ACK có thể đến không theo thứ tự: chỉ giải phóng bộ đệm phần liền mạch từ `base` trở đi,
        # nhờ vậy `data` không phình theo kích thước file khi các gói cuối về trước.
        self.acked.add(off, off + ln)
        if fin:
            self.fin_acked = True
        end = self.acked.contiguous_end(self.base)
        if end > self.base:
            del self.data[:end - self.base]
            self.base = end

    def on_lost(self, off: int, ln: int, fin: bool):
        if ln > 0:
            self.retx.append((off, off + ln))
        elif fin:
            self.fin_sent = False

    def complete(self) -> bool:
        return self.fin_acked and self.fin_offset is not None and self.base >= self.fin_offset


class RecvStream:
    """Phía nhận: sắp xếp lại các đoạn đến sai thứ tự và theo dõi cửa sổ flow-control.

    Đoạn đến không đúng thứ tự được giữ trong `ooo` (sắp theo offset) và chỉ chuyển lên ứng dụng khi đã liền mạch.
    Mỗi stream có cửa sổ nhận riêng (`adv_max`): bên gửi vượt quá sẽ bị coi là vi phạm flow-control.
    """

    def __init__(self, sid: int):
        self.sid = sid
        self.next = 0
        self.ooo: list[tuple[int, bytes]] = []
        self.fin_offset: int | None = None
        self.fin_delivered = False
        self.consumed = 0
        self.adv_max = STREAM_WINDOW
        self.dirty = False

    def receive(self, off: int, data: bytes, fin: bool) -> bytes:
        end = off + len(data)
        if end > self.adv_max:
            raise ValueError("flow-control violation")
        if fin:
            self.fin_offset = end
        parts = []
        if data and end > self.next:
            if off <= self.next:
                parts.append(data[self.next - off:])
                self.next = end
            else:
                bisect.insort(self.ooo, (off, data))
            while self.ooo and self.ooo[0][0] <= self.next:
                o, d = self.ooo.pop(0)
                if o + len(d) > self.next:
                    parts.append(d[self.next - o:])
                    self.next = o + len(d)
        return b"".join(parts)

    def finished(self) -> bool:
        return self.fin_offset is not None and self.next >= self.fin_offset


class SentPacket:
    """Thông tin cần cho phát hiện mất gói và cho mẫu tốc độ giao hàng (delivery rate sample) của BBR."""

    __slots__ = ("pn", "time", "size", "frames", "delivered", "delivered_time", "first_sent", "app_limited")
    pn: int
    time: float
    size: int
    frames: list[tuple]
    delivered: int
    delivered_time: float
    first_sent: float
    app_limited: bool


# ================================================================== kết nối
class Connection:
    """Một liên kết bảo mật giữa hai đầu (client <-> server, hoặc client <-> client khi truyền file P2P).

    Trách nhiệm chính: (1) đóng gói/giải mã gói tin AES-GCM, (2) ghép/tách stream, (3) phát hiện mất gói và
    gửi lại có chọn lọc, (4) điều tốc bằng cwnd + pacing, (5) timer (PTO, idle, keep-alive, ACK trễ).
    Mọi thao tác chạy trên event loop asyncio, không dùng thread nên không cần khoá.
    API công khai cho tầng trên: open_stream, send, drain, send_done, consume, close, stats.
    """

    def __init__(self, ep: Endpoint, is_client: bool, peer_addr, cid: int, peer_cid: int,
                 send_key: bytes, recv_key: bytes, cc: str = "cubic"):
        self.ep, self.loop, self.is_client = ep, ep.loop, is_client
        self.peer_addr, self.cid, self.peer_cid = peer_addr, cid, peer_cid
        # Hai khoá riêng cho hai chiều: nonce AES-GCM (= số thứ tự gói) không bao giờ trùng với cùng một khoá.
        self.send_cipher, self.recv_cipher = crypto.PacketCipher(send_key), crypto.PacketCipher(recv_key)
        self.cc = make_cc(cc)
        now = self.loop.time()
        # --- gửi / phục hồi mất gói
        self.next_pn = 0
        self.sent: dict[int, SentPacket] = {}
        self.bytes_in_flight = 0
        self.largest_acked = -1
        self.srtt: float | None = None
        self.rttvar: float | None = None
        self.min_rtt = float("inf")
        self.latest_rtt = INITIAL_RTT
        self.pto_count = 0
        self.loss_time: float | None = None
        self.last_ae_sent = now
        # Ngưỡng phát hiện mất gói, tự nới khi phát hiện mất gói giả (kiểu RACK, RFC 8985 / RFC 9002 §6.1).
        self.pkt_threshold, self.time_threshold = PKT_THRESHOLD, TIME_THRESHOLD
        self.lost_memory: OrderedDict[int, SentPacket] = OrderedDict()
        # Đợt tắc nghẽn gần nhất mà CC đã phản ứng: thời điểm + các gói mất thuộc đợt đó. Nếu tất cả hoá ra
        # là mất gói giả thì hoàn tác phản ứng của CC.
        self.cong_event_time: float | None = None
        self.cong_event_lost: set[int] = set()
        self.pending_key: tuple | None = None   # khoá trong Endpoint.pending (phía server, lúc đang bắt tay)
        self.delivered, self.delivered_time, self.first_sent_time = 0, now, now
        self.pacing_next = 0.0
        self._pace_wait = False
        self.ping_pending = False
        # --- nhận
        self.recv_ranges = RangeSet()
        self.recv_floor = 0
        self.largest_recv = -1
        self.largest_recv_time = now
        self.ack_deadline = None
        self.ack_pending_count = 0
        # --- các stream
        self.send_streams: dict[int, SendStream] = {}
        self.recv_streams: dict[int, RecvStream] = {}
        # Các stream nhận đã kết thúc, lưu theo chỉ số `sid >> 1` (peer luôn cấp id cùng tính chẵn/lẻ, cách nhau 2)
        # trong RangeSet: các id liên tiếp gộp thành một khoảng nên bộ nhớ không tăng theo số tin nhắn.
        self.finished_recv = RangeSet()
        self._next_sid = 0 if is_client else 1      # bên gọi mở id chẵn, bên nhận mở id lẻ
        self._tick = itertools.count(1)
        # --- trạng thái
        self.closed = False
        self.close_reason = ""
        self.last_recv = self.last_send = now
        self._timer = None
        self._timer_when = None
        self._flush_scheduled = False
        self.on_stream_data = None   # (conn, sid, data, fin) -> None | False (=tự cấp credit thủ công)
        self.on_close = None         # (conn, lý do đóng)
        self.user = None             # chỗ trống để tầng ứng dụng gắn dữ liệu
        self.n_sent = self.n_lost = self.bytes_retx = self.n_spurious = self.n_undo = 0
        self._update_timer()

    # ------------------------------------------------------------ API công khai
    def open_stream(self, priority: int = 0) -> int:
        sid = self._next_sid
        self._next_sid += 2
        ss = SendStream(sid, priority)
        ss.done = self.loop.create_future()
        self.send_streams[sid] = ss
        return sid

    def send(self, sid: int, data: bytes = b"", fin: bool = False):
        ss = self.send_streams.get(sid)
        if self.closed or ss is None:
            raise ConnectionError("connection/stream closed")
        if data:
            ss.data += data
        if fin:
            ss.fin_offset = ss.total
        self._schedule_flush()

    def buffered(self, sid: int) -> int:
        ss = self.send_streams.get(sid)
        return ss.buffered() if ss else 0

    def acked_offset(self, sid: int):
        ss = self.send_streams.get(sid)
        return ss.base if ss else None

    def set_drain_callback(self, sid: int, cb, below: int = SEND_BUF_LOW):
        """Gọi `cb` một lần khi bộ đệm của stream xuống dưới `below` byte.

        Tầng ứng dụng có thể dùng ngưỡng riêng cao hơn SEND_BUF_LOW: chờ mốc nhỏ
        của SEND_BUF_LOW sẽ làm chững cả một cửa sổ tắc nghẽn.
        """
        ss = self.send_streams.get(sid)
        if ss is None or self.closed or ss.buffered() < below:
            self.loop.call_soon(self._safe_cb, cb)
            return
        ss.drain_cbs.append((cb, below))

    @staticmethod
    def _safe_cb(cb):
        try:
            cb()
        except Exception:
            log.exception("drain callback failed")

    async def drain(self, sid: int):
        """Back-pressure: chờ tới khi bộ đệm gửi của stream xuống dưới mốc cao."""
        ss = self.send_streams.get(sid)
        while ss is not None and ss.buffered() >= SEND_BUF_HIGH and not self.closed:
            fut = self.loop.create_future()
            ss.waiters.append(fut)
            await fut
        if self.closed:
            raise ConnectionError("connection closed")

    def send_done(self, sid: int):
        """Future trả về True khi mọi byte (và FIN) của stream đã được ACK."""
        ss = self.send_streams.get(sid)
        if ss is None:
            fut = self.loop.create_future()
            fut.set_result(True)
            return fut
        return ss.done

    def consume(self, sid: int, n: int):
        """Báo cho transport biết ứng dụng đã xử lý thêm `n` byte của stream `sid`."""
        rs = self.recv_streams.get(sid)
        if rs is None or n <= 0:
            return
        rs.consumed += n
        if rs.consumed + STREAM_WINDOW - rs.adv_max >= STREAM_WINDOW // 2:
            rs.adv_max = rs.consumed + STREAM_WINDOW
            rs.dirty = True
            self._schedule_flush()

    def close(self, code: int = 0, reason: str = ""):
        if self.closed:
            return
        payload = enc_close(code, reason)
        for _ in range(3):                      # gửi 3 lần cho chắc; frame CLOSE không được gửi lại theo cơ chế mất gói
            self._send_packet(payload)
        self._terminate(f"closed locally: {reason}")

    def stats(self) -> dict:
        return {"cc": self.cc.name, "cc_state": self.cc.state,
                "srtt_ms": round((self.srtt or 0) * 1000, 2),
                "min_rtt_ms": round(self.min_rtt * 1000, 2) if self.min_rtt != float("inf") else 0,
                "cwnd": int(self.cc.cwnd), "in_flight": self.bytes_in_flight,
                "sent_pkts": self.n_sent, "lost_pkts": self.n_lost, "retx_bytes": self.bytes_retx,
                "spurious_losses": self.n_spurious, "reorder_threshold": self.pkt_threshold}

    # ------------------------------------------------------------ đường nhận
    def on_datagram(self, hdr: bytes, pn: int, ct: bytes, addr):
        # Luồng xử lý gói đến: giải mã (sai tag -> bỏ lặng lẽ) -> loại gói trùng/replay -> xử lý từng frame
        # -> lên lịch ACK -> thử gửi tiếp. Địa chỉ nguồn chỉ được cập nhật SAU khi giải mã thành công,
        # nên kẻ giả mạo không thể "kéo" kết nối sang địa chỉ khác.
        if self.closed:
            return
        try:
            pt = self.recv_cipher.open(pn, hdr, ct)
        except Exception:
            return                               # gói giả mạo / hỏng -> bỏ lặng lẽ
        if pn < self.recv_floor or self.recv_ranges.contains(pn):
            return                               # gói phát lại / trùng
        now = self.loop.time()
        self.last_recv = now
        if addr != self.peer_addr:
            log.info("peer address migrated %s -> %s", self.peer_addr, addr)
            self.peer_addr = addr
        prev_largest = self.largest_recv
        self.recv_ranges.add(pn, pn + 1)
        floor = self.recv_ranges.prune_oldest(MAX_TRACKED_RANGES)
        self.recv_floor = max(self.recv_floor, floor)
        if pn > self.largest_recv:
            self.largest_recv, self.largest_recv_time = pn, now
        try:
            frames = decode_frames(pt)
        except ValueError:
            self.close(2, "malformed frame")
            return
        ack_eliciting = False
        for f in frames:
            k = f[0]
            if k == "S":
                ack_eliciting = True
                self._on_stream_frame(f[1], f[2], f[3], f[4])
            elif k == "A":
                self._on_ack(f[1], f[2], now)
            elif k == "M":
                ack_eliciting = True
                ss = self.send_streams.get(f[1])
                if ss and f[2] > ss.max_data:
                    ss.max_data = f[2]
            elif k == "P":
                ack_eliciting = True
            elif k == "C":
                self._terminate(f"peer closed: {f[2]} (code {f[1]})")
            if self.closed:
                return
        if ack_eliciting:
            self.ack_pending_count += 1
            immediate = self.ack_pending_count >= 2 or pn != prev_largest + 1
            d = now if immediate else now + MAX_ACK_DELAY
            if self.ack_deadline is None or d < self.ack_deadline:
                self.ack_deadline = d
        self._flush()

    def _on_stream_frame(self, sid: int, off: int, data: bytes, fin: bool):
        if self.finished_recv.contains(sid >> 1):
            return                               # stream đã kết thúc: bỏ qua gói trùng / đến muộn
        if (sid % 2 == 0) == self.is_client:     # id cùng tính chẵn/lẻ đó thuộc về stream GỬI của chúng ta
            return
        rs = self.recv_streams.get(sid)
        if rs is None:
            if len(self.recv_streams) >= MAX_RECV_STREAMS:
                self.close(3, "too many streams")
                return
            rs = self.recv_streams[sid] = RecvStream(sid)
        try:
            chunk = rs.receive(off, data, fin)
        except ValueError:
            self.close(3, "flow-control violation")
            return
        fin_now = rs.finished() and not rs.fin_delivered
        if not chunk and not fin_now:
            return
        rs.fin_delivered = rs.fin_delivered or fin_now
        auto = True
        if self.on_stream_data:
            try:
                auto = self.on_stream_data(self, sid, chunk, fin_now) is not False
            except Exception:
                log.exception("stream callback failed")
        if auto:
            self.consume(sid, len(chunk))
        if fin_now:
            self.recv_streams.pop(sid, None)
            self.finished_recv.add(sid >> 1, (sid >> 1) + 1)

    # ------------------------------------------------------------ xử lý ACK / mất gói
    def _on_ack(self, ranges, delay_us: int, now: float):
        # ACK do peer gửi nên phải kiểm tra: dải vượt quá số gói đã gửi là vô lý (peer lỗi hoặc độc hại).
        if ranges[0][1] >= self.next_pn:
            return                                # ACK cho thứ chưa từng gửi
        if self.lost_memory:
            self._detect_spurious(ranges)
        acked = self._packets_in_ranges(ranges)
        if not acked:
            return
        largest = max(p.pn for p in acked)
        rtt_for_cc = None
        if largest > self.largest_acked:
            self.largest_acked = largest
            p = next(p for p in acked if p.pn == largest)
            self.latest_rtt = now - p.time
            self.min_rtt = min(self.min_rtt, self.latest_rtt)
            adj = self.latest_rtt - min(delay_us / 1e6, MAX_ACK_DELAY)
            if adj < self.min_rtt:
                adj = self.latest_rtt
            if self.srtt is None:
                self.srtt, self.rttvar = adj, adj / 2
            else:
                assert self.rttvar is not None
                self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - adj)
                self.srtt = 0.875 * self.srtt + 0.125 * adj
            rtt_for_cc = adj
        for p in sorted(acked, key=lambda x: x.pn):
            self._on_packet_acked(p, now, rtt_for_cc if p.pn == largest else None)
        self.pto_count = 0
        self._detect_loss(now)
        self._check_drain()

    def _packets_in_ranges(self, ranges) -> list:
        """Các gói đang chờ ACK (`self.sent`) có packet number nằm trong `ranges` (đoạn đóng [s, e]).

        Khoảng nhỏ được tra trực tiếp theo packet number; chỉ khoảng lớn hơn số gói đang bay mới quét `sent`.
        Dict theo pn để khoảng chồng lấn (peer lỗi/độc hại) không làm một gói bị xử lý hai lần.
        """
        sent, found = self.sent, {}
        for s, e in ranges:
            if e - s < len(sent):
                for pn in range(s, e + 1):
                    p = sent.get(pn)
                    if p is not None:
                        found[pn] = p
            else:
                for pn, p in sent.items():
                    if s <= pn <= e:
                        found[pn] = p
        return list(found.values())

    def _on_packet_acked(self, p: SentPacket, now: float, rtt):
        del self.sent[p.pn]
        self.bytes_in_flight -= p.size
        self.delivered += p.size
        # Khoảng đo = max(send_elapsed, ack_elapsed) (draft-cheng-iccrg-delivery-rate-estimation). ack_elapsed phải
        # tính từ `p.delivered_time` (mốc lúc gói được gửi) TRƯỚC khi cập nhật `self.delivered_time`; nếu không nó
        # luôn bằng 0 và BBR ước lượng BtlBw quá cao (gói gửi dồn -> send_elapsed ~ 0 -> tốc độ "vô hạn").
        send_elapsed = p.time - p.first_sent
        ack_elapsed = now - p.delivered_time
        interval = max(send_elapsed, ack_elapsed, 1e-6)
        sample = RateSample((self.delivered - p.delivered) / interval, p.delivered, p.app_limited)
        self.delivered_time = now
        self.first_sent_time = p.time
        self.cc.on_ack(now, p.size, p.time, rtt, sample, self.bytes_in_flight, self.srtt)
        for f in p.frames:
            if f[0] == "S":
                ss = self.send_streams.get(f[1])
                if ss:
                    ss.on_acked(f[2], f[3], f[4])
                    if ss.complete():
                        self._finish_send_stream(ss)

    def _finish_send_stream(self, ss: SendStream):
        self.send_streams.pop(ss.sid, None)
        if ss.done and not ss.done.done():
            ss.done.set_result(True)
        self._release(ss)

    def _release(self, ss: SendStream):
        """Đánh thức mọi tác vụ đang chờ (khi stream hoặc kết nối kết thúc)."""
        for w in ss.waiters:
            if not w.done():
                w.set_result(None)
        ss.waiters = []
        cbs, ss.drain_cbs = ss.drain_cbs, []
        for cb, _below in cbs:
            self._safe_cb(cb)

    def _check_drain(self):
        for ss in list(self.send_streams.values()):
            buffered = ss.buffered()
            if ss.waiters and buffered < SEND_BUF_LOW:
                for w in ss.waiters:
                    if not w.done():
                        w.set_result(None)
                ss.waiters = []
            if not ss.drain_cbs:
                continue
            ready = [cb for cb, below in ss.drain_cbs if buffered < below]
            if not ready:
                continue
            ss.drain_cbs = [(cb, below) for cb, below in ss.drain_cbs if buffered >= below]
            for cb in ready:
                self._safe_cb(cb)

    def _detect_loss(self, now: float):
        # Một gói bị coi là mất khi: có gói gửi sau nó từ 3 vị trí trở lên đã được ACK (ngưỡng gói),
        # hoặc đã quá 9/8 RTT kể từ lúc gửi (ngưỡng thời gian). Gói chưa đủ điều kiện đặt `loss_time` để hẹn kiểm tra lại.
        if self.largest_acked < 0:
            return
        loss_delay = max(self.time_threshold * max(self.srtt or INITIAL_RTT, self.latest_rtt), GRANULARITY)
        lost, self.loss_time = [], None
        for pn, p in self.sent.items():
            if pn > self.largest_acked:
                break
            if pn <= self.largest_acked - self.pkt_threshold or now - p.time >= loss_delay:
                lost.append(p)
            else:
                t = p.time + loss_delay
                if self.loss_time is None or t < self.loss_time:
                    self.loss_time = t
        if lost:
            self._on_packets_lost(lost, now)

    def _on_packets_lost(self, lost, now: float):
        for p in lost:
            del self.sent[p.pn]
            self.bytes_in_flight -= p.size
            self.n_lost += 1
            self._requeue(p, count_retx=True)
            self.lost_memory[p.pn] = p
        while len(self.lost_memory) > LOST_MEMORY:
            self.lost_memory.popitem(last=False)
        if self.cc.on_congestion(now, max(p.time for p in lost)):
            self.cong_event_time, self.cong_event_lost = now, {p.pn for p in lost}
        elif self.cong_event_time is not None:
            # Gói gửi trước khi CC phản ứng thuộc cùng đợt; gói gửi sau đó là một đợt mới CC đã bỏ qua.
            self.cong_event_lost.update(p.pn for p in lost if p.time <= self.cong_event_time)

    def _detect_spurious(self, ranges):
        """Gói đã bị tuyên bố mất nhưng nay được ACK: nó chỉ đến sai thứ tự (mất gói giả).

        Nới ngưỡng gói theo đúng khoảng lệch quan sát được và nới ngưỡng thời gian, đánh dấu dữ liệu của gói
        là đã nhận (khỏi gửi lại), rồi hoàn tác phản ứng của CC nếu cả đợt tắc nghẽn hoá ra là mất gói giả.
        """
        largest = max(self.largest_acked, ranges[0][1])
        spurious = [pn for pn in self.lost_memory if any(s <= pn <= e for s, e in ranges)]
        for pn in spurious:
            p = self.lost_memory.pop(pn)
            self.n_spurious += 1
            self.pkt_threshold = min(max(self.pkt_threshold, largest - pn + 1), MAX_PKT_THRESHOLD)
            self.time_threshold = min(self.time_threshold + 1 / 8, MAX_TIME_THRESHOLD)
            for f in p.frames:
                if f[0] == "S":
                    ss = self.send_streams.get(f[1])
                    if ss:
                        ss.on_acked(f[2], f[3], f[4])
                        if ss.complete():
                            self._finish_send_stream(ss)
            if self.cong_event_lost:
                self.cong_event_lost.discard(pn)
                if not self.cong_event_lost:
                    self.cc.undo_congestion()
                    self.n_undo += 1
                    self.cong_event_time = None

    def _requeue(self, p: SentPacket, count_retx=False):
        for f in p.frames:
            if f[0] == "S":
                ss = self.send_streams.get(f[1])
                if ss:
                    ss.on_lost(f[2], f[3], f[4])
                    if count_retx:
                        self.bytes_retx += f[3]
            elif f[0] == "M":
                rs = self.recv_streams.get(f[1])
                if rs:
                    rs.dirty = True

    # ------------------------------------------------------------ đường gửi
    def _schedule_flush(self):
        if not self._flush_scheduled and not self.closed:
            self._flush_scheduled = True
            self.loop.call_soon(self._do_flush)

    def _do_flush(self):
        self._flush_scheduled = False
        self._flush()

    def _has_stream_data(self) -> bool:
        return any(ss.has_data() for ss in self.send_streams.values())

    def _has_data(self) -> bool:
        return (self.ping_pending or any(rs.dirty for rs in self.recv_streams.values())
                or self._has_stream_data())

    def _pacing_rate(self):
        r = self.cc.pacing_rate(self.srtt)
        return r if r else None

    def _flush(self, probes: int = 0):
        if self.closed:
            return
        now = self.loop.time()
        self._pace_wait = False
        while not self.closed:
            window_ok = self.bytes_in_flight < self.cc.cwnd
            pace_ok = now >= self.pacing_next - 1e-4
            if window_ok and not pace_ok:
                self._pace_wait = True
            built = self._build(now, probes > 0 or (window_ok and pace_ok))
            if built is None:
                break
            self._transmit(now, *built)
            probes = max(0, probes - 1)
            now = self.loop.time()
        self._update_timer()

    def _ack_ranges(self):
        return [(a, b - 1) for a, b in reversed(self.recv_ranges.r)][:MAX_ACK_RANGES]

    def _build(self, now: float, allow_data: bool):
        # Lắp một datagram: ACK (nếu cần) + PING + cấp thêm credit + các frame STREAM. Các stream được duyệt
        # theo (độ ưu tiên, lần phục vụ gần nhất) nên tin nhắn (ưu tiên 0) luôn đi trước file (ưu tiên 1)
        # và các stream cùng mức luân phiên công bằng. Trả về None nếu không có gì để gửi.
        budget = MAX_PAYLOAD
        ack_part = None
        if self.ack_deadline is not None:
            delay = int(max(0.0, now - self.largest_recv_time) * 1e6)
            ack_part = enc_ack(self._ack_ranges(), min(delay, 0xFFFFFFFF))
            budget -= len(ack_part)
        ack_due = self.ack_deadline is not None and now >= self.ack_deadline - 1e-6
        parts: list[bytes] = []
        frames: list[tuple] = []
        ae = False
        if allow_data:
            if self.ping_pending:
                parts.append(enc_ping())
                frames.append(("P",))
                budget -= 1
                ae = True
                self.ping_pending = False
            for rs in self.recv_streams.values():
                if rs.dirty and budget >= 13:
                    parts.append(enc_max_stream_data(rs.sid, rs.adv_max))
                    frames.append(("M", rs.sid))
                    budget -= 13
                    rs.dirty = False
                    ae = True
            order = sorted(self.send_streams.values(), key=lambda s: (s.priority, s.served))
            progress = True
            while progress and budget > STREAM_OVERHEAD + 1:
                progress = False
                for ss in order:
                    if budget <= STREAM_OVERHEAD + 1:
                        break
                    fr = ss.next_frame(budget - STREAM_OVERHEAD)
                    if fr is None:
                        continue
                    off, data, fin = fr
                    parts.append(enc_stream(ss.sid, off, data, fin))
                    frames.append(("S", ss.sid, off, len(data), fin))
                    budget -= STREAM_OVERHEAD + len(data)
                    ss.served = next(self._tick)
                    ae = progress = True
        if not parts and not (ack_part is not None and ack_due):
            return None
        if ack_part is not None:
            parts.insert(0, ack_part)
            self.ack_deadline = None
            self.ack_pending_count = 0
        return b"".join(parts), frames, ae

    def _send_packet(self, payload: bytes) -> int:
        if self.next_pn >= (1 << 64) - 1:
            self._terminate("packet number space exhausted")
            return self.next_pn
        pn = self.next_pn
        self.next_pn += 1
        hdr = HDR.pack(PT_DATA, self.peer_cid, pn)
        self.ep.send_datagram(hdr + self.send_cipher.seal(pn, hdr, payload), self.peer_addr)
        self.last_send = self.loop.time()
        return pn

    def _transmit(self, now: float, payload: bytes, frames, ae: bool):
        pn = self._send_packet(payload)
        self.n_sent += 1
        if not ae:
            return                                # gói chỉ chứa ACK không được theo dõi / không tính là đang bay
        size = HDR_LEN + len(payload) + TAG_LEN
        sp = SentPacket()
        sp.pn, sp.time, sp.size, sp.frames = pn, now, size, frames
        sp.delivered, sp.delivered_time, sp.first_sent = self.delivered, self.delivered_time, self.first_sent_time
        sp.app_limited = not self._has_stream_data()
        self.sent[pn] = sp
        self.bytes_in_flight += size
        self.last_ae_sent = now
        self.cc.on_sent(now, size, self.bytes_in_flight)
        rate = self._pacing_rate()
        if rate:
            self.pacing_next = max(self.pacing_next, now - PACING_MAX_CREDIT) + size / rate

    # ------------------------------------------------------------ timer
    def _pto_interval(self) -> float:
        # Probe Timeout (RFC 9002): srtt + 4*rttvar + max_ack_delay, nhân đôi sau mỗi lần PTO liên tiếp (tối đa 2^6).
        srtt = self.srtt if self.srtt is not None else INITIAL_RTT
        var = self.rttvar if self.rttvar is not None else INITIAL_RTT / 2
        return (srtt + max(4 * var, GRANULARITY) + MAX_ACK_DELAY) * (2 ** min(self.pto_count, 6))

    def _update_timer(self):
        if self.closed:
            return
        d = [self.last_recv + IDLE_TIMEOUT]
        if self.loss_time is not None:
            d.append(self.loss_time)
        elif self.sent:
            d.append(self.last_ae_sent + self._pto_interval())
        else:
            d.append(self.last_send + KEEPALIVE_INTERVAL)
        if self.ack_deadline is not None:
            d.append(self.ack_deadline)
        if self._pace_wait and self._has_data():
            d.append(self.pacing_next)
        when = min(d)
        if self._timer is not None:
            if abs(self._timer_when - when) < 1e-4:
                return
            self._timer.cancel()
        self._timer_when = when
        self._timer = self.loop.call_at(max(when, self.loop.time()), self._on_timer)

    def _on_timer(self):
        # Một timer duy nhất phục vụ: idle timeout, kiểm tra mất gói theo thời gian, PTO (gửi probe), keep-alive.
        self._timer = self._timer_when = None
        if self.closed:
            return
        now = self.loop.time()
        if now - self.last_recv >= IDLE_TIMEOUT:
            self._terminate("idle timeout")
            return
        probes = 0
        if self.loss_time is not None and now >= self.loss_time - 1e-6:
            self._detect_loss(now)
        elif self.sent and now >= self.last_ae_sent + self._pto_interval() - 1e-6:
            self.pto_count += 1
            for p in list(self.sent.values())[:2]:       # gửi lại dữ liệu cũ nhất như một probe
                self._requeue(p)
            if self.pto_count == 3:
                self.cc.on_persistent_congestion(now)
                self.cong_event_time, self.cong_event_lost = None, set()   # tắc nghẽn thật: không hoàn tác
            if not self._has_stream_data():
                self.ping_pending = True
            probes = 2
        if not self.sent and now - self.last_send >= KEEPALIVE_INTERVAL:
            self.ping_pending = True                      # nhịp tim (heartbeat)
        self._flush(probes)

    def _terminate(self, reason: str):
        if self.closed:
            return
        self.closed, self.close_reason = True, reason
        if self._timer:
            self._timer.cancel()
        self.ep._remove(self)
        for ss in list(self.send_streams.values()):
            if ss.done and not ss.done.done():
                ss.done.set_result(False)
            self._release(ss)
        if self.on_close:
            self.loop.call_soon(self.on_close, self, reason)


# ==================================================================== điểm cuối (endpoint)
class Endpoint:
    """Sở hữu socket UDP thô, phân phối datagram cho từng Connection và chạy bắt tay.

    Gói đến được chuyển cho Connection theo connection id đích trong header, nhờ vậy client đổi địa chỉ vẫn
    giữ được kết nối. `sim_loss/sim_delay/sim_jitter` mô phỏng mạng xấu để kiểm thử. Lưu ý đã biết: chưa có
    "retry token" nên Initial giả mạo có thể chiếm tối đa `max_conns` slot trong IDLE_TIMEOUT giây.

    Trên Windows, ProactorEventLoop không hỗ trợ `add_reader()`, nên Endpoint tự chọn: `add_reader` nếu được,
    ngược lại một task `sock_recvfrom`.
    """

    def __init__(self, loop, bind=("0.0.0.0", 0), identity=None, cc="cubic", sim_loss=0.0, sim_delay=0.0,
                 sim_jitter=0.0, max_conns=512):
        self.loop, self.identity, self.cc = loop, identity, cc
        self.sim_loss, self.sim_delay, self.sim_jitter = sim_loss, sim_delay, sim_jitter
        self.max_conns = max_conns
        self.conns: dict[int, Connection] = {}
        self.pending: dict[tuple, tuple] = {}       # phía nhận: (addr, client_cid) -> (conn, phản hồi đã lưu)
        self.on_accept = None
        self._hs: tuple | None = None
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setblocking(False)
        for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
            try:
                self.sock.setsockopt(socket.SOL_SOCKET, opt, 4 * 1024 * 1024)
            except OSError:
                pass
        self.sock.bind(bind)
        self.addr = self.sock.getsockname()
        # Chọn cơ chế đọc phù hợp với loại event loop đang chạy (xem docstring của class).
        self._read_task = None
        try:
            loop.add_reader(self.sock.fileno(), self._on_readable)
        except (NotImplementedError, AttributeError):      # ProactorEventLoop (mặc định trên Windows)
            self._read_task = loop.create_task(self._read_loop())

    # ---- hạ tầng
    def _new_cid(self) -> int:
        while True:
            c = random.getrandbits(32)
            if c and c not in self.conns:
                return c

    def _on_readable(self):
        # Đường đọc của SelectorEventLoop: xử lý tối đa 512 datagram mỗi lần được báo để nhường lại cho timer/
        # tác vụ khác (vẫn còn gói thì level-triggered sẽ gọi lại ngay).
        for _ in range(512):
            try:
                data, addr = self.sock.recvfrom(2048)
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                continue                              # ví dụ lỗi ICMP port-unreachable hiện ra trên Windows
            self._handle(data, addr)

    async def _read_loop(self):
        """Đường đọc dự phòng cho loop không hỗ trợ `add_reader` (ProactorEventLoop trên Windows)."""
        while True:
            try:
                data, addr = await self.loop.sock_recvfrom(self.sock, 2048)
            except asyncio.CancelledError:
                raise
            except OSError:
                if self.sock.fileno() < 0:
                    return                            # endpoint đã đóng -> kết thúc task
                await asyncio.sleep(0.01)             # lỗi tạm thời: chờ ngắn, tránh vòng lặp ăn CPU
                continue
            self._handle(data, addr)

    def _handle(self, data: bytes, addr):
        # Một điểm duy nhất bắt lỗi khi xử lý datagram: gói hỏng không được làm chết task đọc.
        try:
            self._dispatch(data, addr)
        except Exception:
            log.exception("error while handling datagram from %s", addr)

    def send_datagram(self, data: bytes, addr):
        if self.sim_loss and random.random() < self.sim_loss:
            return                                    # mất gói mô phỏng
        if self.sim_delay or self.sim_jitter:
            self.loop.call_later(self.sim_delay + random.random() * self.sim_jitter, self._raw_send, data, addr)
        else:
            self._raw_send(data, addr)

    def _raw_send(self, data, addr):
        try:
            self.sock.sendto(data, addr)
        except OSError:
            pass                                      # đầy bộ đệm / mạng hỏng: coi như mất gói

    def _remove(self, conn: Connection):
        self.conns.pop(conn.cid, None)
        key = conn.pending_key
        if key:
            self.pending.pop(key, None)

    def close(self):
        for c in list(self.conns.values()):
            c._terminate("endpoint closed")
        if self._read_task is not None:
            self._read_task.cancel()
            self._read_task = None
        try:
            self.loop.remove_reader(self.sock.fileno())
        except Exception:
            pass                                      # loop không hỗ trợ reader / socket đã đóng
        self.sock.close()

    # ---- phân phối datagram
    def _dispatch(self, data: bytes, addr):
        if len(data) < HDR_LEN:
            return
        typ, cid, pn = HDR.unpack_from(data)
        if typ == PT_DATA:
            conn = self.conns.get(cid)
            if conn:
                conn.on_datagram(data[:HDR_LEN], pn, data[HDR_LEN:], addr)
        elif typ == PT_INITIAL and self.identity is not None:
            self._on_initial(data, addr)
        elif typ == PT_HANDSHAKE and self._hs is not None:
            self._on_handshake(data, addr)

    # ---- phía nhận của bắt tay
    def _on_initial(self, data: bytes, addr):
        # Server nhận ClientHello (cid client + khoá X25519): sinh khoá tạm, ký bản ghi bắt tay bằng khoá Ed25519
        # của server, dẫn xuất khoá phiên rồi trả ServerHello. Initial gửi lại (do mất gói) nhận lại đúng bản trả lời cũ.
        body = data[HDR_LEN:]
        if len(body) != 36:
            return
        ccid, = struct.unpack_from("!I", body)
        cpub = body[4:36]
        key = (addr, ccid)
        ent = self.pending.get(key)
        if ent:                                       # Initial gửi lại -> trả lại phản hồi đã lưu
            if not ent[0].closed:
                self.send_datagram(ent[1], addr)
            return
        if len(self.conns) >= self.max_conns:
            return
        try:
            spriv, spub = crypto.new_ephemeral()
            scid = self._new_cid()
            k_c2s, k_s2c = crypto.derive_keys(spriv, cpub, cpub, spub)
        except Exception:
            return
        sig = crypto.sign(self.identity, crypto.transcript(cpub, spub, ccid, scid))
        reply = (HDR.pack(PT_HANDSHAKE, ccid, 0) + struct.pack("!I", scid) + spub
                 + crypto.public_bytes(self.identity) + sig)
        conn = Connection(self, False, addr, scid, ccid, k_s2c, k_c2s, self.cc)
        conn.pending_key = key
        self.conns[scid] = conn
        self.pending[key] = (conn, reply)
        self.send_datagram(reply, addr)
        if self.on_accept:
            self.on_accept(conn)

    # ---- phía gọi của bắt tay
    async def connect(self, addr, verify=None, timeout: float = 6.0) -> Connection:
        # Client gửi Initial và gửi lại với backoff (0.25s -> 1s) cho tới khi nhận ServerHello hoặc hết `timeout`.
        # `verify(static_pub)` do ứng dụng cung cấp (ghim TOFU); ném lỗi nếu khoá server không được tin.
        cpriv, cpub = crypto.new_ephemeral()
        ccid = self._new_cid()
        fut = self.loop.create_future()
        self._hs = (ccid, cpriv, cpub, addr, fut, verify)
        pkt = HDR.pack(PT_INITIAL, 0, 0) + struct.pack("!I", ccid) + cpub
        deadline, delay = self.loop.time() + timeout, 0.25
        try:
            while True:
                self.send_datagram(pkt, addr)
                remaining = deadline - self.loop.time()
                if remaining <= 0:
                    raise ConnectionError("handshake timeout: server unreachable")
                try:
                    return await asyncio.wait_for(asyncio.shield(fut), min(delay, remaining))
                except asyncio.TimeoutError:
                    delay = min(delay * 2, 1.0)
        finally:
            self._hs = None

    def _on_handshake(self, data: bytes, addr):
        assert self._hs is not None                   # chỉ được gọi khi đang chờ ServerHello
        # Xác thực ServerHello: chữ ký Ed25519 trên transcript (gồm cả hai khoá tạm và hai connection id)
        # rồi mới gọi `verify` (ghim TOFU của ứng dụng). Sai chữ ký/khoá lạ -> đánh thức `fut` bằng lỗi,
        # không bao giờ thiết lập khoá phiên từ một bản bắt tay không tin được.
        ccid, cpriv, cpub, _haddr, fut, verify = self._hs
        _, cid, _ = HDR.unpack_from(data)
        body = data[HDR_LEN:]
        if cid != ccid or fut.done() or len(body) != 4 + 32 + 32 + 64:
            return
        scid, = struct.unpack_from("!I", body)
        spub, static, sig = body[4:36], body[36:68], body[68:132]
        try:
            if not crypto.verify(static, sig, crypto.transcript(cpub, spub, ccid, scid)):
                raise ConnectionError("server signature invalid")
            if verify:
                verify(static)
            k_c2s, k_s2c = crypto.derive_keys(cpriv, spub, cpub, spub)
        except Exception as exc:
            fut.set_exception(exc if isinstance(exc, ConnectionError) else ConnectionError(str(exc)))
            return
        conn = Connection(self, True, addr, ccid, scid, k_c2s, k_s2c, self.cc)
        self.conns[ccid] = conn
        fut.set_result(conn)
