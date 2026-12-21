"""Cổng HTTP cục bộ giữa UI trên trình duyệt và ClientCore.

Một HTTP/1.1 server nhỏ viết trực tiếp trên asyncio TCP (không framework, không WebSocket):
  * file tĩnh cho UI (JavaScript thuần phía client)
  * API JSON (fetch/XHR)
  * Server-Sent Events để cập nhật realtime (HTTP thường)
  * upload file dạng stream, có back-pressure xuống transport UDP (không đọc cả file vào RAM)

Bảo mật: mặc định chỉ bind 127.0.0.1, kiểm tra header Host (chống DNS-rebinding), và mọi POST phải có
header riêng `X-Requested-With` (chặn form gửi từ trang web lạ).
"""
import asyncio
import json
import logging
import mimetypes
import os
import sys
import urllib.parse

from common.discovery import discover
from common.protocol import MAX_TEXT, safe_filename

from .core import FILE_ID_RE, AuthError

log = logging.getLogger("collabnet.gateway")
# Giao diện web nằm ở thư mục frontend/ ở gốc repo (backend/client/gateway.py -> ../../frontend). Bản đóng gói
# PyInstaller giải nén nó vào sys._MEIPASS/frontend; COLLABNET_WEB_DIR cho phép chỉ định nơi khác.
if os.environ.get("COLLABNET_WEB_DIR"):
    WEB_DIR = os.environ["COLLABNET_WEB_DIR"]
elif getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
    WEB_DIR = os.path.join(sys._MEIPASS, "frontend")
else:
    WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "frontend")
STATIC = {"/": "index.html", "/index.html": "index.html", "/app.js": "app.js", "/i18n.js": "i18n.js", "/style.css": "style.css"}
FONT_DIR = os.path.join(WEB_DIR, "fonts")
FONTS = {f"/fonts/{n}" for n in os.listdir(FONT_DIR) if n.endswith(".woff2")} if os.path.isdir(FONT_DIR) else set()
INLINE_TYPES = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".gif": "image/gif",
                ".webp": "image/webp"}       # xem trước inline trong chat; mọi loại khác buộc tải về
CSP = "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' blob: data:; object-src 'none'; base-uri 'none'"
MAX_UPLOAD = 2 * 1024 ** 3


class HttpError(Exception):
    """Lỗi có mã HTTP rõ ràng; `_handle` chuyển thành phản hồi JSON {"ok": false, "error": ...}."""

    def __init__(self, status, msg):
        super().__init__(msg)
        self.status, self.msg = status, msg


REASONS = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found",
           409: "Conflict", 413: "Payload Too Large", 500: "Internal Server Error", 502: "Bad Gateway"}


class Gateway:
    """Nhận request HTTP của trình duyệt, chuyển thành lệnh cho ClientCore và đẩy sự kiện realtime qua SSE."""

    def __init__(self, core, host="127.0.0.1", port=8080, default_server="127.0.0.1:9000"):
        self.core, self.host, self.port, self.default_server = core, host, port, default_server
        self.server = None

    async def start(self):
        # Cổng 0 = để hệ điều hành chọn cổng trống (dùng trong kiểm thử); sau khi start, `self.port` là cổng thật
        # và là cổng được đưa vào URL cho người dùng.
        self.server = await asyncio.start_server(self._handle, self.host, self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    def close(self):
        # Chỉ đóng listener: các kết nối SSE đang mở sẽ tự kết thúc khi trình duyệt ngắt hoặc tiến trình thoát.
        if self.server:
            self.server.close()

    # ------------------------------------------------------------ hạ tầng HTTP
    async def _handle(self, reader, writer):
        # Mỗi kết nối TCP phục vụ đúng một request (Connection: close). Kiểm tra Host (chống DNS rebinding) và
        # header X-Requested-With cho POST (trình duyệt không tự gắn header này trong form cross-site -> chống CSRF).
        try:
            req = await self._read_head(reader)
            if req is None:
                return
            method, target, headers = req
            if not self._host_ok(headers.get("host", "")):
                raise HttpError(403, "bad Host header")
            if method == "POST" and headers.get("x-requested-with") != "collabnet":
                raise HttpError(403, "missing X-Requested-With")
            url = urllib.parse.urlsplit(target)
            await self._route(method, url, headers, reader, writer)
        except HttpError as exc:
            await self._send_json(writer, {"ok": False, "error": exc.msg}, exc.status)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception:                              # không bao giờ để gateway sập
            log.exception("unhandled error while serving request")   # chi tiết ở log, không trả ra trình duyệt
            try:
                await self._send_json(writer, {"ok": False, "error": "internal error"}, 500)
            except Exception:
                pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    def _host_ok(self, header: str) -> bool:
        """Chặn DNS-rebinding: Host phải là chính gateway loopback này, không phải tên do kẻ tấn công đặt."""
        host = header.strip().lower()
        if host.startswith("["):
            end = host.find("]")
            name = host[:end + 1] if end > 0 else ""
        else:
            name = host.split(":", 1)[0]
        allowed = {"127.0.0.1", "localhost", "[::1]"}
        bound = (self.host or "").strip().lower()
        if bound and bound not in ("0.0.0.0", "::", "[::]"):
            allowed.add(bound if bound.startswith("[") or ":" not in bound else f"[{bound}]")
        return name in allowed

    async def _read_head(self, reader):
        # Đọc request line + header tới dòng trống. Giới hạn tổng kích thước header để một client cục bộ
        # (hoặc trang web lạ) không thể gửi header vô hạn làm tốn bộ nhớ.
        line = await reader.readline()
        if not line:
            return None
        try:
            method, target, _ = line.decode("latin1").strip().split(" ", 2)
        except ValueError:
            raise HttpError(400, "bad request line") from None
        headers, total = {}, 0
        while True:
            raw = await reader.readline()
            total += len(raw)
            if raw in (b"\r\n", b"\n", b""):
                break
            if total > 65536:
                raise HttpError(400, "headers too large")
            k, _, v = raw.decode("latin1").partition(":")
            headers[k.strip().lower()] = v.strip()
        return method, target, headers

    async def _send(self, writer, status, body: bytes, ctype, extra=None):
        # Mặc định no-store + nosniff: dữ liệu chat/file không được cache lại và trình duyệt không tự đoán kiểu.
        hdrs = {"Content-Type": ctype, "Content-Length": len(body), "Connection": "close", "Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer", **(extra or {})}
        head = [f"HTTP/1.1 {status} {REASONS.get(status, '')}"] + [f"{k}: {v}" for k, v in hdrs.items()]
        writer.write(("\r\n".join(head) + "\r\n\r\n").encode() + body)
        await writer.drain()

    async def _send_json(self, writer, obj, status=200):
        await self._send(writer, status, json.dumps(obj).encode(), "application/json")

    @staticmethod
    async def _read_json(reader, headers):
        try:
            n = int(headers.get("content-length", 0))
        except ValueError:
            raise HttpError(400, "invalid Content-Length") from None
        if n < 0:
            raise HttpError(400, "invalid Content-Length")
        if n > 1 << 20:
            raise HttpError(413, "body too large")
        try:
            return json.loads((await reader.readexactly(n)).decode() or "{}")
        except ValueError:
            raise HttpError(400, "invalid JSON") from None

    # ------------------------------------------------------------ định tuyến
    async def _route(self, method, url, headers, reader, writer):
        core, path = self.core, url.path
        if method == "GET" and path in STATIC:
            # Chỉ phục vụ danh sách file cố định (whitelist) nên không thể đọc file ngoài thư mục web/.
            with open(os.path.join(WEB_DIR, STATIC[path]), "rb") as fh:
                body = fh.read()
            ctype = (mimetypes.guess_type(STATIC[path])[0] or "text/plain") + "; charset=utf-8"
            return await self._send(writer, 200, body, ctype,
                                    {"Content-Security-Policy": CSP})
        if method == "GET" and path in FONTS:
            with open(os.path.join(FONT_DIR, path[len("/fonts/"):]), "rb") as fh:
                return await self._send(writer, 200, fh.read(), "font/woff2",
                                        {"Cache-Control": "public, max-age=604800, immutable"})
        if method == "GET" and path == "/api/state":
            snap = core.snapshot()
            snap["default_server"] = self.default_server
            return await self._send_json(writer, snap)
        if method == "GET" and path == "/api/events":
            return await self._sse(writer)
        if method == "GET" and path == "/api/discover":
            return await self._send_json(writer, {"servers": await discover(2.2)})
        if method == "GET" and path.startswith("/api/download/"):
            q = urllib.parse.parse_qs(url.query)
            return await self._download(writer, urllib.parse.unquote(path[len("/api/download/"):]),
                                        inline="inline" in q)
        if method == "POST" and path == "/api/login":
            d = await self._read_json(reader, headers)
            try:
                host, _, port = str(d.get("server", self.default_server)).rpartition(":")
                await core.login(host or "127.0.0.1", int(port), str(d.get("user", "")), str(d.get("pass", "")))
            except AuthError as exc:
                raise HttpError(401, str(exc)) from exc
            except (ConnectionError, OSError, asyncio.TimeoutError, ValueError) as exc:
                raise HttpError(502, str(exc) or "cannot reach server") from exc
            return await self._send_json(writer, {"ok": True, "user": core.user})
        if method == "POST" and path == "/api/logout":
            await core.logout()
            return await self._send_json(writer, {"ok": True})
        if method == "POST" and path == "/api/send":
            d = await self._read_json(reader, headers)
            text = str(d.get("text", "")).strip()
            if not text:
                raise HttpError(400, "empty message")
            if len(text) > MAX_TEXT:
                raise HttpError(413, f"message too long (max {MAX_TEXT} characters)")
            try:
                mid = core.send_message(str(d.get("to", "*")), text, reply=d.get("reply") or None,
                                        fwd=bool(d.get("fwd")))
            except ConnectionError as exc:
                raise HttpError(409, str(exc)) from exc
            return await self._send_json(writer, {"ok": True, "id": mid})
        if method == "POST" and path == "/api/action":
            return await self._action(await self._read_json(reader, headers), writer)
        if method == "POST" and path == "/api/upload":
            return await self._upload(headers, reader, writer)
        raise HttpError(404, "not found")

    async def _action(self, d, writer):
        """Các thao tác kiểu Zalo trên một endpoint: {"op": ..., ...tham số}."""
        core, op = self.core, str(d.get("op", ""))
        out = {"ok": True}
        try:
            if op == "react":
                core.react(str(d.get("id", "")), str(d.get("emoji", "")))
            elif op == "recall":
                core.recall(str(d.get("id", "")))
            elif op == "pin":
                core.pin(str(d.get("id", "")), bool(d.get("on", True)))
            elif op == "typing":
                core.typing(str(d.get("to", "")))
            elif op == "seen":
                core.mark_seen(str(d.get("conv", "")), d.get("ts"))
            elif op == "group_create":
                members = d.get("members")
                if not isinstance(members, list):
                    raise HttpError(400, "members must be a list")
                out["gid"] = await core.create_group(str(d.get("name", "")), members)
            elif op == "group_edit":
                add, remove = d.get("add") or [], d.get("remove") or []
                if not isinstance(add, list) or not isinstance(remove, list):
                    raise HttpError(400, "add/remove must be lists")
                await core.edit_group(str(d.get("gid", "")), d.get("name"), add, remove)
            elif op == "group_leave":
                core.leave_group(str(d.get("gid", "")))
            elif op == "forward_file":
                out["id"] = await core.forward_file(str(d.get("to", "")), str(d.get("id", "")))
            else:
                raise HttpError(400, "unknown action")
        except (ConnectionError, ValueError, asyncio.TimeoutError) as exc:
            raise HttpError(409, str(exc) or "action failed") from exc
        return await self._send_json(writer, out)

    async def _sse(self, writer):
        # Server-Sent Events: giữ kết nối mở, mỗi sự kiện của ClientCore là một khối "event:/data:". Gửi dòng chú thích
        # ": keep-alive" mỗi 15s để proxy không ngắt và để phát hiện trình duyệt đã đóng tab.
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\n"
                     b"Connection: keep-alive\r\n\r\n")
        q = self.core.subscribe()
        try:
            while True:
                try:
                    typ, data = await asyncio.wait_for(q.get(), 15)
                    writer.write(f"event: {typ}\ndata: {json.dumps(data)}\n\n".encode())
                except asyncio.TimeoutError:
                    writer.write(b": keep-alive\n\n")
                await writer.drain()
        finally:
            self.core.unsubscribe(q)

    async def _download(self, writer, name, inline=False):
        # Ảnh xem trước được phép hiển thị inline nhưng luôn kèm CSP "sandbox": nếu file độc hại thì nó chạy
        # trong một origin riêng, không đọc được dữ liệu của ứng dụng. Mọi loại khác buộc tải về (attachment).
        path = self.core.open_download(name)
        if not path:
            raise HttpError(404, "file not found")
        size = os.path.getsize(path)
        quoted = urllib.parse.quote(os.path.basename(path))
        ctype = INLINE_TYPES.get(os.path.splitext(path)[1].lower()) if inline else None
        disp = "inline" if ctype else "attachment"
        writer.write((f"HTTP/1.1 200 OK\r\nContent-Type: {ctype or 'application/octet-stream'}\r\n"
                      f"Content-Length: {size}\r\nContent-Disposition: {disp}; filename*=UTF-8''{quoted}\r\n"
                      f"X-Content-Type-Options: nosniff\r\nContent-Security-Policy: sandbox\r\n"
                      f"Cache-Control: private, max-age=3600\r\nConnection: close\r\n\r\n").encode())
        with open(path, "rb") as fh:
            while chunk := fh.read(65536):
                writer.write(chunk)
                await writer.drain()

    async def _upload(self, headers, reader, writer):
        # Thân request là nội dung file thô; tên file/người nhận nằm trong header X-Filename / X-To (đã percent-encode).
        try:
            size = int(headers.get("content-length", ""))
        except ValueError:
            raise HttpError(400, "Content-Length required") from None
        if size < 0:
            raise HttpError(400, "invalid Content-Length")
        if size > MAX_UPLOAD:
            raise HttpError(413, "file too large")
        to = urllib.parse.unquote(headers.get("x-to", ""))
        name = safe_filename(urllib.parse.unquote(headers.get("x-filename", "file")))
        fid = headers.get("x-file-id") or None
        if fid is not None and not FILE_ID_RE.match(fid):
            raise HttpError(400, "invalid X-File-Id")
        # "*" là chat chung: core fan-out P2P tới từng người đang online và giữ outbox cho người offline.
        if not to:
            raise HttpError(400, "missing recipient")

        async def body():
            remaining = size
            while remaining > 0:
                data = await reader.read(min(65536, remaining))
                if not data:
                    raise ConnectionError("upload interrupted")
                remaining -= len(data)
                yield data
        try:
            fid = await self.core.send_file(to, name, size, body(), fid)
        except (ConnectionError, ValueError) as exc:
            raise HttpError(409, str(exc)) from exc
        await self._send_json(writer, {"ok": True, "id": fid})
