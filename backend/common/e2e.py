"""Mã hoá đầu cuối (E2E) cho tin nhắn riêng giữa hai người.

Transport đã mã hoá mọi gói tin trên đường truyền, nhưng server vẫn đọc được nội dung để định tuyến và lưu
lịch sử. Với tin nhắn riêng, client mã hoá thêm một lớp mà chỉ hai người trong cuộc giải được:

* Mỗi người dùng có một khoá X25519 dài hạn lưu trên máy mình; server chỉ giữ và phát khoá CÔNG KHAI.
* Khoá tin nhắn = HKDF-SHA256(X25519(khoá riêng của mình, khoá công khai của bạn)), salt = hai khoá công khai
  (sắp xếp) nên hai bên tính ra cùng một khoá.
* AES-256-GCM, nonce ngẫu nhiên 96 bit. AAD = id tin + người gửi + người nhận: server không thể đổi chỗ bản mã
  sang tin khác hay cuộc trò chuyện khác mà không bị phát hiện.
* Bản mã ghi kèm khoá công khai của người gửi (`s`) và người nhận (`r`), nên vẫn giải được tin cũ sau khi
  một bên đổi khoá (client nhớ mọi khoá từng thấy của mỗi người — xem ClientCore).

Giới hạn (đã ghi trong README): khoá tĩnh nên không có forward secrecy giữa các tin; lần đầu nhận khoá của
một người là tin server (TOFU) — hai người so "mã bảo mật" để chắc chắn không bị tráo khoá.
"""
import base64
import hashlib
import os
import re

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from .fsutil import atomic_write_text

VERSION = 1
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_B64 = re.compile(r"^[A-Za-z0-9+/=]{1,8192}$")
MAX_BLOB = 8192              # bản mã base64 tối đa (tin rõ tối đa MAX_TEXT = 4000 ký tự UTF-8)


class E2EError(ValueError):
    """Không giải được bản mã: sai khoá, dữ liệu bị sửa, hoặc khoá người gửi chưa từng được biết."""


def load_or_create_key(path: str) -> X25519PrivateKey:
    """Nạp khoá riêng X25519 của người dùng; chưa có thì sinh mới, ghi nguyên tử với quyền 0600."""
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            return X25519PrivateKey.from_private_bytes(bytes.fromhex(fh.read().strip()))
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    key = X25519PrivateKey.generate()
    raw = key.private_bytes(encoding=serialization.Encoding.Raw, format=serialization.PrivateFormat.Raw,
                            encryption_algorithm=serialization.NoEncryption())
    atomic_write_text(path, raw.hex(), mode=0o600)
    return key


def public_hex(priv: X25519PrivateKey) -> str:
    return priv.public_key().public_bytes(encoding=serialization.Encoding.Raw,
                                          format=serialization.PublicFormat.Raw).hex()


def valid_pub(pub) -> bool:
    return isinstance(pub, str) and bool(_HEX64.match(pub))


def valid_blob(blob) -> bool:
    """Kiểm tra hình thức bản mã (server dùng để từ chối dữ liệu rác; không cần và không thể giải mã)."""
    return (isinstance(blob, dict) and blob.get("v") == VERSION and valid_pub(blob.get("s"))
            and valid_pub(blob.get("r")) and isinstance(blob.get("n"), str) and isinstance(blob.get("c"), str)
            and len(blob["n"]) == 16 and len(blob["c"]) <= MAX_BLOB
            and bool(_B64.match(blob["n"])) and bool(_B64.match(blob["c"])))


def _key(priv: X25519PrivateKey, mine: str, peer: str) -> bytes:
    shared = priv.exchange(X25519PublicKey.from_public_bytes(bytes.fromhex(peer)))
    a, b = sorted((bytes.fromhex(mine), bytes.fromhex(peer)))
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=a + b, info=b"collabnet-e2e-dm-v1").derive(shared)


def _aad(mid: str, frm: str, to: str) -> bytes:
    return f"collabnet-e2e-v1|{mid}|{frm}|{to}".encode()


def seal(priv: X25519PrivateKey, peer_pub: str, mid: str, frm: str, to: str, text: str) -> dict:
    """Mã hoá `text` gửi từ `frm` tới `to`; trả về bản mã dạng dict JSON (đi thay cho trường "text")."""
    mine = public_hex(priv)
    nonce = os.urandom(12)
    ct = AESGCM(_key(priv, mine, peer_pub)).encrypt(nonce, text.encode(), _aad(mid, frm, to))
    return {"v": VERSION, "s": mine, "r": peer_pub,
            "n": base64.b64encode(nonce).decode(), "c": base64.b64encode(ct).decode()}


def open_blob(priv: X25519PrivateKey, blob, mid: str, frm: str, to: str, me: str, sender_keys) -> str:
    """Giải bản mã của tin `mid` (từ `frm` tới `to`) dưới góc nhìn của `me`.

    `sender_keys`: tập khoá công khai đã biết của `frm` (khi `me` là người nhận). Khoá trong bản mã không nằm
    trong tập này thì từ chối: server không thể tự sinh khoá rồi giả làm người gửi.
    """
    if not valid_blob(blob):
        raise E2EError("malformed ciphertext")
    mine = public_hex(priv)
    if frm == me:
        if blob["s"] != mine:
            raise E2EError("sent with a key this device no longer has")
        peer = blob["r"]
    else:
        if blob["r"] != mine:
            raise E2EError("encrypted for a different key")
        if blob["s"] not in sender_keys:
            raise E2EError("unknown sender key")
        peer = blob["s"]
    try:
        pt = AESGCM(_key(priv, mine, peer)).decrypt(base64.b64decode(blob["n"]), base64.b64decode(blob["c"]),
                                                    _aad(mid, frm, to))
        return pt.decode()
    except Exception as exc:
        raise E2EError("authentication failed") from exc


def safety_code(pub_a: str, pub_b: str) -> str:
    """Mã bảo mật của một cặp người dùng: hai bên thấy cùng một dãy số nếu không ai bị tráo khoá."""
    a, b = sorted((pub_a, pub_b))
    digest = hashlib.sha256(("collabnet-safety-v1" + a + b).encode()).digest()
    num = int.from_bytes(digest[:20], "big")
    digits = str(num).zfill(48)[-30:]
    return " ".join(digits[i:i + 5] for i in range(0, 30, 5))
