"""Dữ liệu "xã hội" phía server (kiểu Zalo): nhóm chat tự tạo, mốc "đã xem" và "truy cập lần cuối".

- `GroupStore`  : groups.json  {gid: {"name", "owner", "members": [...], "created"}}
                  gid luôn bắt đầu bằng "#" — ký tự không hợp lệ trong tên người dùng nên không thể trùng.
- `MarkStore`   : một bảng JSON nhỏ ghi đĩa có debounce, dùng cho
                  seen.json      {user: {conv: ts}}   (mốc đọc tới đâu trong từng cuộc trò chuyện)
                  last_seen.json {user: ts}           (lần cuối online, để hiện "Truy cập 5 phút trước")
- `KeyStore`    : e2e_keys.json {user: khoá công khai X25519 (hex)} cho tin nhắn riêng mã hoá đầu cuối.

Khoá cuộc trò chuyện (`conv`) luôn được viết theo góc nhìn của người dùng sở hữu mốc: "*" là chat chung,
"#..." là nhóm, còn tên người dùng là cuộc trò chuyện riêng với người đó.
"""
import json
import logging
import os
import secrets
import time

from common.fsutil import atomic_write_json

log = logging.getLogger("collabnet.social")

MAX_GROUP_NAME = 60
MAX_GROUP_MEMBERS = 100
MAX_GROUPS = 2000


def is_group(key) -> bool:
    return isinstance(key, str) and key.startswith("#")


def clean_group_name(name) -> str:
    return " ".join(str(name or "").split())[:MAX_GROUP_NAME]


class _JsonFile:
    """Nạp một lần, ghi đĩa nguyên tử có debounce (gom nhiều thay đổi nhanh vào một lần ghi)."""

    def __init__(self, path, loop, default):
        self.path, self.loop = path, loop
        self._save_handle = None
        self.data = default
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, type(default)):
                self.data = data
        except (OSError, ValueError):
            pass

    def touch(self):
        if self._save_handle is None and self.loop is not None:
            self._save_handle = self.loop.call_later(1.0, self.save)

    def save(self):
        if self._save_handle is not None:
            self._save_handle.cancel()
            self._save_handle = None
        try:
            atomic_write_json(self.path, self.data)
        except OSError:
            log.exception("cannot write %s", self.path)

    def close(self):
        if self._save_handle is not None:
            self.save()


class GroupStore(_JsonFile):
    def __init__(self, path, loop):
        super().__init__(path, loop, {})
        # Bỏ bản ghi hỏng thay vì để một mục sai định dạng làm hỏng mọi lần đăng nhập.
        self.data = {g: v for g, v in self.data.items()
                     if is_group(g) and isinstance(v, dict) and isinstance(v.get("members"), list)}

    def get(self, gid):
        return self.data.get(gid) if is_group(gid) else None

    def is_member(self, gid, user) -> bool:
        g = self.get(gid)
        return g is not None and user in g["members"]

    def of_user(self, user) -> list[dict]:
        return [self.public(gid) for gid, g in self.data.items() if user in g["members"]]

    def ids_of(self, user) -> set[str]:
        return {gid for gid, g in self.data.items() if user in g["members"]}

    def public(self, gid) -> dict:
        g = self.data[gid]
        return {"gid": gid, "name": g["name"], "owner": g["owner"], "members": list(g["members"]),
                "created": g.get("created", 0)}

    def create(self, owner, name, members) -> str:
        if len(self.data) >= MAX_GROUPS:
            raise ValueError("too many groups on this server")
        gid = "#" + secrets.token_hex(4)
        while gid in self.data:
            gid = "#" + secrets.token_hex(4)
        uniq = [owner] + [m for m in dict.fromkeys(members) if m != owner]
        self.data[gid] = {"name": name, "owner": owner, "members": uniq[:MAX_GROUP_MEMBERS], "created": time.time()}
        self.touch()
        return gid

    def rename(self, gid, name):
        self.data[gid]["name"] = name
        self.touch()

    def add(self, gid, users) -> list[str]:
        g = self.data[gid]
        added = [u for u in dict.fromkeys(users) if u not in g["members"]]
        added = added[:max(0, MAX_GROUP_MEMBERS - len(g["members"]))]
        g["members"].extend(added)
        if added:
            self.touch()
        return added

    def remove(self, gid, user) -> bool:
        """Gỡ một thành viên; trưởng nhóm rời đi thì người vào sớm nhất còn lại lên thay; hết người thì xoá nhóm.
        Trả về True nếu nhóm còn tồn tại."""
        g = self.data[gid]
        if user in g["members"]:
            g["members"].remove(user)
        if not g["members"]:
            del self.data[gid]
            self.touch()
            return False
        if g["owner"] == user:
            g["owner"] = g["members"][0]
        self.touch()
        return True


class MarkStore(_JsonFile):
    """seen.json: {user: {conv: ts}} — chỉ tăng, không bao giờ lùi."""

    def __init__(self, path, loop):
        super().__init__(path, loop, {})

    def mark(self, user, conv, ts) -> bool:
        cur = self.data.setdefault(user, {})
        if float(cur.get(conv) or 0) >= ts:
            return False
        cur[conv] = ts
        self.touch()
        return True

    def of(self, user) -> dict:
        return dict(self.data.get(user) or {})


class LastSeen(_JsonFile):
    def __init__(self, path, loop):
        super().__init__(path, loop, {})

    def stamp(self, user, ts=None):
        self.data[user] = ts or time.time()
        self.touch()


class KeyStore(_JsonFile):
    """Khoá công khai E2E mới nhất mà mỗi người dùng công bố khi đăng nhập (server không giữ khoá riêng nào)."""

    def __init__(self, path, loop):
        super().__init__(path, loop, {})

    def set(self, user, pub) -> bool:
        if self.data.get(user) == pub:
            return False
        self.data[user] = pub
        self.touch()
        return True


DATA_FILES = ("groups.json", "seen.json", "last_seen.json", "e2e_keys.json")


def data_paths(data_dir):
    return {name: os.path.join(data_dir, name) for name in DATA_FILES}
