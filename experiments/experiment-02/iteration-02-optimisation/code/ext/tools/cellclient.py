#!/usr/bin/env python3
"""A tiny client for a cell's port 7000 (IMPLEMENTATION-SPEC-2.md 5.1), for tests of ext/server.c and ext/writer.c.

Frames: u32 len, u32 req_id, u8 type, payload (little-endian); str in requests = u16 length + bytes; credentials are
16 raw bytes (HMAC-SHA256(hex-decoded secret, 16 raw user-id bytes)[0:16]); changes carry a 32-byte args hash.
"""
import hashlib
import hmac
import json
import socket
import struct
import uuid

FT_REQUEST, FT_RESPONSE, FT_PING, FT_PONG, FT_MAP_REQ, FT_MAP_RESP, FT_ADMIN_REQ, FT_ADMIN_RESP = 1, 2, 3, 4, 5, 6, 7, 8
FT_FORWARD, FT_SCATTER_REQ, FT_SCATTER_RESP, FT_EXISTS_REQ, FT_EXISTS_RESP = 9, 10, 11, 12, 13

OPS = {
    "register": 1, "change_display_name": 2, "delete_account": 3, "lookup_user": 4, "lookup_handle": 5,
    "follow": 6, "unfollow": 7, "block": 8, "unblock": 9, "list_following": 10, "create_post": 11,
    "delete_post": 12, "read_post": 13, "like": 14, "unlike": 15, "comment": 16, "reply": 17,
    "delete_comment": 18, "read_comments": 19, "read_replies": 20, "read_feed": 21,
    "read_author_posts": 22, "request_outcome": 23,
}
CHANGES = {"register", "change_display_name", "delete_account", "follow", "unfollow", "block", "unblock",
           "create_post", "delete_post", "like", "unlike", "comment", "reply", "delete_comment"}
OUTCOMES = ["ok", "invalid", "not_found", "forbidden", "overloaded", "unavailable", "timed_out", "restart_paging"]

ZERO = uuid.UUID(int=0)


def credential(secret_hex: str, user: uuid.UUID) -> bytes:
    return hmac.new(bytes.fromhex(secret_hex), user.bytes, hashlib.sha256).digest()[:16]


def args_hash(action: str, args: dict) -> bytes:
    canon = json.dumps({"action": action, "args": args}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode()).digest()


def s16(x) -> bytes:
    b = x.encode() if isinstance(x, str) else x
    return struct.pack("<H", len(b)) + b


def fields(action: str, a: dict) -> bytes:
    u = lambda k: uuid.UUID(a[k]).bytes if isinstance(a[k], str) else a[k].bytes
    post = lambda: u("author") + u("post")
    if action == "register":
        return s16(a["handle"]) + s16(a["display_name"])
    if action == "change_display_name":
        return s16(a["display_name"])
    if action in ("delete_account", "request_outcome"):
        return b""
    if action == "lookup_user":
        return u("user_id")
    if action == "lookup_handle":
        return s16(a["handle"])
    if action in ("follow", "unfollow", "block", "unblock"):
        return u("target")
    if action in ("list_following", "read_feed"):
        return s16(a.get("cursor", ""))
    if action == "create_post":
        m = a.get("media")
        return s16(a["text"]) + bytes([1 if m is not None else 0]) + s16(m or "")
    if action in ("delete_post", "read_post", "like", "unlike"):
        return post()
    if action == "comment":
        return post() + s16(a["text"])
    if action == "reply":
        return post() + u("parent") + u("top") + s16(a["text"])
    if action == "delete_comment":
        return post() + u("comment") + u("top")
    if action == "read_comments":
        return post() + s16(a.get("cursor", ""))
    if action == "read_replies":
        return post() + u("comment") + u("top") + s16(a.get("cursor", ""))
    if action == "read_author_posts":
        return u("author") + s16(a.get("cursor", ""))
    raise ValueError(action)


class Cell:
    def __init__(self, host="127.0.0.1", port=7000, secret_hex="ab" * 32, timeout=10.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.secret = secret_hex
        self.next_id = 1
        self.buf = b""

    def close(self):
        self.sock.close()

    # ---- framing
    def send_frame(self, ftype: int, payload: bytes, req_id=None) -> int:
        if req_id is None:
            req_id = self.next_id
            self.next_id += 1
        self.sock.sendall(struct.pack("<IIB", 5 + len(payload), req_id, ftype) + payload)
        return req_id

    def _read(self, n: int) -> bytes:
        while len(self.buf) < n:
            d = self.sock.recv(65536)
            if not d:
                raise EOFError("connection closed")
            self.buf += d
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def recv_frame(self):
        length, req_id, ftype = struct.unpack("<IIB", self._read(9))
        return req_id, ftype, self._read(length - 5)

    def call(self, ftype: int, payload: bytes):
        rid = self.send_frame(ftype, payload)
        while True:
            r, t, p = self.recv_frame()
            if r == rid:
                return t, p

    # ---- requests
    def act(self, action: str, user=None, args=None, key=None, deadline_ms=1000, with_cred=True, forward_hops=None):
        """Returns (outcome_name, body_json_or_None, credential_bytes_or_None, key)."""
        args = args or {}
        change = action in CHANGES
        user_u = ZERO if user is None else (uuid.UUID(user) if isinstance(user, str) else user)
        if key is None:
            key = uuid.uuid4() if change else ZERO
        key_u = uuid.UUID(key) if isinstance(key, str) else key
        cred = credential(self.secret, user_u) if (with_cred and user is not None) else None
        p = bytes([OPS[action], 1 if cred else 0]) + struct.pack("<I", deadline_ms) + user_u.bytes + key_u.bytes
        if cred:
            p += cred
        if change:
            p += args_hash(action, args)
        p += fields(action, args)
        if forward_hops is not None:
            t, r = self.call(FT_FORWARD, bytes([forward_hops]) + p)
        else:
            t, r = self.call(FT_REQUEST, p)
        assert t == FT_RESPONSE, t
        oc, flags = r[0], r[1]
        off = 2
        c = None
        if flags & 1:
            c = r[2:18]
            off = 18
        body = r[off:]
        j = json.loads(body) if body else None
        return OUTCOMES[oc], j, c, key_u

    def ping(self):
        t, p = self.call(FT_PING, b"")
        assert t == FT_PONG
        return {"serving_allowed": p[0], "loaded": p[1], "map_version": struct.unpack("<Q", p[2:10])[0]}

    def map(self):
        t, p = self.call(FT_MAP_REQ, b"")
        return json.loads(p) if p else None

    def admin(self, cmd: str, **kw):
        t, p = self.call(FT_ADMIN_REQ, json.dumps(dict(cmd=cmd, **kw)).encode())
        assert t == FT_ADMIN_RESP
        return json.loads(p)
