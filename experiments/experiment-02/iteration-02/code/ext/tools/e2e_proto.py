#!/usr/bin/env python3
"""Protocol robustness of the serving worker: partial frames, pipelining, oversize frames, unknown types, many
connections, a burst of concurrent requests. Usage: ext/tools/run_py.sh e2e_proto.py cell1a 7000"""
import socket
import struct
import sys
import threading
import time
import uuid

from cellclient import Cell, ZERO, OPS, credential, args_hash, fields, FT_REQUEST, FT_RESPONSE, FT_PING, FT_PONG

host = sys.argv[1] if len(sys.argv) > 1 else "cell1a"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 7000
fails = 0


def check(name, cond, extra=""):
    global fails
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(extra)))
    if not cond:
        fails += 1


c = Cell(host, port)
for _ in range(60):
    if c.ping()["loaded"]:
        break
    time.sleep(0.5)
run = uuid.uuid4().hex[:6]
oc, body, _, _ = c.act("register", args={"handle": f"p_{run}", "display_name": "P"})
u = uuid.UUID(body["result"]["user_id"])


def raw_request(action, args, key=None):
    change = action in ("create_post",)
    key = key or uuid.uuid4()
    p = bytes([OPS[action], 1]) + struct.pack("<I", 1000) + u.bytes + key.bytes + credential("ab" * 32, u)
    if change:
        p += args_hash(action, args)
    return p + fields(action, args)


# 1. a request sent one byte at a time
s = socket.create_connection((host, port))
frame = struct.pack("<IIB", 5 + len(raw_request("lookup_user", {"user_id": str(u)})), 77, FT_REQUEST) + raw_request("lookup_user", {"user_id": str(u)})
for b in frame:
    s.sendall(bytes([b]))
    time.sleep(0.001)
hdr = s.recv(9, socket.MSG_WAITALL)
ln, rid, ft = struct.unpack("<IIB", hdr)
body = s.recv(ln - 5, socket.MSG_WAITALL)
check("byte-by-byte request answered under its req_id", rid == 77 and ft == FT_RESPONSE and body[0] == 0, (rid, ft, body[:40]))

# 2. thirty pipelined requests in one write; answers carry the right req_ids (any order)
buf = b""
for i in range(30):
    p = raw_request("lookup_user", {"user_id": str(u)})
    buf += struct.pack("<IIB", 5 + len(p), 1000 + i, FT_REQUEST) + p
s.sendall(buf)
got = set()
for _ in range(30):
    hdr = s.recv(9, socket.MSG_WAITALL)
    ln, rid, ft = struct.unpack("<IIB", hdr)
    s.recv(ln - 5, socket.MSG_WAITALL)
    got.add(rid)
check("30 pipelined requests all answered", got == set(range(1000, 1030)), len(got))

# 3. an unknown frame type is ignored, a malformed request is invalid, the connection stays usable
s.sendall(struct.pack("<IIB", 5, 5, 99))
s.sendall(struct.pack("<IIB", 5 + 3, 6, FT_REQUEST) + b"\x01\x00\x00")
hdr = s.recv(9, socket.MSG_WAITALL)
ln, rid, ft = struct.unpack("<IIB", hdr)
body = s.recv(ln - 5, socket.MSG_WAITALL)
check("malformed request -> invalid", rid == 6 and body[0] == 1, (rid, body))
s.sendall(struct.pack("<IIB", 5, 8, FT_PING))
hdr = s.recv(9, socket.MSG_WAITALL)
ln, rid, ft = struct.unpack("<IIB", hdr)
s.recv(ln - 5, socket.MSG_WAITALL)
check("connection still usable (ping)", ft == FT_PONG and rid == 8)

# 4. an absurd frame length closes the connection
s2 = socket.create_connection((host, port))
s2.sendall(struct.pack("<I", 0x7fffffff) + b"xxxx")
s2.settimeout(3)
try:
    d = s2.recv(10)
    check("oversize frame closes the connection", d == b"")
except Exception as e:
    check("oversize frame closes the connection", False, e)

# 5. 200 simultaneous connections
socks = [socket.create_connection((host, port)) for _ in range(200)]
for i, x in enumerate(socks):
    x.sendall(struct.pack("<IIB", 5, i, FT_PING))
ok = 0
for i, x in enumerate(socks):
    x.settimeout(5)
    hdr = x.recv(9, socket.MSG_WAITALL)
    ln, rid, ft = struct.unpack("<IIB", hdr)
    x.recv(ln - 5, socket.MSG_WAITALL)
    ok += (ft == FT_PONG and rid == i)
for x in socks:
    x.close()
check("200 connections each pinged", ok == 200, ok)

# 6. a burst: 8 threads x 60 creates plus reads
errors = []
counts = {}


def worker(t):
    cc = Cell(host, port)
    for i in range(60):
        oc, body, _, _ = cc.act("create_post", user=u, args={"text": f"t{t} #{i}", "media": None})
        counts[oc] = counts.get(oc, 0) + 1
        if oc == "ok":
            pid = body["result"]["post_id"]
            oc2, b2, _, _ = cc.act("read_post", user=u, args={"author": str(u), "post": pid})
            if oc2 != "ok":
                errors.append((oc2, b2))
    cc.close()


ths = [threading.Thread(target=worker, args=(t,)) for t in range(8)]
t0 = time.time()
for t in ths:
    t.start()
for t in ths:
    t.join()
check("burst: no errors, outcomes %s in %.1fs" % (counts, time.time() - t0), not errors and counts.get("ok", 0) + counts.get("overloaded", 0) == 480, (errors[:3], counts))
# 7. overload: 1500 pipelined creates without reading the answers
s3 = socket.create_connection((host, port))
buf = b""
for i in range(1500):
    args = {"text": f"o{i}", "media": None}
    p = raw_request("create_post", args)
    buf += struct.pack("<IIB", 5 + len(p), 5000 + i, FT_REQUEST) + p
s3.sendall(buf)
oc_counts = {}
for _ in range(1500):
    hdr = s3.recv(9, socket.MSG_WAITALL)
    ln, rid, ft = struct.unpack("<IIB", hdr)
    body = s3.recv(ln - 5, socket.MSG_WAITALL)
    oc_counts[body[0]] = oc_counts.get(body[0], 0) + 1
check("1500 pipelined creates all answered: %s (0 ok, 4 overloaded)" % oc_counts, sum(oc_counts.values()) == 1500 and oc_counts.get(0, 0) > 0 and oc_counts.get(4, 0) > 0 and set(oc_counts) <= {0, 4, 6}, oc_counts)
s3.close()
oc, body, _, _ = c.act("read_author_posts", user=u, args={"author": str(u)})
check("read_author_posts after the burst", oc == "ok", (oc, body))
vf = c.admin("verify")
check("verify after the burst", vf.get("equal") is True, vf)
st = c.admin("stats")
print("   inflight=%s wait_queue=%s pending_apply=%s apply_depth=%s" % (st["inflight"], st["wait_queue"], st["pending_apply"], st["apply_queue_depth"]))
print("FAILED: %d" % fails if fails else "ALL CHECKS PASSED")
sys.exit(1 if fails else 0)
