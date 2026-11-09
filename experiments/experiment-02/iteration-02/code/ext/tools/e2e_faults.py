#!/usr/bin/env python3
"""Outbox faults between two groups, in three phases around `docker stop/start` of the second cell (see
e2e_faults.sh): phase setup, phase down (peer stopped: acknowledgement waits must end in timed_out, exists RPC in
unavailable), phase up (retry of the same keys: settle the outbox, answer the stored result)."""
import json
import sys
import time
import uuid

from cellclient import Cell

phase = sys.argv[1]
h1, h2 = "cell1a", "cell2a"
K = 2
STATE = "/state/faults_state.json"


def fnv(b):
    h = 0xcbf29ce484222325
    for x in b:
        h ^= x
        h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return h


fails = 0


def check(name, cond, extra=""):
    global fails
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(extra)))
    if not cond:
        fails += 1


def wait_loaded(c):
    for _ in range(120):
        try:
            if c.ping()["loaded"]:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


if phase == "setup":
    c1, c2 = Cell(h1), Cell(h2)
    check("loaded", wait_loaded(c1) and wait_loaded(c2))
    run = uuid.uuid4().hex[:6]
    g1 = g2 = None
    n = 0
    while g1 is None or g2 is None:
        n += 1
        oc, body, _, _ = c1.act("register", args={"handle": f"f{n}_{run}", "display_name": "F"})
        u = body["result"]["user_id"]
        if fnv(uuid.UUID(u).bytes) % K == 0 and g1 is None:
            g1 = u
        elif fnv(uuid.UUID(u).bytes) % K == 1 and g2 is None:
            g2 = u
    json.dump({"g1": g1, "g2": g2, "run": run}, open(STATE, "w"))
    print("setup done", g1, g2)
elif phase == "down":
    st = json.load(open(STATE))
    c1 = Cell(h1)
    g1, g2 = st["g1"], st["g2"]
    t0 = time.time()
    oc, body, _, key = c1.act("change_display_name", user=g1, args={"display_name": "Renamed while down"}, deadline_ms=1500)
    el = time.time() - t0
    check("change_display_name with the peer down -> timed_out (%.2fs)" % el, oc == "timed_out" and 1.0 < el < 2.0, (oc, el))
    st["name_key"] = str(key)
    oc, body, _, _ = c1.act("request_outcome", user=g1, key=key)
    check("request_outcome of the unsettled change -> unavailable", oc == "unavailable", (oc, body))
    oc, body, _, _ = c1.act("lookup_user", user=g1, args={"user_id": g1})
    check("the change is visible locally (committed)", oc == "ok" and body["result"]["display_name"] == "Renamed while down", (oc, body))
    # a like on an unknown post of the stopped group: the exists RPC cannot be answered
    oc, body, _, _ = c1.act("like", user=g1, args={"author": g2, "post": str(uuid.uuid4())})
    check("like on an unknown foreign post with the peer down -> unavailable", oc == "unavailable", (oc, body))
    oc, body, _, bkey = c1.act("block", user=g1, args={"target": g2}, deadline_ms=1200)
    check("block with the peer down -> timed_out", oc == "timed_out", (oc, body))
    st["block_key"] = str(bkey)
    oc, body, _, _ = c1.act("create_post", user=g1, args={"text": "local writes continue", "media": None})
    check("a local-only change still works", oc == "ok", (oc, body))
    stt = c1.admin("stats")
    check("no crash", stt["loaded"] == 1)
    json.dump(st, open(STATE, "w"))
elif phase == "up":
    st = json.load(open(STATE))
    c1, c2 = Cell(h1), Cell(h2)
    check("peer back and loaded", wait_loaded(c2))
    g1, g2 = st["g1"], st["g2"]
    # retry the same keys until settled: each retry answers timed_out while the outbox row is undelivered
    res = None
    t0 = time.time()
    while time.time() - t0 < 30:
        oc, body, _, _ = c1.act("change_display_name", user=g1, args={"display_name": "Renamed while down"},
                                key=st["name_key"], deadline_ms=1500)
        res = oc
        if oc == "ok":
            break
        time.sleep(0.2)
    check("retry of the timed-out change settles to ok", res == "ok", res)
    oc, body, _, _ = c1.act("request_outcome", user=g1, key=st["name_key"])
    check("request_outcome now ok", oc == "ok", (oc, body))
    for _ in range(30):
        oc, body, _, _ = c1.act("block", user=g1, args={"target": g2}, key=st["block_key"], deadline_ms=1500)
        if oc == "ok":
            break
        time.sleep(0.2)
    check("retry of the timed-out block settles", oc == "ok", (oc, body))
    oc, body, _, _ = c2.act("lookup_user", user=g2, args={"user_id": g1})
    check("block visible at the other group", oc == "not_found", (oc, body))
    oc, _, _, _ = c1.act("unblock", user=g1, args={"target": g2})
    oc, body, _, _ = c2.act("lookup_user", user=g2, args={"user_id": g1})
    check("after unblock the other group sees the new display name", oc == "ok" and body["result"]["display_name"] == "Renamed while down", (oc, body))
    for g, c in ((1, c1), (2, c2)):
        vf = c.admin("verify")
        check("verify group %d" % g, vf.get("equal") is True, vf)
print("FAILED: %d" % fails if fails else "PHASE %s OK" % phase)
sys.exit(1 if fails else 0)
