#!/usr/bin/env python3
"""K-group traffic (K = number of host arguments) followed by verify/hash on every cell. Coder 1's reproduction of
the K >= 3 verify crash. Usage: e2e_k3.py cell1a cell2a cell3a [ops]
"""
import random
import sys
import time
import uuid

sys.path.insert(0, "/tools")
from cellclient import Cell  # noqa: E402

hosts = [h for h in sys.argv[1:] if not h.isdigit()]
ops = int([h for h in sys.argv[1:] if h.isdigit()][0]) if any(h.isdigit() for h in sys.argv[1:]) else 400
K = len(hosts)
cells = {g + 1: Cell(h, 7000) for g, h in enumerate(hosts)}
rng = random.Random(7)
fails = 0


def fnv(b):
    h = 0xcbf29ce484222325
    for x in b:
        h ^= x
        h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return h


def group_of(u):
    return fnv(u.bytes) % K + 1


def check(name, cond, extra=""):
    global fails
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(extra)))
    if not cond:
        fails += 1


for g, c in cells.items():
    for _ in range(60):
        if c.ping()["loaded"]:
            break
        time.sleep(0.5)
run = uuid.uuid4().hex[:6]
users = []
for n in range(6 * K * 3):
    oc, body, _, _ = cells[1 + n % K].act("register", args={"handle": f"u{n}_{run}", "display_name": f"User {n}"})
    if oc == "ok":
        users.append(uuid.UUID(body["result"]["user_id"]))
check("registered users", len(users) >= 6 * K * 2, len(users))
per = {g: [u for u in users if group_of(u) == g] for g in cells}
print("   users per group", {g: len(v) for g, v in per.items()})
posts = []  # (author, post_id)
counts = {}


def act(cell, action, **kw):
    oc, body, _, _ = cell.act(action, **kw)
    counts[(action, oc)] = counts.get((action, oc), 0) + 1
    return oc, body


for u in users:
    for i in range(4):
        oc, body = act(cells[group_of(u)], "create_post", user=u, args={"text": f"post {i} of {u} " + "x" * rng.randint(0, 300), "media": None if i % 2 else f"m/{i}"})
        if oc == "ok":
            posts.append((u, body["result"]["post_id"]))
comments = []
for _ in range(ops):
    r = rng.random()
    u = rng.choice(users)
    c = cells[rng.randint(1, K)]
    if r < 0.25:
        act(c, "follow", user=u, args={"target": str(rng.choice(users))})
    elif r < 0.30:
        act(c, "unfollow", user=u, args={"target": str(rng.choice(users))})
    elif r < 0.55 and posts:
        a, p = rng.choice(posts)
        act(c, "like", user=u, args={"author": str(a), "post": p})
    elif r < 0.60 and posts:
        a, p = rng.choice(posts)
        act(c, "unlike", user=u, args={"author": str(a), "post": p})
    elif r < 0.75 and posts:
        a, p = rng.choice(posts)
        oc, body = act(c, "comment", user=u, args={"author": str(a), "post": p, "text": "comment " + "y" * rng.randint(0, 100)})
        if oc == "ok":
            comments.append((a, p, body["result"]["comment_id"]))
    elif r < 0.82 and comments:
        a, p, cid = rng.choice(comments)
        act(c, "reply", user=u, args={"author": str(a), "post": p, "parent": cid, "top": cid, "text": "reply"})
    elif r < 0.86:
        act(c, "block", user=u, args={"target": str(rng.choice(users))})
    elif r < 0.88:
        act(c, "unblock", user=u, args={"target": str(rng.choice(users))})
    elif r < 0.91 and posts:
        a, p = posts.pop(rng.randrange(len(posts)))
        act(c, "delete_post", user=a, args={"author": str(a), "post": p})
    elif r < 0.92:
        act(c, "change_display_name", user=u, args={"display_name": f"renamed {rng.randint(0, 999)}"})
    elif r < 0.93 and len(users) > 12:
        v = users.pop(rng.randrange(len(users)))
        act(c, "delete_account", user=v)
    elif r < 0.97 and posts:
        a, p = rng.choice(posts)
        act(c, "read_post", user=u, args={"author": str(a), "post": p})
    else:
        act(c, "read_feed", user=u, args={})
for u in users:
    act(cells[group_of(u)], "read_feed", user=u, args={})
print("   outcomes", {f"{a}:{o}": n for (a, o), n in sorted(counts.items()) if o not in ("ok",)})
time.sleep(2.0)
for rounds in range(3):
    for g, c in cells.items():
        try:
            vf = c.admin("verify")
            h = c.admin("hash")
        except Exception as e:                       # noqa: BLE001
            check(f"verify group {g} round {rounds}", False, repr(e))
            continue
        check(f"verify group {g} round {rounds}: live equals rebuilt", vf.get("equal") is True, (vf, h))
print("FAILED: %d" % fails if fails else "ALL CHECKS PASSED")
sys.exit(1 if fails else 0)
