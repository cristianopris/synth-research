#!/usr/bin/env python3
"""Churn test of the C write path (see ext/tools/README.md): many likes, unlikes, follows, unfollows and comments by
many users on a few posts, so that heap pages fill up and updates stop being HOT (the new row version needs index
entries). A model computes what every like count and the follow list must be; at the end the cell's live state must
equal the state rebuilt from its tables.

Usage: ext/tools/run_py.sh e2e_churn.py [host] [port] [rounds]   — against a cell started by ext/tools/start_cell.sh.
"""
import random
import sys
import time
import uuid

from cellclient import Cell

host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 7000
rounds = int(sys.argv[3]) if len(sys.argv) > 3 else 12
c = Cell(host, port)
fails = 0
random.seed(7)


def check(name, cond, extra=""):
    global fails
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(extra)))
    if not cond:
        fails += 1


run = uuid.uuid4().hex[:6]
for _ in range(60):
    p = c.ping()
    if p["loaded"]:
        break
    time.sleep(0.5)

NU, NP = 30, 6
users = []
for i in range(NU):
    oc, body, _, _ = c.act("register", args={"handle": f"churn{i}_{run}", "display_name": f"Churn {i}"})
    assert oc == "ok", (oc, body)
    users.append(uuid.UUID(body["result"]["user_id"]))
check("registered %d users" % NU, len(users) == NU)

posts = []
for i in range(NP):
    author = users[i % 3]
    oc, body, _, _ = c.act("create_post", user=author, args={"text": f"post {i} {'x' * 200}", "media": None})
    assert oc == "ok", (oc, body)
    posts.append((author, body["result"]["post_id"]))

liked = {}          # (user, post index) -> bool
following = {u: set() for u in users}
t0 = time.time()
n = 0
for r in range(rounds):
    for u in users:
        for _ in range(8):
            pi = random.randrange(NP)
            author, pid = posts[pi]
            if random.random() < 0.5:
                oc, body, _, _ = c.act("like", user=u, args={"author": str(author), "post": pid})
                if oc == "ok":
                    liked[(u, pi)] = True
            else:
                oc, body, _, _ = c.act("unlike", user=u, args={"author": str(author), "post": pid})
                if oc == "ok":
                    liked[(u, pi)] = False
            if oc != "ok":
                check("like/unlike answered ok", False, (oc, body))
            n += 1
        v = random.choice(users)
        if v != u:
            if random.random() < 0.5:
                oc, _, _, _ = c.act("follow", user=u, args={"target": str(v)})
                if oc == "ok":
                    following[u].add(v)
            else:
                oc, _, _, _ = c.act("unfollow", user=u, args={"target": str(v)})
                if oc == "ok":
                    following[u].discard(v)
            n += 1
        if random.random() < 0.3:
            author, pid = posts[random.randrange(NP)]
            oc, body, _, _ = c.act("comment", user=u, args={"author": str(author), "post": pid, "text": "hi"})
            if oc != "ok":
                check("comment answered ok", False, (oc, body))
            n += 1
    print("round %d done (%d requests, %.1f s)" % (r + 1, n, time.time() - t0))

# like counts as the model says
bad = 0
for pi, (author, pid) in enumerate(posts):
    want = sum(1 for (u, i), v in liked.items() if i == pi and v)
    oc, body, _, _ = c.act("read_post", user=users[5], args={"author": str(author), "post": pid})
    got = body["result"]["post"]["like_count"] if oc == "ok" else None
    if got != want:
        bad += 1
        print("post %d: want %d got %s" % (pi, want, got))
check("like counts equal the model for %d posts" % NP, bad == 0)

bad = 0
for u in users:
    oc, body, _, _ = c.act("list_following", user=u, args={})
    got = set(uuid.UUID(x) for x in body["result"]["users"]) if oc == "ok" else None
    if got != following[u]:
        bad += 1
check("follow lists equal the model for %d users" % NU, bad == 0)

vf = c.admin("verify")
check("verify: live state equals the rebuilt one", vf.get("equal") is True, vf)
print("ALL CHECKS PASSED" if fails == 0 else "%d CHECKS FAILED" % fails)
sys.exit(1 if fails else 0)
