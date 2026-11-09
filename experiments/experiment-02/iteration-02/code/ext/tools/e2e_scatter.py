#!/usr/bin/env python3
"""Feed paging across the scatter horizon (cluster started with a 1 MiB P budget: start_cluster.sh 2 1).

A group-1 author writes N posts of ~2 KiB; a group-2 follower pages through the whole feed. P in group 2 holds only the
newest posts (the budget), so the older pages come from a scatter to group 1. Every post must appear exactly once,
newest first, and the pages must not be marked partial or incomplete.
"""
import sys
import time
import uuid

from cellclient import Cell

N = int(sys.argv[3]) if len(sys.argv) > 3 else 700
h1 = sys.argv[1] if len(sys.argv) > 1 else "cell1a"
h2 = sys.argv[2] if len(sys.argv) > 2 else "cell2a"
K = 2
c1, c2 = Cell(h1, 7000), Cell(h2, 7000)
fails = 0


def fnv(b):
    h = 0xcbf29ce484222325
    for x in b:
        h ^= x
        h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return h


def check(name, cond, extra=""):
    global fails
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(extra)))
    if not cond:
        fails += 1


run = uuid.uuid4().hex[:6]
author = viewer = None
n = 0
while author is None or viewer is None:
    n += 1
    oc, body, _, _ = c1.act("register", args={"handle": f"s{n}_{run}", "display_name": "S"})
    assert oc == "ok", (oc, body)
    u = uuid.UUID(body["result"]["user_id"])
    g = fnv(u.bytes) % K + 1
    if g == 1 and author is None:
        author = u
    elif g == 2 and viewer is None:
        viewer = u
print("author", author, "viewer", viewer)
oc, _, _, _ = c2.act("follow", user=viewer, args={"target": str(author)})
check("follow", oc == "ok")
ids = []
for i in range(N):
    text = ("%05d " % i) + ("x" * 1990)
    oc, body, _, _ = c1.act("create_post", user=author, args={"text": text, "media": None})
    if oc != "ok":
        check("create_post %d" % i, False, (oc, body))
        break
    ids.append(body["result"]["post_id"])
check("created %d posts" % N, len(ids) == N)
time.sleep(2.5)       # the stub streams to group 2 every 200 ms
st = c2.admin("stats")
print("   group 2 counts:", st["counts"])
check("P of the follower's group evicted (horizon set)", st["counts"].get("p_horizon") not in (None, 0, "none", ""), st["counts"])

seen = []
cursor = ""
pages = 0
flags = []
while True:
    oc, body, _, _ = c2.act("read_feed", user=viewer, args={"cursor": cursor} if cursor else {})
    if oc != "ok":
        check("read_feed page %d" % pages, False, (oc, body))
        break
    r = body["result"]
    pages += 1
    seen.extend(x["post_id"] for x in r["posts"])
    flags.append((r.get("partial"), r.get("incomplete")))
    print("   page %d: %d posts, next_cursor=%s, partial=%s, incomplete=%s" % (pages, len(r["posts"]), bool(r.get("next_cursor")), r.get("partial"), r.get("incomplete")))
    cursor = r.get("next_cursor")
    if not cursor:
        break
check("paged through %d pages" % pages, pages >= 2)
check("every post exactly once", sorted(seen) == sorted(ids) and len(seen) == len(set(seen)),
      (len(seen), len(set(seen)), len(ids)))
check("newest first (ids strictly decreasing)", all(seen[i] > seen[i + 1] for i in range(len(seen) - 1)))
check("no page partial or incomplete", all(not p and not i for p, i in flags), flags)
st2 = c2.admin("stats")
print("   scatters=%s incomplete=%s" % (st2["scatters"], st2["scatter_incomplete"]))
check("a scatter happened", st2["scatters"] > 0)
print("FAILED: %d" % fails if fails else "ALL CHECKS PASSED")
sys.exit(1 if fails else 0)
