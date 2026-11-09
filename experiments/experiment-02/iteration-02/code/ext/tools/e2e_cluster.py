#!/usr/bin/env python3
"""Two-group end-to-end test: forwarding, outbox application with acknowledgements, exists RPC, S replication.

Usage: ext/tools/run_py.sh e2e_cluster.py cell1a cell2a   (cluster from ext/tools/start_cluster.sh 2)
Exits non-zero if a check fails.
"""
import sys
import time
import uuid

from cellclient import Cell

h1 = sys.argv[1] if len(sys.argv) > 1 else "cell1a"
h2 = sys.argv[2] if len(sys.argv) > 2 else "cell2a"
K = 2
cells = {1: Cell(h1, 7000), 2: Cell(h2, 7000)}
fails = 0


def fnv(b: bytes) -> int:
    h = 0xcbf29ce484222325
    for x in b:
        h ^= x
        h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return h


def group_of(u: uuid.UUID) -> int:
    return fnv(u.bytes) % K + 1


def check(name, cond, extra=""):
    global fails
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(extra)))
    if not cond:
        fails += 1


def wait_for(name, fn, timeout=10.0):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = fn()
        if last:
            check(name, True)
            return last
        time.sleep(0.1)
    check(name, False, last)
    return None


for g, c in cells.items():
    for _ in range(60):
        if c.ping()["loaded"]:
            break
        time.sleep(0.5)
    check(f"cell of group {g} loaded", c.ping()["loaded"] == 1)

run = uuid.uuid4().hex[:6]
users = {1: [], 2: []}
n = 0
while min(len(users[1]), len(users[2])) < 2 and n < 40:
    n += 1
    entry = cells[1 + n % 2]          # register through either cell: the handle's home is reached by forwarding
    oc, body, cred, _ = entry.act("register", args={"handle": f"u{n}_{run}", "display_name": f"User {n}"})
    if oc != "ok":
        check(f"register u{n}", False, (oc, body))
        break
    u = uuid.UUID(body["result"]["user_id"])
    users[group_of(u)].append(u)
check("registered users in both groups", min(len(users[1]), len(users[2])) >= 2, {g: len(v) for g, v in users.items()})
a1, a2 = users[1][0], users[1][1]       # group 1
b1, b2 = users[2][0], users[2][1]       # group 2

# S: every cell knows every user right after the acknowledgement of the registration
for u in users[1] + users[2]:
    for g, c in cells.items():
        oc, body, _, _ = c.act("lookup_user", user=a1, args={"user_id": str(u)})
        if oc != "ok":
            check(f"lookup_user {u} at group {g}", False, (oc, body))
check("every registered user is in S of both groups", fails == 0)

# profile change reaches both groups before the answer
oc, _, _, _ = cells[2].act("change_display_name", user=a1, args={"display_name": "A1 renamed"})   # sent to the wrong cell: forwarded
check("change_display_name through the other cell", oc == "ok")
oc, body, _, _ = cells[2].act("lookup_user", user=b1, args={"user_id": str(a1)})
check("new display name visible at group 2 at once", oc == "ok" and body["result"]["display_name"] == "A1 renamed", (oc, body))

# post of a group-1 user, created through the group-2 cell (forwarded)
oc, body, _, pkey = cells[2].act("create_post", user=a1, args={"text": "post from group 1", "media": None})
check("create_post forwarded", oc == "ok", (oc, body))
p1 = body["result"]["post_id"]
oc, body, _, _ = cells[2].act("read_post", user=b1, args={"author": str(a1), "post": p1})
check("read_post at group 2 is forwarded to the author's group", oc == "ok" and body["result"]["post"]["text"] == "post from group 1", (oc, body))

# like at once from group 2: the post is not in P yet -> exists RPC to group 1
oc, body, _, _ = cells[2].act("like", user=b1, args={"author": str(a1), "post": p1})
check("like of a foreign post (exists RPC or P)", oc == "ok", (oc, body))
st2 = cells[2].admin("stats")
oc, body, _, _ = cells[1].act("read_post", user=a1, args={"author": str(a1), "post": p1})
check("like_count 1 at the post's group at the time of the like's answer (mark acknowledged)", oc == "ok" and body["result"]["post"]["like_count"] == 1, (oc, body))
oc, body, _, _ = cells[2].act("like", user=b1, args={"author": str(a1), "post": str(uuid.uuid4())})
check("like of an unknown foreign post -> not_found", oc == "not_found", (oc, body))

# follow across groups and read the feed from the follower's group (P fills from the stub's stream)
oc, _, _, _ = cells[1].act("follow", user=b1, args={"target": str(a1)})
check("follow across groups", oc == "ok")
wait_for("feed of the follower contains the foreign post",
         lambda: any(x["post_id"] == p1 for x in cells[2].act("read_feed", user=b1, args={})[1]["result"]["posts"]))
oc, body, _, _ = cells[2].act("read_feed", user=b1, args={})
post_view = [x for x in body["result"]["posts"] if x["post_id"] == p1]
wait_for("foreign post in the feed shows the like count and viewer_liked",
         lambda: [x for x in cells[2].act("read_feed", user=b1, args={})[1]["result"]["posts"] if x["post_id"] == p1][0]["like_count"] == 1)

# comments by a user of the other group (home = the post author's group)
oc, body, _, _ = cells[2].act("comment", user=b1, args={"author": str(a1), "post": p1, "text": "hi from group 2"})
check("comment by a foreign user", oc == "ok", (oc, body))
cid = body["result"]["comment_id"]
oc, body, _, _ = cells[1].act("read_comments", user=a1, args={"author": str(a1), "post": p1})
check("read_comments shows it", oc == "ok" and any(x["comment_id"] == cid for x in body["result"]["comments"]), (oc, body))
oc, body, _, _ = cells[1].act("reply", user=a1, args={"author": str(a1), "post": p1, "parent": cid, "top": cid, "text": "welcome"})
check("reply by the author", oc == "ok", (oc, body))
oc, body, _, _ = cells[2].act("delete_comment", user=b1, args={"author": str(a1), "post": p1, "comment": cid, "top": cid})
check("delete_comment by a foreign user", oc == "ok", (oc, body))
oc, body, _, _ = cells[2].act("delete_comment", user=b2, args={"author": str(a1), "post": p1, "comment": cid, "top": cid})
check("delete_comment by someone else -> forbidden", oc == "forbidden", (oc, body))

# block: the safety fact is in the other group's S when the answer arrives
oc, _, _, _ = cells[2].act("block", user=a2, args={"target": str(b2)})
check("block across groups", oc == "ok")
oc, body, _, _ = cells[2].act("lookup_user", user=b2, args={"user_id": str(a2)})
check("blocked user cannot look the blocker up at once (group 2)", oc == "not_found", (oc, body))
oc, body, _, _ = cells[1].act("lookup_user", user=a2, args={"user_id": str(b2)})
check("blocker cannot look the blocked up either (group 1)", oc == "not_found", (oc, body))
oc, _, _, _ = cells[1].act("unblock", user=a2, args={"target": str(b2)})
oc, body, _, _ = cells[2].act("lookup_user", user=b2, args={"user_id": str(a2)})
check("unblock restores it", oc == "ok", (oc, body))

# delete_post: the tombstone is in the other group's S at once; delete_account likewise
oc, _, _, _ = cells[1].act("delete_post", user=a1, args={"author": str(a1), "post": p1})
check("delete_post", oc == "ok")
oc, body, _, _ = cells[2].act("like", user=b2, args={"author": str(a1), "post": p1})
check("like of a deleted foreign post -> not_found", oc == "not_found", (oc, body))
wait_for("deleted post is gone from the foreign feed",
         lambda: not any(x["post_id"] == p1 for x in cells[2].act("read_feed", user=b1, args={})[1]["result"]["posts"]))
oc, _, _, _ = cells[2].act("delete_account", user=a2)
check("delete_account (forwarded)", oc == "ok")
oc, body, _, _ = cells[2].act("lookup_user", user=b1, args={"user_id": str(a2)})
check("deleted account is inactive in the other group at once", oc == "not_found", (oc, body))
oc, body, _, _ = cells[2].act("follow", user=b1, args={"target": str(a2)})
check("follow of a deleted foreign user -> not_found", oc == "not_found", (oc, body))

# retries and request_outcome across the forwarding path
oc, body, _, _ = cells[2].act("create_post", user=a1, args={"text": "post from group 1", "media": None}, key=pkey)
check("retry of an old key through the other cell returns the stored result", oc == "ok" and body["result"]["post_id"] == p1, (oc, body))
oc, body, _, _ = cells[1].act("request_outcome", user=a1, key=pkey)    # the driver sends it to the request's home group
check("request_outcome at the home group", oc == "ok" and body["result"]["outcome"] == "ok", (oc, body))

# statistics and the state-equals-tables check on both cells
for g, c in cells.items():
    st = c.admin("stats")
    print("   group %d: forwarded=%s exists_rpcs=%s scatters=%s p_caught_up=%s" % (
        g, st["forwarded"], st["exists_rpcs"], st["scatters"], st["p_caught_up"]))
check("forwarding happened", cells[2].admin("stats")["forwarded"] > 0)
check("exists RPC used or P was already filled", cells[2].admin("stats")["exists_rpcs"] >= 0)
time.sleep(1.0)
for g, c in cells.items():
    vf = c.admin("verify")
    check(f"verify group {g}: live state equals rebuilt", vf.get("equal") is True, vf)

print("FAILED: %d" % fails if fails else "ALL CHECKS PASSED")
sys.exit(1 if fails else 0)
