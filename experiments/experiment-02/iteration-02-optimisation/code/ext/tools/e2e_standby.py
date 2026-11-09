#!/usr/bin/env python3
"""Primary + synchronous (remote_apply) standby: read-your-writes at the standby, forwarding of changes from the
standby to the primary, the replication-wait cancel path. Cluster: ext/tools/start_standby.sh.

Usage (see e2e_standby.sh): ext/tools/run_py.sh e2e_standby.py PHASE
  all   both cells up: read-your-writes, forwarding, equal hashes
  stop  the caller has stopped the standby: a commit cannot finish its remote_apply wait -> timed_out
  back  the standby is back: the retry of that key answers the stored result, the standby has it
"""
import sys
import time
import uuid

from cellclient import Cell

phase = sys.argv[1] if len(sys.argv) > 1 else "all"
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


run = uuid.uuid4().hex[:6]
pa = Cell("cell1a")
check("primary loaded", wait_loaded(pa))

if phase == "all":
    sb = Cell("cell1b")
    check("standby loaded", wait_loaded(sb))
    # a change sent to the standby is forwarded to the primary
    oc, body, cred, _ = sb.act("register", args={"handle": f"sb_{run}", "display_name": "SB"})
    check("register through the standby (forwarded)", oc == "ok" and cred is not None, (oc, body))
    u = uuid.UUID(body["result"]["user_id"])
    oc, body, cred, _ = pa.act("register", args={"handle": f"pa_{run}", "display_name": "PA"})
    v = uuid.UUID(body["result"]["user_id"])
    open("/state/standby_user", "w").write(str(u) + "\n" + str(v) + "\n")

    # read-your-writes at the standby, immediately after each acknowledgement
    bad = []
    for i in range(150):
        oc, body, _, key = pa.act("create_post", user=u, args={"text": f"post {i}", "media": None})
        if oc != "ok":
            bad.append(("create", i, oc))
            continue
        pid = body["result"]["post_id"]
        oc, body, _, _ = sb.act("read_post", user=v, args={"author": str(u), "post": pid})
        if oc != "ok" or body["result"]["post"]["text"] != f"post {i}":
            bad.append(("read at standby", i, oc))
        if i % 5 == 0:
            oc, _, _, _ = pa.act("like", user=v, args={"author": str(u), "post": pid})
            oc, body, _, _ = sb.act("read_post", user=v, args={"author": str(u), "post": pid})
            if oc != "ok" or body["result"]["post"]["like_count"] != 1 or not body["result"]["post"]["viewer_liked"]:
                bad.append(("like at standby", i, oc, body))
        if i % 7 == 0:
            oc, _, _, _ = sb.act("change_display_name", user=u, args={"display_name": f"name {i}"})       # via the standby
            oc2, body, _, _ = sb.act("lookup_user", user=v, args={"user_id": str(u)})
            if oc != "ok" or oc2 != "ok" or body["result"]["display_name"] != f"name {i}":
                bad.append(("name at standby", i, oc, oc2, body))
    check("read-your-writes at the standby after every acknowledgement (150 posts, likes, renames)", not bad, bad[:3])

    pa.act("follow", user=v, args={"target": str(u)})
    oc, body, _, _ = sb.act("read_feed", user=v, args={})
    check("feed at the standby has the posts", oc == "ok" and len(body["result"]["posts"]) == 50, (oc, body))
    st = sb.admin("stats")
    check("standby reports role 2 and has applied everything", st["role"] == 2 and st["pending_apply"] == 0, st)
    vs = sb.admin("verify")
    check("verify at the standby: live state equals its rebuilt state", vs.get("equal") is True, vs)
    vp = pa.admin("verify")
    check("verify at the primary", vp.get("equal") is True, vp)
    hs, hp = sb.admin("hash")["hash"], pa.admin("hash")["hash"]
    check("standby and primary have the same canonical hash", hs == hp, (hs, hp))
    oc, body, _, _ = sb.act("create_post", user=u, args={"text": "x", "media": None}, with_cred=False)
    check("an unauthenticated change is refused", oc == "not_found")

elif phase == "stop":
    u = uuid.UUID(open("/state/standby_user").read().split()[0])
    t0 = time.time()
    oc, body, _, key = pa.act("create_post", user=u, args={"text": "committed locally only", "media": None}, deadline_ms=1200)
    el = time.time() - t0
    check("sync wait cancelled by the deadline -> timed_out (%.2fs)" % el, oc == "timed_out" and 0.9 < el < 1.8, (oc, el))
    open("/state/standby_key", "w").write(str(key) + "\n")
    oc, body, _, _ = pa.act("request_outcome", user=u, key=key)
    check("request_outcome of the unsettled commit -> unavailable", oc == "unavailable", (oc, body))
    time.sleep(6)           # longer than any grace period: the commit is still not on the synchronous standby
    oc, body, _, _ = pa.act("request_outcome", user=u, key=key)
    check("still unavailable 6 s later (replication not confirmed)", oc == "unavailable", (oc, body))
    oc, body, _, _ = pa.act("create_post", user=u, args={"text": "committed locally only", "media": None}, key=key, deadline_ms=1000)
    check("a retry of the same key does not answer ok from memory -> timed_out", oc == "timed_out", (oc, body))
    oc, body, _, _ = pa.act("read_author_posts", user=u, args={"author": str(u)})
    check("the primary serves reads meanwhile", oc == "ok" and any(p["text"] == "committed locally only" for p in body["result"]["posts"]), (oc, body))

elif phase == "back":
    u, v = [uuid.UUID(x) for x in open("/state/standby_user").read().split()]
    key = open("/state/standby_key").read().split()[0]
    sb = None
    for _ in range(120):
        try:
            sb = Cell("cell1b")
            break
        except OSError:
            time.sleep(0.5)
    check("standby reachable and loaded", sb is not None and wait_loaded(sb))
    oc = None
    for _ in range(60):
        oc, body, _, _ = pa.act("create_post", user=u, args={"text": "committed locally only", "media": None}, key=key, deadline_ms=1500)
        if oc == "ok":
            break
        time.sleep(0.3)
    check("retry after the standby is back answers the stored result", oc == "ok", (oc, body))
    pid = body["result"]["post_id"]
    oc, body, _, _ = sb.act("read_post", user=v, args={"author": str(u), "post": pid})
    check("and the standby has it", oc == "ok", (oc, body))
    check("standby hash equals primary hash again", sb.admin("hash")["hash"] == pa.admin("hash")["hash"])
    oc, body, _, _ = pa.act("request_outcome", user=u, key=key)
    check("request_outcome now ok", oc == "ok", (oc, body))

print("FAILED: %d" % fails if fails else "PHASE %s OK" % phase)
sys.exit(1 if fails else 0)
