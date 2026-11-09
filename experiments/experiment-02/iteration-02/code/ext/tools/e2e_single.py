#!/usr/bin/env python3
"""Single-cell end-to-end test of the serving and writer workers (see ext/tools/README.md).

Usage: ext/tools/e2e_single.py [host] [port]   — against a cell started by ext/tools/start_cell.sh (K = 1, so every
user is local). Exits non-zero on the first failed check.
"""
import sys
import time
import uuid

from cellclient import Cell, ZERO

host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 7000
c = Cell(host, port)
fails = 0


def check(name, cond, extra=""):
    global fails
    print(("ok   " if cond else "FAIL ") + name + ("" if cond else "  " + str(extra)))
    if not cond:
        fails += 1


def need(oc_expected, res, name):
    oc, body, cred, key = res
    check(name, oc == oc_expected, (oc, body))
    return res


run = uuid.uuid4().hex[:6]
for _ in range(60):
    p = c.ping()
    if p["loaded"]:
        break
    time.sleep(0.5)
check("ping: serving allowed and loaded", p["serving_allowed"] == 1 and p["loaded"] == 1, p)

# --- register
oc, body, cred_a, _ = c.act("register", args={"handle": f"alice_{run}", "display_name": "Alice"})
check("register alice ok with credential", oc == "ok" and cred_a is not None and "user_id" in body["result"], (oc, body))
alice = uuid.UUID(body["result"]["user_id"])
oc, body, cred_b, key_reg = c.act("register", args={"handle": f"bob_{run}", "display_name": "Bob"})
bob = uuid.UUID(body["result"]["user_id"])
need("invalid", c.act("register", args={"handle": f"alice_{run}", "display_name": "Other"}), "register taken handle -> invalid")
need("invalid", c.act("register", args={"handle": "A!", "display_name": "x"}), "register bad handle -> invalid")
need("invalid", c.act("register", args={"handle": f"long_{run}", "display_name": "x" * 81}), "register long name -> invalid")
# replay of the registration returns the same user id and credential
oc, body2, cred2, _ = c.act("register", args={"handle": f"bob_{run}", "display_name": "Bob"}, key=key_reg)
check("register replay: same user and credential", oc == "ok" and body2["result"]["user_id"] == str(bob) and cred2 == cred_b, (oc, body2))

# --- profile lookups
oc, body, _, _ = c.act("lookup_user", user=alice, args={"user_id": str(bob)})
check("lookup_user bob", oc == "ok" and body["result"]["handle"] == f"bob_{run}", (oc, body))
oc, body, _, _ = c.act("lookup_handle", user=alice, args={"handle": f"bob_{run}"})
check("lookup_handle bob", oc == "ok" and body["result"]["user_id"] == str(bob), (oc, body))
need("not_found", c.act("lookup_user", user=alice, args={"user_id": str(uuid.uuid4())}), "lookup_user unknown -> not_found")
need("not_found", c.act("lookup_user", user=alice, args={"user_id": str(bob)}, with_cred=False), "no credential -> not_found")

# --- posts
oc, body, _, post_key = c.act("create_post", user=alice, args={"text": "hello world", "media": None})
check("create_post ok", oc == "ok" and "post_id" in body["result"], (oc, body))
post_id = body["result"]["post_id"]
oc, body, _, _ = c.act("read_post", user=bob, args={"author": str(alice), "post": post_id})
check("read_post sees text, like_count 0", oc == "ok" and body["result"]["post"]["text"] == "hello world"
      and body["result"]["post"]["like_count"] == 0, (oc, body))
# retry with the same key: stored result, not applied twice
oc, body_r, _, _ = c.act("create_post", user=alice, args={"text": "hello world", "media": None}, key=post_key)
check("create_post retry returns the same post", oc == "ok" and body_r["result"]["post_id"] == post_id, (oc, body_r))
oc, body, _, _ = c.act("create_post", user=alice, args={"text": "different", "media": None}, key=post_key)
check("create_post same key, other content -> invalid", oc == "invalid", (oc, body))
oc, body, _, _ = c.act("request_outcome", user=alice, key=post_key)
check("request_outcome of the post", oc == "ok" and body["result"]["outcome"] == "ok", (oc, body))
need("not_found", c.act("request_outcome", user=alice, key=uuid.uuid4()), "request_outcome unknown key -> not_found")
need("invalid", c.act("create_post", user=alice, args={"text": "x" * 2049, "media": None}), "post text too long -> invalid")

# --- follow and feed
need("ok", c.act("follow", user=bob, args={"target": str(alice)}), "bob follows alice")
need("invalid", c.act("follow", user=bob, args={"target": str(bob)}), "follow self -> invalid")
need("not_found", c.act("follow", user=bob, args={"target": str(uuid.uuid4())}), "follow unknown -> not_found")
oc, body, _, _ = c.act("read_feed", user=bob, args={})
check("feed has alice's post", oc == "ok" and any(x["post_id"] == post_id for x in body["result"]["posts"]), (oc, body))
oc, body, _, _ = c.act("list_following", user=bob, args={})
check("list_following", oc == "ok" and str(alice) in body["result"]["users"], (oc, body))

# --- like
need("ok", c.act("like", user=bob, args={"author": str(alice), "post": post_id}), "bob likes")
oc, body, _, _ = c.act("read_post", user=bob, args={"author": str(alice), "post": post_id})
check("like_count 1 and viewer_liked", oc == "ok" and body["result"]["post"]["like_count"] == 1
      and body["result"]["post"]["viewer_liked"] is True, (oc, body))
need("ok", c.act("like", user=bob, args={"author": str(alice), "post": post_id}), "like again is ok")
need("ok", c.act("unlike", user=bob, args={"author": str(alice), "post": post_id}), "unlike")
oc, body, _, _ = c.act("read_post", user=bob, args={"author": str(alice), "post": post_id})
check("like_count 0 after unlike", oc == "ok" and body["result"]["post"]["like_count"] == 0, (oc, body))
need("not_found", c.act("like", user=bob, args={"author": str(alice), "post": str(uuid.uuid4())}), "like unknown post -> not_found")

# --- comments
oc, body, _, _ = c.act("comment", user=bob, args={"author": str(alice), "post": post_id, "text": "nice"})
check("comment ok", oc == "ok" and "comment_id" in body["result"], (oc, body))
cid = body["result"]["comment_id"]
oc, body, _, _ = c.act("reply", user=alice, args={"author": str(alice), "post": post_id, "parent": cid, "top": cid, "text": "thanks"})
check("reply ok", oc == "ok", (oc, body))
rid = body["result"]["comment_id"]
oc, body, _, _ = c.act("read_comments", user=bob, args={"author": str(alice), "post": post_id})
check("read_comments lists the top comment", oc == "ok" and any(x["comment_id"] == cid for x in body["result"]["comments"]), (oc, body))
oc, body, _, _ = c.act("read_replies", user=bob, args={"author": str(alice), "post": post_id, "comment": cid, "top": cid})
check("read_replies lists comment and reply", oc == "ok" and len(body["result"]["comments"]) == 2, (oc, body))
need("forbidden", c.act("delete_comment", user=alice, args={"author": str(alice), "post": post_id, "comment": cid, "top": cid}), "delete other's comment -> forbidden")
need("ok", c.act("delete_comment", user=bob, args={"author": str(alice), "post": post_id, "comment": cid, "top": cid}), "delete own comment")

# --- display name, block, delete post/account
need("ok", c.act("change_display_name", user=alice, args={"display_name": "Alice Two"}), "change_display_name")
oc, body, _, _ = c.act("lookup_user", user=bob, args={"user_id": str(alice)})
check("new display name visible", oc == "ok" and body["result"]["display_name"] == "Alice Two", (oc, body))
need("ok", c.act("block", user=alice, args={"target": str(bob)}), "alice blocks bob")
need("not_found", c.act("read_post", user=bob, args={"author": str(alice), "post": post_id}), "blocked: read_post -> not_found")
need("ok", c.act("unblock", user=alice, args={"target": str(bob)}), "alice unblocks bob")
need("forbidden", c.act("delete_post", user=bob, args={"author": str(alice), "post": post_id}), "delete other's post -> forbidden")
need("ok", c.act("delete_post", user=alice, args={"author": str(alice), "post": post_id}), "delete own post")
need("not_found", c.act("read_post", user=bob, args={"author": str(alice), "post": post_id}), "deleted post -> not_found")
need("ok", c.act("delete_account", user=bob), "bob deletes his account")
need("not_found", c.act("lookup_user", user=bob, args={"user_id": str(alice)}), "deleted user's reads -> not_found")
need("not_found", c.act("create_post", user=bob, args={"text": "x", "media": None}), "deleted user's changes -> not_found")

# --- admin
st = c.admin("stats")
check("stats", st.get("loaded") == 1 and "actions" in st, st)
vf = c.admin("verify")
check("verify: live state equals the rebuilt one", vf.get("equal") is True, vf)
h = c.admin("hash")
check("hash", len(h.get("hash", "")) == 64, h)
sm = c.admin("sample", users=5, posts=5)
check("sample", "users" in sm, sm)
lc = c.admin("like_counts")
check("like_counts", "lines" in lc, lc)

print("FAILED: %d" % fails if fails else "ALL CHECKS PASSED")
sys.exit(1 if fails else 0)
