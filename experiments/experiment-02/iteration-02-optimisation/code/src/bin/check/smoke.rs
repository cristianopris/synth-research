//! Smoke scenario through the driver (iteration 1's scenario, IMPLEMENTATION-SPEC.md 9.4, adapted to the cluster).
//!
//! Differences from iteration 1: users are placed in different groups on purpose (so follows, feeds, likes and
//! comments cross groups when K > 1); facts the specification allows to arrive late (a followed author's posts in
//! the feed, like counts seen by others) are polled for up to EVENTUAL_MS and the delay is printed; safety facts
//! (blocks, deletions, profile changes) are checked at once; `request_outcome` answers `{outcome, result}`.
use crate::common::*;
use futures_util::stream::{self, StreamExt};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::{Duration, Instant};
use synth::proto::shard_of_uuid;
use uuid::Uuid;

/// Longest a late-arriving fact (section 3 of FUNCTIONAL-SPEC.md: seconds) may take in this scenario.
const EVENTUAL_MS: u64 = 10_000;

struct S {
    api: Api,
    k: usize,
    pass: usize,
    fail: usize,
}
impl S {
    /// Poll `f` every 50 ms until it returns true; the milliseconds it took, or None after `ms`.
    async fn eventually<F, Fut>(&self, ms: u64, mut f: F) -> Option<u64>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let t = Instant::now();
        loop {
            if f().await {
                return Some(t.elapsed().as_millis() as u64);
            }
            if t.elapsed().as_millis() as u64 >= ms {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    fn check_lag(&mut self, name: &str, lag: Option<u64>) {
        match lag {
            Some(ms) => {
                self.pass += 1;
                println!("PASS {name} (after {ms} ms)");
            }
            None => {
                self.fail += 1;
                println!("FAIL {name}: not seen within {EVENTUAL_MS} ms");
            }
        }
    }
    /// Read the viewer's first feed page until it holds `post`; the last answer and the delay.
    async fn feed_until(&self, viewer: Uuid, post: Uuid) -> (Ans, Option<u64>) {
        let t = Instant::now();
        loop {
            let f = self.feed(viewer, None).await;
            if f.ok() && feed_has(&f, post) {
                return (f, Some(t.elapsed().as_millis() as u64));
            }
            if t.elapsed().as_millis() as u64 >= EVENTUAL_MS {
                return (f, None);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    /// Let asynchronous effects of earlier changes land before a check that something did NOT change.
    async fn settle(&self) {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    /// Register users until one lands in `shard` (its id decides; the handle decides only where registration runs).
    async fn reg_in(&mut self, prefix: &str, display: &str, shard: usize) -> (Uuid, String) {
        for _ in 0..40 {
            let (id, h) = self.reg(prefix, display).await;
            if id.is_nil() || shard_of_uuid(&id, self.k) == shard {
                return (id, h);
            }
        }
        println!("NOTE could not place a user in shard {shard}");
        self.reg(prefix, display).await
    }
    fn check(&mut self, name: &str, cond: bool) {
        if cond {
            self.pass += 1;
            println!("PASS {name}");
        } else {
            self.fail += 1;
            println!("FAIL {name}");
        }
    }
    fn expect(&mut self, name: &str, a: &Ans, outcome: &str) {
        let ok = a.outcome == outcome;
        if ok {
            self.pass += 1;
            println!("PASS {name}");
        } else {
            self.fail += 1;
            println!("FAIL {name}: expected {outcome}, got {} {}", a.outcome, a.result);
        }
    }
    async fn reg(&mut self, prefix: &str, display: &str) -> (Uuid, String) {
        let handle = fresh_handle(prefix);
        let a = self.api.act(None, "register", json!({"handle": handle, "display_name": display})).await;
        if !a.ok() {
            println!("FAIL register {handle}: {} {}", a.outcome, a.result);
            self.fail += 1;
        }
        (a.id("user_id"), handle)
    }
    async fn act(&self, u: Uuid, action: &str, args: Value) -> Ans {
        self.api.act(Some(u), action, args).await
    }
    async fn post(&self, u: Uuid, text: &str) -> Ans {
        self.act(u, "create_post", json!({"text": text, "media": null})).await
    }
    async fn feed(&self, u: Uuid, cursor: Option<&str>) -> Ans {
        match cursor {
            Some(c) => self.act(u, "read_feed", json!({"cursor": c})).await,
            None => self.act(u, "read_feed", json!({})).await,
        }
    }
    async fn read_post(&self, viewer: Uuid, author: Uuid, post: Uuid) -> Ans {
        self.act(viewer, "read_post", json!({"post": post_ref(author, post)})).await
    }
    async fn comments(&self, viewer: Uuid, author: Uuid, post: Uuid) -> Ans {
        self.act(viewer, "read_comments", json!({"post": post_ref(author, post)})).await
    }
    async fn replies(&self, viewer: Uuid, author: Uuid, post: Uuid, c: Uuid, top: Uuid) -> Ans {
        self.act(viewer, "read_replies", json!({"post": post_ref(author, post), "comment": comment_ref(c, top)})).await
    }
    async fn comment(&self, u: Uuid, author: Uuid, post: Uuid, text: &str) -> Ans {
        self.act(u, "comment", json!({"post": post_ref(author, post), "text": text})).await
    }
    async fn reply(&self, u: Uuid, author: Uuid, post: Uuid, parent: (Uuid, Uuid), text: &str) -> Ans {
        self.act(
            u,
            "reply",
            json!({"post": post_ref(author, post), "parent": comment_ref(parent.0, parent.1), "text": text}),
        )
        .await
    }
}

fn feed_has(a: &Ans, post: Uuid) -> bool {
    a.ids("posts", "post_id").contains(&post)
}

pub async fn run(api: Api, cap: bool) -> i32 {
    let k = api.groups().await;
    let mut s = S { api, k, pass: 0, fail: 0 };
    println!("smoke: {k} group(s)");

    // wait for readiness (driver /ready)
    for _ in 0..180 {
        if let Ok((200, _)) = s.api.http.request("GET", &format!("{}/ready", s.api.driver), None, std::time::Duration::from_secs(3)).await {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }

    // ---- registration
    let (a, a_handle) = s.reg_in("sa", "Alice", 0).await;
    let (b, b_handle) = s.reg_in("sb", "Bob", 1 % k).await;
    let (c, _c_handle) = s.reg_in("sc", "Carol", 2 % k).await;
    println!("users: Alice in shard {}, Bob in shard {}, Carol in shard {}", shard_of_uuid(&a, k), shard_of_uuid(&b, k), shard_of_uuid(&c, k));
    s.check("register: three users with ids", !a.is_nil() && !b.is_nil() && !c.is_nil() && a != b);
    {
        let key = Api::new_key();
        let h = fresh_handle("sk");
        let args = json!({"handle": h, "display_name": "K"});
        let r1 = s.api.act_key(None, "register", args.clone(), Some(key)).await;
        let r2 = s.api.act_key(None, "register", args.clone(), Some(key)).await;
        s.check("register: same-key retry returns the same user", r1.ok() && r2.ok() && r1.id("user_id") == r2.id("user_id"));
        let dup = s.api.act(None, "register", json!({"handle": a_handle, "display_name": "x"})).await;
        s.expect("register: taken handle is invalid", &dup, "invalid");
        let bad = s.api.act(None, "register", json!({"handle": "AB", "display_name": "x"})).await;
        s.expect("register: malformed handle is invalid", &bad, "invalid");
        let long = s.api.act(None, "register", json!({"handle": fresh_handle("sl"), "display_name": "d".repeat(81)})).await;
        s.expect("register: 81-character display name is invalid", &long, "invalid");
        let ok80 = s.api.act(None, "register", json!({"handle": fresh_handle("sm"), "display_name": "d".repeat(80)})).await;
        s.expect("register: 80-character display name ok", &ok80, "ok");
    }
    let unknown = s.api.act(Some(Uuid::new_v4_compat()), "lookup_user", json!({"user_id": a})).await;
    s.expect("unknown acting user is not_found", &unknown, "not_found");

    // ---- lookups
    let l = s.act(a, "lookup_user", json!({"user_id": b})).await;
    s.check(
        "lookup_user returns profile",
        l.ok() && l.id("user_id") == b && l.result["handle"] == json!(b_handle) && l.result["display_name"] == json!("Bob"),
    );
    let l = s.act(a, "lookup_handle", json!({"handle": b_handle})).await;
    s.check("lookup_handle returns profile", l.ok() && l.id("user_id") == b && l.result["display_name"] == json!("Bob"));
    let l = s.act(a, "lookup_handle", json!({"handle": "no_such_handle_zz"})).await;
    s.expect("lookup_handle of unknown handle is not_found", &l, "not_found");

    // ---- follow, post, feed
    let r = s.act(a, "follow", json!({"target": a})).await;
    s.expect("follow self is invalid", &r, "invalid");
    let r = s.act(a, "block", json!({"target": a})).await;
    s.expect("block self is invalid", &r, "invalid");
    let r = s.act(a, "follow", json!({"target": b})).await;
    s.expect("A follows B", &r, "ok");
    let lf = s.act(a, "list_following", json!({})).await;
    s.check("list_following shows B", lf.ok() && uuids_of(&lf.result["users"]) == vec![b]);
    let p1 = s.post(b, "hello from B").await;
    s.expect("B posts", &p1, "ok");
    let p1id = p1.id("post_id");
    s.check("post result has created_at", p1.result["created_at"].as_str().map(|t| t.ends_with('Z') && t.len() == 24).unwrap_or(false));
    let (f, lag) = s.feed_until(a, p1id).await;
    s.check_lag("feed shows B's post", lag);
    let first = f.list("posts").first().cloned().unwrap_or(Value::Null);
    s.check(
        "feed post view fields",
        first["post_id"] == json!(p1id)
            && first["author_id"] == json!(b)
            && first["author_handle"] == json!(b_handle)
            && first["author_display_name"] == json!("Bob")
            && first["text"] == json!("hello from B")
            && first["media"].is_null()
            && first["like_count"] == json!(0)
            && first["viewer_liked"] == json!(false),
    );
    s.check("feed page is complete (not partial/incomplete)", f.result["partial"] != json!(true) && f.result["incomplete"] != json!(true));
    let fb = s.feed(b, None).await;
    s.check("author sees own post in feed", feed_has(&fb, p1id));
    let fc = s.feed(c, None).await;
    s.check("non-follower feed lacks it", fc.ok() && !feed_has(&fc, p1id));
    let rp = s.read_post(a, b, p1id).await;
    s.check("read_post fields", rp.ok() && rp.result["post"]["post_id"] == json!(p1id) && rp.result["post"]["text"] == json!("hello from B"));
    let ap = s.act(a, "read_author_posts", json!({"author_id": b})).await;
    s.check("read_author_posts lists it", ap.ok() && feed_has(&ap, p1id));
    let r = s.post(a, &"x".repeat(2049)).await;
    s.expect("oversized post text is invalid", &r, "invalid");
    let r = s.post(a, &"é".repeat(1025)).await;
    s.expect("2050-byte (multibyte) post text is invalid", &r, "invalid");
    let r = s.post(a, &"x".repeat(2048)).await;
    s.expect("2048-byte post text ok", &r, "ok");
    let r = s.act(a, "create_post", json!({"text": "m", "media": "m".repeat(513)})).await;
    s.expect("oversized media is invalid", &r, "invalid");
    let r = s.act(a, "create_post", json!({"text": "with media", "media": "media/abc"})).await;
    s.expect("post with media ok", &r, "ok");
    let r = s.act(a, "create_post", json!({"text": "tab\there \"q\" \\ nl\n é 日本", "media": null})).await;
    s.expect("post with special characters ok", &r, "ok");
    let pid_special = r.id("post_id");
    let rp = s.read_post(a, a, pid_special).await;
    s.check("special characters round trip", rp.ok() && rp.result["post"]["text"] == json!("tab\there \"q\" \\ nl\n é 日本"));

    // ---- likes
    let lk_key = Api::new_key();
    let largs = json!({"post": post_ref(b, p1id)});
    let r = s.api.act_key(Some(a), "like", largs.clone(), Some(lk_key)).await;
    s.expect("like", &r, "ok");
    // section 3: once acknowledged, the liker's own reads reflect the like; others' counts may lag briefly
    let rp0 = s.read_post(a, b, p1id).await;
    println!(
        "OBSERVED liker's own read right after the acknowledged like: viewer_liked={} like_count={} (liker shard {}, post shard {})",
        rp0.result["post"]["viewer_liked"], rp0.result["post"]["like_count"], shard_of_uuid(&a, k), shard_of_uuid(&b, k)
    );
    let lag = s
        .eventually(EVENTUAL_MS, || async {
            let r = s.read_post(a, b, p1id).await;
            r.result["post"]["like_count"] == json!(1) && r.result["post"]["viewer_liked"] == json!(true)
        })
        .await;
    s.check_lag("like count 1 and viewer_liked for liker", lag);
    let rp = s.read_post(b, b, p1id).await;
    s.check("like count 1, not viewer_liked for author", rp.result["post"]["like_count"] == json!(1) && rp.result["post"]["viewer_liked"] == json!(false));
    let r1 = s.api.act_key(Some(a), "like", largs.clone(), Some(lk_key)).await;
    let r2 = s.api.act_key(Some(a), "like", largs.clone(), Some(lk_key)).await;
    s.check("same-key like retried twice is ok", r1.ok() && r2.ok());
    s.settle().await;
    let rp = s.read_post(a, b, p1id).await;
    s.check("like count stays 1 after retries", rp.result["post"]["like_count"] == json!(1));
    let r = s.act(a, "like", largs.clone()).await;
    s.expect("second like by same user with a new key is ok", &r, "ok");
    s.settle().await;
    let rp = s.read_post(a, b, p1id).await;
    s.check("like count still 1 after a repeated like", rp.result["post"]["like_count"] == json!(1));
    let ro = s.api.act_key(Some(a), "request_outcome", json!({"action": "like", "args": largs.clone(), "key": lk_key}), None).await;
    s.check(
        "request_outcome of the like key answers {outcome, result} of the original request",
        ro.ok() && ro.result == json!({"outcome": "ok", "result": {}}),
    );
    let ro = s
        .api
        .act_key(Some(a), "request_outcome", json!({"action": "like", "args": largs.clone(), "key": Api::new_key()}), None)
        .await;
    s.expect("request_outcome of an unknown key is not_found", &ro, "not_found");
    let r = s.act(a, "unlike", largs.clone()).await;
    s.expect("unlike", &r, "ok");
    let lag = s
        .eventually(EVENTUAL_MS, || async {
            let r = s.read_post(a, b, p1id).await;
            r.result["post"]["like_count"] == json!(0) && r.result["post"]["viewer_liked"] == json!(false)
        })
        .await;
    s.check_lag("like count 0 after unlike", lag);
    let r = s.act(a, "unlike", largs.clone()).await;
    s.expect("unlike of no like is ok", &r, "ok");
    let r = s.act(a, "like", json!({"post": post_ref(b, Uuid::nil())})).await;
    s.expect("like of a missing post is not_found", &r, "not_found");

    // ---- comments
    let c1 = s.comment(a, b, p1id, "first comment").await;
    s.expect("comment", &c1, "ok");
    let c1id = c1.id("comment_id");
    let c2 = s.reply(b, b, p1id, (c1id, c1id), "reply to first").await;
    s.expect("reply", &c2, "ok");
    let c2id = c2.id("comment_id");
    let cl = s.comments(a, b, p1id).await;
    let cv = cl.list("comments");
    s.check(
        "read_comments lists top-level comment with author and text",
        cl.ok() && cv.len() == 1 && cv[0]["comment_id"] == json!(c1id) && cv[0]["placeholder"] == json!(false)
            && cv[0]["author_id"] == json!(a) && cv[0]["text"] == json!("first comment") && cv[0]["parent_id"].is_null()
            && cv[0]["top_comment_id"] == json!(c1id),
    );
    let rl = s.replies(a, b, p1id, c1id, c1id).await;
    s.check("read_replies: comment then its reply", rl.ok() && rl.ids("comments", "comment_id") == vec![c1id, c2id]);
    let rv = rl.list("comments");
    s.check("reply view has parent and top ids", rv.len() == 2 && rv[1]["parent_id"] == json!(c1id) && rv[1]["top_comment_id"] == json!(c1id));
    let r = s.comment(a, b, p1id, &"c".repeat(2049)).await;
    s.expect("oversized comment is invalid", &r, "invalid");
    let r = s.comment(a, b, Uuid::nil(), "x").await;
    s.expect("comment on a missing post is not_found", &r, "not_found");
    let r = s.act(b, "delete_comment", json!({"post": post_ref(b, p1id), "comment": comment_ref(c1id, c1id)})).await;
    s.expect("deleting another user's comment is forbidden", &r, "forbidden");

    // placeholders: delete a comment, keep the thread
    let p3 = s.post(b, "post for placeholders").await.id("post_id");
    let k1 = s.comment(a, b, p3, "to be deleted").await.id("comment_id");
    let k2 = s.reply(b, b, p3, (k1, k1), "survivor").await.id("comment_id");
    let r = s.act(a, "delete_comment", json!({"post": post_ref(b, p3), "comment": comment_ref(k1, k1)})).await;
    s.expect("delete own comment", &r, "ok");
    let rl = s.replies(b, b, p3, k1, k1).await;
    let rv = rl.list("comments");
    s.check(
        "deleted comment keeps its place as a placeholder; reply survives",
        rl.ok() && rv.len() == 2 && rv[0]["comment_id"] == json!(k1) && rv[0]["placeholder"] == json!(true)
            && rv[0].get("text").map(|t| t.is_null()).unwrap_or(true) && rv[0].get("author_id").map(|t| t.is_null()).unwrap_or(true)
            && rv[1]["comment_id"] == json!(k2) && rv[1]["placeholder"] == json!(false),
    );
    let cl = s.comments(b, b, p3).await;
    s.check("top-level placeholder in read_comments", cl.list("comments").len() == 1 && cl.list("comments")[0]["placeholder"] == json!(true));
    let r = s.reply(b, b, p3, (k1, k1), "reply to deleted").await;
    s.expect("reply to a deleted comment is invalid", &r, "invalid");

    // depth 63
    let p2 = s.post(b, "deep thread").await.id("post_id");
    let top = s.comment(a, b, p2, "d0").await.id("comment_id");
    let mut chain = vec![top];
    let mut all_ok = true;
    for i in 1..=63 {
        let who = if i % 2 == 0 { a } else { b };
        let r = s.reply(who, b, p2, (*chain.last().unwrap(), top), &format!("d{i}")).await;
        if !r.ok() {
            all_ok = false;
            println!("  reply at depth {i}: {} {}", r.outcome, r.result);
            break;
        }
        chain.push(r.id("comment_id"));
    }
    s.check("replies down to depth 63 are ok", all_ok && chain.len() == 64);
    let r = s.reply(a, b, p2, (*chain.last().unwrap(), top), "d64").await;
    s.expect("reply below depth 63 is invalid", &r, "invalid");
    let rl = s.replies(a, b, p2, top, top).await;
    s.check("read_replies returns the whole chain in order", rl.ok() && rl.ids("comments", "comment_id") == chain);

    // ---- blocks
    let r = s.act(c, "follow", json!({"target": b})).await;
    s.expect("C follows B", &r, "ok");
    let cc = s.comment(c, b, p1id, "comment by C").await;
    let ccid = cc.id("comment_id");
    let (_, lag) = s.feed_until(c, p1id).await;
    s.check_lag("C sees B's post before the block", lag);
    let r = s.act(b, "block", json!({"target": c})).await;
    s.expect("B blocks C", &r, "ok");
    let f = s.feed(c, None).await;
    s.check("blocked C's feed lacks B's posts", f.ok() && !feed_has(&f, p1id));
    let rp = s.read_post(c, b, p1id).await;
    s.expect("blocked C reading B's post: not_found", &rp, "not_found");
    let rp = s.read_post(b, b, p1id).await;
    s.expect("B still reads own post", &rp, "ok");
    let ap = s.act(c, "read_author_posts", json!({"author_id": b})).await;
    s.check("blocked C sees none of B's posts via author page", (ap.ok() && !feed_has(&ap, p1id)) || ap.outcome == "not_found");
    let lu = s.act(c, "lookup_user", json!({"user_id": b})).await;
    s.expect("blocked C looking up B: not_found", &lu, "not_found");
    let cl = s.comments(b, b, p1id).await;
    let cv: Vec<Value> = cl.list("comments");
    s.check(
        "C's comment is a placeholder for B while blocked",
        cl.ok() && cv.iter().any(|v| v["comment_id"] == json!(ccid) && v["placeholder"] == json!(true)),
    );
    let r = s.act(c, "follow", json!({"target": b})).await;
    s.expect("blocked C following B: not_found", &r, "not_found");
    let r = s.act(b, "unblock", json!({"target": c})).await;
    s.expect("B unblocks C", &r, "ok");
    let (_, lag) = s.feed_until(c, p1id).await;
    s.check_lag("after unblock C sees B's post again", lag);
    let cl = s.comments(b, b, p1id).await;
    s.check(
        "C's comment visible again after unblock",
        cl.list("comments").iter().any(|v| v["comment_id"] == json!(ccid) && v["placeholder"] == json!(false)),
    );
    let r = s.act(c, "block", json!({"target": b})).await;
    s.expect("C blocks B", &r, "ok");
    let rp = s.read_post(b, b, p1id).await;
    s.expect("B reading own post still ok under C's block", &rp, "ok");
    let rp = s.read_post(c, b, p1id).await;
    s.expect("blocker C cannot read B's post either", &rp, "not_found");
    let f = s.feed(c, None).await;
    s.check("blocker C's feed lacks B's posts", !feed_has(&f, p1id));
    let r = s.act(c, "unblock", json!({"target": b})).await;
    s.expect("C unblocks B", &r, "ok");
    let r = s.act(c, "unblock", json!({"target": b})).await;
    s.expect("unblock of no block is ok", &r, "ok");

    // ---- delete a post
    let p4 = s.post(b, "to be deleted").await.id("post_id");
    let pc = s.comment(a, b, p4, "comment on doomed post").await;
    s.expect("comment on soon-deleted post", &pc, "ok");
    let (_, lag) = s.feed_until(a, p4).await;
    s.check_lag("A's feed shows the post that is about to be deleted", lag);
    let r = s.act(a, "delete_post", json!({"post": post_ref(b, p4)})).await;
    s.expect("deleting another user's post is forbidden", &r, "forbidden");
    let r = s.act(b, "delete_post", json!({"post": post_ref(b, p4)})).await;
    s.expect("delete own post", &r, "ok");
    let rp = s.read_post(a, b, p4).await;
    s.expect("deleted post: read_post not_found", &rp, "not_found");
    let cl = s.comments(a, b, p4).await;
    s.expect("deleted post: comments not_found", &cl, "not_found");
    let f = s.feed(a, None).await;
    s.check("deleted post gone from feed", !feed_has(&f, p4));
    let ap = s.act(a, "read_author_posts", json!({"author_id": b})).await;
    s.check("deleted post gone from author page", !feed_has(&ap, p4));
    let r = s.act(a, "like", json!({"post": post_ref(b, p4)})).await;
    s.expect("like of a deleted post is not_found", &r, "not_found");

    // ---- display name
    let r = s.act(b, "change_display_name", json!({"display_name": "Bob Two"})).await;
    s.expect("change_display_name", &r, "ok");
    let rp = s.read_post(a, b, p1id).await;
    s.check("new display name in post views", rp.result["post"]["author_display_name"] == json!("Bob Two"));
    let l = s.act(a, "lookup_user", json!({"user_id": b})).await;
    s.check("new display name in lookup", l.result["display_name"] == json!("Bob Two"));
    let r = s.act(b, "change_display_name", json!({"display_name": "n".repeat(81)})).await;
    s.expect("81-character display name change is invalid", &r, "invalid");

    // ---- account deletion
    let (x, x_handle) = s.reg_in("sx", "Xavier", 0).await;
    let (y, _) = s.reg_in("sy", "Yolanda", 1 % k).await;
    s.act(y, "follow", json!({"target": x})).await;
    let xp = s.post(x, "post by X").await.id("post_id");
    let xc = s.comment(x, b, p1id, "comment by X").await.id("comment_id");
    let (_, lag) = s.feed_until(y, xp).await;
    s.check_lag("Y sees X's post", lag);
    let r = s.act(x, "delete_account", json!({})).await;
    s.expect("delete_account", &r, "ok");
    let rp = s.read_post(y, x, xp).await;
    s.expect("deleted author's post: not_found", &rp, "not_found");
    let f = s.feed(y, None).await;
    s.check("deleted author's post gone from feed", !feed_has(&f, xp));
    let cl = s.comments(a, b, p1id).await;
    s.check(
        "deleted author's comment is a placeholder",
        cl.list("comments").iter().any(|v| v["comment_id"] == json!(xc) && v["placeholder"] == json!(true)),
    );
    let r = s.api.act(None, "register", json!({"handle": x_handle, "display_name": "again"})).await;
    s.expect("deleted account's handle stays taken", &r, "invalid");
    let l = s.act(y, "lookup_user", json!({"user_id": x})).await;
    s.expect("lookup of a deleted user: not_found", &l, "not_found");
    let l = s.act(y, "lookup_handle", json!({"handle": x_handle})).await;
    s.expect("lookup_handle of a deleted user: not_found", &l, "not_found");
    let r = s.post(x, "after deletion").await;
    s.expect("deleted user acting: not_found", &r, "not_found");

    // ---- feed paging over an author with 120 posts
    let (d, _) = s.reg_in("sd", "Dora", 0).await;
    let (e, _) = s.reg_in("se", "Eli", 1 % k).await;
    let (g, _) = s.reg("sg", "Gus").await;
    s.act(d, "follow", json!({"target": e})).await;
    let mut made = Vec::new();
    for i in 0..120 {
        let r = s.post(e, &format!("paging post {i}")).await;
        made.push(r.id("post_id"));
    }
    // the posts of an author in another group reach the follower's feed with a delay: wait for the newest page
    let newest50: Vec<Uuid> = made.iter().rev().take(50).cloned().collect();
    let lag = s
        .eventually(EVENTUAL_MS, || async { s.feed(d, None).await.ids("posts", "post_id") == newest50 })
        .await;
    s.check_lag("D's feed holds E's newest 50 posts", lag);
    let mut got: Vec<Uuid> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0;
    let mut sizes = Vec::new();
    let mut first_cursor = None;
    loop {
        let f = s.feed(d, cursor.as_deref()).await;
        if !f.ok() {
            println!("  feed page {pages}: {} {}", f.outcome, f.result);
            break;
        }
        let ids = f.ids("posts", "post_id");
        sizes.push(ids.len());
        got.extend(ids);
        pages += 1;
        cursor = f.cursor();
        if first_cursor.is_none() {
            first_cursor = cursor.clone();
        }
        if cursor.is_none() || pages > 10 {
            break;
        }
    }
    s.check("feed paging: three pages of 50, 50, 20", sizes == vec![50, 50, 20]);
    let want: Vec<Uuid> = made.iter().rev().cloned().collect();
    if got != want {
        let mi = got.iter().zip(want.iter()).position(|(a, b)| a != b);
        println!("  got {} ids, want {}, first mismatch at {:?}, made ok: {}", got.len(), want.len(), mi, made.iter().all(|m| !m.is_nil()));
    }
    s.check("feed paging: all 120 posts, newest first, no duplicates", got == want);
    s.check("feed paging: next_cursor null on the last page", cursor.is_none());
    if let Some(fc) = &first_cursor {
        let f = s.feed(g, Some(fc)).await;
        s.expect("another user's cursor: restart_paging", &f, "restart_paging");
    }
    let f = s.feed(d, Some("garbage-cursor")).await;
    s.expect("malformed cursor is invalid", &f, "invalid");
    println!("NOTE expired-cursor (5 minutes) is not exercised by the smoke scenario");
    // a post made between pages must not duplicate: continuation starts strictly below the previous page
    let f1 = s.feed(d, None).await;
    s.act(e, "create_post", json!({"text": "new during paging", "media": null})).await;
    let f2 = s.feed(d, f1.cursor().as_deref()).await;
    let s1: HashSet<Uuid> = f1.ids("posts", "post_id").into_iter().collect();
    let dup = f2.ids("posts", "post_id").iter().any(|i| s1.contains(i));
    s.check("feed paging: a new post between pages does not cause duplicates", f2.ok() && !dup);

    // ---- list_following paging
    let (h, _) = s.reg("sh", "Hana").await;
    let reg_answers: Vec<(Uuid, String)> = stream::iter(0..130)
        .map(|_| {
            let api = &s.api;
            async move {
                let a = api.act(None, "register", json!({"handle": fresh_handle("sf"), "display_name": "F"})).await;
                (a.id("user_id"), a.outcome)
            }
        })
        .buffer_unordered(16)
        .collect()
        .await;
    {
        let mut hist: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
        for (_, o) in &reg_answers {
            *hist.entry(o.as_str()).or_default() += 1;
        }
        s.check("130 registrations (16 at a time) all ok", hist.len() == 1 && hist.contains_key("ok"));
        if hist.len() != 1 {
            println!("  registration outcomes: {hist:?}");
        }
    }
    let regs: Vec<Uuid> = reg_answers.into_iter().filter(|(id, _)| !id.is_nil()).map(|(id, _)| id).collect();
    let follows_ok = stream::iter(regs.clone())
        .map(|t| {
            let api = &s.api;
            async move { (t, api.act(Some(h), "follow", json!({"target": t})).await.outcome) }
        })
        .buffer_unordered(16)
        .collect::<Vec<(Uuid, String)>>()
        .await;
    let not_ok: Vec<&(Uuid, String)> = follows_ok.iter().filter(|(_, o)| o != "ok").collect();
    if !not_ok.is_empty() {
        println!("  {} of {} follows were not ok, e.g. {:?}", not_ok.len(), follows_ok.len(), not_ok.iter().take(3).collect::<Vec<_>>());
    }
    s.check("130 follows ok", not_ok.is_empty());
    let mut seen: Vec<Uuid> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut npages = 0;
    loop {
        let a = match &cursor {
            Some(c) => s.act(h, "list_following", json!({"cursor": c})).await,
            None => s.act(h, "list_following", json!({})).await,
        };
        if !a.ok() {
            break;
        }
        seen.extend(uuids_of(&a.result["users"]));
        npages += 1;
        cursor = a.cursor();
        if cursor.is_none() || npages > 10 {
            break;
        }
    }
    let uniq: HashSet<Uuid> = seen.iter().cloned().collect();
    let wantset: HashSet<Uuid> = regs.iter().cloned().collect();
    if !(seen.len() == 130 && uniq == wantset) {
        println!("  list_following returned {} ids ({} distinct) in {npages} pages, expected {} distinct", seen.len(), uniq.len(), wantset.len());
    }
    s.check("list_following: every followed user exactly once across pages", seen.len() == 130 && uniq == wantset);
    s.check("list_following: more than one page", npages >= 2);
    let r = s.act(h, "unfollow", json!({"target": regs[0]})).await;
    s.expect("unfollow", &r, "ok");
    let lf = s.act(h, "list_following", json!({})).await;
    s.check("unfollowed user gone from list_following", !uuids_of(&lf.result["users"]).contains(&regs[0]));

    // ---- 5,000 follow cap
    if cap {
        let (z, _) = s.reg("sz", "Zed").await;
        let targets: Vec<Uuid> = stream::iter(0..5001)
            .map(|_| {
                let api = &s.api;
                async move { api.act(None, "register", json!({"handle": fresh_handle("sq"), "display_name": "Q"})).await.id("user_id") }
            })
            .buffer_unordered(64)
            .collect()
            .await;
        let outs: Vec<String> = stream::iter(targets[..5000].to_vec())
            .map(|t| {
                let api = &s.api;
                async move { api.act(Some(z), "follow", json!({"target": t})).await.outcome }
            })
            .buffer_unordered(64)
            .collect()
            .await;
        s.check("5,000 follows ok", outs.iter().all(|o| o == "ok"));
        let r = s.act(z, "follow", json!({"target": targets[5000]})).await;
        s.expect("the 5,001st follow is invalid", &r, "invalid");
    } else {
        println!("NOTE 5,000-follow cap not exercised (run `check smoke --cap`)");
    }

    println!("---- {} passed, {} failed", s.pass, s.fail);
    if s.fail == 0 { 0 } else { 1 }
}

trait NewV4 {
    fn new_v4_compat() -> Uuid;
}
impl NewV4 for Uuid {
    fn new_v4_compat() -> Uuid {
        // a random-looking id that is not any user's: UUIDv7 of the far past
        synth::new_uuid_v7(1_000_000)
    }
}
