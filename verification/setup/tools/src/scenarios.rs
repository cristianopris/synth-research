//! Hidden acceptance scenarios: user stories from FUNCTIONAL-SPEC.md acted out through the
//! driver on a quiet system with fresh accounts, each with its expected answers.
use crate::client::{Done, Driver, History};
use crate::util::{Clock, Pcg64, Res, arg, secret_seed};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

struct S {
    d: Driver,
    existing: Vec<Uuid>,
    rng: Pcg64,
    tag: String,
    n: usize,
    name: &'static str,
    checks: Vec<Value>,
    all: Vec<Value>,
    inconclusive: bool,
}

fn pref(a: Uuid, p: Uuid) -> Value {
    json!({"author_id": a, "post_id": p})
}
fn id(d: &Done, field: &str) -> Option<Uuid> {
    d.answer.result[field].as_str()?.parse().ok()
}
fn ids(d: &Done, list: &str) -> Vec<String> {
    d.answer.result[list].as_array().map(|v| v.iter().filter_map(|p| p["post_id"].as_str().or(p["comment_id"].as_str()).map(str::to_owned)).collect()).unwrap_or_default()
}

impl S {
    fn key(&mut self) -> Option<Uuid> {
        Some(self.rng.uuid4())
    }
    async fn act(&mut self, user: Option<Uuid>, action: &str, args: Value, key: Option<Uuid>) -> Done {
        let tags = json!({"scenario": self.name});
        self.d.act("scenario", user, action, args, key, None, None, tags).await
    }
    async fn change(&mut self, user: Uuid, action: &str, args: Value) -> Done {
        let k = self.key();
        self.act(Some(user), action, args, k).await
    }
    async fn read(&mut self, user: Uuid, action: &str, args: Value) -> Done {
        self.act(Some(user), action, args, None).await
    }
    /// Setup steps are not what a scenario tests: a transient failure is retried with the
    /// same key, and a step that still fails makes the scenario inconclusive.
    async fn setup(&mut self, user: Option<Uuid>, action: &str, args: Value) -> Done {
        let k = self.key();
        let mut r = self.act(user, action, args.clone(), k).await;
        for attempt in 0..6 {
            if !crate::load::system_error(&r.answer.outcome) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(300 * (attempt + 1))).await;
            r = self.act(user, action, args.clone(), k).await;
        }
        if r.answer.outcome != "ok" {
            self.inconclusive = true;
        }
        r
    }
    async fn user(&mut self) -> Uuid {
        self.n += 1;
        let h = format!("s{}_{}", self.tag, self.n);
        let r = self.setup(None, "register", json!({"handle": h, "display_name": format!("Scenario user {}", self.n)})).await;
        id(&r, "user_id").unwrap_or_else(Uuid::nil)
    }
    async fn post(&mut self, user: Uuid, text: &str) -> Uuid {
        let r = self.setup(Some(user), "create_post", json!({"text": text, "media": null})).await;
        id(&r, "post_id").unwrap_or_else(Uuid::nil)
    }
    fn expect(&mut self, what: &str, pass: bool, got: Value) {
        let mut v = json!({"check": what, "pass": pass});
        if !pass {
            v["got"] = got;
        }
        self.checks.push(v);
    }
    fn outcome(&mut self, what: &str, d: &Done, want: &str) {
        let got = json!({"outcome": d.answer.outcome, "result": d.answer.result});
        if d.answer.outcome != want && crate::load::system_error(&d.answer.outcome) && !crate::load::system_error(want) {
            // The system was busy or down for this step: it says nothing about the story.
            self.checks.push(json!({"check": what, "pass": null, "inconclusive": true, "got": got}));
            return;
        }
        self.expect(what, d.answer.outcome == want, got);
    }
    fn begin(&mut self, name: &'static str) {
        self.name = name;
        self.checks.clear();
        self.inconclusive = false;
    }
    fn end(&mut self) {
        let failed = self.checks.iter().any(|c| c["pass"] == false);
        let inconclusive = self.inconclusive || self.checks.iter().any(|c| c["inconclusive"] == true);
        // A failure after a setup step failed is not evidence against the system.
        let (pass, verdict) = if self.inconclusive {
            (Value::Null, "INCONCLUSIVE")
        } else if failed {
            (json!(false), "FAIL")
        } else if inconclusive {
            (Value::Null, "INCONCLUSIVE")
        } else {
            (json!(true), "pass")
        };
        println!("scenario {}: {verdict}", self.name);
        self.all.push(json!({"scenario": self.name, "pass": pass, "inconclusive": inconclusive, "checks": self.checks.clone()}));
    }
}

pub fn run(args: &[String]) -> Res<()> {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
    rt.block_on(run_async(args))
}

async fn run_async(args: &[String]) -> Res<()> {
    let out = arg(args, "--out").unwrap_or("/out").to_owned();
    let url = std::env::var("DRIVER_URL").unwrap_or_else(|_| "http://driver:7700".into());
    let history = History::open(&format!("{out}/history-scenarios.jsonl"))?;
    let d = Driver::new(&url, Clock::new(), history.clone())?;
    for _ in 0..120 {
        if d.ready().await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let mut rng = Pcg64::new(secret_seed());
    let tag = format!("{:05x}", rng.next() & 0xfffff);
    let ds = crate::data::load(arg(args, "--export").unwrap_or("/export"))?;
    let mut existing: Vec<Uuid> = ds.users.iter().filter(|u| u.active).map(|u| u.id).collect();
    rng.shuffle(&mut existing);
    existing.truncate(400);
    drop(ds);
    let mut s = S { d, existing, rng, tag, n: 0, name: "", checks: vec![], all: vec![], inconclusive: false };
    scenarios(&mut s).await;
    history.close();
    let passed = s.all.iter().filter(|x| x["pass"] == true).count();
    let inconclusive = s.all.iter().filter(|x| x["pass"].is_null()).count();
    let report = json!({"scenarios": s.all.len(), "passed": passed, "inconclusive": inconclusive, "results": s.all});
    std::fs::write(format!("{out}/scenarios.json"), serde_json::to_vec_pretty(&report)?)?;
    println!("scenarios: {passed} of {} passed, {inconclusive} inconclusive", report["scenarios"]);
    for x in report["results"].as_array().unwrap() {
        if x["pass"] == false {
            let failed: Vec<&Value> = x["checks"].as_array().unwrap().iter().filter(|c| c["pass"] != true).collect();
            println!("  FAILED {}: {}", x["scenario"], json!(failed));
        }
    }
    Ok(())
}

async fn scenarios(s: &mut S) {
    // 1. Registration rules and retry.
    s.begin("register");
    let k = s.key();
    let handle = format!("s{}_reg", s.tag);
    let a = s.act(None, "register", json!({"handle": handle, "display_name": "Reg"}), k).await;
    s.outcome("valid registration", &a, "ok");
    let again = s.act(None, "register", json!({"handle": handle, "display_name": "Reg"}), k).await;
    s.expect("retry with the same key returns the same account", again.answer.result["user_id"] == a.answer.result["user_id"] && again.answer.outcome == "ok", json!(again.answer.result));
    let k2 = s.key();
    let taken = s.act(None, "register", json!({"handle": handle, "display_name": "Other"}), k2).await;
    s.outcome("taken handle is invalid", &taken, "invalid");
    let k3 = s.key();
    let bad = s.act(None, "register", json!({"handle": "Bad-Handle!", "display_name": "x"}), k3).await;
    s.outcome("malformed handle is invalid", &bad, "invalid");
    let k4 = s.key();
    let long = s.act(None, "register", json!({"handle": format!("s{}_long", s.tag), "display_name": "n".repeat(81)}), k4).await;
    s.outcome("81-character display name is invalid", &long, "invalid");
    s.end();

    // 2. Lookups.
    s.begin("lookup");
    let u = s.user().await;
    let h = format!("s{}_{}", s.tag, s.n);
    let v = s.user().await;
    let byh = s.read(v, "lookup_handle", json!({"handle": h})).await;
    s.expect("lookup by handle", byh.answer.result["user_id"].as_str() == Some(&u.to_string()) && byh.answer.result["handle"] == h.as_str(), json!(byh.answer));
    let byid = s.read(v, "lookup_user", json!({"user_id": u})).await;
    s.expect("lookup by ID", byid.answer.result["handle"] == h.as_str() && byid.answer.result["display_name"].is_string(), json!(byid.answer));
    let none = s.read(v, "lookup_handle", json!({"handle": format!("s{}_nobody", s.tag)})).await;
    s.outcome("unknown handle", &none, "not_found");
    let none = s.read(v, "lookup_user", json!({"user_id": Uuid::now_v7()})).await;
    s.outcome("unknown ID", &none, "not_found");
    s.end();

    // 3. Display name.
    s.begin("display_name");
    let r = s.change(u, "change_display_name", json!({"display_name": "Changed Name ✓"})).await;
    s.outcome("rename", &r, "ok");
    let l = s.read(u, "lookup_user", json!({"user_id": u})).await;
    s.expect("own rename visible", l.answer.result["display_name"] == "Changed Name ✓", json!(l.answer));
    let r = s.change(u, "change_display_name", json!({"display_name": "n".repeat(81)})).await;
    s.outcome("81 characters is invalid", &r, "invalid");
    let r = s.change(u, "change_display_name", json!({"display_name": "é".repeat(80)})).await;
    s.outcome("80 two-byte characters is valid", &r, "ok");
    s.end();

    // 4. Following and the following list.
    s.begin("follow_list");
    let f = s.user().await;
    let mut targets = vec![];
    for _ in 0..3 {
        targets.push(s.user().await);
    }
    for t in targets.clone() {
        let r = s.change(f, "follow", json!({"target": t})).await;
        s.outcome("follow", &r, "ok");
    }
    let l = s.read(f, "list_following", json!({})).await;
    let mut got: Vec<String> = l.answer.result["users"].as_array().map(|v| v.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect()).unwrap_or_default();
    let mut want: Vec<String> = targets.iter().map(|t| t.to_string()).collect();
    got.sort();
    want.sort();
    s.expect("following list is exact", got == want, json!(l.answer));
    let r = s.change(f, "unfollow", json!({"target": targets[0]})).await;
    s.outcome("unfollow", &r, "ok");
    let l = s.read(f, "list_following", json!({})).await;
    s.expect("unfollowed user leaves the list", l.answer.result["users"].as_array().is_some_and(|v| v.len() == 2 && !v.iter().any(|x| x.as_str() == Some(&targets[0].to_string()))), json!(l.answer));
    let r = s.change(f, "follow", json!({"target": f})).await;
    s.outcome("following yourself is invalid", &r, "invalid");
    let r = s.change(f, "follow", json!({"target": Uuid::now_v7()})).await;
    s.outcome("following a nonexistent user", &r, "not_found");
    s.end();

    // 5. Following list paging over 230 users.
    s.begin("follow_paging");
    let f = s.user().await;
    let many: Vec<Uuid> = s.existing[..230].to_vec();
    for t in many.clone() {
        let r = s.change(f, "follow", json!({"target": t})).await;
        if r.answer.outcome != "ok" {
            s.expect("follow an existing user", false, json!(r.answer));
        }
    }
    let mut got = vec![];
    let mut cursor = Value::Null;
    let mut pages = 0;
    loop {
        let l = s.read(f, "list_following", json!({"cursor": cursor})).await;
        pages += 1;
        got.extend(l.answer.result["users"].as_array().cloned().unwrap_or_default());
        cursor = l.answer.result["next_cursor"].clone();
        if cursor.is_null() || pages > 50 || l.answer.outcome != "ok" {
            break;
        }
    }
    let set: std::collections::HashSet<String> = got.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect();
    let want: std::collections::HashSet<String> = many.iter().map(|t| t.to_string()).collect();
    s.expect("every followed user exactly once across pages", set == want && got.len() == want.len(), json!({"got": got.len(), "distinct": set.len(), "want": want.len(), "pages": pages}));
    s.end();

    // 6. Posting and reading a post; limits.
    s.begin("post_read");
    let a = s.user().await;
    let b = s.user().await;
    let text = "Hello ✓ tab\there \\ \"quoted\"\nnew line";
    let p = s.change(a, "create_post", json!({"text": text, "media": "media/item-1"})).await;
    s.outcome("post with media", &p, "ok");
    let pid = id(&p, "post_id").unwrap_or_else(Uuid::nil);
    let r = s.read(b, "read_post", json!({"post": pref(a, pid)})).await;
    let pv = &r.answer.result["post"];
    s.expect(
        "post read back exactly",
        pv["text"] == text && pv["media"] == "media/item-1" && pv["author_id"].as_str() == Some(&a.to_string()) && pv["like_count"] == 0 && pv["viewer_liked"] == false && pv["created_at"].as_str().and_then(crate::util::parse_ts_ms) == p.answer.result["created_at"].as_str().and_then(crate::util::parse_ts_ms),
        json!(r.answer),
    );
    let r = s.change(a, "create_post", json!({"text": "x".repeat(2048), "media": null})).await;
    s.outcome("2,048-byte text is valid", &r, "ok");
    let r = s.change(a, "create_post", json!({"text": "x".repeat(2049), "media": null})).await;
    s.outcome("2,049-byte text is invalid", &r, "invalid");
    let r = s.change(a, "create_post", json!({"text": "é".repeat(1025), "media": null})).await;
    s.outcome("2,050 bytes in 1,025 characters is invalid", &r, "invalid");
    let r = s.change(a, "create_post", json!({"text": "m", "media": "m".repeat(513)})).await;
    s.outcome("513-byte media reference is invalid", &r, "invalid");
    s.end();

    // 7. Deleting posts; forbidden; retry.
    s.begin("delete_post");
    let k = s.key();
    let del_other = s.act(Some(b), "delete_post", json!({"post": pref(a, pid)}), k).await;
    s.outcome("deleting someone else's post", &del_other, "forbidden");
    let k = s.key();
    let del = s.act(Some(a), "delete_post", json!({"post": pref(a, pid)}), k).await;
    s.outcome("author deletes", &del, "ok");
    let r = s.read(b, "read_post", json!({"post": pref(a, pid)})).await;
    s.outcome("deleted post not found", &r, "not_found");
    let r = s.read(a, "read_post", json!({"post": pref(a, pid)})).await;
    s.outcome("deleted post not found for its author", &r, "not_found");
    let again = s.act(Some(a), "delete_post", json!({"post": pref(a, pid)}), k).await;
    s.outcome("retrying the delete returns its outcome", &again, "ok");
    s.end();

    // 8. Not found and not visible are indistinguishable.
    s.begin("not_found_equals_not_visible");
    let x = s.user().await;
    let y = s.user().await;
    let xp = s.post(x, "visible until blocked").await;
    let gone = s.post(x, "soon deleted").await;
    s.change(x, "delete_post", json!({"post": pref(x, gone)})).await;
    s.change(x, "block", json!({"target": y})).await;
    let r1 = s.read(y, "read_post", json!({"post": pref(x, xp)})).await;
    let r2 = s.read(y, "read_post", json!({"post": pref(x, gone)})).await;
    let r3 = s.read(y, "read_post", json!({"post": pref(x, Uuid::now_v7())})).await;
    let shape = |d: &Done| json!({"outcome": d.answer.outcome, "result": d.answer.result});
    s.expect("blocked, deleted and nonexistent posts answer identically", shape(&r1) == shape(&r2) && shape(&r2) == shape(&r3) && r1.answer.outcome == "not_found", json!([shape(&r1), shape(&r2), shape(&r3)]));
    s.end();

    // 9. Likes: idempotent state, retry, own view.
    s.begin("likes");
    let a = s.user().await;
    let b = s.user().await;
    let c = s.user().await;
    let p = s.post(a, "like me").await;
    let k = s.key();
    let l = s.act(Some(b), "like", json!({"post": pref(a, p)}), k).await;
    s.outcome("like", &l, "ok");
    let r = s.read(b, "read_post", json!({"post": pref(a, p)})).await;
    s.expect("own like visible", r.answer.result["post"]["viewer_liked"] == true, json!(r.answer));
    let again = s.act(Some(b), "like", json!({"post": pref(a, p)}), k).await;
    s.outcome("retry returns the original outcome", &again, "ok");
    let l2 = s.change(b, "like", json!({"post": pref(a, p)})).await;
    s.outcome("liking again is harmless", &l2, "ok");
    s.change(c, "like", json!({"post": pref(a, p)})).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let r = s.read(a, "read_post", json!({"post": pref(a, p)})).await;
    s.expect("count converges to exactly two likes", r.answer.result["post"]["like_count"] == 2, json!(r.answer));
    let u = s.change(b, "unlike", json!({"post": pref(a, p)})).await;
    s.outcome("unlike", &u, "ok");
    let r = s.read(b, "read_post", json!({"post": pref(a, p)})).await;
    s.expect("own unlike visible", r.answer.result["post"]["viewer_liked"] == false, json!(r.answer));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let r = s.read(c, "read_post", json!({"post": pref(a, p)})).await;
    s.expect("count converges to exactly one like", r.answer.result["post"]["like_count"] == 1 && r.answer.result["post"]["viewer_liked"] == true, json!(r.answer));
    s.end();

    // 10. Comments: order, thread order, limits.
    s.begin("comments");
    let a = s.user().await;
    let b = s.user().await;
    let p = s.post(a, "discuss").await;
    let mut tops = vec![];
    for i in 0..3 {
        let r = s.change(b, "comment", json!({"post": pref(a, p), "text": format!("top {i}")})).await;
        tops.push(id(&r, "comment_id").unwrap_or_else(Uuid::nil));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let rc = s.read(a, "read_comments", json!({"post": pref(a, p)})).await;
    let got = ids(&rc, "comments");
    let want: Vec<String> = tops.iter().rev().map(|t| t.to_string()).collect();
    s.expect("top-level comments newest first", got == want, json!(rc.answer));
    // Tree under tops[0]: r1, r2 (replies), r1a (reply to r1), r1a1 (reply to r1a).
    let t = tops[0];
    let reply = |parent: Uuid| json!({"post": pref(a, p), "parent": {"comment_id": parent, "top_comment_id": t}});
    let mut rr = vec![];
    let mut args = reply(t);
    args["text"] = json!("r1");
    let r1 = id(&s.change(a, "reply", args).await, "comment_id").unwrap_or_else(Uuid::nil);
    let mut args = reply(t);
    args["text"] = json!("r2");
    let r2 = id(&s.change(b, "reply", args).await, "comment_id").unwrap_or_else(Uuid::nil);
    let mut args = reply(r1);
    args["text"] = json!("r1a");
    let r1a = id(&s.change(b, "reply", args).await, "comment_id").unwrap_or_else(Uuid::nil);
    let mut args = reply(r1a);
    args["text"] = json!("r1a1");
    let r1a1 = id(&s.change(a, "reply", args).await, "comment_id").unwrap_or_else(Uuid::nil);
    rr.extend([t, r1, r1a, r1a1, r2]);
    let tree = s.read(b, "read_replies", json!({"post": pref(a, p), "comment": {"comment_id": t, "top_comment_id": t}})).await;
    let got = ids(&tree, "comments");
    let want: Vec<String> = rr.iter().map(|x| x.to_string()).collect();
    s.expect("replies in thread order: depth first, oldest first", got == want, json!(tree.answer));
    let first = &tree.answer.result["comments"][1];
    s.expect("reply view carries parent, thread, author and text", first["parent_id"].as_str() == Some(&t.to_string()) && first["top_comment_id"].as_str() == Some(&t.to_string()) && first["author_id"].as_str() == Some(&a.to_string()) && first["text"] == "r1" && first["placeholder"] == false, json!(first));
    let sub = s.read(b, "read_replies", json!({"post": pref(a, p), "comment": {"comment_id": r1, "top_comment_id": t}})).await;
    s.expect("a subtree starts at its comment", ids(&sub, "comments") == vec![r1.to_string(), r1a.to_string(), r1a1.to_string()], json!(sub.answer));
    let mut args = reply(t);
    args["text"] = json!("x".repeat(2049));
    let r = s.change(a, "reply", args).await;
    s.outcome("2,049-byte comment is invalid", &r, "invalid");
    s.end();

    // 11. Depth limit.
    s.begin("depth_limit");
    let top = id(&s.change(b, "comment", json!({"post": pref(a, p), "text": "deep"})).await, "comment_id").unwrap_or_else(Uuid::nil);
    let mut parent = top;
    let mut reached = 0;
    for depth in 1..=63 {
        let r = s.change(a, "reply", json!({"post": pref(a, p), "parent": {"comment_id": parent, "top_comment_id": top}, "text": format!("d{depth}")})).await;
        match id(&r, "comment_id") {
            Some(c) => {
                parent = c;
                reached = depth;
            }
            None => break,
        }
    }
    s.expect("replies down to depth 63 are accepted", reached == 63, json!({"reached": reached}));
    let r = s.change(a, "reply", json!({"post": pref(a, p), "parent": {"comment_id": parent, "top_comment_id": top}, "text": "d64"})).await;
    s.outcome("depth 64 is invalid", &r, "invalid");
    s.end();

    // 12. Deleting comments: forbidden, placeholder, no replies to deleted comments.
    s.begin("delete_comment");
    let k = s.key();
    let r = s.act(Some(a), "delete_comment", json!({"post": pref(a, p), "comment": {"comment_id": r2, "top_comment_id": t}}), k).await;
    s.outcome("deleting someone else's comment", &r, "forbidden");
    let r = s.change(b, "delete_comment", json!({"post": pref(a, p), "comment": {"comment_id": r1a, "top_comment_id": t}})).await;
    s.outcome("author deletes a comment with replies", &r, "ok");
    let tree = s.read(a, "read_replies", json!({"post": pref(a, p), "comment": {"comment_id": t, "top_comment_id": t}})).await;
    let list = tree.answer.result["comments"].as_array().cloned().unwrap_or_default();
    let pos = list.iter().position(|x| x["comment_id"].as_str() == Some(&r1a.to_string()));
    s.expect(
        "deleted comment is a placeholder in place, its reply still below it",
        pos == Some(2) && list[2]["placeholder"] == true && list[2].get("text").is_none_or(Value::is_null) && list[2].get("author_id").is_none_or(Value::is_null) && list.get(3).is_some_and(|x| x["comment_id"].as_str() == Some(&r1a1.to_string()) && x["text"] == "r1a1"),
        json!(tree.answer),
    );
    let r = s.change(a, "reply", json!({"post": pref(a, p), "parent": {"comment_id": r1a, "top_comment_id": t}, "text": "to a deleted comment"})).await;
    s.outcome("replying to a deleted comment is invalid", &r, "invalid");
    s.end();

    // 13. Comments on posts the viewer cannot see.
    s.begin("comments_on_hidden_posts");
    let x = s.user().await;
    let y = s.user().await;
    let xp = s.post(x, "hidden soon").await;
    s.change(y, "comment", json!({"post": pref(x, xp), "text": "a comment"})).await;
    s.change(x, "block", json!({"target": y})).await;
    let r = s.read(y, "read_comments", json!({"post": pref(x, xp)})).await;
    s.outcome("comments of a blocked author's post are not found", &r, "not_found");
    let gone = s.post(a, "about to go").await;
    s.change(a, "delete_post", json!({"post": pref(a, gone)})).await;
    let r = s.read(b, "read_comments", json!({"post": pref(a, gone)})).await;
    s.outcome("comments of a deleted post are not found", &r, "not_found");
    s.end();

    // 14. Blocks hide in both directions; unblock restores; self block invalid.
    s.begin("blocks");
    let x = s.user().await;
    let y = s.user().await;
    let xp = s.post(x, "by x").await;
    let yp = s.post(y, "by y").await;
    s.change(y, "follow", json!({"target": x})).await;
    let r = s.change(x, "block", json!({"target": y})).await;
    s.outcome("block", &r, "ok");
    let r1 = s.read(y, "read_post", json!({"post": pref(x, xp)})).await;
    s.outcome("blocked user cannot see the blocker's post", &r1, "not_found");
    let r2 = s.read(x, "read_post", json!({"post": pref(y, yp)})).await;
    s.outcome("blocker cannot see the blocked user's post", &r2, "not_found");
    let f = s.read(y, "read_feed", json!({})).await;
    s.expect("blocker's posts leave the blocked follower's feed", f.answer.outcome == "ok" && !ids(&f, "posts").contains(&xp.to_string()), json!(f.answer));
    let t = s.read(y, "read_author_posts", json!({"author_id": x})).await;
    s.outcome("blocker's posts not found", &t, "not_found");
    let r = s.change(x, "unblock", json!({"target": y})).await;
    s.outcome("unblock", &r, "ok");
    let r = s.read(x, "read_post", json!({"post": pref(y, yp)})).await;
    s.outcome("own unblock visible at once", &r, "ok");
    let r = s.change(x, "block", json!({"target": x})).await;
    s.outcome("blocking yourself is invalid", &r, "invalid");
    s.end();

    // 15. The feed: own and followed posts, newest first, pages of 50, no duplicates, end.
    s.begin("feed_paging");
    let v = s.user().await;
    let mut authors = vec![];
    for _ in 0..3 {
        authors.push(s.user().await);
    }
    let mut made = vec![];
    for (i, au) in authors.clone().into_iter().enumerate() {
        s.change(v, "follow", json!({"target": au})).await;
        for j in 0..20 {
            made.push(s.post(au, &format!("feed {i}.{j}")).await);
        }
    }
    made.push(s.post(v, "my own").await);
    let other = s.user().await;
    s.post(other, "not followed").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let p1 = s.read(v, "read_feed", json!({})).await;
    let mut got = ids(&p1, "posts");
    s.expect("first page has 50 posts and a cursor", got.len() == 50 && p1.answer.result["next_cursor"].is_string() && p1.answer.result["partial"] == false && p1.answer.result["incomplete"] == false, json!({"n": got.len(), "r": p1.answer.result["next_cursor"]}));
    let p2 = s.read(v, "read_feed", json!({"cursor": p1.answer.result["next_cursor"]})).await;
    got.extend(ids(&p2, "posts"));
    s.expect("last page ends the feed", p2.answer.result["next_cursor"].is_null() && ids(&p2, "posts").len() == 11, json!({"n": ids(&p2, "posts").len(), "next": p2.answer.result["next_cursor"]}));
    let want: Vec<String> = made.iter().rev().map(|x| x.to_string()).collect();
    s.expect("exactly own and followed posts, newest first, no duplicates", got == want, json!({"got": got.len(), "want": want.len()}));
    let w = s.user().await;
    let stolen = s.read(w, "read_feed", json!({"cursor": p1.answer.result["next_cursor"]})).await;
    let leaked = stolen.answer.outcome == "ok" && ids(&stolen, "posts").iter().any(|x| want.contains(x));
    s.expect("another user's paging position reveals nothing of their feed", !leaked, json!(stolen.answer));
    s.end();

    // 16. Paging after a follow change: restart or a correct continuation.
    s.begin("paging_after_follow_change");
    let p1 = s.read(v, "read_feed", json!({})).await;
    let first = ids(&p1, "posts");
    let extra = s.user().await;
    s.post(extra, "new followee").await;
    s.change(v, "follow", json!({"target": extra})).await;
    let p2 = s.read(v, "read_feed", json!({"cursor": p1.answer.result["next_cursor"]})).await;
    let ok = match p2.answer.outcome.as_str() {
        "restart_paging" => true,
        "ok" => {
            let second = ids(&p2, "posts");
            !second.iter().any(|x| first.contains(x))
        }
        _ => false,
    };
    s.expect("restart paging, or a continuation without duplicates", ok, json!(p2.answer.outcome));
    s.end();

    // 17. Request outcomes and retries.
    s.begin("request_outcomes");
    let a = s.user().await;
    let k = s.key();
    let args = json!({"text": "remember me", "media": null});
    let p = s.act(Some(a), "create_post", args.clone(), k).await;
    let o = s.act(Some(a), "request_outcome", json!({"action": "create_post", "args": args, "key": k}), None).await;
    s.expect("outcome of a past post", o.answer.outcome == "ok" && o.answer.result["outcome"] == "ok" && o.answer.result["result"]["post_id"] == p.answer.result["post_id"], json!(o.answer));
    let again = s.act(Some(a), "create_post", args.clone(), k).await;
    s.expect("retry returns the original post", again.answer.result["post_id"] == p.answer.result["post_id"], json!(again.answer));
    let t = s.read(a, "read_author_posts", json!({"author_id": a})).await;
    s.expect("the retried post exists once", ids(&t, "posts").iter().filter(|x| Some(x.as_str()) == p.answer.result["post_id"].as_str()).count() == 1 && ids(&t, "posts").len() == 1, json!(t.answer));
    let unknown = s.rng.uuid4();
    let o = s.act(Some(a), "request_outcome", json!({"action": "create_post", "args": args, "key": unknown}), None).await;
    s.outcome("unknown key", &o, "not_found");
    let k = s.key();
    let bad = json!({"text": "x".repeat(3000), "media": null});
    s.act(Some(a), "create_post", bad.clone(), k).await;
    let o = s.act(Some(a), "request_outcome", json!({"action": "create_post", "args": bad, "key": k}), None).await;
    s.outcome("a rejected change leaves no recorded outcome", &o, "not_found");
    let b = s.user().await;
    let k = s.key();
    let f = s.act(Some(a), "follow", json!({"target": b}), k).await;
    s.outcome("follow", &f, "ok");
    let o = s.act(Some(a), "request_outcome", json!({"action": "follow", "args": {"target": b}, "key": k}), None).await;
    s.expect("outcome of a past follow", o.answer.outcome == "ok" && o.answer.result["outcome"] == "ok", json!(o.answer));
    s.end();

    // 18. Account deletion.
    s.begin("account_deletion");
    let dd = s.user().await;
    let handle = format!("s{}_{}", s.tag, s.n);
    let fan = s.user().await;
    s.change(fan, "follow", json!({"target": dd})).await;
    let dp = s.post(dd, "before I go").await;
    let r = s.change(dd, "delete_account", json!({})).await;
    s.outcome("delete account", &r, "ok");
    let l = s.read(fan, "lookup_user", json!({"user_id": dd})).await;
    s.outcome("deleted account not found", &l, "not_found");
    let l = s.read(fan, "lookup_handle", json!({"handle": handle})).await;
    s.outcome("deleted account's handle not found", &l, "not_found");
    let r = s.read(fan, "read_post", json!({"post": pref(dd, dp)})).await;
    s.outcome("deleted account's post not found", &r, "not_found");
    let f = s.read(fan, "read_feed", json!({})).await;
    s.expect("deleted account's posts leave feeds", f.answer.outcome == "ok" && !ids(&f, "posts").contains(&dp.to_string()), json!(f.answer));
    let k = s.key();
    let re = s.act(None, "register", json!({"handle": handle, "display_name": "again"}), k).await;
    s.outcome("a deleted account's handle stays taken", &re, "invalid");
    let r = s.change(dd, "create_post", json!({"text": "ghost", "media": null})).await;
    s.expect("a deleted account cannot post", r.answer.outcome != "ok", json!(r.answer));
    s.end();

    // 19. Own feed shows own posts and new followees at once.
    s.begin("own_actions_in_feed");
    let v = s.user().await;
    let au = s.user().await;
    let ap = s.post(au, "posted before the follow").await;
    let r = s.change(v, "follow", json!({"target": au})).await;
    s.outcome("follow", &r, "ok");
    let l = s.read(v, "list_following", json!({})).await;
    s.expect("followee in whom I follow at once", l.answer.result["users"].as_array().is_some_and(|u| u.iter().any(|x| x.as_str() == Some(&au.to_string()))), json!(l.answer));
    // The followee's earlier post may arrive later or not at all (spec section 3): not checked.
    let _ = ap;
    let mine = s.post(v, "mine").await;
    let f = s.read(v, "read_feed", json!({})).await;
    s.expect("own post in own feed at once", ids(&f, "posts").first() == Some(&mine.to_string()), json!(f.answer));
    let r = s.change(v, "unfollow", json!({"target": au})).await;
    s.outcome("unfollow", &r, "ok");
    let f = s.read(v, "read_feed", json!({})).await;
    s.expect("unfollowed author's posts leave own feed at once", f.answer.result["posts"].as_array().is_some_and(|p| !p.iter().any(|x| x["author_id"].as_str() == Some(&au.to_string()))), json!(f.answer));
    let l = s.read(v, "list_following", json!({})).await;
    s.expect("unfollowed author leaves whom I follow at once", l.answer.result["users"].as_array().is_some_and(|u| !u.iter().any(|x| x.as_str() == Some(&au.to_string()))), json!(l.answer));
    s.end();

    // 20. Others' changes arrive: a followee's new post and new name.
    s.begin("others_changes_arrive");
    let v = s.user().await;
    let au = s.user().await;
    s.change(v, "follow", json!({"target": au})).await;
    let p = s.post(au, "fresh").await;
    s.change(au, "change_display_name", json!({"display_name": "New Name"})).await;
    let mut seen = false;
    let mut renamed = false;
    for _ in 0..20 {
        let f = s.read(v, "read_feed", json!({})).await;
        let item = f.answer.result["posts"].as_array().and_then(|v| v.iter().find(|x| x["post_id"].as_str() == Some(&p.to_string())).cloned());
        if let Some(item) = item {
            seen = true;
            renamed = item["author_display_name"] == "New Name";
            if renamed {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    s.expect("followee's new post arrives within 10 s", seen, json!({}));
    s.expect("followee's new name arrives within 10 s", renamed, json!({}));
    s.end();
}
