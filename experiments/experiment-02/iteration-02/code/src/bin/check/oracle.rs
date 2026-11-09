//! Differential oracle (spec 9.3 / 12): the cluster's answers through the driver against sql/reference.sql run on
//! the `reference` database (the whole export in iteration 1's single-database schema, loaded by
//! `migrate --reference`), on a freshly migrated, quiescent cluster.
use crate::common::*;
use futures_util::stream::{self, StreamExt};
use rand::seq::SliceRandom;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::Duration;
use synth::{now_ms, rfc3339_ms};
use tokio_postgres::Client;
use uuid::Uuid;

struct D {
    total: usize,
    first: Vec<String>,
    checks: usize,
}
impl D {
    fn diff(&mut self, m: String) {
        self.total += 1;
        if self.first.len() < 10 {
            self.first.push(m);
        }
    }
    fn ok(&mut self) {
        self.checks += 1;
    }
}

const WEEK_MS: i64 = 7 * 24 * 3600 * 1000;

fn uid(v: &Value, k: &str) -> Option<Uuid> {
    v[k].as_str().and_then(|s| Uuid::parse_str(s).ok())
}

/// Compare an engine page against the reference prefix (pages may be shorter, never longer than
/// the reference unless the reference is cut at its own limit).
fn cmp_prefix(d: &mut D, ctx: &str, engine: &[Uuid], reference: &[Uuid], cursor: bool, ref_limit: usize) {
    let k = engine.len().min(reference.len());
    if engine[..k] != reference[..k] {
        d.diff(format!("{ctx}: order/ids differ\n    engine {:?}\n    ref    {:?}", short(engine), short(reference)));
    } else if engine.len() < reference.len() && !cursor {
        d.diff(format!("{ctx}: engine returned {} of {} with no next_cursor", engine.len(), reference.len()));
    } else if engine.len() > reference.len() && reference.len() < ref_limit {
        d.diff(format!("{ctx}: engine returned {} but reference has {}", engine.len(), reference.len()));
    } else {
        d.ok();
    }
}
fn short(v: &[Uuid]) -> Vec<String> {
    v.iter().take(6).map(|u| u.to_string()[..13].to_string()).collect()
}

struct Oracle<'a> {
    api: &'a Api,
    db: &'a Client,
    likes: HashMap<Uuid, i64>,
}

impl Oracle<'_> {
    async fn ref_feed(&self, viewer: Uuid, window_ms: i64, below: Option<Uuid>) -> Vec<Uuid> {
        self.db
            .query("SELECT post_id FROM ref_feed($1, to_timestamp($2::float8/1000.0), $3)", &[&viewer, &(window_ms as f64), &below])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect()
    }
    async fn visible(&self, v: Uuid, a: Uuid, p: Uuid) -> bool {
        self.db.query_one("SELECT ref_visible_post($1,$2,$3)", &[&v, &a, &p]).await.unwrap().get(0)
    }
    /// Field-by-field comparison of a rendered post view.
    async fn view_diff(&self, viewer: Uuid, view: &Value) -> Option<String> {
        let (Some(author), Some(post)) = (uid(view, "author_id"), uid(view, "post_id")) else {
            return Some(format!("post view without ids: {view}"));
        };
        let rows = self
            .db
            .query(
                "SELECT p.body, p.media_key, (extract(epoch from p.post_ts)*1000)::bigint, u.handle, u.display_name, ref_viewer_liked($1,$2,$3) \
                 FROM posts p JOIN users u ON u.id=p.author_id WHERE p.author_id=$2 AND p.post_id=$3",
                &[&viewer, &author, &post],
            )
            .await
            .unwrap();
        let Some(r) = rows.first() else { return Some(format!("post {post} not in database")) };
        let body: String = r.get(0);
        let media: Option<String> = r.get(1);
        let ms: i64 = r.get(2);
        let handle: String = r.get(3);
        let display: String = r.get(4);
        let liked: bool = r.get(5);
        let count = self.likes.get(&post).copied().unwrap_or(0);
        let mut bad = Vec::new();
        if view["text"] != json!(body) {
            bad.push("text");
        }
        if view["media"] != json!(media) {
            bad.push("media");
        }
        if view["created_at"] != json!(rfc3339_ms(ms)) {
            bad.push("created_at");
        }
        if view["author_handle"] != json!(handle) {
            bad.push("author_handle");
        }
        if view["author_display_name"] != json!(display) {
            bad.push("author_display_name");
        }
        if view["like_count"] != json!(count) {
            bad.push("like_count");
        }
        if view["viewer_liked"] != json!(liked) {
            bad.push("viewer_liked");
        }
        if bad.is_empty() { None } else { Some(format!("post {post} viewer {viewer}: fields differ: {bad:?} in {view}")) }
    }

    async fn feed_page(&self, d: &mut D, ctx: &str, viewer: Uuid, cursor: Option<&str>, below: Option<Uuid>) -> (Vec<Uuid>, Option<String>) {
        let before = now_ms();
        let a = match cursor {
            Some(c) => self.api.act(Some(viewer), "read_feed", json!({"cursor": c})).await,
            None => self.api.act(Some(viewer), "read_feed", json!({})).await,
        };
        let after = now_ms();
        if !a.ok() {
            d.diff(format!("{ctx}: read_feed outcome {}", a.outcome));
            return (vec![], None);
        }
        let ids = a.ids("posts", "post_id");
        let r1 = self.ref_feed(viewer, before - WEEK_MS, below).await;
        let mut matched = ids == r1;
        if !matched {
            let r2 = self.ref_feed(viewer, after - WEEK_MS, below).await;
            matched = ids == r2;
            if !matched {
                d.diff(format!("{ctx}: feed differs\n    engine {:?}\n    ref    {:?}", short(&ids), short(&r1)));
            }
        }
        if matched {
            d.ok();
        }
        for v in a.list("posts") {
            if let Some(m) = self.view_diff(viewer, &v).await {
                d.diff(format!("{ctx}: {m}"));
            } else {
                d.ok();
            }
        }
        if a.result["partial"] == json!(true) || a.result["incomplete"] == json!(true) {
            d.diff(format!("{ctx}: page marked partial/incomplete on a quiescent stack"));
        }
        (ids, a.cursor())
    }

    async fn all_pages(&self, viewer: Uuid, action: &str, base: Value, list: &str, field: &str) -> Result<Vec<Value>, String> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..50 {
            let mut args = base.clone();
            if let Some(c) = &cursor {
                args["cursor"] = json!(c);
            }
            let a = self.api.act(Some(viewer), action, args).await;
            if !a.ok() {
                return Err(a.outcome);
            }
            let _ = field;
            out.extend(a.list(list));
            cursor = a.cursor();
            if cursor.is_none() {
                return Ok(out);
            }
        }
        Err("too many pages".into())
    }
}

pub async fn run(api: Api, dburl: &str, nviewers: usize) -> i32 {
    let (db, conn) = match tokio_postgres::connect(dburl, tokio_postgres::NoTls).await {
        Ok(x) => x,
        Err(e) => {
            eprintln!("oracle: database: {e}");
            return 1;
        }
    };
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut d = D { total: 0, first: vec![], checks: 0 };
    // the reference functions are installed in the reference database (idempotent)
    let sql_dir = std::env::var("SQL_DIR").unwrap_or_else(|_| "sql".into());
    match std::fs::read_to_string(format!("{sql_dir}/reference.sql")) {
        Ok(t) => {
            if let Err(e) = db.batch_execute(&t).await {
                eprintln!("oracle: applying {sql_dir}/reference.sql: {e}");
                return 1;
            }
        }
        Err(e) => println!("oracle: {sql_dir}/reference.sql not read ({e}); assuming the reference functions are installed"),
    }

    // like counts for every live post (set-based form of ref_like_count)
    let rows = db
        .query(
            "SELECT p.post_id, count(l.user_id)::bigint FROM posts p \
             LEFT JOIN likes l ON l.post_author_id=p.author_id AND l.post_id=p.post_id AND l.active \
             WHERE p.state='LIVE' GROUP BY p.post_id",
            &[],
        )
        .await
        .unwrap();
    let likes: HashMap<Uuid, i64> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    let o = Oracle { api: &api, db: &db, likes };
    match api.http.request("GET", &format!("{}/admin/like_counts", api.driver), None, Duration::from_secs(120)).await {
        Ok((200, b)) => {
            // lines `author\tpost\tcount`, one per live post of every group
            let text = String::from_utf8_lossy(&b);
            let mut eng: HashMap<Uuid, i64> = HashMap::new();
            for line in text.lines() {
                let mut it = line.split('\t');
                if let (Some(_author), Some(p), Some(c)) = (it.next(), it.next(), it.next()) {
                    if let (Ok(p), Ok(c)) = (Uuid::parse_str(p), c.parse::<i64>()) {
                        eng.insert(p, c);
                    }
                }
            }
            let mut n = 0;
            for (p, c) in &o.likes {
                if eng.get(p).copied().unwrap_or(0) != *c {
                    d.diff(format!("like_counts: post {p}: engine {:?}, reference {c}", eng.get(p)));
                } else {
                    n += 1;
                }
            }
            for (p, c) in &eng {
                if !o.likes.contains_key(p) && *c != 0 {
                    d.diff(format!("like_counts: post {p} in engine ({c}) but not live in database"));
                }
            }
            d.checks += n;
            println!("like_counts: {} live posts compared", o.likes.len());
        }
        other => d.diff(format!("like_counts: unavailable: {other:?}")),
    }

    // samples
    let sample = match sample(&api, 400, 400).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("oracle: {e}");
            return 1;
        }
    };
    let n_weighted = nviewers / 4;
    let n_uniform = nviewers - n_weighted;
    let weighted: Vec<Uuid> = db
        .query(
            "SELECT f.follower_id FROM follows f JOIN users u ON u.id=f.follower_id AND u.state='ACTIVE' \
             WHERE f.active ORDER BY random() LIMIT $1",
            &[&(n_weighted as i64)],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    let mut viewers: Vec<Uuid> = sample.users.iter().take(n_uniform).cloned().collect();
    viewers.extend(weighted.iter().cloned());
    println!("oracle: {} viewers ({} uniform + {} weighted by followee count), {} post refs", viewers.len(), n_uniform.min(sample.users.len()), weighted.len(), sample.posts.len());

    // feeds, following, lookups
    for (i, &v) in viewers.iter().enumerate() {
        let ctx = format!("viewer {v}");
        let (ids, cur) = o.feed_page(&mut d, &format!("{ctx} feed p1"), v, None, None).await;
        if let (Some(c), Some(last)) = (cur, ids.last()) {
            o.feed_page(&mut d, &format!("{ctx} feed p2"), v, Some(&c), Some(*last)).await;
        }
        // following
        let reference: Vec<Uuid> = db
            .query("SELECT user_id FROM ref_following($1)", &[&v])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        match o.all_pages(v, "list_following", json!({}), "users", "").await {
            Ok(list) => {
                let mut e: Vec<Uuid> = list.iter().filter_map(|x| x.as_str().and_then(|s| Uuid::parse_str(s).ok())).collect();
                let n = e.len();
                e.sort();
                e.dedup();
                if e.len() != n {
                    d.diff(format!("{ctx}: list_following has duplicates"));
                } else if e != reference {
                    d.diff(format!("{ctx}: list_following differs (engine {}, reference {})", e.len(), reference.len()));
                } else {
                    d.ok();
                }
            }
            Err(e) => d.diff(format!("{ctx}: list_following outcome {e}")),
        }
        // lookups
        if i < 100 {
            let t = *sample.users.choose(&mut rand::thread_rng()).unwrap();
            let vis: bool = db
                .query_one("SELECT ref_active($1) AND ref_active($2) AND NOT ref_blocked($1,$2)", &[&v, &t])
                .await
                .unwrap()
                .get(0);
            let urow = db.query_opt("SELECT handle, display_name FROM users WHERE id=$1", &[&t]).await.unwrap();
            for (action, args) in [
                ("lookup_user", json!({"user_id": t})),
                ("lookup_handle", json!({"handle": urow.as_ref().map(|r| r.get::<_, String>(0)).unwrap_or_default()})),
            ] {
                let a = api.act(Some(v), action, args).await;
                if vis {
                    let (h, n) = urow.as_ref().map(|r| (r.get::<_, String>(0), r.get::<_, String>(1))).unwrap();
                    if a.ok() && a.id("user_id") == t && a.result["handle"] == json!(h) && a.result["display_name"] == json!(n) {
                        d.ok();
                    } else {
                        d.diff(format!("{ctx}: {action} of {t}: {} {}", a.outcome, a.result));
                    }
                } else if a.outcome == "not_found" {
                    d.ok();
                } else {
                    d.diff(format!("{ctx}: {action} of invisible {t}: {} {}", a.outcome, a.result));
                }
            }
        }
    }
    println!("oracle: feeds, following and lookups done");

    // author posts and post reads
    let mut rng_users = sample.users.clone();
    rng_users.shuffle(&mut rand::thread_rng());
    for (i, &(author, post)) in sample.posts.iter().take(200).enumerate() {
        let v = rng_users[i % rng_users.len()];
        let vis = o.visible(v, author, post).await;
        // read_post
        let a = api.act(Some(v), "read_post", json!({"post": post_ref(author, post)})).await;
        if vis {
            if !a.ok() {
                d.diff(format!("read_post {post} viewer {v}: expected ok, got {}", a.outcome));
            } else if let Some(m) = o.view_diff(v, &a.result["post"]).await {
                d.diff(format!("read_post: {m}"));
            } else {
                d.ok();
            }
        } else if a.outcome == "not_found" {
            d.ok();
        } else {
            d.diff(format!("read_post {post} invisible to {v}: got {}", a.outcome));
        }
        // author posts
        let reference: Vec<Uuid> = db
            .query("SELECT post_id FROM ref_author_posts($1,$2,NULL)", &[&v, &author])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let a = api.act(Some(v), "read_author_posts", json!({"author_id": author})).await;
        if a.ok() {
            cmp_prefix(&mut d, &format!("author_posts {author} viewer {v}"), &a.ids("posts", "post_id"), &reference, a.cursor().is_some(), 50);
            for pv in a.list("posts") {
                if let Some(m) = o.view_diff(v, &pv).await {
                    d.diff(format!("author_posts: {m}"));
                }
            }
        } else if a.outcome == "not_found" && reference.is_empty() {
            d.ok();
        } else {
            d.diff(format!("author_posts {author} viewer {v}: outcome {} but reference has {}", a.outcome, reference.len()));
        }
    }
    println!("oracle: posts done");

    // comments and replies
    let cposts: Vec<(Uuid, Uuid)> = db
        .query("SELECT post_author_id, post_id FROM comments GROUP BY 1,2 ORDER BY random() LIMIT 100", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    for (i, &(author, post)) in cposts.iter().enumerate() {
        let v = if i % 2 == 0 { author } else { rng_users[i % rng_users.len()] };
        let ctx = format!("comments post {post} viewer {v}");
        let rows = db
            .query("SELECT comment_id, parent_id, top_comment_id, placeholder, author_id, body FROM ref_comments($1,$2,$3,NULL)", &[&v, &author, &post])
            .await
            .unwrap();
        let a = api.act(Some(v), "read_comments", json!({"post": post_ref(author, post)})).await;
        if !a.ok() {
            if a.outcome == "not_found" && rows.is_empty() {
                d.ok();
            } else {
                d.diff(format!("{ctx}: outcome {} but reference has {} rows", a.outcome, rows.len()));
            }
        } else {
            let ev = a.list("comments");
            let eids = a.ids("comments", "comment_id");
            let rids: Vec<Uuid> = rows.iter().map(|r| r.get(0)).collect();
            cmp_prefix(&mut d, &ctx, &eids, &rids, a.cursor().is_some(), 50);
            for (e, r) in ev.iter().zip(rows.iter()) {
                if let Some(m) = comment_diff(e, r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5)) {
                    d.diff(format!("{ctx}: {m}"));
                }
            }
        }
        // replies under up to 4 random comments of the post
        let cs = db
            .query("SELECT comment_id, root_id FROM comments WHERE post_author_id=$1 AND post_id=$2 ORDER BY random() LIMIT 4", &[&author, &post])
            .await
            .unwrap();
        for c in cs {
            let (cid, root): (Uuid, Uuid) = (c.get(0), c.get(1));
            let ctx = format!("replies {cid} post {post} viewer {v}");
            let rows = db
                .query(
                    "SELECT comment_id, parent_id, top_comment_id, placeholder, author_id, body FROM ref_replies($1,$2,$3,$4,$5) ORDER BY seq",
                    &[&v, &author, &post, &root, &cid],
                )
                .await
                .unwrap();
            let base = json!({"post": post_ref(author, post), "comment": comment_ref(cid, root)});
            match o.all_pages(v, "read_replies", base, "comments", "").await {
                Ok(ev) => {
                    let eids: Vec<Uuid> = ev.iter().filter_map(|x| uid(x, "comment_id")).collect();
                    let rids: Vec<Uuid> = rows.iter().map(|r| r.get(0)).collect();
                    if eids != rids {
                        d.diff(format!("{ctx}: {} vs reference {} comments, order differs\n    engine {:?}\n    ref    {:?}", eids.len(), rids.len(), short(&eids), short(&rids)));
                    } else {
                        d.ok();
                        for (e, r) in ev.iter().zip(rows.iter()) {
                            if let Some(m) = comment_diff(e, r.get(0), r.get(1), r.get(2), r.get(3), r.get(4), r.get(5)) {
                                d.diff(format!("{ctx}: {m}"));
                            }
                        }
                    }
                }
                Err(e) if e == "not_found" && rows.is_empty() => d.ok(),
                Err(e) => d.diff(format!("{ctx}: outcome {e} but reference has {} rows", rows.len())),
            }
        }
    }
    println!("oracle: comments done");

    // every recorded request outcome
    // oracle_hints (written by `migrate --reference`) names the post a recorded comment request was made on:
    // request_outcome is routed to the home of the request it names, the post author's group
    let rows = db
        .query(
            "SELECT r.actor_id, r.request_key, r.action, r.result, r.args_hash IS NOT NULL, (u.state='ACTIVE'), \
                    h.post_author_id, h.post_id \
             FROM request_results r LEFT JOIN users u ON u.id=r.actor_id \
             LEFT JOIN oracle_hints h ON h.actor_id=r.actor_id AND h.request_key=r.request_key",
            &[],
        )
        .await
        .unwrap();
    let mut todo = Vec::new();
    let (mut skipped_reg, mut skipped_hash, mut skipped_deleted) = (0, 0, 0);
    for r in &rows {
        let actor: Uuid = r.get(0);
        let hashed: bool = r.get(4);
        let active: Option<bool> = r.get(5);
        if actor.is_nil() {
            skipped_reg += 1;
        } else if hashed {
            skipped_hash += 1;
        } else if active != Some(true) {
            skipped_deleted += 1;
        } else {
            let action: String = r.get(2);
            let hint: Option<(Uuid, Uuid)> = match (r.get::<_, Option<Uuid>>(6), r.get::<_, Option<Uuid>>(7)) {
                (Some(a), Some(p)) => Some((a, p)),
                _ => None,
            };
            let args = match (action.as_str(), hint) {
                ("comment" | "reply" | "delete_comment", Some((pa, p))) => json!({"post": post_ref(pa, p)}),
                ("comment" | "reply" | "delete_comment", None) => {
                    d.diff(format!("request_outcome {action} key {}: no oracle_hints row (reference not loaded by this migrator?)", r.get::<_, Uuid>(1)));
                    continue;
                }
                _ => json!({}),
            };
            todo.push((actor, r.get::<_, Uuid>(1), action, args, r.get::<_, Value>(3)));
        }
    }
    let results: Vec<Option<String>> = stream::iter(todo.iter().cloned())
        .map(|(actor, key, action, args, result)| {
            let api = &api;
            async move {
                let a = api
                    .act_key(Some(actor), "request_outcome", json!({"action": action, "args": args, "key": key}), None)
                    .await;
                // the answer is {"outcome": <stored outcome>, "result": <stored result>}
                if a.ok() && a.result == json!({"outcome": "ok", "result": result}) {
                    None
                } else {
                    Some(format!("request_outcome {action} key {key}: got {} {}, expected ok with {{\"outcome\":\"ok\",\"result\":{result}}}", a.outcome, a.result))
                }
            }
        })
        .buffer_unordered(16)
        .collect()
        .await;
    for r in &results {
        match r {
            None => d.ok(),
            Some(m) => d.diff(m.clone()),
        }
    }
    println!(
        "oracle: {} request results compared ({skipped_reg} registrations, {skipped_hash} engine-written rows with an args hash, {skipped_deleted} of deleted actors not compared)",
        todo.len()
    );

    println!("oracle: {} comparisons passed, {} differences", d.checks, d.total);
    for m in &d.first {
        println!("DIFF {m}");
    }
    if d.total == 0 { 0 } else { 1 }
}

fn comment_diff(e: &Value, id: Uuid, parent: Option<Uuid>, top: Uuid, placeholder: bool, author: Option<Uuid>, body: Option<String>) -> Option<String> {
    let mut bad = Vec::new();
    if uid(e, "comment_id") != Some(id) {
        bad.push("comment_id");
    }
    if uid(e, "parent_id") != parent {
        bad.push("parent_id");
    }
    if uid(e, "top_comment_id") != Some(top) {
        bad.push("top_comment_id");
    }
    if e["placeholder"] != json!(placeholder) {
        bad.push("placeholder");
    }
    if placeholder {
        if e.get("text").is_some_and(|t| !t.is_null()) || e.get("author_id").is_some_and(|t| !t.is_null()) {
            bad.push("placeholder leaks author/text");
        }
    } else {
        if uid(e, "author_id") != author {
            bad.push("author_id");
        }
        if e["text"] != json!(body) {
            bad.push("text");
        }
    }
    if bad.is_empty() { None } else { Some(format!("comment {id}: {bad:?} in {e}")) }
}
