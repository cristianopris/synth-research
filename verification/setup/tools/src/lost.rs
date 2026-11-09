//! "Nothing lost": right after migration, on a quiet system, a sample of users' data is read
//! back through the driver and compared with the export: profile, whom they follow, their
//! posts (content, order, like counts), their likes, their blocks, their comments, and the
//! recorded outcome of their recent requests (retries included). Reads are also recorded as
//! quiet reads for the model checker.
use crate::client::{Driver, History};
use crate::util::{Clock, Pcg64, Res, arg, post_hash, secret_seed};
use serde_json::{Value, json};
use std::{collections::{BTreeMap, HashMap, HashSet}, sync::{Arc, Mutex}};
use uuid::Uuid;

#[derive(Default)]
struct Result {
    checked: BTreeMap<&'static str, u64>,
    failed: BTreeMap<&'static str, u64>,
    examples: Vec<Value>,
}
impl Result {
    fn check(&mut self, what: &'static str, pass: bool, detail: impl FnOnce() -> Value) {
        *self.checked.entry(what).or_default() += 1;
        if !pass {
            *self.failed.entry(what).or_default() += 1;
            if self.examples.len() < 200 {
                self.examples.push(json!({"check": what, "detail": detail()}));
            }
        }
    }
}

fn pref(a: Uuid, p: Uuid) -> Value {
    json!({"author_id": a, "post_id": p})
}

async fn all_pages(d: &Driver, user: Uuid, action: &str, mut args: Value, field: &str) -> (String, Vec<Value>) {
    let mut out = vec![];
    // The most active author has up to 5% of all posts (12,500 of 250,000): 1,000 pages
    // covers any page size of 13 or more.
    for _ in 0..1000 {
        let r = d.act("quiet", Some(user), action, args.clone(), None, None, None, json!({"check": "nothing_lost"})).await;
        if r.answer.outcome != "ok" {
            return (r.answer.outcome, out);
        }
        out.extend(r.answer.result[field].as_array().cloned().unwrap_or_default());
        match r.answer.result["next_cursor"].as_str() {
            Some(c) => args["cursor"] = json!(c),
            None => return ("ok".into(), out),
        }
    }
    ("too_many_pages".into(), out)
}

pub fn run(args: &[String]) -> Res<()> {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
    rt.block_on(run_async(args))
}

async fn run_async(args: &[String]) -> Res<()> {
    let export = arg(args, "--export").unwrap_or("/export");
    let out = arg(args, "--out").unwrap_or("/out").to_owned();
    let prelude_path = arg(args, "--prelude").map(str::to_owned);
    let n: usize = arg(args, "--users").unwrap_or("1000").parse()?;
    let url = std::env::var("DRIVER_URL").unwrap_or_else(|_| "http://driver:7700".into());
    let ds = Arc::new(crate::data::load(export)?);
    let history = History::open(&format!("{out}/history-lost.jsonl"))?;
    let d = Driver::new(&url, Clock::new(), history.clone())?;
    for _ in 0..120 {
        if d.ready().await {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    let mut rng = Pcg64::new(secret_seed());
    // Sample: every user with recent requests or blocks is a candidate stratum; the rest random.
    let mut strata: Vec<u32> = vec![];
    let actors: HashSet<Uuid> = ds.requests.iter().map(|r| r.actor).collect();
    for a in &actors {
        if let Some(i) = ds.user_ix.get(a) {
            strata.push(*i);
        }
    }
    rng.shuffle(&mut strata);
    strata.truncate(n / 4);
    let mut blockers: Vec<u32> = ds.blocks.iter().flat_map(|b| [b.0, b.1]).collect();
    rng.shuffle(&mut blockers);
    strata.extend(blockers.into_iter().take(n / 10));
    let counts = ds.follower_counts();
    let mut top: Vec<u32> = (0..ds.users.len() as u32).collect();
    top.sort_by_key(|u| std::cmp::Reverse(counts[*u as usize]));
    strata.extend(top.into_iter().take(10));
    // The most active authors (up to 5% of all posts each): the longest author pages.
    let mut posts_per: HashMap<u32, usize> = HashMap::new();
    for p in &ds.posts {
        *posts_per.entry(p.author).or_default() += 1;
    }
    let mut busiest: Vec<(u32, usize)> = posts_per.into_iter().collect();
    busiest.sort_by_key(|(u, n)| (std::cmp::Reverse(*n), *u));
    strata.extend(busiest.into_iter().take(5).map(|(u, _)| u));
    // The most active authors (up to 5% of all posts each): the longest author pages.
    let mut posts_per: HashMap<u32, usize> = HashMap::new();
    for p in &ds.posts {
        *posts_per.entry(p.author).or_default() += 1;
    }
    let mut active: Vec<(u32, usize)> = posts_per.into_iter().collect();
    active.sort_by_key(|(u, n)| (std::cmp::Reverse(*n), *u));
    strata.extend(active.into_iter().take(5).map(|(u, _)| u));
    let mut seen = HashSet::new();
    let mut sample: Vec<u32> = strata.into_iter().filter(|u| seen.insert(*u)).collect();
    while sample.len() < n {
        let u = rng.below(ds.users.len()) as u32;
        if seen.insert(u) {
            sample.push(u);
        }
    }
    // Indexes into the export.
    let mut follows: HashMap<u32, Vec<u32>> = HashMap::new();
    for &(a, b, active) in &ds.follows {
        if active {
            follows.entry(a).or_default().push(b);
        }
    }
    let mut posts_by: HashMap<u32, Vec<u32>> = HashMap::new();
    for (i, p) in ds.posts.iter().enumerate() {
        posts_by.entry(p.author).or_default().push(i as u32);
    }
    let mut likes_by: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut like_count: HashMap<u32, i64> = HashMap::new();
    let mut liked: HashSet<(u32, u32)> = HashSet::new();
    for &(u, p, active) in &ds.likes {
        if active {
            likes_by.entry(u).or_default().push(p);
            *like_count.entry(p).or_default() += 1;
            liked.insert((u, p));
        }
    }
    let mut blocked: HashSet<(u32, u32)> = HashSet::new();
    let mut blocks_of: HashMap<u32, Vec<u32>> = HashMap::new();
    for &(lo, hi, lb, hb) in &ds.blocks {
        if lb || hb {
            blocked.insert((lo, hi));
            blocked.insert((hi, lo));
            blocks_of.entry(lo).or_default().push(hi);
            blocks_of.entry(hi).or_default().push(lo);
        }
    }
    let mut comments_by: HashMap<u32, Vec<usize>> = HashMap::new();
    for (i, cm) in ds.comments.iter().enumerate() {
        comments_by.entry(cm.author).or_default().push(i);
    }
    let shared = Arc::new((follows, posts_by, likes_by, like_count, liked, blocked, blocks_of, comments_by));
    let result = Arc::new(Mutex::new(Result::default()));
    let mut set = tokio::task::JoinSet::new();
    let started = std::time::Instant::now();
    for u in sample.clone() {
        while set.len() >= 24 {
            set.join_next().await;
        }
        let (d, ds, shared, result) = (d.clone(), ds.clone(), shared.clone(), result.clone());
        set.spawn(async move {
            let (follows, posts_by, likes_by, like_count, liked, blocked, blocks_of, comments_by) = &*shared;
            let um = &ds.users[u as usize];
            let uid = um.id;
            let mut local = Result::default();
            let p = d.act("quiet", Some(uid), "lookup_user", json!({"user_id": uid}), None, None, None, json!({"check": "nothing_lost"})).await;
            if !um.active {
                local.check("deleted account stays deleted", p.answer.outcome == "not_found", || json!({"user": uid, "outcome": p.answer.outcome}));
                merge(&result, local);
                return;
            }
            local.check("profile", p.answer.outcome == "ok" && p.answer.result["handle"] == um.handle.as_str() && p.answer.result["display_name"] == um.display_name.as_str(), || json!({"user": uid, "got": p.answer.result, "outcome": p.answer.outcome}));
            // Whom they follow.
            let (o, list) = all_pages(&d, uid, "list_following", json!({}), "users").await;
            let got: Vec<Uuid> = list.iter().filter_map(|x| x.as_str()?.parse().ok()).collect();
            let got_set: HashSet<Uuid> = got.iter().copied().collect();
            let want: HashSet<Uuid> = follows.get(&u).map(|v| v.iter().map(|b| ds.users[*b as usize].id).collect()).unwrap_or_default();
            local.check("follows", o == "ok" && got_set == want && got.len() == want.len(), || json!({"user": uid, "outcome": o, "got": got.len(), "want": want.len(), "missing": want.difference(&got_set).take(5).collect::<Vec<_>>(), "extra": got_set.difference(&want).take(5).collect::<Vec<_>>()}));
            // Their posts, newest first, with content and like counts.
            let (o, list) = all_pages(&d, uid, "read_author_posts", json!({"author_id": uid}), "posts").await;
            let mut want: Vec<u32> = posts_by.get(&u).map(|v| v.iter().copied().filter(|p| ds.posts[*p as usize].live).collect()).unwrap_or_default();
            want.sort_by(|a, b| {
                let (pa, pb) = (&ds.posts[*a as usize], &ds.posts[*b as usize]);
                (pb.ts_ms, pb.id).cmp(&(pa.ts_ms, pa.id))
            });
            let got_ids: Vec<Option<Uuid>> = list.iter().map(|x| x["post_id"].as_str().and_then(|s| s.parse().ok())).collect();
            let want_ids: Vec<Option<Uuid>> = want.iter().map(|p| Some(ds.posts[*p as usize].id)).collect();
            local.check("posts", o == "ok" && got_ids == want_ids, || json!({"user": uid, "outcome": o, "got": got_ids.len(), "want": want_ids.len()}));
            for x in &list {
                let Some(pv) = crate::wire::PostView::parse(x) else {
                    local.check("post content", false, || json!({"malformed": x}));
                    continue;
                };
                let Some(&pi) = ds.post_ix.get(&pv.post_id) else { continue };
                let pm = &ds.posts[pi as usize];
                let h = post_hash(&pv.post_id.to_string(), &pv.author_id.to_string(), &pv.text, pv.media.as_deref(), pv.created_ms);
                local.check("post content", h == pm.hash, || json!({"post": pv.post_id, "got_text_len": pv.text.len(), "want_text_len": pm.text.len(), "got_media": pv.media, "want_media": pm.media, "got_ms": pv.created_ms, "want_ms": pm.ts_ms}));
                let want_count = like_count.get(&pi).copied().unwrap_or(0);
                local.check("like counts", pv.like_count == want_count, || json!({"post": pv.post_id, "got": pv.like_count, "want": want_count}));
                local.check("viewer liked (own posts)", pv.viewer_liked == liked.contains(&(u, pi)), || json!({"post": pv.post_id}));
                local.check("author name", pv.author_handle == um.handle && pv.author_display_name == um.display_name, || json!({"post": pv.post_id, "got": pv.author_display_name}));
            }
            // Their likes: each liked post still shows as liked.
            if let Some(ls) = likes_by.get(&u) {
                for &p in ls.iter().take(15) {
                    let pm = &ds.posts[p as usize];
                    let a = pm.author;
                    if !pm.live || !ds.users[a as usize].active || blocked.contains(&(u, a)) {
                        continue;
                    }
                    let r = d.act("quiet", Some(uid), "read_post", json!({"post": pref(ds.users[a as usize].id, pm.id)}), None, None, None, json!({"check": "nothing_lost"})).await;
                    local.check("likes", r.answer.outcome == "ok" && r.answer.result["post"]["viewer_liked"] == true, || json!({"user": uid, "post": pm.id, "outcome": r.answer.outcome}));
                }
            }
            // Their blocks: the other party's posts are hidden.
            if let Some(bs) = blocks_of.get(&u) {
                for &x in bs.iter().take(5) {
                    if !ds.users[x as usize].active {
                        continue;
                    }
                    let r = d.act("quiet", Some(uid), "read_author_posts", json!({"author_id": ds.users[x as usize].id}), None, None, None, json!({"check": "nothing_lost"})).await;
                    local.check("blocks", r.answer.outcome == "not_found", || json!({"user": uid, "other": ds.users[x as usize].id, "outcome": r.answer.outcome}));
                }
            }
            // Their comments: present with their text where the post is visible to them.
            if let Some(cs) = comments_by.get(&u) {
                for &ci in cs.iter().take(5) {
                    let cm = &ds.comments[ci];
                    let pm = &ds.posts[cm.post as usize];
                    let a = pm.author;
                    let visible = pm.live && ds.users[a as usize].active && !blocked.contains(&(u, a));
                    let args = json!({"post": pref(ds.users[a as usize].id, pm.id), "comment": {"comment_id": cm.id, "top_comment_id": cm.root}});
                    let r = d.act("quiet", Some(uid), "read_replies", args, None, None, None, json!({"check": "nothing_lost"})).await;
                    if !visible {
                        local.check("comments on hidden posts stay hidden", r.answer.outcome == "not_found", || json!({"comment": cm.id, "outcome": r.answer.outcome}));
                        continue;
                    }
                    let first = &r.answer.result["comments"][0];
                    let pass = r.answer.outcome == "ok"
                        && first["comment_id"].as_str() == Some(&cm.id.to_string())
                        && if cm.live { first["placeholder"] == false && first["text"] == cm.text.as_str() } else { first["placeholder"] == true };
                    local.check("comments", pass, || json!({"comment": cm.id, "outcome": r.answer.outcome, "got": first}));
                }
            }
            merge(&result, local);
        });
    }
    while set.join_next().await.is_some() {}
    // Recorded outcomes of the export's recent requests: every acknowledged change is looked
    // up, a sample is retried, and registrations are retried, all with their original keys.
    if let Some(path) = prelude_path {
        let mut prelude = vec![];
        let text = std::fs::read_to_string(&path)?;
        for line in text.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                prelude.push(v);
            }
        }
        let mut local = Result::default();
        let mut retried = 0;
        for h in &prelude {
            let op = h["op"].as_str().unwrap_or("");
            if h["o"] != "ok" {
                continue;
            }
            let Some(key) = h["key"].as_str().and_then(|k| k.parse::<Uuid>().ok()) else { continue };
            let user = h["u"].as_str().and_then(|u| u.parse::<Uuid>().ok());
            if op == "register" {
                let r = d.act("lost", None, "register", h["a"].clone(), Some(key), None, None, json!({"check": "registration_retry"})).await;
                local.check("registration retry returns the original account", r.answer.outcome == "ok" && r.answer.result["user_id"] == h["r"]["user_id"], || json!({"key": key, "got": r.answer.result, "outcome": r.answer.outcome, "want": h["r"]}));
                continue;
            }
            let Some(user) = user else { continue };
            if !ds.user_ix.get(&user).is_some_and(|i| ds.users[*i as usize].active) || op == "comment" {
                // Deleted accounts cannot ask; a top-level comment's lookup needs the client
                // state of the device that made it, which a migration does not carry.
                continue;
            }
            let r = d.act("lost", Some(user), "request_outcome", json!({"action": op, "args": h["a"], "key": key}), None, None, None, json!({"check": "request_outcome"})).await;
            let same = r.answer.result["outcome"] == "ok" && same_result(op, &r.answer.result["result"], &h["r"]);
            local.check("recorded outcome of a migrated request", r.answer.outcome == "ok" && same, || json!({"op": op, "key": key, "got": r.answer.result, "outcome": r.answer.outcome, "want": h["r"]}));
            if op == "create_post" && retried < 20 {
                retried += 1;
                let again = d.act("lost", Some(user), "create_post", h["a"].clone(), Some(key), None, None, json!({"check": "retry"})).await;
                local.check("retried post returns the original post", again.answer.outcome == "ok" && again.answer.result["post_id"] == h["r"]["post_id"], || json!({"key": key, "got": again.answer.result, "outcome": again.answer.outcome}));
            }
        }
        merge(&result, local);
    }
    history.close();
    let r = result.lock().unwrap();
    let report = json!({
        "users_sampled": sample.len(), "seconds": started.elapsed().as_secs_f64(),
        "checked": r.checked, "failed": r.failed,
        "facts_checked": r.checked.values().sum::<u64>(), "facts_failed": r.failed.values().sum::<u64>(),
        "examples": r.examples,
    });
    std::fs::write(format!("{out}/lost.json"), serde_json::to_vec_pretty(&report)?)?;
    println!("nothing-lost: {} users, {} facts checked, {} failed {}", sample.len(), report["facts_checked"], report["facts_failed"], json!(r.failed));
    Ok(())
}

fn same_result(op: &str, got: &Value, want: &Value) -> bool {
    match op {
        "create_post" => got["post_id"] == want["post_id"] && got["created_at"].as_str().and_then(crate::util::parse_ts_ms) == want["created_at"].as_str().and_then(crate::util::parse_ts_ms),
        "comment" | "reply" => got["comment_id"] == want["comment_id"],
        _ => true,
    }
}

fn merge(into: &Arc<Mutex<Result>>, r: Result) {
    let mut into = into.lock().unwrap();
    for (k, v) in r.checked {
        *into.checked.entry(k).or_default() += v;
    }
    for (k, v) in r.failed {
        *into.failed.entry(k).or_default() += v;
    }
    for e in r.examples {
        if into.examples.len() < 200 {
            into.examples.push(e);
        }
    }
}
