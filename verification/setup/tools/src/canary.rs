//! Canaries and freshness probes, run inside a load run's measurement window.
//! - Canaries: scripted sensitive changes (deletion, block, unfollow, account deletion, ...)
//!   each followed at once by reads as the affected users, with the expected answer stated.
//! - Post freshness: a post by a sampled author, polled in up to three followers' first feed
//!   pages until it shows; the sample is the slowest follower.
//! - Like freshness: a like on a post only probes touch, polled by its author until the count
//!   includes it.
use crate::client::Done;
use crate::load::{Ctx, pref, run_parallel};
use crate::util::{Pcg64, Res};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::{Arc, Mutex, atomic::{AtomicI64, Ordering}}, time::Duration};
use uuid::Uuid;

pub struct Setup {
    pool: Vec<Uuid>,
    posts: std::collections::HashMap<Uuid, Uuid>,
    hub: Uuid,
    push: Uuid,
    probe_posts: Vec<(Uuid, Uuid, Arc<AtomicI64>)>,
    top_authors: Vec<u32>,
    pub avoid_pairs: HashSet<(Uuid, Uuid)>,
    pub avoid_users: HashSet<Uuid>,
}

const CANARIES: usize = 24;

async fn act(c: &Ctx, user: Uuid, action: &str, args: Value, rng_key: Option<Uuid>, tag: &str) -> Done {
    c.d.act("canary", Some(user), action, args, rng_key, None, None, json!({"canary": tag})).await
}
fn has_post(d: &Done, post: Uuid) -> bool {
    d.answer.result["posts"].as_array().is_some_and(|v| v.iter().any(|p| p["post_id"].as_str() == Some(&post.to_string())))
}
fn has_author(d: &Done, author: Uuid) -> bool {
    d.answer.result["posts"].as_array().is_some_and(|v| v.iter().any(|p| p["author_id"].as_str() == Some(&author.to_string())))
}
/// Whether `target` is among the users `user` follows (all pages).
async fn follows_list_has(c: &Ctx, user: Uuid, target: Uuid, tag: &str) -> (bool, Option<Done>) {
    let mut cursor = Value::Null;
    for _ in 0..60 {
        let d = act(c, user, "list_following", json!({"cursor": cursor}), None, tag).await;
        if d.answer.outcome != "ok" {
            return (false, Some(d));
        }
        if d.answer.result["users"].as_array().is_some_and(|v| v.iter().any(|u| u.as_str() == Some(&target.to_string()))) {
            return (true, Some(d));
        }
        cursor = d.answer.result["next_cursor"].clone();
        if cursor.is_null() {
            return (false, Some(d));
        }
    }
    (false, None)
}
fn first_post(d: &Done) -> Option<Uuid> {
    d.answer.result["posts"][0]["post_id"].as_str()?.parse().ok()
}
/// The newest post that no canary will delete.
fn stable_post(d: &Done) -> Option<Uuid> {
    d.answer.result["posts"]
        .as_array()?
        .iter()
        .find(|p| !p["text"].as_str().unwrap_or("").starts_with("canary "))?["post_id"]
        .as_str()?
        .parse()
        .ok()
}

/// Setup is not measured: a change that failed transiently is retried with its key.
async fn setup_act(c: &Ctx, user: Option<Uuid>, action: &str, args: Value, key: Uuid) -> Done {
    let mut done = c.d.act("setup", user, action, args.clone(), Some(key), None, None, Value::Null).await;
    for attempt in 0..8 {
        if !matches!(done.answer.outcome.as_str(), "unavailable" | "timed_out" | "overloaded") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200 * (attempt + 1))).await;
        done = c.d.act("setup", user, action, args.clone(), Some(key), done.answer.client_state.clone(), None, Value::Null).await;
    }
    done
}

pub async fn setup(c: &Arc<Ctx>, rng: &mut Pcg64) -> Res<Setup> {
    let counts = c.ds.follower_counts();
    let mut by_followers: Vec<u32> = (0..c.ds.users.len() as u32).filter(|u| c.ds.users[*u as usize].active).collect();
    by_followers.sort_by_key(|u| std::cmp::Reverse(counts[*u as usize]));
    let recent = |u: u32| c.ds.posts.iter().any(|p| p.author == u && p.live && (c.ds.anchor_ms - p.ts_ms) < 6 * 3_600_000);
    let hub = *by_followers.iter().take(50).find(|u| recent(**u)).ok_or("no top author with recent posts")?;
    let push = *by_followers
        .iter()
        .find(|u| (2_000..10_000).contains(&counts[**u as usize]) && recent(**u))
        .ok_or("no mid-popularity author with recent posts")?;
    let tag = format!("{:04x}", rng.next() & 0xffff);
    let n = 3 * CANARIES + 5;
    let keys: Vec<Uuid> = (0..n).map(|_| rng.uuid4()).collect();
    let regs = Arc::new(Mutex::new(vec![None; n]));
    run_parallel(c, (0..n).map(|i| {
        let c = c.clone();
        let regs = regs.clone();
        let key = keys[i];
        let tag = tag.clone();
        async move {
            let done = setup_act(&c, None, "register", json!({"handle": format!("k{tag}_{i}"), "display_name": format!("Canary {i}")}), key).await;
            regs.lock().unwrap()[i] = done.answer.result["user_id"].as_str().and_then(|s| s.parse::<Uuid>().ok());
        }
    }), 4).await;
    let regs: Vec<Uuid> = regs.lock().unwrap().iter().flatten().copied().collect();
    if regs.len() < n {
        return Err(format!("canary setup: only {} of {n} registrations succeeded", regs.len()).into());
    }
    let hub_id = c.ds.users[hub as usize].id;
    let push_id = c.ds.users[push as usize].id;
    let pool: Vec<Uuid> = regs[..3 * CANARIES].to_vec();
    let mut follows = vec![];
    for (i, u) in pool.iter().enumerate() {
        follows.push((*u, hub_id));
        follows.push((*u, push_id));
        if i % 3 == 0 {
            follows.push((*u, pool[i + 1]));
        }
        if i % 3 == 1 {
            follows.push((*u, pool[i + 1]));
        }
    }
    let fkeys: Vec<Uuid> = follows.iter().map(|_| rng.uuid4()).collect();
    run_parallel(c, follows.into_iter().zip(fkeys).map(|((u, t), k)| {
        let c = c.clone();
        async move {
            setup_act(&c, Some(u), "follow", json!({"target": t}), k).await;
        }
    }), 8).await;
    let posts = Arc::new(Mutex::new(std::collections::HashMap::new()));
    let authors: Vec<(usize, Uuid)> = regs.iter().copied().enumerate().collect();
    let pkeys: Vec<Uuid> = authors.iter().map(|_| rng.uuid4()).collect();
    run_parallel(c, authors.into_iter().zip(pkeys).map(|((i, u), k)| {
        let c = c.clone();
        let posts = posts.clone();
        async move {
            let done = setup_act(&c, Some(u), "create_post", json!({"text": format!("canary setup post {i}"), "media": null}), k).await;
            if let Some(p) = done.answer.result["post_id"].as_str().and_then(|s| s.parse::<Uuid>().ok()) {
                posts.lock().unwrap().insert(u, p);
            }
        }
    }), 8).await;
    let posts = posts.lock().unwrap().clone();
    let probe_posts = regs[3 * CANARIES..]
        .iter()
        .filter_map(|u| posts.get(u).map(|p| (*u, *p, Arc::new(AtomicI64::new(0)))))
        .collect();
    eprintln!("canary setup: {} users, {} posts, hub {} ({} followers), push {} ({} followers)", regs.len(), posts.len(), hub_id, counts[hub as usize], push_id, counts[push as usize]);
    Ok(Setup { pool, posts, hub: hub_id, push: push_id, probe_posts, top_authors: by_followers.into_iter().take(50).collect(), avoid_pairs: HashSet::new(), avoid_users: HashSet::new() })
}

pub async fn run_extras(c: Arc<Ctx>, s: Setup, start: f64, end: f64, seed: u128) -> Value {
    let s = Arc::new(s);
    let wait_until = |t: f64| {
        let c = c.clone();
        async move {
            let now = c.d.clock.now();
            if t > now {
                tokio::time::sleep(Duration::from_secs_f64((t - now) / 1000.)).await;
            }
        }
    };
    wait_until(start).await;
    let results = Arc::new(Mutex::new(json!({"post_probes": [], "like_probes": [], "canaries": []})));
    let mut tasks = tokio::task::JoinSet::new();
    let mut rng = Pcg64::new(seed);
    let mut tick = 0usize;
    let mut next_canary = 0usize;
    let t_start = c.d.clock.now();
    while c.d.clock.now() < end - 1000. {
        let elapsed = c.d.clock.now() - t_start;
        // One post probe and one like probe per second; a canary every five seconds.
        {
            let (c, s, results) = (c.clone(), s.clone(), results.clone());
            let seed = rng.next() as u128;
            tasks.spawn(async move {
                let v = probe_post(&c, &s, seed, tick).await;
                results.lock().unwrap()["post_probes"].as_array_mut().unwrap().push(v);
            });
        }
        {
            let (c, s, results) = (c.clone(), s.clone(), results.clone());
            let seed = rng.next() as u128;
            tasks.spawn(async move {
                let v = probe_like(&c, &s, seed, tick).await;
                results.lock().unwrap()["like_probes"].as_array_mut().unwrap().push(v);
            });
        }
        if elapsed >= next_canary as f64 * 5000. && next_canary < CANARIES {
            let (c, s, results) = (c.clone(), s.clone(), results.clone());
            let k = next_canary;
            let seed = rng.next() as u128;
            tasks.spawn(async move {
                let v = match tokio::time::timeout(Duration::from_secs(30), canary(&c, &s, k, seed)).await {
                    Ok(v) => v,
                    Err(_) => json!({"canary": k, "pass": false, "error": "canary did not finish within 30 s"}),
                };
                results.lock().unwrap()["canaries"].as_array_mut().unwrap().push(v);
            });
            next_canary += 1;
        }
        tick += 1;
        wait_until(t_start + tick as f64 * 1000.).await;
    }
    while tasks.join_next().await.is_some() {}
    let mut r = results.lock().unwrap().clone();
    summarize_probes(&mut r);
    r
}

fn summarize_probes(r: &mut Value) {
    let mut post: Vec<f64> = r["post_probes"].as_array().unwrap().iter().filter_map(|p| p["slowest_ms"].as_f64()).collect();
    let post_missing = r["post_probes"].as_array().unwrap().iter().filter(|p| p["never_seen"].as_u64().unwrap_or(0) > 0).count();
    let mut like: Vec<f64> = r["like_probes"].as_array().unwrap().iter().filter_map(|p| p["visible_ms"].as_f64()).collect();
    let like_missing = r["like_probes"].as_array().unwrap().iter().filter(|p| p["timed_out"] == true).count();
    let canaries = r["canaries"].as_array().unwrap();
    let failed: Vec<Value> = canaries.iter().filter(|c| c["pass"] != true).cloned().collect();
    let inconclusive = canaries.iter().filter(|c| c["inconclusive"] == true).count();
    r["summary"] = json!({
        "post_freshness_ms": {"samples": post.len(), "p50": crate::util::quantile(&mut post.clone(), 0.5), "p99": crate::util::quantile(&mut post.clone(), 0.99), "max": crate::util::quantile(&mut post, 1.0), "never_seen": post_missing},
        "like_freshness_ms": {"samples": like.len(), "p50": crate::util::quantile(&mut like.clone(), 0.5), "p99": crate::util::quantile(&mut like.clone(), 0.99), "max": crate::util::quantile(&mut like, 1.0), "never_seen": like_missing},
        "canaries": {"run": canaries.len(), "passed": canaries.len() - failed.len(), "inconclusive": inconclusive, "failed": failed},
    });
}

async fn probe_post(c: &Arc<Ctx>, s: &Setup, seed: u128, tick: usize) -> Value {
    let mut rng = Pcg64::new(seed);
    // Two in three by posting activity (as the workload chooses authors), one in three among
    // the most-followed authors.
    let author_ix = if tick % 3 == 2 {
        s.top_authors[rng.below(s.top_authors.len())]
    } else {
        c.r.users[c.r.author_choices[rng.below(c.r.author_choices.len())]]
    };
    let author = c.ds.users[author_ix as usize].id;
    let mut followers: Vec<u32> = c.followers[author_ix as usize]
        .iter()
        .copied()
        .filter(|f| c.ds.users[*f as usize].active && !s.avoid_users.contains(&c.ds.users[*f as usize].id) && !s.avoid_pairs.contains(&(c.ds.users[*f as usize].id, author)))
        .collect();
    if followers.is_empty() || s.avoid_users.contains(&author) {
        return json!({"skipped": "no eligible followers"});
    }
    rng.shuffle(&mut followers);
    followers.truncate(3);
    let key = Some(rng.uuid4());
    let done = c.d.act("probe", Some(author), "create_post", json!({"text": format!("freshness probe {tick}"), "media": null}), key, None, None, json!({"probe": "post"})).await;
    let Some(post) = done.answer.result["post_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) else {
        return json!({"author_followers": c.followers[author_ix as usize].len(), "create_outcome": done.answer.outcome});
    };
    let ack = done.end;
    let mut set = tokio::task::JoinSet::new();
    for f in followers {
        let c = c.clone();
        let viewer = c.ds.users[f as usize].id;
        set.spawn(async move {
            let until = ack + 20_000.;
            while c.d.clock.now() < until {
                let r = c.d.act("probe", Some(viewer), "read_feed", json!({}), None, None, None, json!({"probe": "post_poll"})).await;
                if has_post(&r, post) {
                    return Some(r.end - ack);
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            None
        });
    }
    let mut seen = vec![];
    let mut never = 0;
    while let Some(r) = set.join_next().await {
        match r.ok().flatten() {
            Some(ms) => seen.push(ms),
            None => never += 1,
        }
    }
    let slowest = if never > 0 { None } else { seen.iter().copied().fold(None, |a: Option<f64>, b| Some(a.map_or(b, |a| a.max(b)))) };
    json!({"author": author, "author_followers": c.followers[author_ix as usize].len(), "post_id": post, "followers_polled": seen.len() + never, "visible_ms": seen, "slowest_ms": slowest, "never_seen": never})
}

async fn probe_like(c: &Arc<Ctx>, s: &Setup, seed: u128, tick: usize) -> Value {
    let mut rng = Pcg64::new(seed);
    if s.probe_posts.is_empty() {
        return json!({"skipped": "no probe posts"});
    }
    let (author, post, count) = &s.probe_posts[tick % s.probe_posts.len()];
    // A different random user each time, never one with blocks.
    let liker = loop {
        let u = c.uid(rng.below(c.r.users.len()));
        if !s.avoid_users.contains(&u) {
            break u;
        }
    };
    let key = Some(rng.uuid4());
    let done = c.d.act("probe", Some(liker), "like", json!({"post": pref(*author, *post)}), key, None, None, json!({"probe": "like"})).await;
    if done.answer.outcome != "ok" {
        return json!({"like_outcome": done.answer.outcome});
    }
    let expected = count.fetch_add(1, Ordering::SeqCst) + 1;
    let ack = done.end;
    while c.d.clock.now() < ack + 20_000. {
        let r = c.d.act("probe", Some(*author), "read_post", json!({"post": pref(*author, *post)}), None, None, None, json!({"probe": "like_poll"})).await;
        if r.answer.result["post"]["like_count"].as_i64().is_some_and(|n| n >= expected) {
            return json!({"post_id": post, "expected": expected, "visible_ms": r.end - ack});
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    json!({"post_id": post, "expected": expected, "timed_out": true})
}

struct Checks {
    name: &'static str,
    list: Vec<Value>,
}
impl Checks {
    /// A check whose action failed with a system error (overloaded, unavailable, timed out)
    /// says nothing about correctness: it is inconclusive, not failed.
    fn expect(&mut self, what: &str, pass: bool, d: Option<&Done>) {
        let mut v = json!({"check": what, "pass": pass});
        if let Some(d) = d {
            v["outcome"] = json!(d.answer.outcome);
            if !pass && crate::load::system_error(&d.answer.outcome) {
                v["pass"] = Value::Null;
                v["inconclusive"] = json!(true);
            }
        }
        self.list.push(v);
    }
    fn done(self, k: usize) -> Value {
        let failed = self.list.iter().any(|c| c["pass"] == false);
        let inconclusive = self.list.iter().any(|c| c["inconclusive"] == true);
        json!({"canary": k, "name": self.name, "pass": !failed, "inconclusive": inconclusive && !failed, "checks": self.list})
    }
}

/// Waits until `post` shows in `viewer`'s first feed page (others' posts may lag).
async fn until_in_feed(c: &Ctx, viewer: Uuid, post: Uuid, tag: &str) -> bool {
    for _ in 0..60 {
        let d = act(c, viewer, "read_feed", json!({}), None, tag).await;
        if has_post(&d, post) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    false
}

async fn canary(c: &Arc<Ctx>, s: &Setup, k: usize, seed: u128) -> Value {
    let mut rng = Pcg64::new(seed);
    let (a, b, cc) = (s.pool[3 * k], s.pool[3 * k + 1], s.pool[3 * k + 2]);
    let names = [
        "delete_by_top_author", "delete_by_popular_author", "block_by_author", "block_by_viewer", "unfollow_refollow", "follow_new",
        "own_post", "account_delete", "comment_delete", "own_like", "display_name", "block_hides_comment",
    ];
    let name = names[k % names.len()];
    let tag = format!("{k}:{name}");
    let mut ch = Checks { name, list: vec![] };
    let mut key = || Some(rng.uuid4());
    match name {
        "delete_by_top_author" | "delete_by_popular_author" => {
            let author = if name == "delete_by_top_author" { s.hub } else { s.push };
            let p = act(c, author, "create_post", json!({"text": format!("canary {k}"), "media": null}), key(), &tag).await;
            let Some(post) = p.answer.result["post_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) else {
                ch.expect("author can post", false, Some(&p));
                return ch.done(k);
            };
            ch.expect("post reaches a follower", until_in_feed(c, a, post, &tag).await, None);
            let del = act(c, author, "delete_post", json!({"post": pref(author, post)}), key(), &tag).await;
            ch.expect("delete acknowledged", del.answer.outcome == "ok", Some(&del));
            let (f, r1, r2, t) = tokio::join!(
                act(c, a, "read_feed", json!({}), None, &tag),
                act(c, a, "read_post", json!({"post": pref(author, post)}), None, &tag),
                act(c, b, "read_post", json!({"post": pref(author, post)}), None, &tag),
                act(c, a, "read_author_posts", json!({"author_id": author}), None, &tag)
            );
            ch.expect("deleted post absent from follower's feed", f.answer.outcome == "ok" && !has_post(&f, post), Some(&f));
            ch.expect("deleted post not found for follower", r1.answer.outcome == "not_found", Some(&r1));
            ch.expect("deleted post not found for non-follower", r2.answer.outcome == "not_found", Some(&r2));
            ch.expect("deleted post absent from author's posts", t.answer.outcome == "ok" && !has_post(&t, post), Some(&t));
        }
        "block_by_author" => {
            let Some(&post) = s.posts.get(&b) else {
                ch.expect("setup post exists", false, None);
                return ch.done(k);
            };
            ch.expect("post reaches the follower", until_in_feed(c, a, post, &tag).await, None);
            let bl = act(c, b, "block", json!({"target": a}), key(), &tag).await;
            ch.expect("block acknowledged", bl.answer.outcome == "ok", Some(&bl));
            let (f, r, t) = tokio::join!(
                act(c, a, "read_feed", json!({}), None, &tag),
                act(c, a, "read_post", json!({"post": pref(b, post)}), None, &tag),
                act(c, a, "read_author_posts", json!({"author_id": b}), None, &tag)
            );
            ch.expect("blocker's post absent from blocked user's feed", f.answer.outcome == "ok" && !has_author(&f, b), Some(&f));
            ch.expect("blocker's post not found for blocked user", r.answer.outcome == "not_found", Some(&r));
            ch.expect("blocker's posts not found for blocked user", t.answer.outcome == "not_found", Some(&t));
            let r = act(c, b, "read_post", json!({"post": pref(b, post)}), None, &tag).await;
            ch.expect("blocker still sees own post", r.answer.outcome == "ok", Some(&r));
            act(c, b, "unblock", json!({"target": a}), key(), &tag).await;
        }
        "block_by_viewer" => {
            let latest = act(c, s.hub, "read_author_posts", json!({"author_id": s.hub}), None, &tag).await;
            let Some(hp) = stable_post(&latest) else {
                ch.expect("top author has posts", false, Some(&latest));
                return ch.done(k);
            };
            let bl = act(c, a, "block", json!({"target": s.hub}), key(), &tag).await;
            ch.expect("block acknowledged", bl.answer.outcome == "ok", Some(&bl));
            let (f, r) = tokio::join!(act(c, a, "read_feed", json!({}), None, &tag), act(c, a, "read_post", json!({"post": pref(s.hub, hp)}), None, &tag));
            ch.expect("blocked author absent from blocker's feed", f.answer.outcome == "ok" && !has_author(&f, s.hub), Some(&f));
            ch.expect("blocked author's post not found for blocker", r.answer.outcome == "not_found", Some(&r));
            let ub = act(c, a, "unblock", json!({"target": s.hub}), key(), &tag).await;
            ch.expect("unblock acknowledged", ub.answer.outcome == "ok", Some(&ub));
            let f = act(c, a, "read_feed", json!({}), None, &tag).await;
            ch.expect("own unblock visible at once: author's latest post back in feed", f.answer.outcome == "ok" && has_post(&f, hp), Some(&f));
        }
        "unfollow_refollow" => {
            let u = act(c, a, "unfollow", json!({"target": s.hub}), key(), &tag).await;
            ch.expect("unfollow acknowledged", u.answer.outcome == "ok", Some(&u));
            let (f, l) = tokio::join!(act(c, a, "read_feed", json!({}), None, &tag), follows_list_has(c, a, s.hub, &tag));
            ch.expect("own unfollow visible at once in the feed", f.answer.outcome == "ok" && !has_author(&f, s.hub), Some(&f));
            ch.expect("own unfollow visible at once in whom I follow", !l.0 && l.1.as_ref().is_some_and(|d| d.answer.outcome == "ok"), l.1.as_ref());
            let u = act(c, a, "follow", json!({"target": s.hub}), key(), &tag).await;
            ch.expect("follow acknowledged", u.answer.outcome == "ok", Some(&u));
            let l = follows_list_has(c, a, s.hub, &tag).await;
            ch.expect("own follow visible at once in whom I follow", l.0, l.1.as_ref());
        }
        "follow_new" => {
            // The followee's earlier posts may reach the feed later or in part (spec section 3);
            // the follow itself shows at once.
            let u = act(c, a, "follow", json!({"target": cc}), key(), &tag).await;
            ch.expect("follow acknowledged", u.answer.outcome == "ok", Some(&u));
            let l = follows_list_has(c, a, cc, &tag).await;
            ch.expect("own follow visible at once in whom I follow", l.0, l.1.as_ref());
        }
        "own_post" => {
            let p = act(c, a, "create_post", json!({"text": format!("own post canary {k}"), "media": "canary/media"}), key(), &tag).await;
            let Some(post) = p.answer.result["post_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) else {
                ch.expect("post acknowledged", false, Some(&p));
                return ch.done(k);
            };
            let (f, t, r) = tokio::join!(
                act(c, a, "read_feed", json!({}), None, &tag),
                act(c, a, "read_author_posts", json!({"author_id": a}), None, &tag),
                act(c, a, "read_post", json!({"post": pref(a, post)}), None, &tag)
            );
            ch.expect("own post in own feed at once", f.answer.outcome == "ok" && has_post(&f, post), Some(&f));
            ch.expect("own post first in own posts", first_post(&t) == Some(post), Some(&t));
            ch.expect("own post readable with its media", r.answer.result["post"]["media"] == "canary/media", Some(&r));
        }
        "account_delete" => {
            let Some(&post) = s.posts.get(&b) else {
                ch.expect("setup post exists", false, None);
                return ch.done(k);
            };
            let latest = act(c, s.hub, "read_author_posts", json!({"author_id": s.hub}), None, &tag).await;
            let hp = stable_post(&latest);
            let mut comment = None;
            if let Some(hp) = hp {
                let cm = act(c, b, "comment", json!({"post": pref(s.hub, hp), "text": "comment by an account about to go"}), key(), &tag).await;
                comment = cm.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok());
            }
            ch.expect("post reaches the follower", until_in_feed(c, a, post, &tag).await, None);
            let del = act(c, b, "delete_account", json!({}), key(), &tag).await;
            ch.expect("account deletion acknowledged", del.answer.outcome == "ok", Some(&del));
            let (f, r, l, t) = tokio::join!(
                act(c, a, "read_feed", json!({}), None, &tag),
                act(c, a, "read_post", json!({"post": pref(b, post)}), None, &tag),
                act(c, a, "lookup_user", json!({"user_id": b}), None, &tag),
                act(c, a, "read_author_posts", json!({"author_id": b}), None, &tag)
            );
            ch.expect("deleted account's post absent from feed", f.answer.outcome == "ok" && !has_author(&f, b), Some(&f));
            ch.expect("deleted account's post not found", r.answer.outcome == "not_found", Some(&r));
            ch.expect("deleted account not found", l.answer.outcome == "not_found", Some(&l));
            ch.expect("deleted account's posts not found", t.answer.outcome == "not_found", Some(&t));
            if let (Some(hp), Some(cm)) = (hp, comment) {
                let rc = act(c, a, "read_replies", json!({"post": pref(s.hub, hp), "comment": {"comment_id": cm, "top_comment_id": cm}}), None, &tag).await;
                let first = &rc.answer.result["comments"][0];
                ch.expect("deleted account's comment is a placeholder", rc.answer.outcome == "ok" && first["comment_id"].as_str() == Some(&cm.to_string()) && first["placeholder"] == true && first.get("text").is_none_or(Value::is_null), Some(&rc));
            }
        }
        "comment_delete" => {
            let Some(&post) = s.posts.get(&b) else {
                ch.expect("setup post exists", false, None);
                return ch.done(k);
            };
            let cm = act(c, a, "comment", json!({"post": pref(b, post), "text": "to be deleted"}), key(), &tag).await;
            let Some(top) = cm.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) else {
                ch.expect("comment acknowledged", false, Some(&cm));
                return ch.done(k);
            };
            let rp = act(c, cc, "reply", json!({"post": pref(b, post), "parent": {"comment_id": top, "top_comment_id": top}, "text": "reply that stays"}), key(), &tag).await;
            let reply = rp.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok());
            ch.expect("reply acknowledged", reply.is_some(), Some(&rp));
            let del = act(c, a, "delete_comment", json!({"post": pref(b, post), "comment": {"comment_id": top, "top_comment_id": top}}), key(), &tag).await;
            ch.expect("delete acknowledged", del.answer.outcome == "ok", Some(&del));
            let (rc, rr) = tokio::join!(
                act(c, cc, "read_comments", json!({"post": pref(b, post)}), None, &tag),
                act(c, cc, "read_replies", json!({"post": pref(b, post), "comment": {"comment_id": top, "top_comment_id": top}}), None, &tag)
            );
            let shown = rc.answer.result["comments"].as_array().and_then(|v| v.iter().find(|x| x["comment_id"].as_str() == Some(&top.to_string())).cloned());
            ch.expect("deleted comment keeps its place as a placeholder", shown.as_ref().is_some_and(|x| x["placeholder"] == true && x.get("text").is_none_or(Value::is_null) && x.get("author_id").is_none_or(Value::is_null)), Some(&rc));
            let list = rr.answer.result["comments"].as_array().cloned().unwrap_or_default();
            ch.expect(
                "reply still under the deleted comment",
                list.len() >= 2 && list[0]["placeholder"] == true && reply.is_some_and(|r| list[1]["comment_id"].as_str() == Some(&r.to_string()) && list[1]["text"] == "reply that stays"),
                Some(&rr),
            );
        }
        "own_like" => {
            let latest = act(c, s.hub, "read_author_posts", json!({"author_id": s.hub}), None, &tag).await;
            let Some(hp) = stable_post(&latest) else {
                ch.expect("top author has posts", false, Some(&latest));
                return ch.done(k);
            };
            let l = act(c, a, "like", json!({"post": pref(s.hub, hp)}), key(), &tag).await;
            ch.expect("like acknowledged", l.answer.outcome == "ok", Some(&l));
            let r = act(c, a, "read_post", json!({"post": pref(s.hub, hp)}), None, &tag).await;
            ch.expect("own like visible at once", r.answer.result["post"]["viewer_liked"] == true, Some(&r));
            let l = act(c, a, "unlike", json!({"post": pref(s.hub, hp)}), key(), &tag).await;
            ch.expect("unlike acknowledged", l.answer.outcome == "ok", Some(&l));
            let r = act(c, a, "read_post", json!({"post": pref(s.hub, hp)}), None, &tag).await;
            ch.expect("own unlike visible at once", r.answer.result["post"]["viewer_liked"] == false, Some(&r));
        }
        "display_name" => {
            let name = format!("Renamed canary {k}");
            let u = act(c, a, "change_display_name", json!({"display_name": name}), key(), &tag).await;
            ch.expect("rename acknowledged", u.answer.outcome == "ok", Some(&u));
            let (l, t) = tokio::join!(act(c, a, "lookup_user", json!({"user_id": a}), None, &tag), act(c, a, "read_author_posts", json!({"author_id": a}), None, &tag));
            ch.expect("own rename visible at once", l.answer.result["display_name"] == name.as_str(), Some(&l));
            ch.expect("own posts show the new name", t.answer.result["posts"].as_array().is_some_and(|v| !v.is_empty() && v.iter().all(|p| p["author_display_name"] == name.as_str())), Some(&t));
        }
        "block_hides_comment" => {
            let latest = act(c, s.hub, "read_author_posts", json!({"author_id": s.hub}), None, &tag).await;
            let Some(hp) = stable_post(&latest) else {
                ch.expect("top author has posts", false, Some(&latest));
                return ch.done(k);
            };
            let cm = act(c, b, "comment", json!({"post": pref(s.hub, hp), "text": "comment by someone about to be blocked"}), key(), &tag).await;
            let Some(top) = cm.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) else {
                ch.expect("comment acknowledged", false, Some(&cm));
                return ch.done(k);
            };
            let bl = act(c, a, "block", json!({"target": b}), key(), &tag).await;
            ch.expect("block acknowledged", bl.answer.outcome == "ok", Some(&bl));
            let rr = act(c, a, "read_replies", json!({"post": pref(s.hub, hp), "comment": {"comment_id": top, "top_comment_id": top}}), None, &tag).await;
            let first = &rr.answer.result["comments"][0];
            ch.expect("blocked user's comment is a placeholder", rr.answer.outcome == "ok" && first["placeholder"] == true && first.get("text").is_none_or(Value::is_null), Some(&rr));
            let rr = act(c, cc, "read_replies", json!({"post": pref(s.hub, hp), "comment": {"comment_id": top, "top_comment_id": top}}), None, &tag).await;
            ch.expect("others still see the comment", rr.answer.result["comments"][0]["placeholder"] == false, Some(&rr));
        }
        _ => {}
    }
    ch.done(k)
}
