//! Open-loop probe at a multiple of the FUNCTIONAL-SPEC section 6 rates.
use crate::common::*;
use parking_lot::Mutex;
use rand::Rng;
use rand::seq::SliceRandom;
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

#[derive(Default)]
struct Stat {
    lat: Vec<f64>,
    out: BTreeMap<String, u64>,
    partial: u64,
    incomplete: u64,
}

struct Ctx {
    api: Api,
    users: Vec<Uuid>,
    weighted: Vec<(Uuid, f64)>, // cumulative weights by followee count
    posts: Vec<(Uuid, Uuid)>,
    hot: Vec<(Uuid, Uuid)>,
    stats: Mutex<BTreeMap<&'static str, Stat>>,
    cursors: Mutex<VecDeque<(Uuid, String)>>,
    likes: Mutex<Vec<(Uuid, (Uuid, Uuid))>>,
    follows: Mutex<Vec<(Uuid, Uuid)>>,
    blocks: Mutex<Vec<(Uuid, Uuid)>>,
    skipped: AtomicU64,
}

#[derive(Clone, Copy)]
enum Kind {
    Feed,
    FeedNext,
    Post,
    Like,
    Follow,
    Block,
    Comment,
    DeletePost,
    ReadPost,
    AuthorPosts,
}
impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Feed => "read_feed(first)",
            Kind::FeedNext => "read_feed(next)",
            Kind::Post => "create_post",
            Kind::Like => "like/unlike",
            Kind::Follow => "follow/unfollow",
            Kind::Block => "block/unblock",
            Kind::Comment => "comment/reply",
            Kind::DeletePost => "delete_post",
            Kind::ReadPost => "read_post",
            Kind::AuthorPosts => "read_author_posts",
        }
    }
}

impl Ctx {
    fn rand_user(&self) -> Uuid {
        *self.users.choose(&mut rand::thread_rng()).unwrap()
    }
    fn rand_post(&self) -> (Uuid, Uuid) {
        *self.posts.choose(&mut rand::thread_rng()).unwrap()
    }
    fn feed_user(&self) -> Uuid {
        let mut r = rand::thread_rng();
        if r.gen_bool(0.8) || self.weighted.is_empty() {
            return self.rand_user();
        }
        let total = self.weighted.last().unwrap().1;
        let x = r.gen_range(0.0..total);
        let i = self.weighted.partition_point(|(_, c)| *c <= x);
        self.weighted[i.min(self.weighted.len() - 1)].0
    }
}

fn pop_random<T>(pool: &Mutex<Vec<T>>) -> Option<T> {
    let mut p = pool.lock();
    if p.is_empty() {
        None
    } else {
        let i = rand::thread_rng().gen_range(0..p.len());
        Some(p.swap_remove(i))
    }
}

/// Run one action; returns (outcome, partial, incomplete), or None when there was nothing to do.
async fn exec(c: &Ctx, k: Kind) -> Option<(String, bool, bool)> {
    let mut partial = false;
    let mut incomplete = false;
    let out = match k {
        Kind::Feed => {
            let u = c.feed_user();
            let a = c.api.act(Some(u), "read_feed", json!({})).await;
            partial = a.result["partial"] == json!(true);
            incomplete = a.result["incomplete"] == json!(true);
            if a.ok() {
                if let Some(cur) = a.cursor() {
                    let mut q = c.cursors.lock();
                    q.push_back((u, cur));
                    if q.len() > 2000 {
                        q.pop_front();
                    }
                }
            }
            a.outcome
        }
        Kind::FeedNext => {
            let item = c.cursors.lock().pop_front();
            let (u, cur) = item?;
            c.api.act(Some(u), "read_feed", json!({"cursor": cur})).await.outcome
        }
        Kind::Post => {
            let (author, _) = c.rand_post();
            let n: u32 = rand::thread_rng().gen_range(0..1_000_000);
            c.api.act(Some(author), "create_post", json!({"text": format!("probe post {n}"), "media": null})).await.outcome
        }
        Kind::Like => {
            let unlike = rand::thread_rng().gen_bool(0.2);
            if unlike {
                let (user, post) = pop_random(&c.likes).unwrap_or_else(|| (c.rand_user(), c.rand_post()));
                c.api.act(Some(user), "unlike", json!({"post": post_ref(post.0, post.1)})).await.outcome
            } else {
                let post = {
                    let mut r = rand::thread_rng();
                    if r.gen_bool(0.2) && !c.hot.is_empty() { *c.hot.choose(&mut r).unwrap() } else { c.rand_post() }
                };
                let user = c.rand_user();
                let a = c.api.act(Some(user), "like", json!({"post": post_ref(post.0, post.1)})).await;
                if a.ok() {
                    c.likes.lock().push((user, post));
                }
                a.outcome
            }
        }
        Kind::Follow => {
            let pooled = if rand::thread_rng().gen_bool(0.5) { pop_random(&c.follows) } else { None };
            if let Some((u, t)) = pooled {
                c.api.act(Some(u), "unfollow", json!({"target": t})).await.outcome
            } else {
                let (u, t) = (c.rand_user(), c.rand_user());
                let a = c.api.act(Some(u), "follow", json!({"target": t})).await;
                if a.ok() {
                    c.follows.lock().push((u, t));
                }
                a.outcome
            }
        }
        Kind::Block => {
            let pooled = if rand::thread_rng().gen_bool(0.5) { pop_random(&c.blocks) } else { None };
            if let Some((u, t)) = pooled {
                c.api.act(Some(u), "unblock", json!({"target": t})).await.outcome
            } else {
                let (u, t) = (c.rand_user(), c.rand_user());
                let a = c.api.act(Some(u), "block", json!({"target": t})).await;
                if a.ok() {
                    c.blocks.lock().push((u, t));
                }
                a.outcome
            }
        }
        Kind::Comment => {
            let (author, post) = c.rand_post();
            let user = c.rand_user();
            let reply = rand::thread_rng().gen_bool(0.2);
            let mut parent = None;
            if reply {
                let l = c.api.act(Some(user), "read_comments", json!({"post": post_ref(author, post)})).await;
                if let Some(v) = l.list("comments").iter().find(|v| v["placeholder"] == json!(false)) {
                    let id = v["comment_id"].as_str().and_then(|s| Uuid::parse_str(s).ok());
                    let top = v["top_comment_id"].as_str().and_then(|s| Uuid::parse_str(s).ok());
                    if let (Some(id), Some(top)) = (id, top) {
                        parent = Some((id, top));
                    }
                }
            }
            match parent {
                Some((id, top)) => {
                    c.api
                        .act(Some(user), "reply", json!({"post": post_ref(author, post), "parent": comment_ref(id, top), "text": "probe reply"}))
                        .await
                        .outcome
                }
                None => c.api.act(Some(user), "comment", json!({"post": post_ref(author, post), "text": "probe comment"})).await.outcome,
            }
        }
        Kind::DeletePost => {
            let (author, post) = c.rand_post();
            c.api.act(Some(author), "delete_post", json!({"post": post_ref(author, post)})).await.outcome
        }
        Kind::ReadPost => {
            let (author, post) = c.rand_post();
            c.api.act(Some(c.rand_user()), "read_post", json!({"post": post_ref(author, post)})).await.outcome
        }
        Kind::AuthorPosts => {
            let (author, _) = c.rand_post();
            c.api.act(Some(c.rand_user()), "read_author_posts", json!({"author_id": author})).await.outcome
        }
    };
    Some((out, partial, incomplete))
}

pub async fn run(api: Api, seconds: f64, mult: f64) -> i32 {
    let sample = match sample(&api, 2000, 3000).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("probe: cannot sample targets: {e}");
            return 1;
        }
    };
    if sample.posts.is_empty() {
        eprintln!("probe: sample has no posts");
        return 1;
    }
    // Weight 20% of first-page feed reads by followee count: measure list_following sizes of 300 users.
    let mut weighted = Vec::new();
    let mut acc = 0.0;
    for &u in sample.users.iter().take(300) {
        let mut n = 0usize;
        let mut cur: Option<String> = None;
        for _ in 0..60 {
            let a = match &cur {
                Some(c) => api.act(Some(u), "list_following", json!({"cursor": c})).await,
                None => api.act(Some(u), "list_following", json!({})).await,
            };
            if !a.ok() {
                break;
            }
            n += a.list("users").len();
            cur = a.cursor();
            if cur.is_none() {
                break;
            }
        }
        acc += n.max(1) as f64;
        weighted.push((u, acc));
    }
    // Hot set: the 100 most-liked posts among a sample of posts (approximation of the global top 100).
    let mut liked: Vec<(i64, (Uuid, Uuid))> = Vec::new();
    for &p in sample.posts.iter().take(1000) {
        let a = api.act(Some(sample.users[0]), "read_post", json!({"post": post_ref(p.0, p.1)})).await;
        if a.ok() {
            liked.push((a.result["post"]["like_count"].as_i64().unwrap_or(0), p));
        }
    }
    liked.sort_by(|a, b| b.0.cmp(&a.0));
    let hot: Vec<(Uuid, Uuid)> = liked.iter().take(100).map(|x| x.1).collect();
    println!(
        "probe: {} sample users, {} posts; feed weighting from {} users' followee counts; hot set = top {} of up to 1000 sampled posts by like count (approximation)",
        sample.users.len(),
        sample.posts.len(),
        weighted.len(),
        hot.len()
    );

    let ctx = Arc::new(Ctx {
        api,
        users: sample.users,
        weighted,
        posts: sample.posts,
        hot,
        stats: Mutex::new(BTreeMap::new()),
        cursors: Mutex::new(VecDeque::new()),
        likes: Mutex::new(Vec::new()),
        follows: Mutex::new(Vec::new()),
        blocks: Mutex::new(Vec::new()),
        skipped: AtomicU64::new(0),
    });
    let rates: [(Kind, f64); 10] = [
        (Kind::Feed, 160.0),
        (Kind::FeedNext, 40.0),
        (Kind::Post, 2.0),
        (Kind::Like, 50.0),
        (Kind::Follow, 2.0),
        (Kind::Block, 0.5),
        (Kind::Comment, 2.0),
        (Kind::DeletePost, 0.1),
        (Kind::ReadPost, 10.0),
        (Kind::AuthorPosts, 10.0),
    ];
    let start = Instant::now() + Duration::from_millis(500);
    let end = start + Duration::from_secs_f64(seconds);
    let max_lag = Arc::new(AtomicU64::new(0));
    let mut gens = Vec::new();
    for (kind, rate) in rates {
        let ctx = ctx.clone();
        let max_lag = max_lag.clone();
        gens.push(tokio::spawn(async move {
            let interval = Duration::from_secs_f64(1.0 / (rate * mult));
            let mut tasks = tokio::task::JoinSet::new();
            let mut i: u32 = 0;
            loop {
                let t = start + interval * i;
                if t >= end {
                    break;
                }
                tokio::time::sleep_until(t).await;
                let lag = Instant::now().saturating_duration_since(t).as_micros() as u64;
                max_lag.fetch_max(lag, Ordering::Relaxed);
                let ctx2 = ctx.clone();
                tasks.spawn(async move {
                    let r = exec(&ctx2, kind).await;
                    let lat = Instant::now().saturating_duration_since(t).as_secs_f64() * 1000.0;
                    match r {
                        Some((out, p, inc)) => {
                            let mut st = ctx2.stats.lock();
                            let s = st.entry(kind.name()).or_default();
                            s.lat.push(lat);
                            *s.out.entry(out).or_default() += 1;
                            s.partial += p as u64;
                            s.incomplete += inc as u64;
                        }
                        None => {
                            ctx2.skipped.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
                i += 1;
                while tasks.try_join_next().is_some() {}
            }
            // drain: wait for stragglers up to 10 s after the end
            let _ = tokio::time::timeout(Duration::from_secs(10), async { while tasks.join_next().await.is_some() {} }).await;
        }));
    }
    for g in gens {
        let _ = g.await;
    }

    println!("probe: {seconds}s at {mult}x");
    println!("{:<20} {:>7} {:>9} {:>9} {:>9}  outcomes", "action", "count", "p50 ms", "p95 ms", "p99 ms");
    let st = ctx.stats.lock();
    let (mut total, mut errors) = (0u64, 0u64);
    for (name, s) in st.iter() {
        let mut l = s.lat.clone();
        l.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let outs: Vec<String> = s.out.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let extra = if s.partial + s.incomplete > 0 { format!(" partial={} incomplete={}", s.partial, s.incomplete) } else { String::new() };
        println!(
            "{:<20} {:>7} {:>9.2} {:>9.2} {:>9.2}  {}{}",
            name,
            l.len(),
            pct(&l, 0.5),
            pct(&l, 0.95),
            pct(&l, 0.99),
            outs.join(" "),
            extra
        );
        for (o, n) in &s.out {
            total += n;
            if o != "ok" && o != "not_found" {
                errors += n;
            }
        }
    }
    let skipped = ctx.skipped.load(Ordering::Relaxed);
    println!(
        "total {total} actions, {errors} errors ({:.3}%), {skipped} skipped (no cursor available), max scheduler lag {:.1} ms",
        100.0 * errors as f64 / total.max(1) as f64,
        max_lag.load(Ordering::Relaxed) as f64 / 1000.0
    );
    println!("note: not_found is counted as a non-error (random viewers may not see a random post); driver/engine CPU is not measured here");
    if errors as f64 / total.max(1) as f64 > 0.005 { 1 } else { 0 }
}
