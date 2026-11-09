//! `check bench`: an open-loop load test at a multiple of the FUNCTIONAL-SPEC section 6 rates, built like the
//! coordinator's generator: a fixed schedule of Poisson arrivals per action kind, one busy-polling scheduler
//! thread that dispatches each action at its scheduled time to a pool of blocking HTTP/1.1 keep-alive
//! connections (one OS thread each), latency counted from the scheduled time to the end of the answer.
//! Reports per kind: counts by outcome, p50/p95/p99/max over the measurement window, partial/incomplete pages;
//! the scheduler's lateness; optionally one line per second (errors and read p95) for fault runs.
//!
//!   check bench --driver URL [--seconds 60] [--warmup 10] [--multiplier 4] [--conns 128] [--per-second]
//!                [--window NAME:FROM:TO ...]   (seconds of the measurement, FROM inclusive, TO exclusive: a summary per window)
use crate::common::*;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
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
const KINDS: [Kind; 10] = [
    Kind::Feed,
    Kind::FeedNext,
    Kind::Post,
    Kind::Like,
    Kind::Follow,
    Kind::Block,
    Kind::Comment,
    Kind::DeletePost,
    Kind::ReadPost,
    Kind::AuthorPosts,
];
impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Feed => "feed_first",
            Kind::FeedNext => "feed_next",
            Kind::Post => "create_post",
            Kind::Like => "like/unlike",
            Kind::Follow => "follow/unfollow",
            Kind::Block => "block/unblock",
            Kind::Comment => "comment/reply",
            Kind::DeletePost => "delete_post",
            Kind::ReadPost => "read_post",
            Kind::AuthorPosts => "author_posts",
        }
    }
    /// reference rate at 1x (per second)
    fn rate(self) -> f64 {
        match self {
            Kind::Feed => 160.0,
            Kind::FeedNext => 40.0,
            Kind::Post => 2.0,
            Kind::Like => 50.0,
            Kind::Follow => 2.0,
            Kind::Block => 0.5,
            Kind::Comment => 2.0,
            Kind::DeletePost => 0.1,
            Kind::ReadPost => 10.0,
            Kind::AuthorPosts => 10.0,
        }
    }
    fn is_read(self) -> bool {
        matches!(self, Kind::Feed | Kind::FeedNext | Kind::ReadPost | Kind::AuthorPosts)
    }
    fn deadline_ms(self) -> u64 {
        match self {
            Kind::Feed | Kind::FeedNext => 500,
            Kind::ReadPost | Kind::AuthorPosts => 5000,
            _ => 1000,
        }
    }
    fn idx(self) -> usize {
        KINDS.iter().position(|k| *k == self).unwrap()
    }
}

struct Targets {
    users: Vec<Uuid>,
    weighted: Vec<(Uuid, f64)>,
    posts: Vec<(Uuid, Uuid)>,
    hot: Vec<(Uuid, Uuid)>,
}

struct Pools {
    cursors: Mutex<VecDeque<(Uuid, String)>>,
    likes: Mutex<Vec<(Uuid, (Uuid, Uuid))>>,
    follows: Mutex<Vec<(Uuid, Uuid)>>,
    blocks: Mutex<Vec<(Uuid, Uuid)>>,
    comments: Mutex<Vec<((Uuid, Uuid), (Uuid, Uuid))>>, // (post ref, (comment, top))
    own_posts: Mutex<Vec<(Uuid, Uuid)>>,
}

fn pop_random<T>(pool: &Mutex<Vec<T>>, r: &mut impl Rng) -> Option<T> {
    let mut p = pool.lock().unwrap();
    if p.is_empty() {
        None
    } else {
        let i = r.gen_range(0..p.len());
        Some(p.swap_remove(i))
    }
}

/// One completed action.
struct Rec {
    kind: u8,
    sched_us: u64,
    lat_us: u32,
    late_us: u32,
    outcome: u8, // index into OUTCOMES
    partial: bool,
    incomplete: bool,
}
const OUTCOMES: [&str; 9] = ["ok", "invalid", "not_found", "forbidden", "overloaded", "unavailable", "timed_out", "restart_paging", "other"];

struct Shared {
    targets: Targets,
    pools: Pools,
    recs: Mutex<Vec<Rec>>,
    deadline_misses: AtomicU64,
}

/// A keep-alive HTTP/1.1 connection to the driver.
struct Conn {
    s: TcpStream,
    buf: Vec<u8>,
    host: String,
    path: String,
}

impl Conn {
    fn connect(url: &str) -> std::io::Result<Conn> {
        let u = url.trim_end_matches('/');
        let rest = u.strip_prefix("http://").unwrap_or(u);
        let (hostport, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, ""),
        };
        let s = TcpStream::connect(hostport)?;
        s.set_nodelay(true)?;
        Ok(Conn { s, buf: Vec::with_capacity(65536), host: hostport.to_string(), path: format!("{path}/act") })
    }
    /// POST the body; returns (status, body) or an error (the connection is then unusable).
    fn post(&mut self, body: &[u8], timeout: Duration) -> std::io::Result<(u16, Vec<u8>)> {
        self.s.set_read_timeout(Some(timeout))?;
        let head = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            self.path,
            self.host,
            body.len()
        );
        let mut req = Vec::with_capacity(head.len() + body.len());
        req.extend_from_slice(head.as_bytes());
        req.extend_from_slice(body);
        self.s.write_all(&req)?;
        // read headers
        let mut hdr_end;
        loop {
            hdr_end = find_hdr_end(&self.buf);
            if hdr_end.is_some() {
                break;
            }
            let mut tmp = [0u8; 16384];
            let n = self.s.read(&mut tmp)?;
            if n == 0 {
                return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof"));
            }
            self.buf.extend_from_slice(&tmp[..n]);
        }
        let he = hdr_end.unwrap();
        let head = String::from_utf8_lossy(&self.buf[..he]).to_string();
        let status: u16 = head.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
        let mut clen: Option<usize> = None;
        let mut chunked = false;
        for line in head.lines().skip(1) {
            let l = line.to_ascii_lowercase();
            if let Some(v) = l.strip_prefix("content-length:") {
                clen = v.trim().parse().ok();
            }
            if l.starts_with("transfer-encoding:") && l.contains("chunked") {
                chunked = true;
            }
        }
        let body_start = he + 4;
        if chunked {
            // rare (hyper sends content-length for full bodies); drain by reading chunks
            let mut out = Vec::new();
            let mut pos = body_start;
            loop {
                while find_crlf(&self.buf, pos).is_none() {
                    let mut tmp = [0u8; 16384];
                    let n = self.s.read(&mut tmp)?;
                    if n == 0 {
                        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof"));
                    }
                    self.buf.extend_from_slice(&tmp[..n]);
                }
                let e = find_crlf(&self.buf, pos).unwrap();
                let sz = usize::from_str_radix(String::from_utf8_lossy(&self.buf[pos..e]).trim(), 16).unwrap_or(0);
                let need = e + 2 + sz + 2;
                while self.buf.len() < need {
                    let mut tmp = [0u8; 16384];
                    let n = self.s.read(&mut tmp)?;
                    if n == 0 {
                        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof"));
                    }
                    self.buf.extend_from_slice(&tmp[..n]);
                }
                out.extend_from_slice(&self.buf[e + 2..e + 2 + sz]);
                pos = need;
                if sz == 0 {
                    self.buf.drain(..pos);
                    return Ok((status, out));
                }
            }
        }
        let clen = clen.unwrap_or(0);
        while self.buf.len() < body_start + clen {
            let mut tmp = [0u8; 16384];
            let n = self.s.read(&mut tmp)?;
            if n == 0 {
                return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof"));
            }
            self.buf.extend_from_slice(&tmp[..n]);
        }
        let out = self.buf[body_start..body_start + clen].to_vec();
        self.buf.drain(..body_start + clen);
        Ok((status, out))
    }
}

fn find_hdr_end(b: &[u8]) -> Option<usize> {
    b.windows(4).position(|w| w == b"\r\n\r\n")
}
fn find_crlf(b: &[u8], from: usize) -> Option<usize> {
    b[from..].windows(2).position(|w| w == b"\r\n").map(|i| i + from)
}

fn post_ref_v(p: (Uuid, Uuid)) -> Value {
    json!({"author_id": p.0, "post_id": p.1})
}

/// Build the request body of one action; returns None when there is nothing to do (no cursor to continue).
fn build(sh: &Shared, kind: Kind, r: &mut StdRng, seq: u64) -> Option<(Vec<u8>, Option<Follow>)> {
    let t = &sh.targets;
    let key = Uuid::from_u128(((seq as u128) << 64) | r.r#gen::<u64>() as u128);
    let mut follow: Option<Follow> = None;
    let (user, action, args, change): (Uuid, &str, Value, bool) = match kind {
        Kind::Feed => {
            let u = if r.gen_bool(0.8) || t.weighted.is_empty() {
                *t.users.choose(r).unwrap()
            } else {
                let total = t.weighted.last().unwrap().1;
                let x = r.gen_range(0.0..total);
                let i = t.weighted.partition_point(|(_, c)| *c <= x);
                t.weighted[i.min(t.weighted.len() - 1)].0
            };
            follow = Some(Follow::Cursor(u));
            (u, "read_feed", json!({}), false)
        }
        Kind::FeedNext => {
            let (u, cur) = sh.pools.cursors.lock().unwrap().pop_front()?;
            (u, "read_feed", json!({"cursor": cur}), false)
        }
        Kind::Post => {
            let (author, _) = *t.posts.choose(r).unwrap();
            let n: u32 = r.gen_range(0..1_000_000);
            follow = Some(Follow::Post(author));
            (author, "create_post", json!({"text": format!("bench post {n} by a user"), "media": null}), true)
        }
        Kind::Like => {
            if r.gen_bool(0.2) {
                let (user, post) = pop_random(&sh.pools.likes, r).unwrap_or_else(|| (*t.users.choose(r).unwrap(), *t.posts.choose(r).unwrap()));
                (user, "unlike", json!({"post": post_ref_v(post)}), true)
            } else {
                let post = if r.gen_bool(0.2) && !t.hot.is_empty() { *t.hot.choose(r).unwrap() } else { *t.posts.choose(r).unwrap() };
                let user = *t.users.choose(r).unwrap();
                follow = Some(Follow::Like(user, post));
                (user, "like", json!({"post": post_ref_v(post)}), true)
            }
        }
        Kind::Follow => {
            let pooled = if r.gen_bool(0.5) { pop_random(&sh.pools.follows, r) } else { None };
            if let Some((u, tg)) = pooled {
                (u, "unfollow", json!({"target": tg}), true)
            } else {
                let (u, tg) = (*t.users.choose(r).unwrap(), *t.users.choose(r).unwrap());
                follow = Some(Follow::Follow(u, tg));
                (u, "follow", json!({"target": tg}), true)
            }
        }
        Kind::Block => {
            let pooled = if r.gen_bool(0.5) { pop_random(&sh.pools.blocks, r) } else { None };
            if let Some((u, tg)) = pooled {
                (u, "unblock", json!({"target": tg}), true)
            } else {
                let (u, tg) = (*t.users.choose(r).unwrap(), *t.users.choose(r).unwrap());
                follow = Some(Follow::Block(u, tg));
                (u, "block", json!({"target": tg}), true)
            }
        }
        Kind::Comment => {
            let user = *t.users.choose(r).unwrap();
            let reply = r.gen_bool(0.2);
            let parent = if reply { pop_random(&sh.pools.comments, r) } else { None };
            match parent {
                Some((post, (id, top))) => {
                    follow = Some(Follow::Comment(post, top));
                    (user, "reply", json!({"post": post_ref_v(post), "parent": {"comment_id": id, "top_comment_id": top}, "text": "bench reply"}), true)
                }
                None => {
                    let post = *t.posts.choose(r).unwrap();
                    follow = Some(Follow::Comment(post, Uuid::nil()));
                    (user, "comment", json!({"post": post_ref_v(post), "text": "bench comment"}), true)
                }
            }
        }
        Kind::DeletePost => {
            let (author, post) = pop_random(&sh.pools.own_posts, r).unwrap_or_else(|| *t.posts.choose(r).unwrap());
            (author, "delete_post", json!({"post": post_ref_v((author, post))}), true)
        }
        Kind::ReadPost => {
            let p = *t.posts.choose(r).unwrap();
            (*t.users.choose(r).unwrap(), "read_post", json!({"post": post_ref_v(p)}), false)
        }
        Kind::AuthorPosts => {
            let (author, _) = *t.posts.choose(r).unwrap();
            (*t.users.choose(r).unwrap(), "read_author_posts", json!({"author_id": author}), false)
        }
    };
    let mut v = json!({"user": user, "action": action, "args": args, "deadline_ms": kind.deadline_ms()});
    if change {
        v["key"] = json!(key);
    }
    Some((serde_json::to_vec(&v).unwrap(), follow))
}

enum Follow {
    Cursor(Uuid),
    Post(Uuid),
    Like(Uuid, (Uuid, Uuid)),
    Follow(Uuid, Uuid),
    Block(Uuid, Uuid),
    Comment((Uuid, Uuid), Uuid),
}

fn after(sh: &Shared, f: Follow, res: &Value) {
    match f {
        Follow::Cursor(u) => {
            if let Some(c) = res["result"]["next_cursor"].as_str() {
                let mut q = sh.pools.cursors.lock().unwrap();
                q.push_back((u, c.to_string()));
                if q.len() > 4000 {
                    q.pop_front();
                }
            }
        }
        Follow::Post(author) => {
            if let Some(p) = res["result"]["post_id"].as_str().and_then(|s| Uuid::parse_str(s).ok()) {
                sh.pools.own_posts.lock().unwrap().push((author, p));
            }
        }
        Follow::Like(u, p) => sh.pools.likes.lock().unwrap().push((u, p)),
        Follow::Follow(u, t) => sh.pools.follows.lock().unwrap().push((u, t)),
        Follow::Block(u, t) => sh.pools.blocks.lock().unwrap().push((u, t)),
        Follow::Comment(post, top) => {
            if let Some(c) = res["result"]["comment_id"].as_str().and_then(|s| Uuid::parse_str(s).ok()) {
                let top = if top.is_nil() { c } else { top };
                let mut p = sh.pools.comments.lock().unwrap();
                if p.len() < 20000 {
                    p.push((post, (c, top)));
                }
            }
        }
    }
}

struct Job {
    kind: Kind,
    sched: Instant,
    seq: u64,
}

fn worker(sh: Arc<Shared>, url: String, rx: std::sync::mpsc::Receiver<Job>, busy: Arc<AtomicBool>, stop: Arc<AtomicBool>, t0: Instant, seed: u64) {
    let mut conn: Option<Conn> = Conn::connect(&url).ok();
    let mut r = StdRng::seed_from_u64(seed);
    while let Ok(job) = rx.recv() {
        if stop.load(Ordering::Relaxed) {
            busy.store(false, Ordering::Release);
            continue;
        }
        let dispatched = Instant::now();
        let late_us = dispatched.saturating_duration_since(job.sched).as_micros() as u32;
        let built = build(&sh, job.kind, &mut r, job.seq);
        let Some((body, follow)) = built else {
            busy.store(false, Ordering::Release);
            continue;
        };
        let deadline = Duration::from_millis(job.kind.deadline_ms() + 200);
        if conn.is_none() {
            conn = Conn::connect(&url).ok();
        }
        let mut outcome = 8u8;
        let mut partial = false;
        let mut incomplete = false;
        if let Some(c) = conn.as_mut() {
            match c.post(&body, deadline) {
                Ok((st, b)) => {
                    if st == 200 {
                        if let Ok(v) = serde_json::from_slice::<Value>(&b) {
                            let oc = v["outcome"].as_str().unwrap_or("other");
                            outcome = OUTCOMES.iter().position(|o| *o == oc).unwrap_or(8) as u8;
                            partial = v["result"]["partial"] == json!(true);
                            incomplete = v["result"]["incomplete"] == json!(true);
                            if oc == "ok" {
                                if let Some(f) = follow {
                                    after(&sh, f, &v);
                                }
                            }
                        }
                    }
                }
                Err(_) => {
                    conn = None;
                    outcome = 6; // no answer in time or connection failure: counted as timed_out
                    sh.deadline_misses.fetch_add(1, Ordering::Relaxed);
                }
            }
        } else {
            outcome = 5;
        }
        let done = Instant::now();
        let lat_us = done.saturating_duration_since(job.sched).as_micros().min(u32::MAX as u128) as u32;
        let sched_us = job.sched.saturating_duration_since(t0).as_micros() as u64;
        sh.recs.lock().unwrap().push(Rec { kind: job.kind.idx() as u8, sched_us, lat_us, late_us, outcome: outcome, partial, incomplete });
        busy.store(false, Ordering::Release);
    }
}

fn pct(v: &mut Vec<u32>, p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    let i = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[i.min(v.len() - 1)] as f64 / 1000.0
}

pub async fn run(api: Api, seconds: f64, mult: f64, warmup: f64, conns: usize, per_second: bool, seed: u64, windows: Vec<(String, f64, f64)>) -> i32 {
    // ---- targets
    let sample = match sample(&api, 3000, 4000).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("bench: cannot sample targets: {e}");
            return 1;
        }
    };
    if sample.posts.is_empty() || sample.users.is_empty() {
        eprintln!("bench: sample is empty");
        return 1;
    }
    let mut weighted = Vec::new();
    let mut acc = 0.0;
    for &u in sample.users.iter().take(400) {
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
    let mut liked: Vec<(i64, (Uuid, Uuid))> = Vec::new();
    for &p in sample.posts.iter().take(1500) {
        let a = api.act(Some(sample.users[0]), "read_post", json!({"post": post_ref(p.0, p.1)})).await;
        if a.ok() {
            liked.push((a.result["post"]["like_count"].as_i64().unwrap_or(0), p));
        }
    }
    liked.sort_by(|a, b| b.0.cmp(&a.0));
    let hot: Vec<(Uuid, Uuid)> = liked.iter().take(100).map(|x| x.1).collect();
    eprintln!("bench: {} users, {} posts, {} weighted, {} hot (top like count {})", sample.users.len(), sample.posts.len(), weighted.len(), hot.len(), liked.first().map(|x| x.0).unwrap_or(0));

    let sh = Arc::new(Shared {
        targets: Targets { users: sample.users, weighted, posts: sample.posts, hot },
        pools: Pools {
            cursors: Mutex::new(VecDeque::new()),
            likes: Mutex::new(Vec::new()),
            follows: Mutex::new(Vec::new()),
            blocks: Mutex::new(Vec::new()),
            comments: Mutex::new(Vec::new()),
            own_posts: Mutex::new(Vec::new()),
        },
        recs: Mutex::new(Vec::with_capacity(1 << 20)),
        deadline_misses: AtomicU64::new(0),
    });

    // ---- schedule: Poisson arrivals per kind over [0, warmup + seconds)
    let total_s = warmup + seconds;
    let mut r = StdRng::seed_from_u64(seed);
    let mut sched: Vec<(f64, Kind)> = Vec::new();
    for k in KINDS {
        let rate = k.rate() * mult;
        let mut t = 0.0f64;
        loop {
            let u: f64 = r.r#gen::<f64>().max(1e-12);
            t += -u.ln() / rate;
            if t >= total_s {
                break;
            }
            sched.push((t, k));
        }
    }
    sched.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    eprintln!("bench: {} actions scheduled over {total_s:.0} s ({:.0}/s) at {mult}x, {conns} connections", sched.len(), sched.len() as f64 / total_s);

    // ---- workers
    let url = api.driver.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Instant::now() + Duration::from_millis(300);
    // tests/faultbench.sh waits for this line: the schedule starts 300 ms later, measurement after the warm-up
    println!("bench: go (schedule starts in 300 ms, measurement window opens {warmup:.0} s later)");
    {
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
    }
    let mut txs = Vec::new();
    let mut busys = Vec::new();
    let mut handles = Vec::new();
    for i in 0..conns {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Job>(1);
        let busy = Arc::new(AtomicBool::new(false));
        let (sh2, url2, busy2, stop2) = (sh.clone(), url.clone(), busy.clone(), stop.clone());
        handles.push(std::thread::spawn(move || worker(sh2, url2, rx, busy2, stop2, t0, seed ^ (i as u64 * 7919))));
        txs.push(tx);
        busys.push(busy);
    }
    // ---- the scheduler (busy polling)
    let sh2 = sh.clone();
    let stop2 = stop.clone();
    let scheduler = std::thread::spawn(move || {
        let mut rr = 0usize;
        let mut queued_max = 0usize;
        let mut no_worker = 0u64;
        for (i, (t, k)) in sched.iter().enumerate() {
            let at = t0 + Duration::from_secs_f64(*t);
            while Instant::now() < at {
                std::hint::spin_loop();
            }
            // find a free worker
            let mut tries = 0usize;
            loop {
                let w = (rr + tries) % conns;
                if !busys[w].load(Ordering::Acquire) {
                    busys[w].store(true, Ordering::Release);
                    let _ = txs[w].send(Job { kind: *k, sched: at, seq: i as u64 });
                    rr = w + 1;
                    break;
                }
                tries += 1;
                if tries >= conns {
                    no_worker += 1;
                    tries = 0;
                    std::hint::spin_loop();
                }
            }
            queued_max = queued_max.max(tries);
            if stop2.load(Ordering::Relaxed) {
                break;
            }
        }
        let _ = sh2;
        (queued_max, no_worker, txs)
    });
    let (_queued_max, no_worker, txs) = scheduler.join().expect("the scheduler thread panicked");
    // let the last answers arrive
    std::thread::sleep(Duration::from_millis(1500));
    stop.store(true, Ordering::Relaxed);
    drop(txs);
    for h in handles {
        let _ = h.join();
    }

    // ---- report
    let recs = sh.recs.lock().unwrap();
    let win_lo = (warmup * 1e6) as u64;
    let win_hi = (total_s * 1e6) as u64;
    println!("bench: {mult}x, warm-up {warmup:.0} s, measurement {seconds:.0} s; {} actions recorded, {} with no free connection at dispatch", recs.len(), no_worker);
    println!("{:<16} {:>7} {:>7} {:>6} {:>6} {:>6} {:>6} {:>5} {:>8} {:>8} {:>8} {:>8}", "kind", "n", "ok", "ovl", "unav", "tmo", "other", "p/i", "p50", "p95", "p99", "max");
    let mut tot_err = 0u64;
    let mut tot = 0u64;
    for k in KINDS {
        let mut lats: Vec<u32> = Vec::new();
        let mut n = 0u64;
        let mut counts = [0u64; 9];
        let (mut pi, mut maxl) = (0u64, 0u32);
        for x in recs.iter() {
            if x.kind as usize != k.idx() || x.sched_us < win_lo || x.sched_us >= win_hi {
                continue;
            }
            n += 1;
            counts[x.outcome as usize] += 1;
            lats.push(x.lat_us);
            maxl = maxl.max(x.lat_us);
            if x.partial || x.incomplete {
                pi += 1;
            }
        }
        if n == 0 {
            continue;
        }
        let other = counts[1] + counts[2] + counts[3] + counts[7] + counts[8];
        let err = counts[4] + counts[5] + counts[6];
        tot_err += err;
        tot += n;
        println!(
            "{:<16} {:>7} {:>7} {:>6} {:>6} {:>6} {:>6} {:>5} {:>8.3} {:>8.3} {:>8.3} {:>8.3}",
            k.name(),
            n,
            counts[0],
            counts[4],
            counts[5],
            counts[6],
            other,
            pi,
            pct(&mut lats, 0.50),
            pct(&mut lats, 0.95),
            pct(&mut lats, 0.99),
            maxl as f64 / 1000.0
        );
    }
    let mut late: Vec<u32> = recs.iter().filter(|x| x.sched_us >= win_lo && x.sched_us < win_hi).map(|x| x.late_us).collect();
    let late_p95 = pct(&mut late, 0.95);
    let late_max = late.iter().copied().max().unwrap_or(0) as f64 / 1000.0;
    // seconds in which more than 5% of the actions were dispatched late by > 2 ms
    let nsec = seconds.ceil() as usize;
    let mut per = vec![(0u64, 0u64); nsec];
    for x in recs.iter() {
        if x.sched_us < win_lo || x.sched_us >= win_hi {
            continue;
        }
        let s = ((x.sched_us - win_lo) / 1_000_000) as usize;
        if s < nsec {
            per[s].0 += 1;
            if x.late_us > 2000 {
                per[s].1 += 1;
            }
        }
    }
    let late_secs = per.iter().filter(|(n, l)| *n > 0 && (*l as f64) > 0.05 * (*n as f64)).count();
    println!(
        "errors: {tot_err} of {tot} ({:.3}%); dispatch lateness p95 {late_p95:.3} ms, max {late_max:.3} ms; seconds with >5% late dispatch (>2 ms): {late_secs} of {nsec}",
        100.0 * tot_err as f64 / tot.max(1) as f64
    );
    if per_second {
        println!("{:>4} {:>6} {:>5} {:>5} {:>5} {:>5} {:>9} {:>9} {:>9}", "sec", "n", "err", "ovl", "unav", "tmo", "read_p95", "read_p99", "chg_p95");
        for s in 0..nsec {
            let lo = win_lo + s as u64 * 1_000_000;
            let hi = lo + 1_000_000;
            let mut rl: Vec<u32> = Vec::new();
            let mut cl: Vec<u32> = Vec::new();
            let (mut n, mut e, mut o, mut u, mut t) = (0u64, 0u64, 0u64, 0u64, 0u64);
            for x in recs.iter() {
                if x.sched_us < lo || x.sched_us >= hi {
                    continue;
                }
                n += 1;
                match x.outcome {
                    4 => {
                        o += 1;
                        e += 1
                    }
                    5 => {
                        u += 1;
                        e += 1
                    }
                    6 => {
                        t += 1;
                        e += 1
                    }
                    _ => {}
                }
                if KINDS[x.kind as usize].is_read() {
                    rl.push(x.lat_us);
                } else {
                    cl.push(x.lat_us);
                }
            }
            println!("{:>4} {:>6} {:>5} {:>5} {:>5} {:>5} {:>9.3} {:>9.3} {:>9.3}", s, n, e, o, u, t, pct(&mut rl, 0.95), pct(&mut rl, 0.99), pct(&mut cl, 0.95));
        }
    }
    if !windows.is_empty() {
        println!("---- windows (seconds of the measurement; errors = overloaded + unavailable + timed_out; latencies in ms from the scheduled time)");
        println!(
            "{:<18} {:>6} {:>7} {:>6} {:>7} {:>6} {:>6} {:>6} {:>9} {:>9} {:>9} {:>9} {:>9} {:>9} {:>9}",
            "window", "from", "to", "n", "err", "err%", "unav", "tmo", "read_p95", "read_p99", "feed_p95", "feedn_p95", "rpost_p95", "author_p95", "chg_p95"
        );
        for (name, from, to) in &windows {
            let lo = win_lo + (from * 1e6) as u64;
            let hi = win_lo + (to * 1e6) as u64;
            let mut by_kind: Vec<Vec<u32>> = vec![Vec::new(); KINDS.len()];
            let mut rl: Vec<u32> = Vec::new();
            let mut cl: Vec<u32> = Vec::new();
            let (mut n, mut e, mut u, mut t) = (0u64, 0u64, 0u64, 0u64);
            for x in recs.iter() {
                if x.sched_us < lo || x.sched_us >= hi {
                    continue;
                }
                n += 1;
                match x.outcome {
                    4 => e += 1,
                    5 => {
                        u += 1;
                        e += 1
                    }
                    6 => {
                        t += 1;
                        e += 1
                    }
                    _ => {}
                }
                by_kind[x.kind as usize].push(x.lat_us);
                if KINDS[x.kind as usize].is_read() {
                    rl.push(x.lat_us);
                } else {
                    cl.push(x.lat_us);
                }
            }
            let mut p = |k: Kind| pct(&mut by_kind[k.idx()], 0.95);
            let (fp, fnp, pp, ap) = (p(Kind::Feed), p(Kind::FeedNext), p(Kind::ReadPost), p(Kind::AuthorPosts));
            println!(
                "{:<18} {:>6.1} {:>7.1} {:>6} {:>7} {:>5.2}% {:>6} {:>6} {:>9.3} {:>9.3} {:>9.3} {:>9.3} {:>9.3} {:>9.3} {:>9.3}",
                name,
                from,
                to,
                n,
                e,
                100.0 * e as f64 / n.max(1) as f64,
                u,
                t,
                pct(&mut rl, 0.95),
                pct(&mut rl, 0.99),
                fp,
                fnp,
                pp,
                ap,
                pct(&mut cl, 0.95)
            );
        }
        println!("(rpost_p95 is read_post)");
    }
    0
}
