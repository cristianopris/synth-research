//! Stage 5 fault phases for the fault-tolerance model (README "Fault-tolerance model").
//!
//! Each phase is run by `tests/acceptance/fault-matrix.sh` through `admin fault-probe`,
//! around a failure the script injects (a killed or paused database, a killed pooler or
//! API, a bucket move). Every phase checks the statuses the model requires, checks that no
//! returned feed item is forbidden (each one against authority read directly from healthy
//! owners), checks that requests not needing the failed part succeed, and writes its
//! evidence to /results/fault-<phase>-*.json. A phase that finds a violation fails.
use crate::common::{AnyError, Config, pair_bucket, user_bucket};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

const PLAN: &str = "/results/fault-plan.json";

#[derive(Serialize, Deserialize, Clone)]
struct Plan {
    /// USER and PAIR bucket -> owning shard, when the plan was made.
    user_owner: Vec<usize>,
    pair_owner: Vec<usize>,
    /// Viewers by shard, and the shards each viewer's feed depends on (owners of its
    /// followees' USER buckets and of its viewer-followee PAIR buckets).
    viewers: Vec<(Uuid, usize)>,
    deps: HashMap<Uuid, Vec<usize>>,
    /// Recent LIVE posts by shard: (author, post, shard).
    posts: Vec<(Uuid, Uuid, usize)>,
    /// ACTIVE authors that may post, by shard.
    authors: Vec<(Uuid, usize)>,
}
fn tokens() -> Result<HashMap<Uuid, String>, AnyError> {
    let auth: HashMap<String, Uuid> =
        serde_json::from_slice(&fs::read("/secrets/auth-tokens.json")?)?;
    Ok(auth.into_iter().map(|(t, u)| (u, t)).collect())
}
fn load_plan() -> Result<Plan, AnyError> {
    Ok(serde_json::from_slice(&fs::read(PLAN)?)?)
}
fn write(name: &str, v: &Value) -> Result<(), AnyError> {
    fs::write(format!("/results/fault-{name}.json"), serde_json::to_vec_pretty(v)?)?;
    Ok(())
}

/// Builds the plan from the current data: 12 viewers and 12 recent posts per shard.
pub fn prepare(c: &Config) -> Result<(), AnyError> {
    let toks = tokens()?;
    let mut user_owner = vec![0usize; 256];
    let mut pair_owner = vec![0usize; 256];
    for r in c.control()?.query(
        "SELECT namespace,bucket,shard_id FROM ownership WHERE state='ACTIVE'",
        &[],
    )? {
        let ns: String = r.get(0);
        let b: i16 = r.get(1);
        let s: i16 = r.get(2);
        if ns == "USER" {
            user_owner[b as usize] = s as usize;
        } else if ns == "PAIR" {
            pair_owner[b as usize] = s as usize;
        }
    }
    let mut viewers = vec![];
    let mut deps = HashMap::new();
    let mut posts = vec![];
    let mut authors = vec![];
    for shard in 0..4 {
        let mut db = c.shard(shard)?;
        let mut picked = 0;
        for r in db.query(
            "SELECT u.id FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE' WHERE u.state='ACTIVE' AND u.active_followees BETWEEN 5 AND 200 ORDER BY u.id LIMIT 200",
            &[],
        )? {
            let v: Uuid = r.get(0);
            if !toks.contains_key(&v) {
                continue;
            }
            let follows: Vec<Uuid> = db
                .query(
                    "SELECT followee_id FROM follows WHERE follower_id=$1 AND active",
                    &[&v],
                )?
                .iter()
                .map(|r| r.get(0))
                .collect();
            let mut d: HashSet<usize> = HashSet::from([shard]);
            for f in &follows {
                d.insert(user_owner[user_bucket(*f) as usize]);
                d.insert(pair_owner[pair_bucket(v, *f) as usize]);
            }
            let mut d: Vec<usize> = d.into_iter().collect();
            d.sort();
            deps.insert(v, d);
            viewers.push((v, shard));
            picked += 1;
            if picked == 12 {
                break;
            }
        }
        for r in db.query(
            "SELECT p.author_id,p.post_id FROM posts p JOIN users u ON u.id=p.author_id AND u.state='ACTIVE' JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(p.author_id) AND f.state='ACTIVE' WHERE p.state='LIVE' ORDER BY p.post_id DESC LIMIT 12",
            &[],
        )? {
            posts.push((r.get(0), r.get(1), shard));
        }
        for r in db.query(
            "SELECT u.id FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE' WHERE u.state='ACTIVE' AND u.feed_mode='PUSH' ORDER BY u.id DESC LIMIT 50",
            &[],
        )? {
            let a: Uuid = r.get(0);
            if toks.contains_key(&a) && authors.iter().filter(|(_, s)| *s == shard).count() < 6 {
                authors.push((a, shard));
            }
        }
    }
    let plan = Plan {
        user_owner,
        pair_owner,
        viewers,
        deps,
        posts,
        authors,
    };
    fs::write(PLAN, serde_json::to_vec_pretty(&plan)?)?;
    println!(
        "fault plan: {} viewers, {} posts, {} authors",
        plan.viewers.len(),
        plan.posts.len(),
        plan.authors.len()
    );
    Ok(())
}

/// What the injected failure is, for the expected statuses.
#[derive(Clone, Copy, PartialEq)]
enum Down {
    None,
    Killed(usize),
    Paused(usize),
}
impl Down {
    fn shard(self) -> Option<usize> {
        match self {
            Down::Killed(s) | Down::Paused(s) => Some(s),
            Down::None => None,
        }
    }
}
#[derive(Default)]
struct Report {
    /// (operation, outcome) -> count; outcome is "expected <status>" or "UNEXPECTED <status>".
    counts: BTreeMap<String, u64>,
    latencies: BTreeMap<String, Vec<f64>>,
    violations: Vec<String>,
    /// (viewer, author, post) shown in a 200 feed page, verified afterwards.
    shown: Vec<(Uuid, Uuid, Uuid)>,
    degraded_pages: u64,
    pages: u64,
    continuations: u64,
}
struct Load {
    plan: Plan,
    tokens: HashMap<Uuid, String>,
    client: reqwest::Client,
    base: String,
    down: Down,
    report: Mutex<Report>,
    posts_left: Mutex<u32>,
}
fn client() -> Result<reqwest::Client, AnyError> {
    Ok(reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(&fs::read(
            "/secrets/ca.crt",
        )?)?)
        .timeout(Duration::from_secs(6))
        .build()?)
}
fn base() -> String {
    std::env::var("API_BASE_URL").unwrap_or_else(|_| "https://api:8443".into())
}
async fn send(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    method: &str,
    path: &str,
    body: Option<Value>,
    key: Option<Uuid>,
) -> (u16, Value, f64) {
    let began = Instant::now();
    let mut r = client
        .request(method.parse().unwrap(), format!("{base}{path}"))
        .bearer_auth(token);
    if let Some(b) = body {
        r = r.json(&b);
    }
    if let Some(k) = key {
        r = r.header("Idempotency-Key", k.to_string());
    }
    match r.send().await {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let v = resp.json::<Value>().await.unwrap_or(Value::Null);
            (status, v, began.elapsed().as_secs_f64() * 1000.)
        }
        Err(_) => (0, Value::Null, began.elapsed().as_secs_f64() * 1000.),
    }
}
impl Load {
    fn needs_down(&self, shards: &[usize]) -> bool {
        self.down.shard().is_some_and(|d| shards.contains(&d))
    }
    fn expect(&self, needs: bool, ok: u16) -> Vec<u16> {
        match (needs, self.down) {
            (false, _) => vec![ok],
            (true, Down::Paused(_)) => vec![503, 504],
            (true, _) => vec![503],
        }
    }
    fn record(&self, op: &str, status: u16, allowed: &[u16], ms: f64) {
        let mut r = self.report.lock().unwrap();
        let outcome = if allowed.contains(&status) {
            format!("{op} expected {status}")
        } else {
            r.violations
                .push(format!("{op}: status {status}, expected one of {allowed:?}"));
            format!("{op} UNEXPECTED {status}")
        };
        *r.counts.entry(outcome).or_default() += 1;
        r.latencies
            .entry(format!("{op} {status}"))
            .or_default()
            .push(ms);
    }
    fn page_checks(&self, viewer: Uuid, page: &Value, label: &str) -> Vec<Uuid> {
        let mut ids = vec![];
        let mut r = self.report.lock().unwrap();
        r.pages += 1;
        let degraded = page["degraded"].as_bool();
        if degraded.is_none() {
            r.violations.push(format!("{label}: page without boolean degraded"));
        }
        if degraded == Some(true) {
            r.degraded_pages += 1;
        }
        let depends = self.plan.deps.get(&viewer).is_some_and(|d| {
            self.down.shard().is_some_and(|x| d.contains(&x))
        });
        if depends && degraded != Some(true) {
            r.violations.push(format!(
                "{label}: viewer {viewer} depends on the failed shard but the page is not degraded"
            ));
        }
        if !depends && degraded == Some(true) {
            r.violations.push(format!(
                "{label}: viewer {viewer} does not depend on any failed shard but the page is degraded"
            ));
        }
        for item in page["items"].as_array().cloned().unwrap_or_default() {
            let (Some(a), Some(p)) = (
                item["author_id"].as_str().and_then(|s| s.parse::<Uuid>().ok()),
                item["post_id"].as_str().and_then(|s| s.parse::<Uuid>().ok()),
            ) else {
                r.violations.push(format!("{label}: malformed item"));
                continue;
            };
            if let Some(x) = self.down.shard() {
                if self.plan.user_owner[user_bucket(a) as usize] == x {
                    r.violations
                        .push(format!("{label}: item {p} owned by the failed shard {x}"));
                }
                if a != viewer && self.plan.pair_owner[pair_bucket(viewer, a) as usize] == x {
                    r.violations.push(format!(
                        "{label}: item {p} whose block pair is owned by the failed shard {x}"
                    ));
                }
            }
            r.shown.push((viewer, a, p));
            ids.push(p);
        }
        ids
    }
    async fn feed(&self, viewer: Uuid, shard: usize) {
        let token = &self.tokens[&viewer];
        let needs = self.down.shard() == Some(shard);
        let (status, page, ms) =
            send(&self.client, &self.base, token, "GET", "/feed?limit=50", None, None).await;
        self.record("feed", status, &self.expect(needs, 200), ms);
        if status != 200 {
            return;
        }
        let first = self.page_checks(viewer, &page, "feed");
        if first.windows(2).any(|w| w[0] <= w[1]) {
            self.report
                .lock()
                .unwrap()
                .violations
                .push(format!("feed: page for {viewer} not in descending post order"));
        }
        let Some(cursor) = page["next_cursor"].as_str() else {
            return;
        };
        let (status, next, ms) = send(
            &self.client,
            &self.base,
            token,
            "GET",
            &format!("/feed?limit=50&cursor={cursor}"),
            None,
            None,
        )
        .await;
        self.record("continuation", status, &self.expect(needs, 200), ms);
        if status != 200 {
            return;
        }
        let second = self.page_checks(viewer, &next, "continuation");
        let mut r = self.report.lock().unwrap();
        r.continuations += 1;
        let min_first = first.iter().min();
        if second.windows(2).any(|w| w[0] <= w[1])
            || second.iter().any(|p| first.contains(p))
            || second
                .iter()
                .max()
                .zip(min_first)
                .is_some_and(|(a, b)| a >= b)
        {
            r.violations.push(format!(
                "continuation for {viewer}: duplicate or out-of-order items across pages"
            ));
        }
    }
    async fn like(&self, actor: (Uuid, usize), post: (Uuid, Uuid, usize)) {
        let pair = self.plan.pair_owner[pair_bucket(actor.0, post.0) as usize];
        let needs = self.needs_down(&[actor.1, post.2, pair]);
        let (status, _, ms) = send(
            &self.client,
            &self.base,
            &self.tokens[&actor.0],
            "PUT",
            &format!("/posts/{}/{}/like", post.0, post.1),
            Some(json!({"active":true})),
            Some(Uuid::now_v7()),
        )
        .await;
        // A like of a post the actor cannot see is 404 (a block in the fixture): fine.
        let mut allowed = self.expect(needs, 200);
        if !needs {
            allowed.push(404);
        }
        self.record("like", status, &allowed, ms);
    }
    async fn direct(&self, viewer: (Uuid, usize), post: (Uuid, Uuid, usize)) {
        let pair = self.plan.pair_owner[pair_bucket(viewer.0, post.0) as usize];
        let needs = self.needs_down(&[viewer.1, post.2, pair]);
        let (status, _, ms) = send(
            &self.client,
            &self.base,
            &self.tokens[&viewer.0],
            "GET",
            &format!("/posts/{}/{}", post.0, post.1),
            None,
            None,
        )
        .await;
        let mut allowed = self.expect(needs, 200);
        if !needs {
            allowed.push(404);
        }
        self.record("direct", status, &allowed, ms);
    }
    async fn post(&self, author: (Uuid, usize)) {
        {
            let mut left = self.posts_left.lock().unwrap();
            if *left == 0 {
                return;
            }
            *left -= 1;
        }
        let needs = self.needs_down(&[author.1]);
        let (status, _, ms) = send(
            &self.client,
            &self.base,
            &self.tokens[&author.0],
            "POST",
            "/posts",
            Some(json!({"body":"fault model load post"})),
            Some(Uuid::now_v7()),
        )
        .await;
        self.record("post", status, &self.expect(needs, 201), ms);
    }
}
async fn run_load(load: Arc<Load>, seconds: f64) {
    let end = Instant::now() + Duration::from_secs_f64(seconds);
    let mut tasks = tokio::task::JoinSet::new();
    for worker in 0..8usize {
        let load = load.clone();
        tasks.spawn(async move {
            let mut i = worker;
            let p = &load.plan;
            while Instant::now() < end {
                let v = p.viewers[i % p.viewers.len()];
                let post = p.posts[(i * 7 + 3) % p.posts.len()];
                let author = p.authors[(i * 5 + 1) % p.authors.len()];
                match i % 6 {
                    0 | 1 | 2 => load.feed(v.0, v.1).await,
                    3 => load.like(v, post).await,
                    4 => load.direct(v, post).await,
                    _ => load.post(author).await,
                }
                i += 8;
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}
/// Every (viewer, author, post) shown is checked against the owners' current authority:
/// post LIVE, author ACTIVE, viewer follows author (or is the author), pair not blocked.
fn verify_shown(c: &Config, plan: &Plan, shown: &[(Uuid, Uuid, Uuid)], skip: Option<usize>) -> Result<Vec<String>, AnyError> {
    let mut violations = vec![];
    let unique: HashSet<&(Uuid, Uuid, Uuid)> = shown.iter().collect();
    let mut dbs: HashMap<usize, postgres::Client> = HashMap::new();
    for s in 0..4 {
        if Some(s) != skip {
            dbs.insert(s, c.shard(s)?);
        }
    }
    for (v, a, p) in unique {
        let ao = plan.user_owner[user_bucket(*a) as usize];
        let vo = plan.user_owner[user_bucket(*v) as usize];
        let po = plan.pair_owner[pair_bucket(*v, *a) as usize];
        // The viewer's own posts need no block pair.
        let mut needed = vec![ao, vo];
        if a != v {
            needed.push(po);
        }
        if needed.iter().any(|s| !dbs.contains_key(s)) {
            violations.push(format!("item {p} for {v} needs the failed shard"));
            continue;
        }
        let live: bool = dbs.get_mut(&ao).unwrap().query_one(
            "SELECT EXISTS(SELECT 1 FROM posts p JOIN users u ON u.id=p.author_id AND u.state='ACTIVE' WHERE p.author_id=$1 AND p.post_id=$2 AND p.state='LIVE')",
            &[a, p],
        )?.get(0);
        if !live {
            violations.push(format!("item {p}: not LIVE or author not ACTIVE"));
        }
        if a != v {
            let follows: bool = dbs.get_mut(&vo).unwrap().query_one(
                "SELECT EXISTS(SELECT 1 FROM follows WHERE follower_id=$1 AND followee_id=$2 AND active)",
                &[v, a],
            )?.get(0);
            if !follows {
                violations.push(format!("item {p}: {v} does not follow {a}"));
            }
            let (lo, hi) = if v < a { (v, a) } else { (a, v) };
            let blocked: bool = dbs.get_mut(&po).unwrap().query_one(
                "SELECT EXISTS(SELECT 1 FROM blocks WHERE lo_id=$1 AND hi_id=$2 AND (lo_blocks_hi OR hi_blocks_lo))",
                &[lo, hi],
            )?.get(0);
            if blocked {
                violations.push(format!("item {p}: pair {v}/{a} is blocked"));
            }
        }
    }
    Ok(violations)
}
fn percentile(v: &mut [f64], q: f64) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    Some(v[((v.len() as f64 - 1.) * q).round() as usize])
}
/// Load under an injected failure and judge it.
pub fn under_failure(c: &Config, name: &str, down_desc: &str, seconds: f64) -> Result<(), AnyError> {
    let plan = load_plan()?;
    let down = match down_desc.split_once(':') {
        Some(("killed", s)) => Down::Killed(s.parse()?),
        Some(("paused", s)) => Down::Paused(s.parse()?),
        _ => Down::None,
    };
    let load = Arc::new(Load {
        plan: plan.clone(),
        tokens: tokens()?,
        client: client()?,
        base: base(),
        down,
        report: Mutex::new(Report::default()),
        posts_left: Mutex::new(12),
    });
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let started = chrono::Utc::now();
    rt.block_on(run_load(load.clone(), seconds));
    let mut report = std::mem::take(&mut *load.report.lock().unwrap());
    let skip = match down {
        Down::Killed(s) | Down::Paused(s) => Some(s),
        Down::None => None,
    };
    // A paused database still accepts connections that then hang: verification reads
    // only the healthy ones in both cases.
    let more = verify_shown(c, &plan, &report.shown, skip)?;
    report.violations.extend(more);
    let p95: BTreeMap<String, Option<f64>> = report
        .latencies
        .iter_mut()
        .map(|(k, v)| (k.clone(), percentile(v, 0.95)))
        .collect();
    let pass = report.violations.is_empty() && report.pages > 0;
    let evidence = json!({"phase":name,"failure":down_desc,"started":started,"seconds":seconds,"pass":pass,
        "counts":report.counts,"p95_ms":p95,"pages":report.pages,"degraded_pages":report.degraded_pages,
        "continuations":report.continuations,"items_verified":report.shown.len(),
        "violations":report.violations.iter().take(50).collect::<Vec<_>>(),"violation_count":report.violations.len()});
    write(name, &evidence)?;
    println!("{evidence}");
    if !pass {
        return Err(format!("fault phase {name} failed: {} violations", report.violations.len()).into());
    }
    Ok(())
}

/// Waits until every journaled event has been received and applied everywhere and no job
/// is pending (without fencing admission).
fn converge(c: &Config, limit: Duration) -> Result<(), AnyError> {
    let end = Instant::now() + limit;
    loop {
        let mut targets = vec![];
        let mut ok = true;
        for s in 0..4 {
            let mut db = c.shard(s)?;
            let row = db.query_one("SELECT c.next_offset-1, c.incarnation, (SELECT count(*) FROM outbox o WHERE NOT EXISTS(SELECT 1 FROM journal_events j WHERE j.event_id=o.event_id)), (SELECT count(*) FROM jobs WHERE status<>'DONE') FROM capture_state c", &[])?;
            let unjournalled: i64 = row.get(2);
            let jobs: i64 = row.get(3);
            ok &= unjournalled == 0 && jobs == 0;
            targets.push((s as i16, row.get::<_, Uuid>(1), row.get::<_, i64>(0)));
        }
        for d in 0..4 {
            let mut db = c.shard(d)?;
            for (s, inc, off) in &targets {
                let done: bool = db.query_opt(
                    "SELECT received_through>=$3 AND feed_applied_through>=$3 AND counter_applied_through>=$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2",
                    &[s, inc, off],
                )?.is_some_and(|r| r.get(0));
                ok &= done;
            }
        }
        if ok {
            return Ok(());
        }
        if Instant::now() > end {
            return Err("derived state did not converge in time".into());
        }
        thread::sleep(Duration::from_millis(250));
    }
}
/// The first page a viewer should see, computed from authority on the owners: LIVE posts
/// of ACTIVE followed (or own) authors in the window, minus blocked pairs, newest first.
fn expected_page(c: &Config, plan: &Plan, v: Uuid, ws: chrono::DateTime<chrono::Utc>, up: Uuid, limit: i64) -> Result<Vec<Uuid>, AnyError> {
    let vo = plan.user_owner[user_bucket(v) as usize];
    let follows: Vec<Uuid> = c
        .shard(vo)?
        .query("SELECT followee_id FROM follows WHERE follower_id=$1 AND active", &[&v])?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let mut blocked = HashSet::new();
    let mut by_pair: HashMap<usize, (Vec<Uuid>, Vec<Uuid>)> = HashMap::new();
    for f in &follows {
        let e = by_pair
            .entry(plan.pair_owner[pair_bucket(v, *f) as usize])
            .or_default();
        e.0.push(v.min(*f));
        e.1.push(v.max(*f));
    }
    for (s, (lo, hi)) in by_pair {
        for r in c.shard(s)?.query(
            "SELECT b.lo_id,b.hi_id FROM unnest($1::uuid[],$2::uuid[]) x(lo,hi) JOIN blocks b ON b.lo_id=x.lo AND b.hi_id=x.hi WHERE b.lo_blocks_hi OR b.hi_blocks_lo",
            &[&lo, &hi],
        )? {
            let (a, b): (Uuid, Uuid) = (r.get(0), r.get(1));
            blocked.insert(if a == v { b } else { a });
        }
    }
    let mut by_owner: HashMap<usize, Vec<Uuid>> = HashMap::new();
    for a in follows.iter().filter(|f| !blocked.contains(*f)).chain(std::iter::once(&v)) {
        by_owner
            .entry(plan.user_owner[user_bucket(*a) as usize])
            .or_default()
            .push(*a);
    }
    let mut all = vec![];
    for (s, authors) in by_owner {
        for r in c.shard(s)?.query(
            "SELECT p.post_id FROM posts p JOIN users u ON u.id=p.author_id AND u.state='ACTIVE' WHERE p.author_id=ANY($1) AND p.state='LIVE' AND p.post_ts >= $2 AND p.post_id <= $3 ORDER BY p.post_id DESC LIMIT $4",
            &[&authors, &ws, &up, &limit],
        )? {
            all.push(r.get::<_, Uuid>(0));
        }
    }
    all.sort();
    all.reverse();
    all.truncate(limit as usize);
    Ok(all)
}
/// After a failed part returns: requests succeed again, pages are not degraded, and every
/// sampled viewer's first page equals the authority-derived page (omitted posts are back).
pub fn recover(c: &Config, name: &str) -> Result<(), AnyError> {
    let plan = load_plan()?;
    let toks = tokens()?;
    let client = client()?;
    let base = base();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let end = Instant::now() + Duration::from_secs(90);
    // Every viewer's feed answers again (the API's breaker closes on a trial call).
    for (v, _) in &plan.viewers {
        loop {
            let (s, _, _) = rt.block_on(send(&client, &base, &toks[v], "GET", "/feed?limit=1", None, None));
            if s == 200 {
                break;
            }
            if Instant::now() > end {
                return Err(format!("{name}: feed for {v} still {s} after recovery").into());
            }
            thread::sleep(Duration::from_millis(250));
        }
    }
    converge(c, Duration::from_secs(120))?;
    let mut checked = 0;
    let mut violations = vec![];
    for (v, _) in &plan.viewers {
        let (s, page, _) = rt.block_on(send(&client, &base, &toks[v], "GET", "/feed?limit=50", None, None));
        if s != 200 {
            violations.push(format!("{v}: status {s}"));
            continue;
        }
        if page["degraded"] != json!(false) {
            violations.push(format!("{v}: page still degraded after recovery"));
        }
        if page["partial"] == json!(true) {
            continue;
        }
        let ws: chrono::DateTime<chrono::Utc> = page["window_start"].as_str().ok_or("window")?.parse()?;
        let up: Uuid = page["upper_id"].as_str().ok_or("upper")?.parse()?;
        let got: Vec<Uuid> = page["items"]
            .as_array()
            .ok_or("items")?
            .iter()
            .filter_map(|i| i["post_id"].as_str().and_then(|s| s.parse().ok()))
            .collect();
        let want = expected_page(c, &plan, *v, ws, up, 50)?;
        if got != want {
            violations.push(format!(
                "{v}: page differs from authority ({} items, expected {})",
                got.len(),
                want.len()
            ));
        }
        checked += 1;
    }
    let pass = violations.is_empty();
    let evidence = json!({"phase":name,"pass":pass,"viewers_compared":checked,"violations":violations});
    write(name, &evidence)?;
    println!("{evidence}");
    if !pass {
        return Err(format!("{name} failed").into());
    }
    Ok(())
}

/// Registrations need `control`: with it down they fail with 503, with it back they work.
pub fn registration(name: &str, expect_ok: bool) -> Result<(), AnyError> {
    let plan = load_plan()?;
    let toks = tokens()?;
    let client = client()?;
    let base = base();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let actor = plan.viewers[0].0;
    let end = Instant::now() + Duration::from_secs(if expect_ok { 60 } else { 5 });
    let handle = format!("fault_{}", &Uuid::now_v7().simple().to_string()[20..]);
    let key = Uuid::now_v7();
    let mut statuses = vec![];
    loop {
        let (s, body, _) = rt.block_on(send(
            &client,
            &base,
            &toks[&actor],
            "POST",
            "/users",
            Some(json!({"handle":handle,"display_name":"fault model"})),
            Some(key),
        ));
        statuses.push(s);
        let done = if expect_ok { (200..300).contains(&s) } else { s == 503 };
        if done {
            let evidence = json!({"phase":name,"pass":true,"statuses":statuses,"body":body});
            write(name, &evidence)?;
            println!("{evidence}");
            return Ok(());
        }
        if Instant::now() > end {
            let evidence = json!({"phase":name,"pass":false,"statuses":statuses,"body":body});
            write(name, &evidence)?;
            return Err(format!("{name}: registration statuses {statuses:?}").into());
        }
        thread::sleep(Duration::from_millis(500));
    }
}

// ---- API crash: lost responses and same-key retries -------------------------------------
const BURST: &str = "/results/fault-api-burst.jsonl";
/// Sends a burst of mutations with recorded keys for `seconds`; the script kills the API
/// part-way. Each request is logged before it is sent and again with whatever came back.
pub fn api_burst(seconds: f64) -> Result<(), AnyError> {
    let plan = load_plan()?;
    let toks = Arc::new(tokens()?);
    let client = client()?;
    let base = base();
    let out = Arc::new(Mutex::new(fs::File::create(BURST)?));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let end = Instant::now() + Duration::from_secs_f64(seconds);
    rt.block_on(async {
        let mut tasks = tokio::task::JoinSet::new();
        for w in 0..8usize {
            let (plan, toks, client, base, out) =
                (plan.clone(), toks.clone(), client.clone(), base.clone(), out.clone());
            tasks.spawn(async move {
                let mut i = w;
                while Instant::now() < end {
                    let (actor, method, path, body) = match i % 3 {
                        0 => {
                            let a = plan.authors[i % plan.authors.len()].0;
                            (a, "POST", "/posts".to_string(), json!({"body":format!("fault burst {i}")}))
                        }
                        1 => {
                            let v = plan.viewers[i % plan.viewers.len()].0;
                            let p = plan.posts[(i * 3) % plan.posts.len()];
                            (v, "PUT", format!("/posts/{}/{}/like", p.0, p.1), json!({"active":true}))
                        }
                        _ => {
                            let v = plan.viewers[i % plan.viewers.len()].0;
                            let t = plan.authors[(i * 7) % plan.authors.len()].0;
                            if v == t {
                                i += 8;
                                continue;
                            }
                            (v, "PUT", format!("/me/follows/{t}"), json!({"active":true}))
                        }
                    };
                    i += 8;
                    let key = Uuid::now_v7();
                    {
                        use std::io::Write;
                        let line = json!({"sent":true,"actor":actor,"method":method,"path":path,"body":body.clone(),"key":key});
                        let _ = writeln!(out.lock().unwrap(), "{line}");
                    }
                    let (s, v, _) = send(&client, &base, &toks[&actor], method, &path, Some(body), Some(key)).await;
                    {
                        use std::io::Write;
                        let line = json!({"done":true,"key":key,"status":s,"response":v});
                        let _ = writeln!(out.lock().unwrap(), "{line}");
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            });
        }
        while tasks.join_next().await.is_some() {}
    });
    println!("api burst finished");
    Ok(())
}
/// Retries every key of the burst until the restarted API answers; checks the answers
/// match whatever was answered before the crash, and that each effect exists exactly once
/// in authority and, after convergence, in derived state (feeds, counters).
pub fn api_retry(c: &Config) -> Result<(), AnyError> {
    let plan = load_plan()?;
    let toks = tokens()?;
    let client = client()?;
    let base = base();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut sent: Vec<Value> = vec![];
    let mut done: HashMap<String, Value> = HashMap::new();
    for line in fs::read_to_string(BURST)?.lines() {
        let v: Value = serde_json::from_str(line)?;
        if v["sent"] == true {
            sent.push(v);
        } else if let Some(k) = v["key"].as_str() {
            done.insert(k.to_owned(), v);
        }
    }
    let mut violations = vec![];
    let mut lost = 0;
    let mut posts = vec![];
    let mut likes: HashSet<(Uuid, Uuid)> = HashSet::new();
    let end = Instant::now() + Duration::from_secs(120);
    for s in &sent {
        let actor: Uuid = s["actor"].as_str().ok_or("actor")?.parse()?;
        let key: Uuid = s["key"].as_str().ok_or("key")?.parse()?;
        let path = s["path"].as_str().ok_or("path")?;
        let method = s["method"].as_str().ok_or("method")?;
        let (status, body) = loop {
            let (st, b, _) = rt.block_on(send(&client, &base, &toks[&actor], method, path, Some(s["body"].clone()), Some(key)));
            if st != 0 && st != 503 && st != 504 {
                break (st, b);
            }
            if Instant::now() > end {
                violations.push(format!("{key}: no answer after restart"));
                break (st, b);
            }
            thread::sleep(Duration::from_millis(250));
        };
        let original = done.get(&key.to_string());
        let original_ok = original.is_some_and(|o| (200..300).contains(&o["status"].as_u64().unwrap_or(0)));
        if !original_ok {
            lost += 1;
        }
        if let Some(o) = original.filter(|_| original_ok) {
            if o["status"].as_u64() != Some(status as u64) || o["response"] != body {
                violations.push(format!("{key}: retry answer differs from the original"));
            }
        }
        if !(200..300).contains(&status) && status != 404 {
            violations.push(format!("{key}: retry status {status}"));
            continue;
        }
        let owner = |u: Uuid| plan.user_owner[user_bucket(u) as usize];
        if path == "/posts" && status == 201 {
            let post: Uuid = body["post_id"].as_str().ok_or("post_id")?.parse()?;
            let mut db = c.shard(owner(actor))?;
            let n = db.query_one("SELECT (SELECT count(*) FROM posts WHERE author_id=$1 AND post_id=$2),(SELECT count(*) FROM request_results WHERE actor_id=$1 AND operation='create-post' AND request_key=$3),(SELECT count(*) FROM outbox WHERE kind='PostCreated' AND payload->>'post_id'=$4)", &[&actor, &post, &key, &post.to_string()])?;
            if (0..3).any(|i| n.get::<_, i64>(i) != 1) {
                violations.push(format!("{key}: post {post} not exactly once (post/result/event)"));
            }
            posts.push((actor, post));
        } else if path.ends_with("/like") && status == 200 {
            let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
            let (a, p): (Uuid, Uuid) = (parts[1].parse()?, parts[2].parse()?);
            let n: i64 = c.shard(owner(actor))?.query_one("SELECT count(*) FROM request_results WHERE actor_id=$1 AND operation='like' AND request_key=$2", &[&actor, &key])?.get(0);
            if n != 1 {
                violations.push(format!("{key}: like result not exactly once"));
            }
            likes.insert((a, p));
        } else if path.starts_with("/me/follows/") && status == 200 {
            let n: i64 = c.shard(owner(actor))?.query_one("SELECT count(*) FROM request_results WHERE actor_id=$1 AND operation='follow' AND request_key=$2", &[&actor, &key])?.get(0);
            if n != 1 {
                violations.push(format!("{key}: follow result not exactly once"));
            }
        }
    }
    converge(c, Duration::from_secs(120))?;
    // Derived state: each new post appears once in every follower's materialised feed (for
    // PUSH authors), and each liked post's counter equals its active likes.
    for (a, p) in &posts {
        let mode: String = c.shard(plan.user_owner[user_bucket(*a) as usize])?.query_one("SELECT feed_mode FROM users WHERE id=$1", &[a])?.get(0);
        if mode != "PUSH" {
            continue;
        }
        for s in 0..4 {
            let mut db = c.shard(s)?;
            let generation: i64 = db.query_one("SELECT active_generation FROM feed_state", &[])?.get(0);
            let followers: i64 = db.query_one("SELECT count(*) FROM follows f JOIN users u ON u.id=f.follower_id AND u.state='ACTIVE' WHERE f.followee_id=$1 AND f.active", &[a])?.get(0);
            let rows: i64 = db.query_one(&format!("SELECT count(*) FROM feed_g_{generation} WHERE author_id=$1 AND post_id=$2"), &[a, p])?.get(0);
            if rows != followers {
                violations.push(format!("post {p}: {rows} feed rows on shard{s} for {followers} followers"));
            }
        }
    }
    for (a, p) in &likes {
        let sum: i64 = c.shard(plan.user_owner[user_bucket(*a) as usize])?.query_one("SELECT coalesce(sum(n),0)::bigint FROM like_parts WHERE post_author_id=$1 AND post_id=$2", &[a, p])?.get(0);
        let mut active = 0i64;
        for s in 0..4 {
            active += c.shard(s)?.query_one("SELECT count(*) FROM likes l JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(l.user_id) AND f.state='ACTIVE' WHERE l.post_author_id=$1 AND l.post_id=$2 AND l.active", &[a, p])?.get::<_, i64>(0);
        }
        if sum != active {
            violations.push(format!("post {p}: like counter {sum} for {active} active likes"));
        }
    }
    let pass = violations.is_empty() && !sent.is_empty();
    let evidence = json!({"phase":"api-crash-retry","pass":pass,"requests":sent.len(),"lost_or_failed_before_retry":lost,"posts_checked":posts.len(),"liked_posts_checked":likes.len(),"violations":violations});
    write("api-crash-retry", &evidence)?;
    println!("{evidence}");
    if !pass {
        return Err("api crash retry failed".into());
    }
    Ok(())
}

// ---- ownership move with a warm (stale) route cache --------------------------------------
const ROUTE: &str = "/results/fault-route.json";
pub fn route_prepare(c: &Config) -> Result<(), AnyError> {
    let plan = load_plan()?;
    let toks = tokens()?;
    // An ACTIVE PUSH author with a LIVE post and a follower on another shard.
    for (a, s) in &plan.authors {
        for f in 0..4 {
            if f == *s {
                continue;
            }
            let Some(r) = c.shard(f)?.query_opt("SELECT f.follower_id FROM follows f JOIN users u ON u.id=f.follower_id AND u.state='ACTIVE' JOIN bucket_fences b ON b.namespace='USER' AND b.bucket=user_bucket(f.follower_id) AND b.state='ACTIVE' WHERE f.followee_id=$1 AND f.active ORDER BY f.follower_id LIMIT 1", &[a])? else {
                continue;
            };
            let v: Uuid = r.get(0);
            if !toks.contains_key(&v) {
                continue;
            }
            let Some(p) = c.shard(*s)?.query_opt("SELECT post_id FROM posts WHERE author_id=$1 AND state='LIVE' ORDER BY post_id DESC LIMIT 1", &[a])? else {
                continue;
            };
            let state = json!({"author":a,"viewer":v,"post":p.get::<_,Uuid>(0),"user_bucket":user_bucket(*a),"pair_bucket":pair_bucket(v,*a)});
            fs::write(ROUTE, serde_json::to_vec_pretty(&state)?)?;
            println!("{state}");
            return Ok(());
        }
    }
    Err("no author/follower pair for the route test".into())
}
fn owner_of(c: &Config, ns: &str, b: i16) -> Result<usize, AnyError> {
    Ok(c.control()?.query_one("SELECT shard_id FROM ownership WHERE namespace=$1 AND bucket=$2 AND state='ACTIVE'", &[&ns, &b])?.get::<_, i16>(0) as usize)
}
fn counts_on(c: &Config, shard: usize, author: Uuid, lo: Uuid, hi: Uuid) -> Result<(i64, i64, i64), AnyError> {
    let r = c.shard(shard)?.query_one("SELECT (SELECT count(*) FROM posts WHERE author_id=$1),(SELECT coalesce(max(version),0) FROM blocks WHERE lo_id=$2 AND hi_id=$3),(SELECT count(*) FROM request_results WHERE actor_id=$1)", &[&author, &lo, &hi])?;
    Ok((r.get(0), r.get(1), r.get(2)))
}
/// Moves the route test's USER or PAIR bucket to the next shard (or back) through the
/// maintenance machine while the API keeps its cached routes, recording the old owner's
/// rows before, so the check after can show nothing reached the old owner.
pub fn route_move(c: &Config, ns: &str, back: bool) -> Result<(), AnyError> {
    let mut state: Value = serde_json::from_slice(&fs::read(ROUTE)?)?;
    let b = state[if ns == "USER" { "user_bucket" } else { "pair_bucket" }].as_i64().ok_or("bucket")? as i16;
    let author: Uuid = state["author"].as_str().ok_or("author")?.parse()?;
    let viewer: Uuid = state["viewer"].as_str().ok_or("viewer")?.parse()?;
    let (lo, hi) = (author.min(viewer), author.max(viewer));
    let source = owner_of(c, ns, b)?;
    let original = format!("original_{ns}");
    if state[&original].is_null() {
        state[&original] = json!(source);
    }
    let destination = if back {
        state[&original].as_u64().ok_or("original owner")? as usize
    } else {
        (source + 1) % 4
    };
    if destination == source {
        return Err("route move: bucket already at its destination".into());
    }
    let before = counts_on(c, source, author, lo, hi)?;
    let args: Vec<String> = ["move", "--namespace", ns, "--bucket", &b.to_string(), "--source", &source.to_string(), "--destination", &destination.to_string()]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let began = Instant::now();
    crate::maintenance::run(c.clone(), &args)?;
    state["last_move"] = json!({"namespace":ns,"bucket":b,"source":source,"destination":destination,"seconds":began.elapsed().as_secs_f64(),"source_counts_before":[before.0,before.1,before.2]});
    fs::write(ROUTE, serde_json::to_vec_pretty(&state)?)?;
    println!("{}", state["last_move"]);
    Ok(())
}
/// After a move, with routes cached before it: single-subject reads and writes reach the
/// new owner (MOVED, one refresh, one retry), feeds are complete, a block round-trip works
/// at the pair's new owner, and the old owner's rows did not change.
pub fn route_check(c: &Config, label: &str) -> Result<(), AnyError> {
    let state: Value = serde_json::from_slice(&fs::read(ROUTE)?)?;
    let author: Uuid = state["author"].as_str().ok_or("author")?.parse()?;
    let viewer: Uuid = state["viewer"].as_str().ok_or("viewer")?.parse()?;
    let post: Uuid = state["post"].as_str().ok_or("post")?.parse()?;
    let toks = tokens()?;
    let client = client()?;
    let base = base();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let call = |actor: Uuid, method: &str, path: &str, body: Option<Value>, key: Option<Uuid>| {
        let (s, v, _) = rt.block_on(send(&client, &base, &toks[&actor], method, path, body, key));
        (s, v)
    };
    let mut violations = vec![];
    let (s, _) = call(viewer, "GET", &format!("/posts/{author}/{post}"), None, None);
    if s != 200 {
        violations.push(format!("direct read {s}"));
    }
    let (s, page) = call(viewer, "GET", "/feed?limit=50", None, None);
    if s != 200 || page["degraded"] != json!(false) {
        violations.push(format!("feed {s} degraded={}", page["degraded"]));
    }
    let (s, created) = call(author, "POST", "/posts", Some(json!({"body":format!("route test {label}")})), Some(Uuid::now_v7()));
    let user_owner = owner_of(c, "USER", user_bucket(author))?;
    if s != 201 {
        violations.push(format!("post create {s}"));
    } else {
        let p: Uuid = created["post_id"].as_str().ok_or("post_id")?.parse()?;
        for shard in 0..4 {
            let n: i64 = c.shard(shard)?.query_one("SELECT count(*) FROM posts WHERE author_id=$1 AND post_id=$2", &[&author, &p])?.get(0);
            if n != (shard == user_owner) as i64 {
                violations.push(format!("new post on shard{shard}: {n} rows (owner shard{user_owner})"));
            }
        }
    }
    let (s1, _) = call(viewer, "PUT", &format!("/me/blocks/{author}"), Some(json!({"active":true})), Some(Uuid::now_v7()));
    let (s2, _) = call(viewer, "GET", &format!("/posts/{author}/{post}"), None, None);
    let (s3, _) = call(viewer, "PUT", &format!("/me/blocks/{author}"), Some(json!({"active":false})), Some(Uuid::now_v7()));
    let (s4, _) = call(viewer, "GET", &format!("/posts/{author}/{post}"), None, None);
    if (s1, s2, s3, s4) != (200, 404, 200, 200) {
        violations.push(format!("block round trip {s1}/{s2}/{s3}/{s4}, expected 200/404/200/200"));
    }
    if let Some(m) = state.get("last_move").filter(|m| !m.is_null()) {
        let source = m["source"].as_u64().ok_or("source")? as usize;
        let (lo, hi) = (author.min(viewer), author.max(viewer));
        let after = counts_on(c, source, author, lo, hi)?;
        let before = &m["source_counts_before"];
        let ns = m["namespace"].as_str().unwrap_or("");
        // The old owner keeps its retired copy unchanged: no post, block or request result
        // was written there after the move.
        let unchanged = if ns == "USER" {
            json!(after.0) == before[0] && json!(after.2) == before[2]
        } else {
            json!(after.1) == before[1]
        };
        if !unchanged {
            violations.push(format!("old owner shard{source} changed: before {before}, after {after:?}"));
        }
    }
    let pass = violations.is_empty();
    let evidence = json!({"phase":format!("route-check-{label}"),"pass":pass,"violations":violations,"route":state});
    write(&format!("route-check-{label}"), &evidence)?;
    println!("{evidence}");
    if !pass {
        return Err(format!("route check {label} failed").into());
    }
    Ok(())
}
