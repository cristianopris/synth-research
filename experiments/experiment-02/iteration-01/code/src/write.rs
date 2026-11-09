//! Write path: validation, the PostgreSQL call, apply, unknown outcomes (spec 5.4, 5.5).
//! Also the `Engine` object shared by the HTTP layer: state pointer, write pool, health flags,
//! stats, rebuild control. Owner: Coder 2.
use crate::cred;
use crate::cursor::Signer;
use crate::read;
use crate::rebuild;
use crate::state::{State, Stored};
use crate::wire::{self, ActRequest, Answer, Outcome};
use crate::{new_uuid_v7, now_ms, uuid_ms};
use arc_swap::ArcSwap;
use parking_lot::{Mutex, RwLock};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, Statement};
use uuid::Uuid;

pub const ZERO: Uuid = Uuid::nil();

pub fn log(msg: &str) {
    eprintln!("{} {}", crate::rfc3339_ms(now_ms()), msg);
}

// ---------------------------------------------------------------------------------------------
// Configuration

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub threads: usize,
    pub admission: usize,
    pub write_connections: usize,
    pub sql_dir: String,
    pub secrets_dir: String,
    pub bind: String,
}
impl Config {
    pub fn from_env() -> Config {
        fn env(k: &str, d: &str) -> String {
            std::env::var(k).ok().filter(|s| !s.is_empty()).unwrap_or_else(|| d.to_string())
        }
        fn num(k: &str, d: usize) -> usize {
            env(k, &d.to_string()).parse().unwrap_or(d)
        }
        Config {
            database_url: env("DATABASE_URL", "host=db user=synth password=synth dbname=synth"),
            threads: num("ENGINE_THREADS", 3).max(1),
            admission: num("ENGINE_ADMISSION", 512).max(1),
            write_connections: num("ENGINE_WRITE_CONNECTIONS", 8).max(1),
            sql_dir: env("SQL_DIR", "sql"),
            secrets_dir: env("SECRETS_DIR", "/secrets"),
            bind: env("ENGINE_BIND", "0.0.0.0:8080"),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Stats

pub const READ_ACTIONS: &[&str] = &[
    "read_feed",
    "read_author_posts",
    "read_post",
    "read_comments",
    "read_replies",
    "list_following",
    "lookup_user",
    "lookup_handle",
];
const LAT_EDGES_US: [u64; 13] =
    [100, 250, 500, 1000, 2500, 5000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000];

fn outcome_index(o: Outcome) -> usize {
    match o {
        Outcome::Ok => 0,
        Outcome::Invalid => 1,
        Outcome::NotFound => 2,
        Outcome::Forbidden => 3,
        Outcome::Overloaded => 4,
        Outcome::Unavailable => 5,
        Outcome::TimedOut => 6,
        Outcome::RestartPaging => 7,
    }
}
const OUTCOME_NAMES: [&str; 8] =
    ["ok", "invalid", "not_found", "forbidden", "overloaded", "unavailable", "timed_out", "restart_paging"];

pub struct Stats {
    names: Vec<&'static str>,
    counts: Vec<[AtomicU64; 8]>,
    lat_read: [AtomicU64; 14],
    lat_change: [AtomicU64; 14],
}
impl Stats {
    fn new() -> Stats {
        let mut names: Vec<&'static str> = wire::CHANGES.to_vec();
        names.extend_from_slice(READ_ACTIONS);
        names.push("request_outcome");
        names.push("other");
        let counts = names.iter().map(|_| Default::default()).collect();
        Stats { names, counts, lat_read: Default::default(), lat_change: Default::default() }
    }
    fn record(&self, action: &str, o: Outcome, micros: u64) {
        let i = self.names.iter().position(|n| *n == action).unwrap_or(self.names.len() - 1);
        self.counts[i][outcome_index(o)].fetch_add(1, SeqCst);
        let b = LAT_EDGES_US.iter().position(|e| micros <= *e).unwrap_or(LAT_EDGES_US.len());
        let arr = if wire::is_change(action) { &self.lat_change } else { &self.lat_read };
        arr[b].fetch_add(1, SeqCst);
    }
    pub fn to_json(&self) -> Value {
        let mut actions = serde_json::Map::new();
        for (i, n) in self.names.iter().enumerate() {
            let mut m = serde_json::Map::new();
            for (j, on) in OUTCOME_NAMES.iter().enumerate() {
                let c = self.counts[i][j].load(SeqCst);
                if c > 0 {
                    m.insert(on.to_string(), c.into());
                }
            }
            if !m.is_empty() {
                actions.insert(n.to_string(), Value::Object(m));
            }
        }
        let hist = |a: &[AtomicU64; 14]| {
            let mut m = serde_json::Map::new();
            for (i, e) in LAT_EDGES_US.iter().enumerate() {
                m.insert(format!("le_{}us", e), a[i].load(SeqCst).into());
            }
            m.insert("inf".into(), a[13].load(SeqCst).into());
            Value::Object(m)
        };
        serde_json::json!({"actions": actions, "latency": {"read": hist(&self.lat_read), "change": hist(&self.lat_change)}})
    }
}

// ---------------------------------------------------------------------------------------------
// Write connection pool

pub struct Conn {
    pub client: Client,
    stmts: HashMap<&'static str, Statement>,
}
pub struct Pool {
    url: String,
    idle: Mutex<Vec<Conn>>,
    sem: Arc<Semaphore>,
    waiters: AtomicUsize,
    max_waiters: usize,
}
pub struct Lease {
    conn: Option<Conn>,
    pool: Arc<Pool>,
    _permit: OwnedSemaphorePermit,
}
impl Lease {
    /// Close the connection instead of returning it to the pool (replaced lazily).
    pub fn discard(&mut self) {
        self.conn = None;
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            if !c.client.is_closed() {
                self.pool.idle.lock().push(c);
            }
        }
    }
}
pub enum PoolErr {
    Overloaded,
    Down,
}

/// Connect (no TLS) and drive the connection on a background task.
pub async fn connect_plain(url: &str) -> Result<Client, tokio_postgres::Error> {
    let (client, conn) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

impl Pool {
    pub fn new(url: &str, size: usize, max_waiters: usize) -> Arc<Pool> {
        Arc::new(Pool {
            url: url.to_string(),
            idle: Mutex::new(Vec::new()),
            sem: Arc::new(Semaphore::new(size)),
            waiters: AtomicUsize::new(0),
            max_waiters,
        })
    }
    pub async fn get(self: &Arc<Self>, wait: Duration) -> Result<Lease, PoolErr> {
        if self.waiters.fetch_add(1, SeqCst) >= self.max_waiters {
            self.waiters.fetch_sub(1, SeqCst);
            return Err(PoolErr::Overloaded);
        }
        let r = tokio::time::timeout(wait, self.sem.clone().acquire_owned()).await;
        self.waiters.fetch_sub(1, SeqCst);
        let permit = match r {
            Ok(Ok(p)) => p,
            _ => return Err(PoolErr::Overloaded),
        };
        loop {
            let c = self.idle.lock().pop();
            match c {
                Some(c) if c.client.is_closed() => continue,
                Some(c) => return Ok(Lease { conn: Some(c), pool: self.clone(), _permit: permit }),
                None => break,
            }
        }
        let connect = async {
            let client = connect_plain(&self.url).await?;
            client.batch_execute("SET statement_timeout='950ms'").await?;
            Ok::<_, tokio_postgres::Error>(client)
        };
        match tokio::time::timeout(Duration::from_millis(1000), connect).await {
            Ok(Ok(client)) => {
                Ok(Lease { conn: Some(Conn { client, stmts: HashMap::new() }), pool: self.clone(), _permit: permit })
            }
            _ => Err(PoolErr::Down),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Engine

pub struct RebuildResult {
    pub seconds: f64,
    pub equal: Option<bool>,
    pub live: Option<String>,
    pub rebuilt: Option<String>,
}

pub struct Engine {
    pub cfg: Config,
    pub state: ArcSwap<RwLock<State>>,
    pub ready: AtomicBool,
    pub pool: Arc<Pool>,
    pub db_up: AtomicBool,
    pub unresolved: Mutex<HashSet<(Uuid, Uuid)>>,
    /// Unix ms of the most recent insertion into `unresolved`.
    pub last_unresolved_ms: AtomicI64,
    pub writes_paused: AtomicBool,
    pub inflight: AtomicUsize,
    pub signer: Signer,
    pub key: Vec<u8>,
    pub stats: Stats,
    pub admission: Semaphore,
    pub rebuild_lock: AsyncMutex<()>,
    /// f64 bits.
    pub last_rebuild_s: AtomicU64,
    pub last_rebuild_tables: Mutex<Vec<(String, f64)>>,
}

struct InflightGuard<'a>(&'a AtomicUsize);
impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}
struct PauseGuard<'a>(&'a AtomicBool);
impl Drop for PauseGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, SeqCst);
    }
}

fn st_ms(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    }
}
fn ms_st(ms: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}
pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{:02x}", x)).collect()
}

impl Engine {
    pub fn new(cfg: Config, key: Vec<u8>) -> Arc<Engine> {
        Arc::new(Engine {
            pool: Pool::new(&cfg.database_url, cfg.write_connections, 128),
            admission: Semaphore::new(cfg.admission),
            cfg,
            state: ArcSwap::from_pointee(RwLock::new(State::new())),
            ready: AtomicBool::new(false),
            db_up: AtomicBool::new(false),
            unresolved: Mutex::new(HashSet::new()),
            last_unresolved_ms: AtomicI64::new(0),
            writes_paused: AtomicBool::new(false),
            inflight: AtomicUsize::new(0),
            signer: Signer::new(key.clone()),
            key,
            stats: Stats::new(),
            rebuild_lock: AsyncMutex::new(()),
            last_rebuild_s: AtomicU64::new(0),
            last_rebuild_tables: Mutex::new(Vec::new()),
        })
    }

    // ----- rebuild control (spec 5.3) -----

    /// Pause writes, drain in-flight ones, rebuild from PostgreSQL, swap, clear `unresolved`.
    /// With `verify`, hash the live and the rebuilt state first. Reads continue meanwhile.
    pub async fn rebuild_swap(&self, verify: bool) -> Result<RebuildResult, String> {
        let _serial = self.rebuild_lock.lock().await;
        let t0 = Instant::now();
        self.writes_paused.store(true, SeqCst);
        let _pause = PauseGuard(&self.writes_paused);
        while self.inflight.load(SeqCst) > 0 {
            if t0.elapsed() > Duration::from_secs(15) {
                return Err("in-flight writes did not drain".into());
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let client = connect_plain(&self.cfg.database_url).await.map_err(|e| format!("connect: {e}"))?;
        let (new_state, report) = rebuild::rebuild(&client).await.map_err(|e| format!("rebuild: {e}"))?;
        drop(client);
        let (mut equal, mut live, mut rebuilt) = (None, None, None);
        if verify {
            let cur = self.state.load_full();
            let lh = hex(&cur.read().canonical_hash());
            let rh = hex(&new_state.canonical_hash());
            equal = Some(lh == rh);
            live = Some(lh);
            rebuilt = Some(rh);
        }
        self.state.store(Arc::new(RwLock::new(new_state)));
        self.unresolved.lock().clear();
        let secs = t0.elapsed().as_secs_f64();
        self.last_rebuild_s.store(secs.to_bits(), SeqCst);
        *self.last_rebuild_tables.lock() = report.seconds_per_table.clone();
        Ok(RebuildResult { seconds: secs, equal, live, rebuilt })
    }

    // ----- /v1/act -----

    pub async fn act(&self, body: &[u8], bearer: Option<&str>) -> Answer {
        let t0 = Instant::now();
        let req: ActRequest = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(_) => {
                let a = Answer::outcome(Outcome::Invalid);
                self.stats.record("other", a.outcome, t0.elapsed().as_micros() as u64);
                return a;
            }
        };
        let permit = self.admission.try_acquire();
        let ans = if permit.is_err() {
            Answer::outcome(Outcome::Overloaded)
        } else {
            self.dispatch(&req, bearer).await
        };
        drop(permit);
        self.stats.record(&req.action, ans.outcome, t0.elapsed().as_micros() as u64);
        ans
    }

    async fn dispatch(&self, req: &ActRequest, bearer: Option<&str>) -> Answer {
        let action = req.action.as_str();
        if action == "register" {
            return self.change(req, ZERO).await;
        }
        let known = wire::is_change(action) || READ_ACTIONS.contains(&action) || action == "request_outcome";
        if !known {
            return Answer::outcome(Outcome::Invalid);
        }
        let Some(user) = req.user else {
            return Answer::outcome(Outcome::NotFound);
        };
        if !bearer.map(|b| cred::verify(&self.key, user, b)).unwrap_or(false) {
            return Answer::outcome(Outcome::NotFound);
        }
        if wire::is_change(action) {
            return self.change(req, user).await;
        }
        if action == "request_outcome" {
            return self.request_outcome(req, user);
        }
        let st = self.state.load();
        let g = st.read();
        read::read(&g, user, action, &req.args, now_ms(), &self.signer)
    }

    /// Spec 5.5.
    fn request_outcome(&self, req: &ActRequest, user: Uuid) -> Answer {
        let key = req
            .key
            .or_else(|| req.args.get("key").and_then(|v| v.as_str()).and_then(|s| Uuid::parse_str(s).ok()));
        let Some(key) = key else { return Answer::outcome(Outcome::Invalid) };
        {
            let st = self.state.load();
            let g = st.read();
            if let Some(s) = g.requests.get(&(user, key)) {
                return Answer::stored(&s.outcome, &s.result);
            }
        }
        if self.unresolved.lock().contains(&(user, key)) {
            return Answer::outcome(Outcome::Unavailable);
        }
        Answer::outcome(Outcome::NotFound)
    }

    // ----- the write path (spec 5.4) -----

    async fn change(&self, req: &ActRequest, actor: Uuid) -> Answer {
        // 1. shape
        let Some(key) = req.key else { return Answer::outcome(Outcome::Invalid) };
        let call = match Call::parse(&req.action, &req.args) {
            Ok(c) => c,
            Err(o) => return Answer::outcome(o),
        };
        let hash = wire::request_hash(&req.action, &req.args);

        // In-flight accounting against rebuild pausing (Dekker-style, see `rebuild_swap`).
        self.inflight.fetch_add(1, SeqCst);
        let _inflight = InflightGuard(&self.inflight);
        if self.writes_paused.load(SeqCst) {
            return Answer::outcome(Outcome::Unavailable);
        }

        // 3 + 4. fast path and pre-checks under the read lock
        {
            let st = self.state.load();
            let g = st.read();
            if let Some(s) = g.requests.get(&(actor, key)) {
                if s.hash.is_some_and(|h| h != hash) {
                    return Answer::outcome(Outcome::Invalid);
                }
                return self.finish(&call, Answer::stored(&s.outcome, &s.result));
            }
            if let Some(o) = call.precheck(&g, actor) {
                return Answer::outcome(o);
            }
        }

        // 5. database availability
        if !self.db_up.load(SeqCst) {
            return Answer::outcome(Outcome::Unavailable);
        }

        // 6. transaction
        let started = Instant::now();
        let budget_ms = req.deadline_ms.unwrap_or(1000).saturating_sub(50).clamp(10, 950);
        let budget = Duration::from_millis(budget_ms);
        let mut lease = match self.pool.get(budget).await {
            Ok(l) => l,
            Err(PoolErr::Overloaded) => return Answer::outcome(Outcome::Overloaded),
            Err(PoolErr::Down) => return Answer::outcome(Outcome::Unavailable),
        };
        let remaining = budget.saturating_sub(started.elapsed()).max(Duration::from_millis(5));
        let res = call.exec(&mut lease, actor, key, &hash, remaining).await;
        let (stored, outcome, result, row, req_at) = match res {
            Ok(x) => x,
            Err(ExecErr::Coded(o)) => return Answer::outcome(o),
            Err(ExecErr::Unavailable) => {
                lease.discard();
                return Answer::outcome(Outcome::Unavailable);
            }
            Err(ExecErr::DbError) => return Answer::outcome(Outcome::Unavailable),
            Err(ExecErr::Unknown) => {
                lease.discard();
                self.unresolved.lock().insert((actor, key));
                self.last_unresolved_ms.store(now_ms(), SeqCst);
                return Answer::outcome(Outcome::TimedOut);
            }
        };
        drop(lease);

        let rec = Stored {
            action: req.action.as_str().into(),
            hash: Some(hash),
            outcome: outcome.as_str().into(),
            result: result.as_str().into(),
            created_at: if stored { now_ms() } else { req_at },
        };
        if stored {
            // Replay of a recorded request. Its effect may be missing from memory only if an
            // earlier attempt with this key ended unknown; then the rebuild repairs it first.
            if self.unresolved.lock().contains(&(actor, key)) {
                return Answer::outcome(Outcome::Unavailable);
            }
            let s = self.state.load();
            let mut g = s.write();
            if !g.requests.contains_key(&(actor, key)) {
                g.apply_request(actor, key, rec);
            }
            drop(g);
            return self.finish(&call, Answer::stored(&outcome, &result));
        }

        // 7. apply under the write lock
        {
            let s = self.state.load();
            let mut g = s.write();
            if let Some(row) = row {
                call.apply(&mut g, actor, &row);
            }
            if !g.requests.contains_key(&(actor, key)) {
                g.apply_request(actor, key, rec);
            }
        }
        // 8. answer
        self.finish(&call, Answer::ok(&result))
    }

    fn finish(&self, call: &Call, mut a: Answer) -> Answer {
        if let (Call::Register { new_id, .. }, Outcome::Ok) = (call, a.outcome) {
            // On a replay the original user id is in the stored result; the credential derives from it.
            let id = serde_json::from_slice::<Value>(&a.body)
                .ok()
                .and_then(|v| v.get("result")?.get("user_id")?.as_str().and_then(|s| Uuid::parse_str(s).ok()))
                .unwrap_or(*new_id);
            a.credential = Some(cred::credential(&self.key, id));
        }
        a
    }
}

// ---------------------------------------------------------------------------------------------
// Calls

enum ExecErr {
    /// INVALID / NOT_FOUND / FORBIDDEN raised by the function.
    Coded(Outcome),
    /// Failed before the statement was sent.
    Unavailable,
    /// PostgreSQL reported another error: rolled back.
    DbError,
    /// Timeout or transport error after sending: the outcome is unknown.
    Unknown,
}

/// Row columns returned by a function (only when `stored=false`).
enum Row {
    Register { id: Uuid, version: i64, created: i64 },
    Name { version: i64, display_name: String, handle: String, created: i64 },
    Deleted { version: i64, deleted: i64, handle: String, display_name: String, created: i64 },
    Edge { active: bool, version: i64, updated: Option<i64> },
    Block { lo: Uuid, hi: Uuid, lo_hi: bool, hi_lo: bool, version: i64, updated: Option<i64> },
    Post { id: Uuid, ts: i64, version: i64 },
    DelPost { version: i64, deleted: i64 },
    Comment { root: Uuid, id: Uuid, parent: Option<Uuid>, depth: i16, created: i64, version: i64 },
    DelComment { version: i64, post_author: Uuid, post: Uuid, parent: Option<Uuid>, depth: i16, created: i64 },
}

#[derive(Debug)]
enum Call {
    Register { handle: String, display_name: String, new_id: Uuid },
    Name { name: String },
    DeleteAccount,
    Follow { target: Uuid, want: bool },
    Block { target: Uuid, want: bool },
    Post { post_id: Uuid, text: String, media: Option<String> },
    DeletePost { author: Uuid, post: Uuid },
    Like { author: Uuid, post: Uuid, want: bool },
    /// `parent`: (parent comment id, its thread root).
    Comment { author: Uuid, post: Uuid, parent: Option<(Uuid, Uuid)>, id: Uuid, text: String },
    DeleteComment { root: Uuid, comment: Uuid },
}

fn uuid_arg(v: &Value, k: &str) -> Result<Uuid, Outcome> {
    v.get(k).and_then(|x| x.as_str()).and_then(|s| Uuid::parse_str(s).ok()).ok_or(Outcome::Invalid)
}
fn str_arg<'a>(v: &'a Value, k: &str) -> Result<&'a str, Outcome> {
    v.get(k).and_then(|x| x.as_str()).ok_or(Outcome::Invalid)
}
fn post_ref(v: &Value) -> Result<(Uuid, Uuid), Outcome> {
    let p = v.get("post").filter(|p| p.is_object()).ok_or(Outcome::Invalid)?;
    Ok((uuid_arg(p, "author_id")?, uuid_arg(p, "post_id")?))
}
fn comment_ref(v: &Value, k: &str) -> Result<(Uuid, Uuid), Outcome> {
    let c = v.get(k).filter(|p| p.is_object()).ok_or(Outcome::Invalid)?;
    Ok((uuid_arg(c, "comment_id")?, uuid_arg(c, "top_comment_id")?))
}
fn valid_handle(h: &str) -> bool {
    (3..=32).contains(&h.len()) && h.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}
fn valid_name(n: &str) -> bool {
    n.chars().count() <= 80
}
fn valid_text(t: &str) -> bool {
    t.len() <= 2048
}

impl Call {
    /// Shape validation (spec 5.4 step 1); chooses engine-side ids.
    fn parse(action: &str, args: &Value) -> Result<Call, Outcome> {
        let now = now_ms();
        Ok(match action {
            "register" => {
                let handle = str_arg(args, "handle")?;
                let name = str_arg(args, "display_name")?;
                if !valid_handle(handle) || !valid_name(name) {
                    return Err(Outcome::Invalid);
                }
                Call::Register { handle: handle.into(), display_name: name.into(), new_id: new_uuid_v7(now) }
            }
            "change_display_name" => {
                let name = str_arg(args, "display_name")?;
                if !valid_name(name) {
                    return Err(Outcome::Invalid);
                }
                Call::Name { name: name.into() }
            }
            "delete_account" => Call::DeleteAccount,
            "follow" | "unfollow" => Call::Follow { target: uuid_arg(args, "target")?, want: action == "follow" },
            "block" | "unblock" => Call::Block { target: uuid_arg(args, "target")?, want: action == "block" },
            "create_post" => {
                let text = str_arg(args, "text")?;
                let media = match args.get("media") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.clone()),
                    _ => return Err(Outcome::Invalid),
                };
                if !valid_text(text) || media.as_ref().is_some_and(|m| m.len() > 512) {
                    return Err(Outcome::Invalid);
                }
                Call::Post { post_id: new_uuid_v7(now), text: text.into(), media }
            }
            "delete_post" => {
                let (author, post) = post_ref(args)?;
                Call::DeletePost { author, post }
            }
            "like" | "unlike" => {
                let (author, post) = post_ref(args)?;
                Call::Like { author, post, want: action == "like" }
            }
            "comment" => {
                let (author, post) = post_ref(args)?;
                let text = str_arg(args, "text")?;
                if !valid_text(text) {
                    return Err(Outcome::Invalid);
                }
                Call::Comment { author, post, parent: None, id: new_uuid_v7(now), text: text.into() }
            }
            "reply" => {
                let (author, post) = post_ref(args)?;
                let (pid, proot) = comment_ref(args, "parent")?;
                let text = str_arg(args, "text")?;
                if !valid_text(text) {
                    return Err(Outcome::Invalid);
                }
                Call::Comment { author, post, parent: Some((pid, proot)), id: new_uuid_v7(now), text: text.into() }
            }
            "delete_comment" => {
                let (comment, root) = comment_ref(args, "comment")?;
                // `post` is part of the request shape.
                post_ref(args)?;
                Call::DeleteComment { root, comment }
            }
            _ => return Err(Outcome::Invalid),
        })
    }

    /// Memory pre-checks (spec 5.4 step 4). `None` = go on to the database.
    fn precheck(&self, st: &State, actor: Uuid) -> Option<Outcome> {
        if let Call::Register { handle, .. } = self {
            return st.handle_taken(handle).then_some(Outcome::Invalid);
        }
        let Some(a) = st.uid(actor).filter(|a| st.users[*a as usize].active) else {
            return Some(Outcome::NotFound);
        };
        let visible_post = |author: &Uuid, post: &Uuid| -> Option<u32> {
            let p = st.pid(*post)?;
            (st.uid(*author) == Some(st.posts[p as usize].author) && st.visible(a, p)).then_some(p)
        };
        match self {
            Call::Register { .. } | Call::Name { .. } | Call::DeleteAccount | Call::Post { .. } => None,
            Call::Follow { target, want } => {
                if *target == actor {
                    return Some(Outcome::Invalid);
                }
                if *want {
                    let Some(t) = st.uid(*target).filter(|t| st.users[*t as usize].active) else {
                        return Some(Outcome::NotFound);
                    };
                    if st.blocked_either(a, t) {
                        return Some(Outcome::NotFound);
                    }
                    if st.following[a as usize].len() >= 5000 {
                        return Some(Outcome::Invalid);
                    }
                }
                None
            }
            Call::Block { target, .. } => {
                if *target == actor {
                    return Some(Outcome::Invalid);
                }
                match st.uid(*target) {
                    Some(t) if st.users[t as usize].active => None,
                    _ => Some(Outcome::NotFound),
                }
            }
            Call::Like { author, post, want } => {
                if *want && visible_post(author, post).is_none() {
                    return Some(Outcome::NotFound);
                }
                None
            }
            Call::Comment { author, post, parent, .. } => {
                let Some(p) = visible_post(author, post) else { return Some(Outcome::NotFound) };
                if let Some((pid, proot)) = parent {
                    let Some(c) = st.cid(*pid) else { return Some(Outcome::NotFound) };
                    let c = &st.comments[c as usize];
                    if c.post != p || st.cid(*proot) != Some(c.root) {
                        return Some(Outcome::NotFound);
                    }
                    if !c.live || c.depth >= 63 {
                        return Some(Outcome::Invalid);
                    }
                }
                None
            }
            Call::DeletePost { author, post } => {
                if *author != actor {
                    return Some(Outcome::Forbidden);
                }
                match st.pid(*post) {
                    Some(p) if st.uid(*author) == Some(st.posts[p as usize].author) => None,
                    _ => Some(Outcome::NotFound),
                }
            }
            Call::DeleteComment { root, comment } => {
                let Some(c) = st.cid(*comment) else { return Some(Outcome::NotFound) };
                let c = &st.comments[c as usize];
                if st.cid(*root) != Some(c.root) {
                    return Some(Outcome::NotFound);
                }
                if c.author != a {
                    return Some(Outcome::Forbidden);
                }
                None
            }
        }
    }

    fn sql(&self) -> (&'static str, &'static str) {
        match self {
            Call::Register { .. } => ("register", "SELECT stored, outcome, result::text, id, version, created_at, req_at FROM w_register($1,$2,$3,$4,$5,$6)"),
            Call::Name { .. } => ("name", "SELECT stored, outcome, result::text, version, display_name, handle, created_at, req_at FROM w_display_name($1,$2,$3,$4)"),
            Call::DeleteAccount => ("delacct", "SELECT stored, outcome, result::text, version, deleted_at, handle, display_name, created_at, req_at FROM w_delete_account($1,$2,$3)"),
            Call::Follow { .. } => ("follow", "SELECT stored, outcome, result::text, active, edge_version, updated_at, req_at FROM w_follow($1,$2,$3,$4,$5)"),
            Call::Block { .. } => ("block", "SELECT stored, outcome, result::text, lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version, updated_at, req_at FROM w_block($1,$2,$3,$4,$5)"),
            Call::Post { .. } => ("post", "SELECT stored, outcome, result::text, post_id, post_ts, entity_version, req_at FROM w_post($1,$2,$3,$4,$5,$6)"),
            Call::DeletePost { .. } => ("delpost", "SELECT stored, outcome, result::text, entity_version, deleted_at, req_at FROM w_delete_post($1,$2,$3,$4,$5)"),
            Call::Like { .. } => ("like", "SELECT stored, outcome, result::text, active, edge_version, updated_at, req_at FROM w_like($1,$2,$3,$4,$5,$6)"),
            Call::Comment { .. } => ("comment", "SELECT stored, outcome, result::text, root_id, comment_id, parent_id, depth, created_at, entity_version, req_at FROM w_comment($1,$2,$3,$4,$5,$6,$7,$8,$9)"),
            Call::DeleteComment { .. } => ("delcomment", "SELECT stored, outcome, result::text, entity_version, post_author_id, post_id, parent_id, depth, created_at, req_at FROM w_delete_comment($1,$2,$3,$4,$5)"),
        }
    }

    /// Run the function. Returns `(stored, outcome, result text, row)`.
    async fn exec(
        &self,
        lease: &mut Lease,
        actor: Uuid,
        key: Uuid,
        hash: &[u8; 32],
        remaining: Duration,
    ) -> Result<(bool, String, String, Option<Row>, i64), ExecErr> {
        let started = Instant::now();
        let (sk, sql) = self.sql();
        let conn = lease.conn.as_mut().ok_or(ExecErr::Unavailable)?;
        let stmt = match conn.stmts.get(sk) {
            Some(s) => s.clone(),
            None => match tokio::time::timeout(remaining, conn.client.prepare(sql)).await {
                Ok(Ok(s)) => {
                    conn.stmts.insert(sk, s.clone());
                    s
                }
                _ => return Err(ExecErr::Unavailable),
            },
        };
        let remaining = remaining.saturating_sub(started.elapsed()).max(Duration::from_millis(5));
        let h: &[u8] = hash.as_slice();
        let now_t = ms_st(now_ms());
        let (pid, proot): (Option<Uuid>, Option<Uuid>) = match self {
            Call::Comment { parent: Some((p, r)), .. } => (Some(*p), Some(*r)),
            _ => (None, None),
        };
        let params: Vec<&(dyn ToSql + Sync)> = match self {
            Call::Register { handle, display_name, new_id } => {
                vec![&key, &h, handle, display_name, new_id, &now_t]
            }
            Call::Name { name } => vec![&actor, &key, &h, name],
            Call::DeleteAccount => vec![&actor, &key, &h],
            Call::Follow { target, want } | Call::Block { target, want } => vec![&actor, &key, &h, target, want],
            Call::Post { post_id, text, media } => vec![&actor, &key, &h, post_id, text, media],
            Call::DeletePost { author, post } => vec![&actor, &key, &h, author, post],
            Call::Like { author, post, want } => vec![&actor, &key, &h, author, post, want],
            Call::Comment { author, post, id, text, .. } => {
                vec![&actor, &key, &h, author, post, &pid, &proot, id, text]
            }
            Call::DeleteComment { root, comment } => vec![&actor, &key, &h, root, comment],
        };
        let rows = match tokio::time::timeout(remaining, conn.client.query(&stmt, &params)).await {
            Err(_) => return Err(ExecErr::Unknown),
            Ok(Err(e)) => {
                return Err(match e.as_db_error() {
                    Some(d) => match d.message() {
                        "INVALID" => ExecErr::Coded(Outcome::Invalid),
                        "NOT_FOUND" => ExecErr::Coded(Outcome::NotFound),
                        "FORBIDDEN" => ExecErr::Coded(Outcome::Forbidden),
                        _ => ExecErr::DbError,
                    },
                    None => ExecErr::Unknown,
                });
            }
            Ok(Ok(r)) => r,
        };
        let Some(r) = rows.first() else { return Err(ExecErr::DbError) };
        let stored: bool = r.get(0);
        let outcome: String = r.get(1);
        let result: String = r.get(2);
        if stored {
            return Ok((true, outcome, result, None, 0));
        }
        let req_at = r.try_get::<_, Option<SystemTime>>(r.len() - 1).ok().flatten().map(st_ms).unwrap_or_else(now_ms);
        let t = |i: usize| -> i64 { st_ms(r.get::<_, SystemTime>(i)) };
        let ot = |i: usize| -> Option<i64> { r.get::<_, Option<SystemTime>>(i).map(st_ms) };
        let row = match self {
            Call::Register { .. } => Row::Register { id: r.get(3), version: r.get(4), created: t(5) },
            Call::Name { .. } => {
                Row::Name { version: r.get(3), display_name: r.get(4), handle: r.get(5), created: t(6) }
            }
            Call::DeleteAccount => Row::Deleted {
                version: r.get(3),
                deleted: t(4),
                handle: r.get(5),
                display_name: r.get(6),
                created: t(7),
            },
            Call::Follow { .. } | Call::Like { .. } => {
                Row::Edge { active: r.get(3), version: r.get(4), updated: ot(5) }
            }
            Call::Block { .. } => Row::Block {
                lo: r.get(3),
                hi: r.get(4),
                lo_hi: r.get(5),
                hi_lo: r.get(6),
                version: r.get(7),
                updated: ot(8),
            },
            Call::Post { .. } => Row::Post { id: r.get(3), ts: t(4), version: r.get(5) },
            Call::DeletePost { .. } => Row::DelPost { version: r.get(3), deleted: t(4) },
            Call::Comment { .. } => Row::Comment {
                root: r.get(3),
                id: r.get(4),
                parent: r.get(5),
                depth: r.get(6),
                created: t(7),
                version: r.get(8),
            },
            Call::DeleteComment { .. } => Row::DelComment {
                version: r.get(3),
                post_author: r.get(4),
                post: r.get(5),
                parent: r.get(6),
                depth: r.get(7),
                created: t(8),
            },
        };
        Ok((false, outcome, result, Some(row), req_at))
    }

    /// Apply the returned row columns to memory (spec 5.4 step 7).
    fn apply(&self, st: &mut State, actor: Uuid, row: &Row) {
        match (self, row) {
            (Call::Register { handle, display_name, .. }, Row::Register { id, version, created }) => {
                st.apply_user(*id, handle, display_name, true, *version as u64, *created, None);
                st.apply_handle(handle, *id);
            }
            (_, Row::Name { version, display_name, handle, created }) => {
                st.apply_user(actor, handle, display_name, true, *version as u64, *created, None);
            }
            (_, Row::Deleted { version, deleted, handle, display_name, created }) => {
                st.apply_user(actor, handle, display_name, false, *version as u64, *created, Some(*deleted));
            }
            (Call::Follow { target, .. }, Row::Edge { active, version, updated }) => {
                if *version > 0 {
                    st.apply_edge(actor, *target, *active, *version as u64, updated.unwrap_or(0));
                }
            }
            (Call::Like { author, post, .. }, Row::Edge { active, version, updated }) => {
                if *version > 0 {
                    st.apply_like(actor, *author, *post, *active, *version as u64, updated.unwrap_or(0));
                }
            }
            (_, Row::Block { lo, hi, lo_hi, hi_lo, version, updated }) => {
                if *version > 0 {
                    st.apply_block(*lo, *hi, *lo_hi, *hi_lo, *version as u64, updated.unwrap_or(0));
                }
            }
            (Call::Post { text, media, .. }, Row::Post { id, ts, version }) => {
                st.apply_post(actor, *id, *ts, text, media.as_deref(), true, *version as u64, None);
            }
            (Call::DeletePost { author, post }, Row::DelPost { version, deleted }) => {
                st.apply_post(*author, *post, uuid_ms(*post), "", None, false, *version as u64, Some(*deleted));
            }
            (Call::Comment { author, post, text, .. }, Row::Comment { root, id, parent, depth, created, version }) => {
                st.apply_comment(*root, *id, *author, *post, actor, *parent, *depth as u8, text, true, *version as u64, *created);
            }
            (Call::DeleteComment { root, comment }, Row::DelComment { version, post_author, post, parent, depth, created }) => {
                st.apply_comment(*root, *comment, *post_author, *post, actor, *parent, *depth as u8, "", false, *version as u64, *created);
            }
            _ => {}
        }
    }
}
