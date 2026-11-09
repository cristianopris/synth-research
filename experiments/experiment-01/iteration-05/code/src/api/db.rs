//! Stage 5: the API owns its database sessions.
//!
//! Each database (control and the four shards) gets a few persistent, multiplexed sessions
//! (`tokio-postgres` pipelines concurrent calls on one connection) for single-statement
//! calls, and a small pool of exclusive sessions for explicit transactions. Statements are
//! prepared once per session and results come back in PostgreSQL's binary format.
//!
//! Fault tolerance:
//! - Every call has a client-side time budget (the request's remaining deadline, capped);
//!   sessions also carry a server-side `statement_timeout` backstop.
//! - Each database has a breaker: consecutive failures (refused or broken connections,
//!   timeouts, operator-intervention errors) open it for a back-off that grows to a few
//!   seconds; while open, calls fail at once, and after the back-off one trial call decides.
//! - Each database has a bulkhead: only a bounded number of calls may wait on it, so a hung
//!   database cannot hold every admitted request.
use super::service::ApiError;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio_postgres::{Client, NoTls, Row, Statement, types::ToSql};

/// Persistent multiplexed sessions and idle exclusive (transaction) sessions per shard;
/// `control` (max_connections 20, used for routes and registrations) gets fewer.
const SHARD_SESSIONS: (usize, usize) = (4, 8);
const CONTROL_SESSIONS: (usize, usize) = (2, 2);
/// Calls that may wait on one database at once.
const BULKHEAD: usize = 64;
/// Consecutive failures that open a breaker, and its back-off bounds.
const BREAKER_FAILURES: u32 = 3;
const BACKOFF_MIN_MS: u64 = 500;
const BACKOFF_MAX_MS: u64 = 4000;
/// Time allowed to establish a session (TCP, startup, authentication).
const CONNECT_BUDGET: Duration = Duration::from_millis(1500);

#[derive(Debug)]
pub enum DbError {
    /// The database could not be reached in time: refused, broken, timed out, breaker
    /// open, bulkhead full, or an operator-intervention error.
    Unavailable,
    /// The server answered with an error.
    Server(tokio_postgres::Error),
}
impl DbError {
    pub fn message(&self) -> Option<&str> {
        match self {
            DbError::Server(e) => e.as_db_error().map(|d| d.message()),
            DbError::Unavailable => None,
        }
    }
    pub fn code(&self) -> Option<&str> {
        match self {
            DbError::Server(e) => e.code().map(|c| c.code()),
            DbError::Unavailable => None,
        }
    }
    pub fn is_moved(&self) -> bool {
        self.message() == Some("MOVED")
    }
}
fn classify(e: tokio_postgres::Error) -> DbError {
    match e.code().map(|c| c.code().to_owned()) {
        // Connection exceptions, operator intervention (shutdown, cannot connect now,
        // statement timeout), insufficient resources (too many connections).
        Some(code) if code.starts_with("08") || code.starts_with("57") || code.starts_with("53") => {
            DbError::Unavailable
        }
        Some(_) => DbError::Server(e),
        // No SQLSTATE: the connection closed or an I/O error occurred.
        None => DbError::Unavailable,
    }
}

fn now_ms() -> u64 {
    static T0: OnceLock<Instant> = OnceLock::new();
    T0.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// Per-database breaker.
pub struct Health {
    failures: AtomicU32,
    open_until: AtomicU64,
    backoff: AtomicU64,
    trial: AtomicBool,
    opened: AtomicU64,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Admit {
    Yes,
    Trial,
}
impl Health {
    fn new() -> Self {
        Self {
            failures: AtomicU32::new(0),
            open_until: AtomicU64::new(0),
            backoff: AtomicU64::new(BACKOFF_MIN_MS),
            trial: AtomicBool::new(false),
            opened: AtomicU64::new(0),
        }
    }
    fn admit(&self) -> Option<Admit> {
        let until = self.open_until.load(Ordering::Acquire);
        if until == 0 {
            return Some(Admit::Yes);
        }
        if now_ms() < until {
            return None;
        }
        self.trial
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Admit::Trial)
    }
    fn finish(&self, admit: Admit, ok: Option<bool>) {
        match ok {
            Some(true) => {
                self.failures.store(0, Ordering::Release);
                if self.open_until.load(Ordering::Acquire) != 0 {
                    self.open_until.store(0, Ordering::Release);
                    self.backoff.store(BACKOFF_MIN_MS, Ordering::Release);
                }
            }
            Some(false) => {
                let n = self.failures.fetch_add(1, Ordering::AcqRel) + 1;
                if admit == Admit::Trial || n >= BREAKER_FAILURES {
                    let b = self.backoff.load(Ordering::Acquire);
                    if self.open_until.swap(now_ms() + b, Ordering::AcqRel) == 0 {
                        self.opened.fetch_add(1, Ordering::Relaxed);
                    }
                    self.backoff
                        .store((b * 2).min(BACKOFF_MAX_MS), Ordering::Release);
                }
            }
            None => {}
        }
        if admit == Admit::Trial {
            self.trial.store(false, Ordering::Release);
        }
    }
    pub fn is_open(&self) -> bool {
        let until = self.open_until.load(Ordering::Acquire);
        until != 0 && now_ms() < until
    }
    pub fn times_opened(&self) -> u64 {
        self.opened.load(Ordering::Relaxed)
    }
}

pub struct Session {
    client: Client,
    inflight: AtomicUsize,
    closed: Arc<AtomicBool>,
    statements: Mutex<HashMap<String, Statement>>,
}
impl Session {
    fn usable(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && !self.client.is_closed()
    }
    async fn statement(&self, sql: &str) -> Result<Statement, tokio_postgres::Error> {
        if let Some(s) = self.statements.lock().unwrap().get(sql) {
            return Ok(s.clone());
        }
        let s = self.client.prepare(sql).await?;
        self.statements
            .lock()
            .unwrap()
            .insert(sql.to_owned(), s.clone());
        Ok(s)
    }
}

/// Request-scoped context: the deadline and the number of database calls in flight
/// (a request that hits its deadline while a call is pending answers 503, else 504).
pub struct RequestContext {
    pub deadline: Option<Instant>,
    pub pending: AtomicUsize,
}
tokio::task_local! {
    pub static REQUEST: Arc<RequestContext>;
}
struct Pending(Option<Arc<RequestContext>>);
impl Pending {
    fn new() -> Self {
        let ctx = REQUEST.try_with(|c| c.clone()).ok();
        if let Some(c) = &ctx {
            c.pending.fetch_add(1, Ordering::SeqCst);
        }
        Self(ctx)
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        if let Some(c) = &self.0 {
            c.pending.fetch_sub(1, Ordering::SeqCst);
        }
    }
}
/// The time a call may take: the request's remaining budget, capped. Outside a request the
/// cap applies. Like the stage 1 router, a request with 1 ms or less left fails with 503.
pub fn budget(cap: Duration) -> Result<Duration, ApiError> {
    let deadline = REQUEST.try_with(|c| c.deadline).ok().flatten();
    match deadline {
        None => Ok(cap),
        Some(d) => {
            let left = d.saturating_duration_since(Instant::now());
            if left <= Duration::from_millis(1) {
                Err(ApiError::unavailable())
            } else {
                Ok(left.min(cap))
            }
        }
    }
}

struct Inflight<'a>(&'a AtomicUsize);
impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct Db {
    pub name: String,
    config: tokio_postgres::Config,
    shared_max: usize,
    idle_max: usize,
    shared: RwLock<Vec<Arc<Session>>>,
    growing: AtomicBool,
    idle: Mutex<Vec<Arc<Session>>>,
    pub health: Health,
    inflight: AtomicUsize,
}
impl Db {
    pub fn new(
        name: &str,
        url: &str,
        (shared_max, idle_max): (usize, usize),
    ) -> Result<Arc<Self>, crate::common::AnyError> {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.options("-c statement_timeout=250 -c TimeZone=UTC -c idle_in_transaction_session_timeout=5000");
        config.connect_timeout(Duration::from_millis(1000));
        config.application_name("api");
        Ok(Arc::new(Self {
            name: name.to_owned(),
            config,
            shared_max,
            idle_max,
            shared: RwLock::new(Vec::new()),
            growing: AtomicBool::new(false),
            idle: Mutex::new(Vec::new()),
            health: Health::new(),
            inflight: AtomicUsize::new(0),
        }))
    }
    async fn connect(&self) -> Result<Arc<Session>, DbError> {
        match tokio::time::timeout(CONNECT_BUDGET, self.config.connect(NoTls)).await {
            Ok(Ok((client, connection))) => {
                let closed = Arc::new(AtomicBool::new(false));
                let flag = closed.clone();
                tokio::spawn(async move {
                    let _ = connection.await;
                    flag.store(true, Ordering::Release);
                });
                Ok(Arc::new(Session {
                    client,
                    inflight: AtomicUsize::new(0),
                    closed,
                    statements: Mutex::new(HashMap::new()),
                }))
            }
            _ => Err(DbError::Unavailable),
        }
    }
    fn add_shared(&self, s: Arc<Session>) {
        let mut v = self.shared.write().unwrap();
        v.retain(|x| x.usable());
        if v.len() < self.shared_max {
            v.push(s);
        }
    }
    async fn shared_session(self: &Arc<Self>) -> Result<Arc<Session>, DbError> {
        let (best, live) = {
            let v = self.shared.read().unwrap();
            let live: Vec<&Arc<Session>> = v.iter().filter(|s| s.usable()).collect();
            (
                live.iter()
                    .min_by_key(|s| s.inflight.load(Ordering::Relaxed))
                    .map(|s| (*s).clone()),
                live.len(),
            )
        };
        if let Some(s) = &best {
            if live < self.shared_max && !self.growing.swap(true, Ordering::AcqRel) {
                let me = self.clone();
                tokio::spawn(async move {
                    if let Ok(s) = me.connect().await {
                        me.add_shared(s);
                    }
                    me.growing.store(false, Ordering::Release);
                });
            }
            return Ok(s.clone());
        }
        let s = self.connect().await?;
        self.add_shared(s.clone());
        Ok(s)
    }
    fn enter(&self) -> Result<(Admit, Inflight<'_>), DbError> {
        let admit = self.health.admit().ok_or(DbError::Unavailable)?;
        if self.inflight.fetch_add(1, Ordering::AcqRel) >= BULKHEAD {
            self.inflight.fetch_sub(1, Ordering::AcqRel);
            self.health.finish(admit, None);
            return Err(DbError::Unavailable);
        }
        Ok((admit, Inflight(&self.inflight)))
    }
    fn record(&self, admit: Admit, r: &Result<Vec<Row>, DbError>) {
        self.health.finish(
            admit,
            Some(!matches!(r, Err(DbError::Unavailable))),
        );
    }
    /// One statement on a shared session (an implicit transaction: one snapshot).
    pub async fn query(
        self: &Arc<Self>,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
        cap: Duration,
    ) -> Result<Vec<Row>, DbError> {
        let limit = budget(cap).map_err(|_| DbError::Unavailable)?;
        let (admit, _inflight) = self.enter()?;
        let _pending = Pending::new();
        let work = async {
            let s = self.shared_session().await?;
            s.inflight.fetch_add(1, Ordering::AcqRel);
            let _g = Inflight(&s.inflight);
            let st = s.statement(sql).await.map_err(classify)?;
            s.client.query(&st, params).await.map_err(classify)
        };
        let r = match tokio::time::timeout(limit, work).await {
            Ok(r) => r,
            Err(_) => Err(DbError::Unavailable),
        };
        self.record(admit, &r);
        r
    }
    /// An exclusive session for an explicit transaction. Return it with `Exclusive::done`
    /// only when no transaction is open; a dropped session is closed (the server rolls
    /// back whatever it had open).
    pub async fn exclusive(self: &Arc<Self>) -> Result<Exclusive, DbError> {
        let limit = budget(CONNECT_BUDGET).map_err(|_| DbError::Unavailable)?;
        let admit = self.health.admit().ok_or(DbError::Unavailable)?;
        if self.inflight.fetch_add(1, Ordering::AcqRel) >= BULKHEAD {
            self.inflight.fetch_sub(1, Ordering::AcqRel);
            self.health.finish(admit, None);
            return Err(DbError::Unavailable);
        }
        let pooled = loop {
            let s = self.idle.lock().unwrap().pop();
            match s {
                Some(s) if s.usable() => break Some(s),
                Some(_) => continue,
                None => break None,
            }
        };
        let session = match pooled {
            Some(s) => Ok(s),
            None => match tokio::time::timeout(limit, self.connect()).await {
                Ok(r) => r,
                Err(_) => Err(DbError::Unavailable),
            },
        };
        match session {
            Ok(s) => Ok(Exclusive {
                db: self.clone(),
                session: Some(s),
                clean: false,
                admit,
                outcome: None,
                _pending: Pending::new(),
            }),
            Err(e) => {
                self.inflight.fetch_sub(1, Ordering::AcqRel);
                self.health.finish(admit, Some(false));
                Err(e)
            }
        }
    }
    pub fn open_sessions(&self) -> usize {
        self.shared
            .read()
            .unwrap()
            .iter()
            .filter(|s| s.usable())
            .count()
    }
}

pub struct Exclusive {
    db: Arc<Db>,
    session: Option<Arc<Session>>,
    clean: bool,
    admit: Admit,
    outcome: Option<bool>,
    _pending: Pending,
}
impl Exclusive {
    fn s(&self) -> &Session {
        self.session.as_ref().unwrap()
    }
    fn note<T>(&mut self, r: &Result<T, DbError>) {
        match r {
            Err(DbError::Unavailable) => self.outcome = Some(false),
            _ => {
                if self.outcome.is_none() {
                    self.outcome = Some(true)
                }
            }
        }
    }
    pub async fn batch(&mut self, sql: &str, cap: Duration) -> Result<(), DbError> {
        let limit = budget(cap).map_err(|_| DbError::Unavailable)?;
        let r = match tokio::time::timeout(limit, self.s().client.batch_execute(sql)).await {
            Ok(r) => r.map_err(classify),
            Err(_) => Err(DbError::Unavailable),
        };
        self.note(&r);
        r
    }
    pub async fn query(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
        cap: Duration,
    ) -> Result<Vec<Row>, DbError> {
        let limit = budget(cap).map_err(|_| DbError::Unavailable)?;
        let work = async {
            let st = self.s().statement(sql).await.map_err(classify)?;
            self.s().client.query(&st, params).await.map_err(classify)
        };
        let r = match tokio::time::timeout(limit, work).await {
            Ok(r) => r,
            Err(_) => Err(DbError::Unavailable),
        };
        self.note(&r);
        r
    }
    /// `BEGIN; <set>` + one statement + `COMMIT`, written back to back (one round trip).
    /// Returns the statement's rows and whether the commit's outcome is known; an unknown
    /// outcome (the connection broke after the commit was sent) must be resolved by key.
    pub async fn pipelined_transaction(
        &mut self,
        begin: &str,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
        cap: Duration,
    ) -> (Result<Vec<Row>, DbError>, bool) {
        let limit = match budget(cap) {
            Ok(l) => l,
            Err(_) => return (Err(DbError::Unavailable), true),
        };
        let st = match tokio::time::timeout(limit, self.s().statement(sql)).await {
            Ok(Ok(st)) => st,
            Ok(Err(e)) => {
                let r = Err(classify(e));
                self.note(&r);
                return (r, true);
            }
            Err(_) => {
                self.outcome = Some(false);
                return (Err(DbError::Unavailable), true);
            }
        };
        let client = &self.session.as_ref().unwrap().client;
        let work = async {
            tokio::join!(
                client.batch_execute(begin),
                client.query(&st, params),
                client.batch_execute("COMMIT")
            )
        };
        match tokio::time::timeout(limit, work).await {
            Ok((Ok(()), rows, Ok(()))) => {
                let r = rows.map_err(classify);
                self.note(&r);
                if r.is_ok() {
                    self.clean = true;
                }
                // After a statement error the COMMIT reports ROLLBACK: the session is idle.
                if matches!(r, Err(DbError::Server(_))) {
                    self.clean = true;
                }
                (r, true)
            }
            Ok((Err(e), _, _)) => {
                // BEGIN failed: nothing ran in a transaction we opened.
                let r = Err(classify(e));
                self.note(&r);
                (r, true)
            }
            Ok((Ok(()), rows, Err(e))) => {
                self.outcome = Some(false);
                match rows {
                    // The statement failed and so did the session: nothing committed.
                    Err(se) if se.code().is_some() => (Err(DbError::Server(se)), true),
                    _ => (Err(classify(e)), false),
                }
            }
            Err(_) => {
                self.outcome = Some(false);
                (Err(DbError::Unavailable), false)
            }
        }
    }
    pub fn done(mut self) {
        self.clean = true;
    }
}
impl Drop for Exclusive {
    fn drop(&mut self) {
        self.db.inflight.fetch_sub(1, Ordering::AcqRel);
        self.db.health.finish(self.admit, self.outcome);
        if let Some(s) = self.session.take() {
            if self.clean && s.usable() {
                let mut idle = self.db.idle.lock().unwrap();
                if idle.len() < self.db.idle_max {
                    idle.push(s);
                }
            }
        }
    }
}

/// Control and the four shards.
pub struct Pools {
    pub control: Arc<Db>,
    pub shards: [Arc<Db>; 4],
}
impl Pools {
    pub fn new(config: &crate::common::Config) -> Result<Self, crate::common::AnyError> {
        Ok(Self {
            control: Db::new("control", &config.control_url, CONTROL_SESSIONS)?,
            shards: [
                Db::new("shard0", &config.shard_urls[0], SHARD_SESSIONS)?,
                Db::new("shard1", &config.shard_urls[1], SHARD_SESSIONS)?,
                Db::new("shard2", &config.shard_urls[2], SHARD_SESSIONS)?,
                Db::new("shard3", &config.shard_urls[3], SHARD_SESSIONS)?,
            ],
        })
    }
    pub fn health(&self) -> serde_json::Value {
        let one = |d: &Db| {
            serde_json::json!({"open":d.health.is_open(),"times_opened":d.health.times_opened(),"sessions":d.open_sessions()})
        };
        serde_json::json!({"control":one(&self.control),"shard0":one(&self.shards[0]),"shard1":one(&self.shards[1]),"shard2":one(&self.shards[2]),"shard3":one(&self.shards[3])})
    }
}
