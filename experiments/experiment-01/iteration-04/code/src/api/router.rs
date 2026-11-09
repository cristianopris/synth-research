use super::service::{ApiError, Result};
use crate::common::{Config, pair_bucket, thread_bucket, user_bucket};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use serde_json::Value;
use uuid::Uuid;
#[derive(Clone, Copy, Debug)]
pub struct Route {
    pub shard: usize,
    pub epoch: i64,
}
pub struct Router {
    pub config: Config,
    pools: [Arc<Mutex<Vec<postgres::Client>>>; 4],
    routes: Mutex<HashMap<(String, i16), (Route, Instant)>>,
    /// Set while one thread reloads the route map after expiry (single-flight refresh).
    refreshing: std::sync::atomic::AtomicBool,
}
/// Clears the single-flight flag when the refreshing thread finishes, on every path.
struct RefreshGuard<'a>(&'a std::sync::atomic::AtomicBool);
impl Drop for RefreshGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}
impl Router {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            pools: std::array::from_fn(|_| Arc::new(Mutex::new(Vec::new()))),
            routes: Mutex::new(HashMap::new()),
            refreshing: std::sync::atomic::AtomicBool::new(false),
        }
    }
    pub fn control(&self) -> Result<ControlConnection> {
        let pending = PendingAuthority::new();
        let mut c = crate::common::connect_with_timeout(
            &self.config.control_url,
            Duration::from_millis(remaining_statement_ms()? as u64),
        )
        .map_err(ApiError::authority)?;
        c.batch_execute(&format!(
            "BEGIN; SET LOCAL statement_timeout='{}ms'",
            remaining_statement_ms()?
        ))
        .map_err(ApiError::authority)?;
        Ok(ControlConnection {
            client: c,
            _pending: pending,
        })
    }
    pub fn bucket(ns: &str, a: Uuid, b: Option<Uuid>) -> i16 {
        match ns {
            "PAIR" => pair_bucket(a, b.expect("pair locator")),
            "THREAD" => thread_bucket(a),
            _ => user_bucket(a),
        }
    }
    pub fn route(&self, ns: &str, bucket: i16, refresh: bool) -> Result<Route> {
        let mut _single_flight = None;
        if !refresh {
            let cached = self
                .routes
                .lock()
                .unwrap()
                .get(&(ns.into(), bucket))
                .copied();
            if let Some((r, t)) = cached {
                if t.elapsed() < Duration::from_secs(30) {
                    return Ok(r);
                }
                // Expired: exactly one thread reloads the map; the others keep using the
                // cached route meanwhile, as they already do when control is unreachable.
                // Every shard call re-validates its fences, so a stale route still fails
                // with MOVED and forces a refresh (refresh=true bypasses this).
                if self
                    .refreshing
                    .swap(true, std::sync::atomic::Ordering::AcqRel)
                {
                    return Ok(r);
                }
                _single_flight = Some(RefreshGuard(&self.refreshing));
            }
        }
        let cached = self
            .routes
            .lock()
            .unwrap()
            .get(&(ns.into(), bucket))
            .map(|(r, _)| *r);
        let rows = match self.control().and_then(|mut c| {
            c.query(
                "SELECT namespace,bucket,shard_id,epoch,state FROM ownership",
                &[],
            )
            .map_err(ApiError::authority)
        }) {
            Ok(rows) => rows,
            Err(e) => return cached.ok_or(e),
        };
        let now = Instant::now();
        let mut routes = self.routes.lock().unwrap();
        for row in rows {
            let namespace: String = row.get(0);
            let b: i16 = row.get(1);
            if row.get::<_, String>(4) == "ACTIVE" {
                routes.insert(
                    (namespace, b),
                    (
                        Route {
                            shard: row.get::<_, i16>(2) as usize,
                            epoch: row.get(3),
                        },
                        now,
                    ),
                );
            } else {
                routes.remove(&(namespace, b));
            }
        }
        routes
            .get(&(ns.into(), bucket))
            .map(|(r, _)| *r)
            .ok_or_else(ApiError::unavailable)
    }
    pub fn authority(&self, ns: &str, bucket: i16) -> Result<(Connection, Route)> {
        self.authority_mode(ns, bucket, false)
    }
    pub fn authority_snapshot(&self, ns: &str, bucket: i16) -> Result<(Connection, Route)> {
        self.authority_mode(ns, bucket, true)
    }
    fn authority_mode(&self, ns: &str, bucket: i16, snapshot: bool) -> Result<(Connection, Route)> {
        for refresh in [false, true] {
            let r = self.route(ns, bucket, refresh)?;
            let pending = PendingAuthority::new();
            let client = self.pools[r.shard]
                .lock()
                .unwrap()
                .pop()
                .map(Ok)
                .unwrap_or_else(|| {
                    crate::common::connect_with_timeout(
                        &self.config.shard_urls[r.shard],
                        Duration::from_millis(remaining_statement_ms().unwrap_or(1) as u64),
                    )
                })
                .map_err(ApiError::authority)?;
            let mut c = Connection {
                client: Some(client),
                pool: self.pools[r.shard].clone(),
                _pending: pending,
                clean: false,
            };
            let millis = remaining_statement_ms()?;
            // One simple-protocol message (one round trip): open the transaction, set its
            // limits and check the fence. `ns` is one of three fixed namespaces.
            let begin = if snapshot {
                "BEGIN ISOLATION LEVEL REPEATABLE READ"
            } else {
                "BEGIN"
            };
            debug_assert!(matches!(ns, "USER" | "PAIR" | "THREAD"));
            match c.batch_execute(&format!("{begin}; SET LOCAL statement_timeout='{millis}ms'; SET LOCAL idle_in_transaction_session_timeout='5s'; SET LOCAL TimeZone='UTC'; SELECT check_fence('{ns}',{bucket}::smallint,{}::bigint)", r.epoch)) {
                Ok(_) => return Ok((c, r)),
                Err(e) if e.as_db_error().is_some_and(|d| d.message() == "MOVED") => continue,
                Err(e) => return Err(ApiError::authority(e)),
            }
        }
        Err(ApiError::unavailable())
    }
}

pub struct Connection {
    client: Option<postgres::Client>,
    _pending: PendingAuthority,
    pool: Arc<Mutex<Vec<postgres::Client>>>,
    /// Set when the last message left the session idle (committed); skips the ROLLBACK.
    clean: bool,
}
impl std::ops::Deref for Connection {
    type Target = postgres::Client;
    fn deref(&self) -> &Self::Target {
        self.client.as_ref().unwrap()
    }
}
impl std::ops::DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.client.as_mut().unwrap()
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(mut c) = self.client.take() {
            if !c.is_closed() && (self.clean || c.batch_execute("ROLLBACK").is_ok()) {
                let mut p = self.pool.lock().unwrap();
                // Idle connections kept per shard; sized for API admission concurrency so
                // released connections are reused rather than reopened through the pooler.
                if p.len() < 32 {
                    p.push(c);
                }
            }
        }
    }
}
impl Router {
    pub fn batch_groups(&self, ns: &str, buckets: &[i16]) -> Result<Vec<Vec<i16>>> {
        let mut groups: std::collections::BTreeMap<usize, Vec<i16>> =
            std::collections::BTreeMap::new();
        let mut unique = buckets.to_vec();
        unique.sort();
        unique.dedup();
        for b in unique {
            let r = self.route(ns, b, false)?;
            groups.entry(r.shard).or_default().push(b);
        }
        Ok(groups.into_values().collect())
    }
    pub fn batch_connection(&self, ns: &str, buckets: &[i16]) -> Result<Connection> {
        let mut routes = vec![];
        for b in buckets {
            routes.push(self.route(ns, *b, false)?)
        }
        let (mut c, first) = self.authority(ns, buckets[0])?;
        if routes.iter().any(|r| r.shard != first.shard) {
            return Err(ApiError::unavailable());
        }
        let epochs: Vec<_> = routes.iter().map(|r| r.epoch).collect();
        c.query("SELECT check_fence($1,x.bucket,x.epoch) FROM unnest($2::smallint[],$3::bigint[]) x(bucket,epoch) ORDER BY x.bucket",&[&ns,&buckets,&epochs]).map_err(ApiError::authority)?;
        Ok(c)
    }
    /// Shard-side read assembly: runs `SELECT func(args)` on the shard that owns every
    /// `(namespace, bucket)` in `fences`, in one round trip. The function validates those
    /// fences at the router's epochs in the same snapshot as its reads; a stale route is
    /// refreshed once and retried.
    pub fn read_call(&self, fences: &[(&'static str, i16)], func: &str, args: Value) -> Result<Value> {
        let mut args = args;
        for refresh in [false, true] {
            if refresh {
                // One control read refreshes every cached route.
                let (ns, b) = fences[0];
                self.route(ns, b, true)?;
            }
            let mut shard = None;
            let mut fence_args = Vec::with_capacity(fences.len());
            for (ns, b) in fences {
                let r = self.route(ns, *b, false)?;
                if shard.is_some_and(|s| s != r.shard) {
                    return Err(ApiError::unavailable());
                }
                shard = Some(r.shard);
                fence_args.push(serde_json::json!([ns, b, r.epoch]));
            }
            let shard = shard.ok_or_else(ApiError::invalid)?;
            args["fences"] = Value::Array(fence_args);
            match self.shard_call(shard, func, &args)? {
                Some(v) => return Ok(v),
                None => continue,
            }
        }
        Err(ApiError::unavailable())
    }
    /// `Ok(None)` means the shard answered MOVED.
    fn shard_call(&self, shard: usize, func: &str, args: &Value) -> Result<Option<Value>> {
        let pending = PendingAuthority::new();
        let client = self.pools[shard]
            .lock()
            .unwrap()
            .pop()
            .map(Ok)
            .unwrap_or_else(|| {
                crate::common::connect_with_timeout(
                    &self.config.shard_urls[shard],
                    Duration::from_millis(remaining_statement_ms().unwrap_or(1) as u64),
                )
            })
            .map_err(ApiError::authority)?;
        let mut c = Connection {
            client: Some(client),
            pool: self.pools[shard].clone(),
            _pending: pending,
            clean: false,
        };
        let millis = remaining_statement_ms()?;
        debug_assert!(func.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
        // A JSON document as a standard-conforming SQL string literal.
        let literal = args.to_string().replace('\'', "''");
        let sql = format!(
            "BEGIN; SET LOCAL statement_timeout='{millis}ms'; SET LOCAL TimeZone='UTC'; SELECT {func}('{literal}'::jsonb); COMMIT"
        );
        match c.simple_query(&sql) {
            Ok(messages) => {
                c.clean = true;
                for m in messages {
                    if let postgres::SimpleQueryMessage::Row(row) = m {
                        let text = row.get(0).ok_or_else(ApiError::unavailable)?;
                        return serde_json::from_str(text)
                            .map(Some)
                            .map_err(ApiError::authority);
                    }
                }
                Err(ApiError::unavailable())
            }
            Err(e) => match e.as_db_error().map(|d| d.message()) {
                Some("MOVED") => Ok(None),
                Some("NOT_VISIBLE") => Err(ApiError::hidden()),
                _ => Err(ApiError::authority(e)),
            },
        }
    }
}

thread_local! {static DEADLINE:std::cell::Cell<Option<Instant>>=const{std::cell::Cell::new(None)};}
pub struct Budget {
    previous: Option<Instant>,
}
impl Budget {
    pub fn until(deadline: Instant) -> Self {
        Self {
            previous: DEADLINE
                .with(|d| d.replace(Some(d.get().map_or(deadline, |old| old.min(deadline))))),
        }
    }
    pub fn new(duration: Duration) -> Self {
        let deadline = Instant::now() + duration;
        Self::until(deadline)
    }
}
impl Drop for Budget {
    fn drop(&mut self) {
        DEADLINE.with(|d| d.set(self.previous));
    }
}
fn remaining_statement_ms() -> Result<u128> {
    DEADLINE.with(|d| match d.get() {
        None => Ok(250),
        Some(deadline) => {
            let ms = deadline
                .saturating_duration_since(Instant::now())
                .as_millis();
            if ms <= 1 {
                Err(ApiError {
                    status: 503,
                    code: "AUTHORITY_UNAVAILABLE",
                })
            } else {
                Ok(ms.min(250))
            }
        }
    })
}

// The HTTP deadline distinguishes an exact authority lookup still in progress
// from a completed checked merge that merely exhausted its execution budget.
thread_local! {static AUTHORITY_OBSERVER:std::cell::RefCell<Option<Arc<std::sync::atomic::AtomicUsize>>>=const{std::cell::RefCell::new(None)};}
pub struct AuthorityObserver {
    previous: Option<Arc<std::sync::atomic::AtomicUsize>>,
}
impl AuthorityObserver {
    pub fn new(counter: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        Self {
            previous: AUTHORITY_OBSERVER.with(|s| s.replace(Some(counter))),
        }
    }
}
impl Drop for AuthorityObserver {
    fn drop(&mut self) {
        AUTHORITY_OBSERVER.with(|s| s.replace(self.previous.take()));
    }
}
struct PendingAuthority(Option<Arc<std::sync::atomic::AtomicUsize>>);
impl PendingAuthority {
    fn new() -> Self {
        let counter = AUTHORITY_OBSERVER.with(|s| s.borrow().clone());
        if let Some(c) = &counter {
            c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Self(counter)
    }
}
impl Drop for PendingAuthority {
    fn drop(&mut self) {
        if let Some(c) = &self.0 {
            c.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}
pub struct ControlConnection {
    client: postgres::Client,
    _pending: PendingAuthority,
}
impl std::ops::Deref for ControlConnection {
    type Target = postgres::Client;
    fn deref(&self) -> &Self::Target {
        &self.client
    }
}
impl std::ops::DerefMut for ControlConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.client
    }
}

#[cfg(test)]
mod observer_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[test]
    fn exact_authority_scope_survives_observer_and_clears_on_drop() {
        let counter = Arc::new(AtomicUsize::new(0));
        let observer = AuthorityObserver::new(counter.clone());
        let first = PendingAuthority::new();
        let second = PendingAuthority::new();
        assert_eq!(counter.load(Ordering::SeqCst), 2);
        drop(first);
        assert_eq!(counter.load(Ordering::SeqCst), 1);
        drop(observer);
        let outside = PendingAuthority::new();
        assert_eq!(counter.load(Ordering::SeqCst), 1);
        drop(second);
        drop(outside);
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }
}
