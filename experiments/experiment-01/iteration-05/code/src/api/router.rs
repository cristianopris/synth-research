//! Route cache (stage 5): bucket -> owning shard and epoch, loaded from `control`.
//!
//! Routes are a hint, never an authority. Every shard call checks the fence of every bucket
//! it relies on in its own snapshot: single-subject calls and mutations fail with MOVED on a
//! stale route, which forces one refresh and one retry; feed owner rounds go to every shard
//! and each shard answers only for the buckets it owns at that moment, so feed reads do not
//! depend on routes beyond locating the viewer.
use super::db::{Db, DbError, Pools};
use super::service::{ApiError, Result};
use crate::common::{pair_bucket, thread_bucket, user_bucket};
use std::{
    collections::HashMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
pub struct Route {
    pub shard: usize,
    pub epoch: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ns {
    User,
    Pair,
    Thread,
}
impl Ns {
    pub fn as_str(self) -> &'static str {
        match self {
            Ns::User => "USER",
            Ns::Pair => "PAIR",
            Ns::Thread => "THREAD",
        }
    }
    fn parse(s: &str) -> Option<Self> {
        match s {
            "USER" => Some(Ns::User),
            "PAIR" => Some(Ns::Pair),
            "THREAD" => Some(Ns::Thread),
            _ => None,
        }
    }
}
const ROUTE_TTL: Duration = Duration::from_secs(30);

pub struct Router {
    pub pools: Arc<Pools>,
    routes: RwLock<HashMap<(Ns, i16), (Route, Instant)>>,
    /// Serialises reloads; holds the time the last successful one started.
    refresh: tokio::sync::Mutex<Option<Instant>>,
    background: AtomicBool,
}
impl Router {
    pub fn new(pools: Arc<Pools>) -> Arc<Self> {
        Arc::new(Self {
            pools,
            routes: RwLock::new(HashMap::new()),
            refresh: tokio::sync::Mutex::new(None),
            background: AtomicBool::new(false),
        })
    }
    pub fn bucket(ns: Ns, a: Uuid, b: Option<Uuid>) -> i16 {
        match ns {
            Ns::Pair => pair_bucket(a, b.expect("pair locator")),
            Ns::Thread => thread_bucket(a),
            Ns::User => user_bucket(a),
        }
    }
    pub fn shard(&self, i: usize) -> &Arc<Db> {
        &self.pools.shards[i]
    }
    async fn load(&self) -> std::result::Result<(), DbError> {
        let rows = self
            .pools
            .control
            .query(
                "SELECT namespace,bucket,shard_id,epoch,state FROM ownership",
                &[],
                Duration::from_millis(1000),
            )
            .await?;
        let now = Instant::now();
        let mut routes = self.routes.write().unwrap();
        for row in rows {
            let Some(ns) = Ns::parse(row.get::<_, &str>(0)) else {
                continue;
            };
            let b: i16 = row.get(1);
            if row.get::<_, &str>(4) == "ACTIVE" {
                routes.insert(
                    (ns, b),
                    (
                        Route {
                            shard: row.get::<_, i16>(2) as usize,
                            epoch: row.get(3),
                        },
                        now,
                    ),
                );
            } else {
                routes.remove(&(ns, b));
            }
        }
        Ok(())
    }
    /// Reload the map now (after MOVED, or with no cached route). Concurrent callers share
    /// one reload: a caller that waited for a reload which started after it asked does not
    /// repeat it.
    pub async fn force_refresh(&self) -> Result<()> {
        let asked = Instant::now();
        let mut last = self.refresh.lock().await;
        if last.is_some_and(|t| t >= asked) {
            return Ok(());
        }
        let started = Instant::now();
        let r = self.load().await;
        if r.is_ok() {
            *last = Some(started);
        }
        r.map_err(|_| ApiError::unavailable())
    }
    /// The cached route. An expired one is still used while one background task reloads
    /// the map (a failed reload keeps the cached map, as the stage 1 router did when
    /// control was unreachable). With no cached route the caller waits for a reload.
    pub async fn route(self: &Arc<Self>, ns: Ns, bucket: i16) -> Result<Route> {
        let cached = self.routes.read().unwrap().get(&(ns, bucket)).copied();
        if let Some((r, t)) = cached {
            if t.elapsed() >= ROUTE_TTL && !self.background.swap(true, Ordering::AcqRel) {
                let me = self.clone();
                tokio::spawn(async move {
                    let _ = me.force_refresh().await;
                    me.background.store(false, Ordering::Release);
                });
            }
            return Ok(r);
        }
        self.force_refresh().await?;
        self.routes
            .read()
            .unwrap()
            .get(&(ns, bucket))
            .map(|(r, _)| *r)
            .ok_or_else(ApiError::unavailable)
    }
    /// Shards of every bucket of a namespace with their epochs (comment pages read all
    /// thread buckets).
    pub async fn groups(self: &Arc<Self>, ns: Ns) -> Result<Vec<(usize, Vec<i16>, Vec<i64>)>> {
        let mut groups: std::collections::BTreeMap<usize, (Vec<i16>, Vec<i64>)> =
            Default::default();
        for b in 0..256i16 {
            let r = self.route(ns, b).await?;
            let g = groups.entry(r.shard).or_default();
            g.0.push(b);
            g.1.push(r.epoch);
        }
        Ok(groups.into_iter().map(|(s, (b, e))| (s, b, e)).collect())
    }
}
