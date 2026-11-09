//! Stage 5: round-based shard RPC.
//!
//! Every request is at most two rounds of shard calls, each round one statement per shard
//! involved, run in parallel over the API's own persistent sessions (`super::db`). Owner
//! shards verify and hydrate their share in one call; the API merges, checks and writes
//! each response once. Home-feed pages degrade instead of failing when an owner shard is
//! unavailable (see `feed`); single-subject reads and writes fail with 503.
use super::{
    db::{DbError, Exclusive},
    router::{Ns, Route, Router},
    telemetry,
    tokens::Signer,
};
use crate::common::{pair_bucket, thread_bucket, user_bucket};
use chrono::{DateTime, Duration, Utc};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BinaryHeap, HashMap, HashSet},
    io::Write,
    sync::Arc,
    time::{Duration as StdDuration, Instant},
};
use tokio_postgres::Row;
use uuid::Uuid;
pub type Result<T> = std::result::Result<T, ApiError>;
#[derive(Debug)]
pub struct ApiError {
    pub status: u16,
    pub code: &'static str,
}
impl ApiError {
    pub fn invalid() -> Self {
        Self {
            status: 400,
            code: "INVALID_ARGUMENT",
        }
    }
    pub fn unavailable() -> Self {
        Self {
            status: 503,
            code: "AUTHORITY_UNAVAILABLE",
        }
    }
    pub fn authority<E>(_e: E) -> Self {
        Self::unavailable()
    }
    pub fn hidden() -> Self {
        Self {
            status: 404,
            code: "NOT_VISIBLE",
        }
    }
    pub fn reset() -> Self {
        Self {
            status: 409,
            code: "CURSOR_RESET",
        }
    }
    pub fn forbidden() -> Self {
        Self {
            status: 403,
            code: "FORBIDDEN",
        }
    }
    fn deadline() -> Self {
        Self {
            status: 504,
            code: "DEADLINE",
        }
    }
}
/// A response: a pre-rendered 200 JSON body, or a `{"status","body"}` envelope as the
/// mutation functions return it.
pub enum Out {
    Body(Vec<u8>),
    Value(Value),
}
pub struct Service {
    pub router: Arc<Router>,
    pub signer: Signer,
    /// Synthetic fixture tokens; replaced in place when a reseed rewrites the token file.
    pub credentials: std::sync::RwLock<HashMap<String, Uuid>>,
}
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub version: u8,
    pub kind: String,
    pub viewer_id: Uuid,
    pub dataset_epoch: Uuid,
    pub graph_version: i64,
    pub feed_generation: i64,
    pub window_start: DateTime<Utc>,
    pub upper_id: Uuid,
    pub last_consumed_id: Option<Uuid>,
    pub expires_at: DateTime<Utc>,
    pub locator: Option<String>,
    pub last_path: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub version: u8,
    pub actor: Uuid,
    pub author_id: Uuid,
    pub post_id: Uuid,
    pub request_key: Uuid,
    pub root_id: Uuid,
    pub expires_at: DateTime<Utc>,
}

/// Rows fetched per candidate stream per round. Streams are buffers over ordered
/// candidates; the size only changes how often a stream is refilled.
const STREAM_ROWS: i32 = 64;
/// Candidates hydrated speculatively per owner in round 2 (one discovery batch).
const BATCH: usize = 64;
/// The viewer's likes inside the window returned by round 1; beyond it the page's liked
/// flags are looked up for its items only.
const LIKED_CAP: i32 = 512;
const CAP_READ: StdDuration = StdDuration::from_millis(300);
const CAP_MUTATE: StdDuration = StdDuration::from_millis(1200);
const CAP_CONTROL: StdDuration = StdDuration::from_millis(1000);
const FEED_BUDGET: StdDuration = StdDuration::from_millis(500);
const DISCOVERY_BUDGET: StdDuration = StdDuration::from_millis(400);
/// Time kept back from the feed deadline for rendering when an owner round waits.
const RENDER_MARGIN: StdDuration = StdDuration::from_millis(50);

const SQL_FEED_VIEWER: &str = "SELECT * FROM api_feed_viewer($1,$2,$3,$4,$5,$6,$7,$8,$9)";
const SQL_FEED_OWNER: &str =
    "SELECT * FROM api_feed_owner($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)";
const SQL_POINT: &str = "SELECT * FROM api_point($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)";
const SQL_TIMELINE: &str = "SELECT * FROM api_timeline($1,$2,$3,$4,$5)";
const SQL_TIMELINE_VIEWER: &str = "SELECT * FROM api_timeline_viewer($1,$2,$3,$4,$5)";
const SQL_RETRY: &str = "SELECT api_retry($1,$2,$3,$4,$5)";
const SQL_MUTATE: &str = "SELECT api_mutate($1,$2,$3,$4,$5)";

fn db_error(e: DbError) -> ApiError {
    let msg = e.message().unwrap_or("");
    if msg.contains("IDEMPOTENCY_CONFLICT") {
        ApiError {
            status: 409,
            code: "IDEMPOTENCY_CONFLICT",
        }
    } else if msg.contains("FORBIDDEN") {
        ApiError::forbidden()
    } else if msg.contains("INVALID_ARGUMENT") {
        ApiError::invalid()
    } else if msg.contains("NOT_VISIBLE") || msg.contains("NOT_FOUND") {
        ApiError::hidden()
    } else if msg.contains("OVERLOADED") {
        ApiError {
            status: 429,
            code: "OVERLOADED",
        }
    } else {
        ApiError::unavailable()
    }
}
/// Read errors: NOT_VISIBLE is the subject's own answer; everything else is 503.
fn read_error(e: DbError) -> ApiError {
    if e.message() == Some("NOT_VISIBLE") {
        ApiError::hidden()
    } else {
        ApiError::unavailable()
    }
}
pub fn id(v: &Value, name: &str) -> Result<Uuid> {
    v.get(name)
        .and_then(Value::as_str)
        .ok_or_else(ApiError::invalid)?
        .parse()
        .map_err(|_| ApiError::invalid())
}
pub fn upper_id(now: DateTime<Utc>) -> Uuid {
    let ms = now.timestamp_millis() as u64;
    let mut b = [255; 16];
    b[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    b[6] = 0x7f;
    b[8] = 0xbf;
    Uuid::from_bytes(b)
}

// ---- typed rows -------------------------------------------------------------------------
fn kind(r: &Row) -> i16 {
    r.get(0)
}
fn u1(r: &Row) -> Option<Uuid> {
    r.get(1)
}
fn u2(r: &Row) -> Option<Uuid> {
    r.get(2)
}
fn n(r: &Row, i: usize) -> Option<i64> {
    r.get(7 + i)
}
fn s(r: &Row, i: usize) -> Option<&str> {
    r.get(3 + i)
}
fn need<T>(v: Option<T>) -> Result<T> {
    v.ok_or_else(ApiError::unavailable)
}
/// The freshness rows of one call, rendered once as the contract's Freshness array.
fn fresh_fragment(rows: &[Row]) -> Result<Arc<str>> {
    let mut out = Vec::with_capacity(720);
    out.push(b'[');
    let mut first = true;
    for r in rows.iter().filter(|r| kind(r) == 7) {
        if !first {
            out.push(b',');
        }
        first = false;
        let age: f64 = r.get::<_, Option<f64>>(12).unwrap_or(0.0);
        let age = (age * 1e6).round() / 1e6;
        out.extend_from_slice(b"{\"age_seconds\":");
        serde_json::to_writer(&mut out, &age).map_err(ApiError::authority)?;
        write!(
            out,
            ",\"counter_applied_through\":{},\"feed_applied_through\":{},\"incarnation\":\"{}\",\"received_through\":{},\"source_id\":{}}}",
            need(n(r, 4))?,
            need(n(r, 3))?,
            need(u1(r))?,
            need(n(r, 2))?,
            need(n(r, 1))?
        )
        .map_err(ApiError::authority)?;
    }
    out.push(b']');
    Ok(Arc::from(String::from_utf8(out).map_err(ApiError::authority)?))
}
#[derive(Clone)]
struct Post {
    author: Uuid,
    id: Uuid,
    ts: DateTime<Utc>,
    body: String,
    media: Option<String>,
    handle: String,
    display: String,
    likes: i64,
    fresh: Arc<str>,
}
fn post_from(r: &Row, fresh: &Arc<str>) -> Result<Post> {
    Ok(Post {
        author: need(u1(r))?,
        id: need(u2(r))?,
        ts: need(r.get::<_, Option<DateTime<Utc>>>(3))?,
        body: need(s(r, 1))?.to_owned(),
        media: s(r, 2).map(str::to_owned),
        handle: need(s(r, 3))?.to_owned(),
        display: need(s(r, 4))?.to_owned(),
        likes: need(n(r, 1))?,
        fresh: fresh.clone(),
    })
}
/// One feed item, keys in the order the stage 4 API emitted them (alphabetical).
fn write_item(out: &mut Vec<u8>, p: &Post, liked: bool) {
    let _ = write!(out, "{{\"author_id\":\"{}\",\"body\":", p.author);
    let _ = serde_json::to_writer(&mut *out, &p.body);
    out.extend_from_slice(b",\"counter_freshness\":");
    out.extend_from_slice(p.fresh.as_bytes());
    out.extend_from_slice(b",\"display_name\":");
    let _ = serde_json::to_writer(&mut *out, &p.display);
    out.extend_from_slice(b",\"handle\":");
    let _ = serde_json::to_writer(&mut *out, &p.handle);
    let _ = write!(out, ",\"like_count\":{},\"media_key\":", p.likes);
    let _ = serde_json::to_writer(&mut *out, &p.media);
    let _ = write!(out, ",\"post_id\":\"{}\",\"post_ts\":", p.id);
    let _ = serde_json::to_writer(&mut *out, &p.ts);
    let _ = write!(out, ",\"viewer_liked\":{liked}}}");
}
fn json_str(out: &mut Vec<u8>, v: &impl Serialize) {
    let _ = serde_json::to_writer(&mut *out, v);
}

// ---- feed state -------------------------------------------------------------------------
#[derive(Clone)]
struct Candidate {
    author: Uuid,
    id: Uuid,
    follow_version: Option<i64>,
}
#[derive(Clone)]
struct Stream {
    author: Option<Uuid>,
    rows: Vec<Candidate>,
    position: usize,
    bound: Option<Uuid>,
    exhausted: bool,
}
impl Stream {
    fn loaded(author: Option<Uuid>, rows: Vec<Candidate>, bound: Option<Uuid>) -> Self {
        Stream {
            author,
            exhausted: rows.len() < STREAM_ROWS as usize,
            bound: rows.last().map(|r| r.id).or(bound),
            rows,
            position: 0,
        }
    }
}
struct Window {
    start: DateTime<Utc>,
    upper: Uuid,
}
struct Open {
    graph: i64,
    generation: i64,
    epoch: Uuid,
    follows: HashMap<Uuid, i64>,
    freshness: Arc<str>,
    local: Vec<Candidate>,
    own: Vec<Candidate>,
    liked: HashSet<Uuid>,
    liked_overflow: bool,
}
/// What the owner rounds of one page established.
#[derive(Default)]
struct Owners {
    /// USER and PAIR buckets each answering shard owned, and which shard.
    user: HashMap<i16, usize>,
    pair: HashMap<i16, usize>,
    /// Posts whose owner attempted hydration (absent from `posts`: not visible).
    attempted: HashSet<Uuid>,
    posts: HashMap<Uuid, Post>,
    /// Followees the viewer blocks or is blocked by.
    blocked: HashSet<Uuid>,
    /// Some needed owner could not be reached, so posts may be missing.
    degraded: bool,
    omitted: u64,
}
enum Verdict {
    Show,
    Hidden,
    Omitted,
}
impl Owners {
    fn verdict(&self, viewer: Uuid, c: &Candidate) -> Verdict {
        if !self.user.contains_key(&user_bucket(c.author)) {
            return Verdict::Omitted;
        }
        if c.author != viewer {
            if !self.pair.contains_key(&pair_bucket(viewer, c.author)) {
                return Verdict::Omitted;
            }
            if self.blocked.contains(&c.author) {
                return Verdict::Hidden;
            }
        }
        if !self.attempted.contains(&c.id) {
            return Verdict::Omitted;
        }
        if self.posts.contains_key(&c.id) {
            Verdict::Show
        } else {
            Verdict::Hidden
        }
    }
}
struct Followee {
    id: Uuid,
    ub: i16,
    pb: i16,
}

// ---- single-subject reads -----------------------------------------------------------------
/// One shard's share of a single-subject read: the fences it must hold and what to read.
#[derive(Default)]
struct Point {
    fences: Vec<(Ns, i16)>,
    viewer: Option<Uuid>,
    liked: Vec<(Uuid, Uuid)>,
    users: Vec<Uuid>,
    posts: Vec<(Uuid, Uuid)>,
    pairs: Vec<(Uuid, Uuid)>,
}
#[derive(Default)]
struct PointResult {
    viewer_active: Option<bool>,
    liked: HashSet<Uuid>,
    users: HashMap<Uuid, Value>,
    posts: HashMap<Uuid, Post>,
    blocked: HashSet<(Uuid, Uuid)>,
}

impl Service {
    pub fn actor(&self, authorization: &str) -> Result<Uuid> {
        authorization
            .strip_prefix("Bearer ")
            .and_then(|t| self.credentials.read().unwrap().get(t).copied())
            .ok_or(ApiError {
                status: 401,
                code: "UNAUTHENTICATED",
            })
    }
    fn shard(&self, i: usize) -> &Arc<super::db::Db> {
        self.router.shard(i)
    }
    /// Runs every part on its owner (parts with the same owner share one call), all in
    /// parallel. A stale route (MOVED) refreshes the routes and retries once; an owner
    /// that cannot be reached, or still answers MOVED, fails the read with 503.
    async fn point(&self, parts: Vec<Point>) -> Result<PointResult> {
        for attempt in 0..2 {
            if attempt == 1 {
                self.router.force_refresh().await?;
            }
            let mut by_shard: std::collections::BTreeMap<usize, Point> = Default::default();
            for p in &parts {
                let mut shard = None;
                for (ns, b) in &p.fences {
                    let r = self.router.route(*ns, *b).await?;
                    if shard.is_some_and(|s| s != r.shard) {
                        return Err(ApiError::unavailable());
                    }
                    shard = Some(r.shard);
                }
                let e = by_shard.entry(shard.ok_or_else(ApiError::invalid)?).or_default();
                e.fences.extend(p.fences.iter().copied());
                if p.viewer.is_some() {
                    e.viewer = p.viewer;
                }
                e.liked.extend(p.liked.iter().copied());
                e.users.extend(p.users.iter().copied());
                e.posts.extend(p.posts.iter().copied());
                e.pairs.extend(p.pairs.iter().copied());
            }
            let calls = by_shard.iter().map(|(shard, p)| {
                let f_ns: Vec<&str> = p.fences.iter().map(|(ns, _)| ns.as_str()).collect();
                let f_b: Vec<i16> = p.fences.iter().map(|(_, b)| *b).collect();
                let la: Vec<Uuid> = p.liked.iter().map(|x| x.0).collect();
                let lp: Vec<Uuid> = p.liked.iter().map(|x| x.1).collect();
                let pa: Vec<Uuid> = p.posts.iter().map(|x| x.0).collect();
                let pp: Vec<Uuid> = p.posts.iter().map(|x| x.1).collect();
                let lo: Vec<Uuid> = p.pairs.iter().map(|x| x.0).collect();
                let hi: Vec<Uuid> = p.pairs.iter().map(|x| x.1).collect();
                let viewer = p.viewer;
                let users = p.users.clone();
                let db = self.shard(*shard).clone();
                async move {
                    db.query(
                        SQL_POINT,
                        &[&f_ns, &f_b, &viewer, &la, &lp, &users, &pa, &pp, &lo, &hi],
                        CAP_READ,
                    )
                    .await
                }
            });
            let results = join_all(calls).await;
            if results.iter().any(|r| matches!(r, Err(e) if e.is_moved())) {
                continue;
            }
            let mut out = PointResult::default();
            for r in results {
                let rows = r.map_err(read_error)?;
                let fresh = fresh_fragment(&rows)?;
                for row in &rows {
                    match kind(row) {
                        13 => out.viewer_active = Some(row.get::<_, Option<bool>>(13) == Some(true)),
                        5 => {
                            out.liked.insert(need(u2(row))?);
                        }
                        12 => {
                            out.users.insert(
                                need(u1(row))?,
                                json!({"handle":s(row,1),"display_name":s(row,2),"state":s(row,3),"feed_mode":s(row,4),"graph_version":n(row,1)}),
                            );
                        }
                        10 => {
                            let p = post_from(row, &fresh)?;
                            out.posts.insert(p.id, p);
                        }
                        11 => {
                            out.blocked.insert((need(u1(row))?, need(u2(row))?));
                        }
                        _ => {}
                    }
                }
            }
            return Ok(out);
        }
        Err(ApiError::unavailable())
    }
    /// A user's profile when ACTIVE (404 otherwise), as the stage 1 API answered it.
    pub async fn user(&self, id: Uuid) -> Result<Value> {
        let r = self
            .point(vec![Point {
                fences: vec![(Ns::User, user_bucket(id))],
                users: vec![id],
                ..Default::default()
            }])
            .await?;
        let u = r.users.get(&id).ok_or_else(ApiError::hidden)?;
        if u["state"] != "ACTIVE" {
            return Err(ApiError::hidden());
        }
        Ok(
            json!({"user_id":id,"handle":u["handle"],"display_name":u["display_name"],"feed_mode":u["feed_mode"],"graph_version":u["graph_version"]}),
        )
    }
    pub async fn blocked(&self, a: Uuid, b: Uuid) -> Result<bool> {
        if a == b {
            return Ok(false);
        }
        let (lo, hi) = if a < b { (a, b) } else { (b, a) };
        let r = self
            .point(vec![Point {
                fences: vec![(Ns::Pair, pair_bucket(a, b))],
                pairs: vec![(lo, hi)],
                ..Default::default()
            }])
            .await?;
        Ok(r.blocked.contains(&(lo, hi)))
    }
    /// Viewer state, post and author state, block pair, like sum and viewer like: one
    /// parallel round on the viewer's, author's and pair's owners.
    async fn post_view(&self, viewer: Uuid, author: Uuid, post: Uuid) -> Result<(Post, bool)> {
        let mut parts = vec![
            Point {
                fences: vec![(Ns::User, user_bucket(viewer))],
                viewer: Some(viewer),
                liked: vec![(author, post)],
                ..Default::default()
            },
            Point {
                fences: vec![(Ns::User, user_bucket(author))],
                posts: vec![(author, post)],
                ..Default::default()
            },
        ];
        let pair = (viewer.min(author), viewer.max(author));
        if author != viewer {
            parts.push(Point {
                fences: vec![(Ns::Pair, pair_bucket(viewer, author))],
                pairs: vec![pair],
                ..Default::default()
            });
        }
        let r = self.point(parts).await?;
        if r.viewer_active != Some(true) {
            return Err(ApiError::hidden());
        }
        if author != viewer && r.blocked.contains(&pair) {
            return Err(ApiError::hidden());
        }
        let p = r.posts.get(&post).cloned().ok_or_else(ApiError::hidden)?;
        Ok((p, r.liked.contains(&post)))
    }
    pub async fn visible_post(&self, viewer: Uuid, author: Uuid, post: Uuid) -> Result<Out> {
        let (p, liked) = self.post_view(viewer, author, post).await?;
        let mut out = Vec::with_capacity(1300);
        write_item(&mut out, &p, liked);
        Ok(Out::Body(out))
    }

    // ---- viewer snapshot ------------------------------------------------------------------
    async fn viewer_round(
        &self,
        viewer: Uuid,
        window: Option<(&Window, Option<Uuid>)>,
        follows: bool,
        cap: StdDuration,
    ) -> Result<Open> {
        let vb = user_bucket(viewer);
        let now = Utc::now();
        let (ws, up, bound) = match window {
            Some((w, b)) => (w.start, w.upper, b),
            None => (now - Duration::days(7), upper_id(now), None),
        };
        let streams = window.is_some();
        let rows_n = STREAM_ROWS;
        let liked_cap = LIKED_CAP;
        for attempt in 0..2 {
            if attempt == 1 {
                self.router.force_refresh().await?;
            }
            let r = self.router.route(Ns::User, vb).await?;
            let rows = match self
                .shard(r.shard)
                .query(
                    SQL_FEED_VIEWER,
                    &[&viewer, &vb, &ws, &up, &bound, &rows_n, &follows, &streams, &liked_cap],
                    cap,
                )
                .await
            {
                Ok(rows) => rows,
                Err(e) if e.is_moved() => continue,
                Err(e) => return Err(read_error(e)),
            };
            let mut open = Open {
                graph: 0,
                generation: 0,
                epoch: Uuid::nil(),
                follows: HashMap::new(),
                freshness: fresh_fragment(&rows)?,
                local: vec![],
                own: vec![],
                liked: HashSet::new(),
                liked_overflow: false,
            };
            let mut meta = false;
            for row in &rows {
                match kind(row) {
                    1 => {
                        meta = true;
                        open.epoch = need(u1(row))?;
                        open.graph = need(n(row, 1))?;
                        open.generation = need(n(row, 2))?;
                    }
                    2 => {
                        open.follows.insert(need(u1(row))?, need(n(row, 1))?);
                    }
                    3 => open.local.push(Candidate {
                        author: need(u1(row))?,
                        id: need(u2(row))?,
                        follow_version: n(row, 1),
                    }),
                    4 => open.own.push(Candidate {
                        author: viewer,
                        id: need(u2(row))?,
                        follow_version: None,
                    }),
                    5 => {
                        open.liked.insert(need(u2(row))?);
                    }
                    6 => open.liked_overflow = true,
                    _ => {}
                }
            }
            if !meta {
                return Err(ApiError::unavailable());
            }
            return Ok(open);
        }
        Err(ApiError::unavailable())
    }
    fn check_cursor(
        c: Cursor,
        viewer: Uuid,
        kind: &str,
        graph: i64,
        generation: i64,
        epoch: Uuid,
        locator: Option<String>,
    ) -> Result<Cursor> {
        if c.version != 1
            || c.kind != kind
            || c.viewer_id != viewer
            || c.expires_at <= Utc::now()
            || c.graph_version != graph
            || c.feed_generation != generation
            || c.dataset_epoch != epoch
            || c.locator != locator
        {
            return Err(ApiError::reset());
        }
        Ok(c)
    }
    fn cursor(
        signer: &Signer,
        viewer: Uuid,
        kind: &str,
        token: Option<&str>,
        graph: i64,
        generation: i64,
        epoch: Uuid,
        locator: Option<String>,
    ) -> Result<Cursor> {
        if let Some(t) = token {
            let c: Cursor = signer.verify(t)?;
            return Self::check_cursor(c, viewer, kind, graph, generation, epoch, locator);
        }
        Ok(Self::new_cursor(
            Utc::now(),
            viewer,
            kind,
            graph,
            generation,
            epoch,
            locator,
        ))
    }
    fn new_cursor(
        now: DateTime<Utc>,
        viewer: Uuid,
        kind: &str,
        graph: i64,
        generation: i64,
        epoch: Uuid,
        locator: Option<String>,
    ) -> Cursor {
        Cursor {
            version: 1,
            kind: kind.into(),
            viewer_id: viewer,
            dataset_epoch: epoch,
            graph_version: graph,
            feed_generation: generation,
            window_start: now - Duration::days(7),
            upper_id: upper_id(now),
            last_consumed_id: None,
            expires_at: now + Duration::minutes(5),
            locator,
            last_path: None,
        }
    }

    // ---- home feed --------------------------------------------------------------------------
    /// Time an owner round may take: what is left of the page budget minus the render
    /// margin, capped like any read. `None`: no time left to wait for an owner.
    fn owner_budget(deadline: Instant) -> Option<StdDuration> {
        let left = deadline
            .saturating_duration_since(Instant::now())
            .checked_sub(RENDER_MARGIN)?;
        (left > StdDuration::from_millis(5)).then(|| left.min(CAP_READ))
    }
    /// One owner call on one shard. Records coverage, stream candidates, hydrated posts,
    /// blocks and which posts it attempted; returns the stream candidates by author.
    #[allow(clippy::too_many_arguments)]
    async fn owner_call(
        &self,
        shard: usize,
        viewer: Uuid,
        followees: &[(Uuid, i16, Option<i16>, Option<Uuid>)],
        discover: bool,
        pull_filter: bool,
        window: &Window,
        bound: Option<Uuid>,
        cands: &[(Uuid, Uuid)],
        lim: Option<i32>,
        deadline: Instant,
    ) -> std::result::Result<Vec<Row>, DbError> {
        let Some(cap) = Self::owner_budget(deadline) else {
            return Err(DbError::Unavailable);
        };
        let f_id: Vec<Uuid> = followees.iter().map(|f| f.0).collect();
        let f_ub: Vec<i16> = followees.iter().map(|f| f.1).collect();
        // Pairs are checked only when asked (round 2: every followee carries its pair
        // bucket); refill and hydration rounds pass none, and the function then checks none.
        let f_pb: Vec<i16> = followees.iter().filter_map(|f| f.2).collect();
        let f_bound: Vec<Option<Uuid>> = followees.iter().map(|f| f.3).collect();
        let c_author: Vec<Uuid> = cands.iter().map(|c| c.0).collect();
        let c_post: Vec<Uuid> = cands.iter().map(|c| c.1).collect();
        let c_ub: Vec<i16> = cands.iter().map(|c| user_bucket(c.0)).collect();
        let rows_n = STREAM_ROWS;
        self.shard(shard)
            .query(
                SQL_FEED_OWNER,
                &[
                    &viewer,
                    &f_id,
                    &f_ub,
                    &f_pb,
                    &f_bound,
                    &discover,
                    &pull_filter,
                    &window.start,
                    &window.upper,
                    &bound,
                    &rows_n,
                    &c_author,
                    &c_post,
                    &c_ub,
                    &lim,
                ],
                cap,
            )
            .await
    }
    /// Folds one owner answer into the page state. `sent`: candidates the call was asked to
    /// hydrate. Returns its stream candidates by author (newest first).
    fn absorb(
        st: &mut Owners,
        shard: usize,
        rows: &[Row],
        sent: &[(Uuid, Uuid)],
        tel: &telemetry::FeedAttempt,
    ) -> Result<HashMap<Uuid, Vec<Uuid>>> {
        let fresh = fresh_fragment(rows)?;
        let mut streams: HashMap<Uuid, Vec<Uuid>> = HashMap::new();
        let mut cut: Option<Uuid> = None;
        let mut owned_users = HashSet::new();
        let mut pairs = false;
        for row in rows {
            match kind(row) {
                8 => {
                    let b = need(n(row, 1))? as i16;
                    if s(row, 1) == Some("USER") {
                        st.user.insert(b, shard);
                        owned_users.insert(b);
                    } else {
                        st.pair.insert(b, shard);
                        pairs = true;
                    }
                }
                9 => streams.entry(need(u1(row))?).or_default().push(need(u2(row))?),
                10 => {
                    let p = post_from(row, &fresh)?;
                    st.posts.insert(p.id, p);
                }
                11 => {
                    let (lo, hi) = (need(u1(row))?, need(u2(row))?);
                    // The other member of the pair is the followee.
                    st.blocked.insert(lo);
                    st.blocked.insert(hi);
                }
                14 => cut = u2(row),
                _ => {}
            }
        }
        if pairs {
            tel.block_batch();
        }
        let reaches = |p: &Uuid| cut.is_none_or(|c| *p >= c);
        for (a, p) in sent {
            if owned_users.contains(&user_bucket(*a)) && reaches(p) {
                st.attempted.insert(*p);
            }
        }
        for ids in streams.values() {
            for p in ids {
                if reaches(p) {
                    st.attempted.insert(*p);
                }
            }
        }
        Ok(streams)
    }
    pub async fn feed(&self, viewer: Uuid, limit: usize, token: Option<&str>) -> Result<Out> {
        let mut tel = telemetry::begin();
        if !(1..=50).contains(&limit) {
            return Err(ApiError::invalid());
        }
        let start = Instant::now();
        let deadline = start + FEED_BUDGET;
        // The token is verified before the viewer's shard is read so the first round can
        // already carry the continuation window; its errors are reported after the viewer
        // check, as before.
        let parsed = token.map(|t| self.signer.verify::<Cursor>(t));
        let now = Utc::now();
        let window = match &parsed {
            Some(Ok(c)) => Window {
                start: c.window_start,
                upper: c.upper_id,
            },
            _ => Window {
                start: now - Duration::days(7),
                upper: upper_id(now),
            },
        };
        let resume = match &parsed {
            Some(Ok(c)) => c.last_consumed_id,
            _ => None,
        };
        // Round 1: the viewer's own shard (required: the viewer's state and follows are the
        // read's subject).
        let open = self
            .viewer_round(viewer, Some((&window, resume)), true, CAP_READ)
            .await?;
        let (graph, generation, epoch) = (open.graph, open.generation, open.epoch);
        let mut cursor = match parsed {
            Some(c) => Self::check_cursor(c?, viewer, "feed", graph, generation, epoch, None)?,
            None => Self::new_cursor(now, viewer, "feed", graph, generation, epoch, None),
        };
        let follows = open.follows;
        let fl: Vec<Followee> = follows
            .keys()
            .map(|f| Followee {
                id: *f,
                ub: user_bucket(*f),
                pb: pair_bucket(viewer, *f),
            })
            .collect();
        // Round 2: every shard, each for the buckets it owns now.
        let mut st = Owners::default();
        let mut sent: Vec<(Uuid, Uuid)> = open.local.iter().map(|c| (c.author, c.id)).collect();
        sent.extend(open.own.iter().map(|c| (viewer, c.id)));
        let round2: Vec<(Uuid, i16, Option<i16>, Option<Uuid>)> =
            fl.iter().map(|f| (f.id, f.ub, Some(f.pb), None)).collect();
        if !fl.is_empty() {
            tel.remote_seek();
        }
        let calls = (0..4).map(|shard| {
            self.owner_call(
                shard,
                viewer,
                &round2,
                true,
                true,
                &window,
                cursor.last_consumed_id,
                &sent,
                Some(BATCH as i32),
                deadline,
            )
        });
        let results = join_all(calls).await;
        let mut pull: Vec<(Uuid, Vec<Uuid>)> = vec![];
        for (shard, r) in results.into_iter().enumerate() {
            match r {
                Ok(rows) => {
                    for (a, ids) in Self::absorb(&mut st, shard, &rows, &sent, &tel)? {
                        pull.push((a, ids));
                    }
                }
                Err(_) => st.degraded = true,
            }
        }
        // A followee whose owner did not answer may have PULL posts nobody could list, and a
        // pair whose owner did not answer hides that followee's posts from this page.
        if fl
            .iter()
            .any(|f| !st.user.contains_key(&f.ub) || !st.pair.contains_key(&f.pb))
        {
            st.degraded = true;
        }
        if !st.user.contains_key(&user_bucket(viewer)) && !open.own.is_empty() {
            st.degraded = true;
        }
        let mut streams = vec![
            Stream::loaded(None, open.local, cursor.last_consumed_id),
            Stream::loaded(Some(viewer), open.own, cursor.last_consumed_id),
        ];
        pull.sort_by_key(|(a, _)| *a);
        for (a, ids) in pull {
            if a == viewer {
                continue;
            }
            streams.push(Stream::loaded(
                Some(a),
                ids.into_iter()
                    .map(|id| Candidate {
                        author: a,
                        id,
                        follow_version: None,
                    })
                    .collect(),
                cursor.last_consumed_id,
            ));
        }
        let mut heap: BinaryHeap<(Uuid, usize)> = BinaryHeap::new();
        for (index, stream) in streams.iter().enumerate() {
            if let Some(head) = stream.rows.first() {
                heap.push((head.id, index));
            }
        }
        let mut pending: Vec<usize> = streams
            .iter()
            .enumerate()
            .filter(|(_, s)| s.rows.is_empty() && !s.exhausted)
            .map(|(i, _)| i)
            .collect();
        let mut items: Vec<Uuid> = vec![];
        let mut consumed = HashSet::new();
        let mut examined = 0;
        let mut exhausted = false;
        let mut partial = false;
        loop {
            if examined >= 2000 || start.elapsed() >= DISCOVERY_BUDGET {
                partial = true;
                break;
            }
            let mut batch: Vec<(Uuid, Option<Candidate>)> = vec![];
            let mut discovery_exhausted = false;
            while batch.len() < BATCH
                && examined + batch.len() < 2000
                && start.elapsed() < DISCOVERY_BUDGET
            {
                if !pending.is_empty() {
                    self.refill(viewer, &mut streams, &cursor, &pending, &mut st, &window, deadline, &tel)
                        .await?;
                    for index in pending.drain(..) {
                        let stream = &streams[index];
                        if let Some(head) = stream.rows.get(stream.position) {
                            heap.push((head.id, index));
                        }
                    }
                }
                let Some((post, index)) = heap.pop() else {
                    discovery_exhausted = true;
                    break;
                };
                let mut indices = vec![index];
                while heap.peek().is_some_and(|head| head.0 == post) {
                    indices.push(heap.pop().unwrap().1);
                }
                let mut candidates = vec![];
                for index in indices {
                    let stream = &mut streams[index];
                    candidates.push(stream.rows[stream.position].clone());
                    stream.position += 1;
                    if let Some(head) = stream.rows.get(stream.position) {
                        heap.push((head.id, index));
                    } else if !stream.exhausted {
                        pending.push(index);
                    }
                }
                if !consumed.insert(post) {
                    continue;
                }
                let candidate = candidates.into_iter().find(|c| {
                    c.author == viewer
                        || follows.get(&c.author).is_some_and(|v| {
                            c.follow_version.is_none() || c.follow_version == Some(*v)
                        })
                });
                batch.push((post, candidate));
            }
            if batch.is_empty() {
                exhausted = discovery_exhausted;
                partial = !exhausted;
                break;
            }
            // Hydrate what round 2 did not: candidates refilled since, or below an owner's
            // speculative cut. One call per owner; an owner that fails leaves them omitted.
            let missing: Vec<(Uuid, Uuid)> = batch
                .iter()
                .filter_map(|(_, c)| c.as_ref())
                .filter(|c| !st.attempted.contains(&c.id))
                .map(|c| (c.author, c.id))
                .collect();
            if !missing.is_empty() {
                self.hydrate_round(viewer, &missing, &mut st, &window, deadline, &tel)
                    .await?;
            }
            for (post, candidate) in &batch {
                cursor.last_consumed_id = Some(*post);
                examined += 1;
                if let Some(c) = candidate {
                    match st.verdict(viewer, c) {
                        Verdict::Show => items.push(c.id),
                        Verdict::Hidden => {}
                        Verdict::Omitted => {
                            st.degraded = true;
                            st.omitted += 1;
                        }
                    }
                }
                if items.len() == limit {
                    break;
                }
            }
            if items.len() == limit {
                break;
            }
            if discovery_exhausted {
                exhausted = true;
                break;
            }
        }
        // The viewer's likes among the page's items: from round 1, or (when the viewer has
        // more likes inside the window than round 1 returns) one more call to the viewer's
        // shard for exactly these items.
        let mut liked = open.liked;
        if open.liked_overflow && !items.is_empty() {
            let pairs: Vec<(Uuid, Uuid)> = items
                .iter()
                .map(|p| (st.posts[p].author, *p))
                .collect();
            let r = self
                .point(vec![Point {
                    fences: vec![(Ns::User, user_bucket(viewer))],
                    viewer: Some(viewer),
                    liked: pairs,
                    ..Default::default()
                }])
                .await?;
            liked = r.liked;
        }
        if start.elapsed() >= FEED_BUDGET {
            return Err(ApiError::deadline());
        }
        let next = if exhausted {
            None
        } else {
            Some(self.signer.sign(&cursor)?)
        };
        let mut out = Vec::with_capacity(1400 * items.len() + 1024);
        let _ = write!(
            out,
            "{{\"candidates_examined\":{examined},\"degraded\":{},\"feed_generation\":{generation},\"freshness\":",
            st.degraded
        );
        out.extend_from_slice(open.freshness.as_bytes());
        let _ = write!(out, ",\"graph_version\":{graph},\"items\":[");
        for (i, p) in items.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            let post = &st.posts[p];
            write_item(&mut out, post, liked.contains(p));
        }
        out.extend_from_slice(b"],\"next_cursor\":");
        json_str(&mut out, &next);
        let _ = write!(
            out,
            ",\"partial\":{partial},\"upper_id\":\"{}\",\"window_start\":",
            cursor.upper_id
        );
        json_str(&mut out, &cursor.window_start);
        out.push(b'}');
        if st.degraded {
            tel.degraded(st.omitted);
        }
        tel.success();
        Ok(Out::Body(out))
    }
    /// Refills every pending stream: the materialised stream from the viewer's shard
    /// (required), author streams from their owners (one call per owner, hydrating what it
    /// returns). A stream whose owner cannot be reached ends here for this page.
    #[allow(clippy::too_many_arguments)]
    async fn refill(
        &self,
        viewer: Uuid,
        streams: &mut [Stream],
        cursor: &Cursor,
        pending: &[usize],
        st: &mut Owners,
        window: &Window,
        deadline: Instant,
        tel: &telemetry::FeedAttempt<'_>,
    ) -> Result<()> {
        tel.refill_round();
        let mut by_owner: std::collections::BTreeMap<usize, Vec<usize>> = Default::default();
        let mut local = None;
        for &i in pending {
            match streams[i].author {
                None => local = Some(i),
                Some(a) => match st.user.get(&user_bucket(a)) {
                    Some(shard) => by_owner.entry(*shard).or_default().push(i),
                    None => {
                        streams[i] = Stream {
                            exhausted: true,
                            ..streams[i].clone()
                        };
                        st.degraded = true;
                    }
                },
            }
        }
        if let Some(i) = local {
            let bound = streams[i].bound.or(cursor.last_consumed_id);
            let w = Window {
                start: window.start,
                upper: window.upper,
            };
            let left = deadline.saturating_duration_since(Instant::now());
            let open = self
                .viewer_round(viewer, Some((&w, bound)), false, left.min(CAP_READ))
                .await?;
            streams[i] = Stream::loaded(None, open.local, bound);
        }
        let calls = by_owner.iter().map(|(shard, idx)| {
            let followees: Vec<(Uuid, i16, Option<i16>, Option<Uuid>)> = idx
                .iter()
                .map(|&i| {
                    let a = streams[i].author.unwrap();
                    (
                        a,
                        user_bucket(a),
                        None,
                        streams[i].bound.or(cursor.last_consumed_id),
                    )
                })
                .collect();
            async move {
                let r = self
                    .owner_call(
                        *shard, viewer, &followees, true, false, window, None, &[], None,
                        deadline,
                    )
                    .await;
                (*shard, followees, r)
            }
        });
        for (shard, followees, r) in join_all(calls).await {
            let found = match r {
                Ok(rows) => Some(Self::absorb(st, shard, &rows, &[], tel)?),
                Err(_) => None,
            };
            for (a, _, _, bound) in followees {
                let i = *pending
                    .iter()
                    .find(|&&i| streams[i].author == Some(a))
                    .expect("pending stream");
                match &found {
                    Some(f) => {
                        let rows = f
                            .get(&a)
                            .map(|ids| {
                                ids.iter()
                                    .map(|id| Candidate {
                                        author: a,
                                        id: *id,
                                        follow_version: None,
                                    })
                                    .collect()
                            })
                            .unwrap_or_default();
                        streams[i] = Stream::loaded(Some(a), rows, bound);
                    }
                    None => {
                        streams[i] = Stream {
                            exhausted: true,
                            ..streams[i].clone()
                        };
                        st.degraded = true;
                    }
                }
            }
        }
        Ok(())
    }
    /// Hydrates candidates no owner has attempted yet, one call per owner known from round
    /// 2. Unreachable owners leave their candidates unattempted (omitted from the page).
    async fn hydrate_round(
        &self,
        viewer: Uuid,
        missing: &[(Uuid, Uuid)],
        st: &mut Owners,
        window: &Window,
        deadline: Instant,
        tel: &telemetry::FeedAttempt<'_>,
    ) -> Result<()> {
        let mut by_owner: std::collections::BTreeMap<usize, Vec<(Uuid, Uuid)>> =
            Default::default();
        for (a, p) in missing {
            if let Some(shard) = st.user.get(&user_bucket(*a)) {
                by_owner.entry(*shard).or_default().push((*a, *p));
            }
        }
        let calls = by_owner.iter().map(|(shard, cands)| async move {
            let r = self
                .owner_call(
                    *shard, viewer, &[], false, false, window, None, cands, None, deadline,
                )
                .await;
            (*shard, cands, r)
        });
        for (shard, cands, r) in join_all(calls).await {
            match r {
                Ok(rows) => {
                    Self::absorb(st, shard, &rows, cands, tel)?;
                }
                Err(_) => st.degraded = true,
            }
        }
        Ok(())
    }

    // ---- other viewer reads -----------------------------------------------------------------
    pub async fn follows(&self, viewer: Uuid, token: Option<&str>) -> Result<Out> {
        let open = self.viewer_round(viewer, None, true, CAP_READ).await?;
        let mut cur = Self::cursor(
            &self.signer,
            viewer,
            "follows",
            token,
            open.graph,
            open.generation,
            open.epoch,
            None,
        )?;
        let mut ids: Vec<_> = open
            .follows
            .keys()
            .copied()
            .filter(|id| cur.last_consumed_id.is_none_or(|last| *id > last))
            .collect();
        ids.sort();
        let more = ids.len() > 100;
        ids.truncate(100);
        cur.last_consumed_id = ids.last().copied();
        Ok(Out::Value(
            json!({"status":200,"body":{"items":ids,"graph_version":open.graph,"next_cursor":if more{Some(self.signer.sign(&cur)?)}else{None}}}),
        ))
    }
    /// An author's timeline: one parallel round on the viewer's shard (state, cursor
    /// snapshot, likes in range), the author's shard (author state, the page hydrated) and
    /// the pair's shard (block).
    pub async fn timeline(
        &self,
        viewer: Uuid,
        author: Uuid,
        limit: usize,
        token: Option<&str>,
    ) -> Result<Out> {
        if !(1..=50).contains(&limit) {
            return Err(ApiError::invalid());
        }
        let parsed = token.map(|t| self.signer.verify::<Cursor>(t));
        let now = Utc::now();
        let (upper, bound) = match &parsed {
            Some(Ok(c)) => (c.upper_id, c.last_consumed_id),
            _ => (upper_id(now), None),
        };
        let vb = user_bucket(viewer);
        let ab = user_bucket(author);
        let lim = limit as i32;
        let mut result = None;
        for attempt in 0..2 {
            if attempt == 1 {
                self.router.force_refresh().await?;
            }
            let rv = self.router.route(Ns::User, vb).await?;
            let ra = self.router.route(Ns::User, ab).await?;
            let viewer_params: [&(dyn tokio_postgres::types::ToSql + Sync); 5] =
                [&viewer, &vb, &author, &upper, &bound];
            let author_params: [&(dyn tokio_postgres::types::ToSql + Sync); 5] =
                [&author, &ab, &upper, &bound, &lim];
            let viewer_call =
                self.shard(rv.shard)
                    .query(SQL_TIMELINE_VIEWER, &viewer_params, CAP_READ);
            let author_call = self
                .shard(ra.shard)
                .query(SQL_TIMELINE, &author_params, CAP_READ);
            let pair_call = async {
                if viewer == author {
                    Ok(false)
                } else {
                    self.blocked(viewer, author).await
                }
            };
            let (v, a, p) = tokio::join!(viewer_call, author_call, pair_call);
            if matches!(&v, Err(e) if e.is_moved()) || matches!(&a, Err(e) if e.is_moved()) {
                continue;
            }
            result = Some((v, a, p));
            break;
        }
        let (v, a, p) = result.ok_or_else(ApiError::unavailable)?;
        // Errors in the order the stage 1 API checked them: viewer, author, block, cursor.
        let v = v.map_err(read_error)?;
        let a = a.map_err(read_error)?;
        let author_row = a.iter().find(|r| kind(r) == 12).ok_or_else(ApiError::hidden)?;
        if s(author_row, 3) != Some("ACTIVE") {
            return Err(ApiError::hidden());
        }
        if p? {
            return Err(ApiError::hidden());
        }
        let meta = v.iter().find(|r| kind(r) == 1).ok_or_else(ApiError::unavailable)?;
        let (graph, generation, epoch) = (need(n(meta, 1))?, need(n(meta, 2))?, need(u1(meta))?);
        let mut cur = match parsed {
            Some(c) => Self::check_cursor(
                c?,
                viewer,
                "timeline",
                graph,
                generation,
                epoch,
                Some(author.to_string()),
            )?,
            None => Self::new_cursor(
                now,
                viewer,
                "timeline",
                graph,
                generation,
                epoch,
                Some(author.to_string()),
            ),
        };
        let liked: HashSet<Uuid> = v
            .iter()
            .filter(|r| kind(r) == 5)
            .filter_map(u2)
            .collect();
        let fresh = fresh_fragment(&a)?;
        let ids: Vec<Uuid> = a.iter().filter(|r| kind(r) == 4).filter_map(u2).collect();
        let mut posts = HashMap::new();
        for r in a.iter().filter(|r| kind(r) == 10) {
            let p = post_from(r, &fresh)?;
            posts.insert(p.id, p);
        }
        let more = ids.len() > limit;
        let mut out = Vec::with_capacity(1400 * limit + 256);
        out.extend_from_slice(b"{\"items\":[");
        let mut first = true;
        for id in ids.iter().take(limit) {
            cur.last_consumed_id = Some(*id);
            if let Some(p) = posts.get(id) {
                if !first {
                    out.push(b',');
                }
                first = false;
                write_item(&mut out, p, liked.contains(id));
            }
        }
        out.extend_from_slice(b"],\"next_cursor\":");
        let next = if more {
            Some(self.signer.sign(&cur)?)
        } else {
            None
        };
        json_str(&mut out, &next);
        out.extend_from_slice(b",\"partial\":false}");
        Ok(Out::Body(out))
    }
    pub async fn visible_profile(&self, viewer: Uuid, subject: Uuid) -> Result<Value> {
        self.user(viewer).await?;
        if self.blocked(viewer, subject).await? {
            return Err(ApiError::hidden());
        }
        self.user(subject).await
    }
    pub async fn visible_handle(&self, viewer: Uuid, handle: &str) -> Result<Value> {
        self.user(viewer).await?;
        let profile = self.handle(handle).await?;
        if self.blocked(viewer, id(&profile, "user_id")?).await? {
            return Err(ApiError::hidden());
        }
        Ok(profile)
    }

    // ---- mutations --------------------------------------------------------------------------
    async fn retry_lookup(
        &self,
        actor: Uuid,
        op: &str,
        key: Uuid,
        payload: &Value,
        ns: Ns,
        bucket: i16,
    ) -> Result<(Option<Value>, Route)> {
        for attempt in 0..2 {
            if attempt == 1 {
                self.router.force_refresh().await?;
            }
            let r = self.router.route(ns, bucket).await?;
            match self
                .shard(r.shard)
                .query(SQL_RETRY, &[&actor, &r.epoch, &op, &key, payload], CAP_READ)
                .await
            {
                Ok(rows) => {
                    let old: Option<Value> = rows.first().and_then(|row| row.get(0));
                    return Ok((old, r));
                }
                Err(e) if e.is_moved() => continue,
                Err(e) => return Err(db_error(e)),
            }
        }
        Err(ApiError::unavailable())
    }
    /// The checks a mutation needs before its owner applies it, in the order the stage 1
    /// API made them. Returns the target's feed mode for a follow.
    async fn prechecks(&self, actor: Uuid, op: &str, payload: &Value) -> Result<Option<Value>> {
        let checks_visibility =
            matches!(op, "comment-create") || (op == "like" && payload["active"] == true);
        let actor_check = async {
            if checks_visibility {
                Ok(())
            } else {
                self.user(actor).await.map(|_| ())
            }
        };
        let op_check = async {
            match op {
                "follow" => {
                    let target = id(payload, "target_id")?;
                    if target == actor {
                        return Err(ApiError::invalid());
                    }
                    if payload["active"] == true {
                        let (profile, blocked) =
                            tokio::join!(self.user(target), self.blocked(actor, target));
                        let profile = profile?;
                        if blocked? {
                            return Err(ApiError::hidden());
                        }
                        return Ok(Some(profile["feed_mode"].clone()));
                    }
                    Ok(None)
                }
                "block" => {
                    let t = id(payload, "target_id")?;
                    if t == actor {
                        return Err(ApiError::invalid());
                    }
                    self.user(t).await?;
                    Ok(None)
                }
                "like" | "comment-create" => {
                    if op != "like" || payload["active"] == true {
                        self.post_view(actor, id(payload, "author_id")?, id(payload, "post_id")?)
                            .await?;
                    }
                    Ok(None)
                }
                "post" => {
                    if id(payload, "author_id")? != actor {
                        return Err(ApiError::forbidden());
                    }
                    Ok(None)
                }
                _ => Ok(None),
            }
        };
        let (a, o) = tokio::join!(actor_check, op_check);
        a?;
        o
    }
    pub async fn mutation(&self, actor: Uuid, op: &str, key: Uuid, mut payload: Value) -> Result<Out> {
        let (ns, bucket) = match op {
            "block" => (Ns::Pair, pair_bucket(actor, id(&payload, "target_id")?)),
            "comment-create" | "comment" => (Ns::Thread, thread_bucket(id(&payload, "root_id")?)),
            "post" => (Ns::User, user_bucket(id(&payload, "author_id")?)),
            _ => (Ns::User, user_bucket(actor)),
        };
        // Round 1: the owner's stored result for this key, and every pre-check, together.
        // A stored result wins over whatever the pre-checks say, as when it was looked up
        // first.
        let (retry, checks) = tokio::join!(
            self.retry_lookup(actor, op, key, &payload, ns, bucket),
            self.prechecks(actor, op, &payload)
        );
        let (old, _) = retry?;
        if let Some(old) = old {
            return Ok(Out::Value(old));
        }
        if let Some(mode) = checks? {
            payload["mode"] = mode;
        }
        // Round 2: the owner applies it in one transaction, written in one message.
        let mut moved = 0;
        let mut n = 0;
        loop {
            let r = self.router.route(ns, bucket).await?;
            let mut session = self.shard(r.shard).exclusive().await.map_err(db_error)?;
            let (result, certain) = session
                .pipelined_transaction(
                    "BEGIN; SET LOCAL statement_timeout='1s'; SET LOCAL idle_in_transaction_session_timeout='5s'",
                    SQL_MUTATE,
                    &[&actor, &r.epoch, &op, &key, &payload],
                    CAP_MUTATE,
                )
                .await;
            match result {
                Ok(rows) if certain => {
                    session.done();
                    let value: Value = rows
                        .first()
                        .and_then(|row| row.get::<_, Option<Value>>(0))
                        .ok_or_else(ApiError::unavailable)?;
                    return Ok(Out::Value(value));
                }
                Err(e) if certain && e.is_moved() && moved == 0 => {
                    session.done();
                    moved += 1;
                    self.router.force_refresh().await?;
                    continue;
                }
                Err(e)
                    if certain
                        && n < 2
                        && e.code().is_some_and(|c| c == "40001" || c == "40P01") =>
                {
                    session.done();
                    n += 1;
                    tokio::time::sleep(StdDuration::from_millis(
                        5 + (Uuid::now_v7().as_bytes()[15] as u64) % 15,
                    ))
                    .await;
                    continue;
                }
                Err(e) if certain => {
                    session.done();
                    return Err(db_error(e));
                }
                _ => {
                    // The commit's outcome is unknown: resolve it by key. A stored result
                    // means it committed; otherwise answer 503 and let the client retry.
                    drop(session);
                    let (saved, _) = self
                        .retry_lookup(actor, op, key, &payload, ns, bucket)
                        .await?;
                    return saved.map(Out::Value).ok_or_else(ApiError::unavailable);
                }
            }
        }
    }
    pub async fn intent(&self, actor: Uuid, author: Uuid, post: Uuid, key: Uuid) -> Result<Value> {
        self.post_view(actor, author, post).await?;
        let i = Intent {
            version: 1,
            actor,
            author_id: author,
            post_id: post,
            request_key: key,
            root_id: Uuid::now_v7(),
            expires_at: Utc::now() + Duration::hours(24),
        };
        Ok(json!({"root_id":i.root_id,"token":self.signer.sign(&i)?,"expires_at":i.expires_at}))
    }

    // ---- control-plane and comment paths (low volume) ---------------------------------------
    /// An exclusive session on the owner of (ns, bucket) with a transaction open and the
    /// fence checked at the cached epoch (the stage 1 `authority()` preamble). MOVED
    /// refreshes the routes and retries once.
    async fn authority_txn(&self, ns: Ns, bucket: i16) -> Result<(Exclusive, Route)> {
        for attempt in 0..2 {
            if attempt == 1 {
                self.router.force_refresh().await?;
            }
            let r = self.router.route(ns, bucket).await?;
            let ms = super::db::budget(CAP_READ)?.as_millis().max(2);
            let mut c = self.shard(r.shard).exclusive().await.map_err(db_error)?;
            let sql = format!(
                "BEGIN; SET LOCAL statement_timeout='{ms}ms'; SET LOCAL idle_in_transaction_session_timeout='5s'; SET LOCAL TimeZone='UTC'; SELECT check_fence('{}',{bucket}::smallint,{}::bigint)",
                ns.as_str(),
                r.epoch
            );
            match c.batch(&sql, CAP_READ).await {
                Ok(()) => return Ok((c, r)),
                Err(e) if e.is_moved() => {
                    let _ = c.batch("ROLLBACK", CAP_READ).await;
                    c.done();
                    continue;
                }
                Err(e) => return Err(db_error(e)),
            }
        }
        Err(ApiError::unavailable())
    }
    async fn finish(mut c: Exclusive, sql: &str) -> Result<()> {
        c.batch(sql, CAP_READ).await.map_err(ApiError::authority)?;
        c.done();
        Ok(())
    }
    async fn control_txn(&self) -> Result<Exclusive> {
        let ms = super::db::budget(CAP_READ)?.as_millis().max(2);
        let mut c = self
            .router
            .pools
            .control
            .exclusive()
            .await
            .map_err(ApiError::authority)?;
        c.batch(&format!("BEGIN; SET LOCAL statement_timeout='{ms}ms'"), CAP_CONTROL)
            .await
            .map_err(ApiError::authority)?;
        Ok(c)
    }
    pub async fn handle(&self, handle: &str) -> Result<Value> {
        let mut c = self.control_txn().await?;
        let rows = c
            .query(
                "SELECT user_id FROM handles WHERE handle=$1 AND state='ACTIVE'",
                &[&handle],
                CAP_CONTROL,
            )
            .await
            .map_err(ApiError::authority)?;
        let user: Uuid = rows.first().ok_or_else(ApiError::hidden)?.get(0);
        Self::finish(c, "COMMIT").await?;
        self.user(user).await
    }
    pub async fn register(&self, key: Uuid, payload: Value) -> Result<Out> {
        let handle = payload["handle"].as_str().ok_or_else(ApiError::invalid)?;
        let display = payload["display_name"]
            .as_str()
            .ok_or_else(ApiError::invalid)?;
        if !(3..=32).contains(&handle.len())
            || !handle
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            || display.chars().count() > 80
        {
            return Err(ApiError::invalid());
        }
        let hash = crate::common::canonical_hash(&payload);
        let mut c = self.control_txn().await?;
        // An already completed key is read-only and remains resolvable while fenced.
        let existing = c
            .query(
                "SELECT user_id,handle,request_hash,state,response FROM handles WHERE registration_key=$1 FOR UPDATE",
                &[&key],
                CAP_CONTROL,
            )
            .await
            .map_err(ApiError::authority)?
            .into_iter()
            .next();
        if let Some(row) = &existing {
            if row.get::<_, Vec<u8>>(2) != hash {
                return Err(ApiError {
                    status: 409,
                    code: "IDEMPOTENCY_CONFLICT",
                });
            }
            if row.get::<_, String>(3) == "ACTIVE" {
                return Ok(Out::Value(row.get::<_, Value>(4)));
            }
        }
        c.query("SELECT check_registration_admission()", &[], CAP_CONTROL)
            .await
            .map_err(db_error)?;
        let row = if let Some(row) = existing {
            row
        } else {
            c.query("INSERT INTO handles(handle,user_id,registration_key,request_hash,state,response,created_at) VALUES($1,uuidv7(),$2,$3,'RESERVED',$4,now()) ON CONFLICT DO NOTHING",&[&handle,&key,&hash,&payload],CAP_CONTROL).await.map_err(db_error)?;
            let row = c
                .query(
                    "SELECT user_id,handle,request_hash,state,response FROM handles WHERE registration_key=$1 FOR UPDATE",
                    &[&key],
                    CAP_CONTROL,
                )
                .await
                .map_err(ApiError::authority)?
                .into_iter()
                .next()
                .ok_or(ApiError {
                    status: 409,
                    code: "HANDLE_TAKEN",
                })?;
            if row.get::<_, Vec<u8>>(2) != hash {
                return Err(ApiError {
                    status: 409,
                    code: "IDEMPOTENCY_CONFLICT",
                });
            }
            if row.get::<_, String>(3) == "ACTIVE" {
                return Ok(Out::Value(row.get::<_, Value>(4)));
            }
            row
        };
        let user: Uuid = row.get(0);
        Self::finish(c, "COMMIT").await?;
        let (mut owner, route) = self.authority_txn(Ns::User, user_bucket(user)).await?;
        let result: Value = owner
            .query(
                "SELECT api_register_user($1,$2,$3,$4,$5,$6)",
                &[&user, &handle, &display, &route.epoch, &key, &hash],
                CAP_READ,
            )
            .await
            .map_err(db_error)?
            .first()
            .ok_or_else(ApiError::unavailable)?
            .get(0);
        Self::finish(owner, "COMMIT").await?;
        let mut c = self.control_txn().await?;
        c.query("SELECT check_registration_admission()", &[], CAP_CONTROL)
            .await
            .map_err(db_error)?;
        c.query("UPDATE handles SET state='ACTIVE',response=$2 WHERE registration_key=$1 AND request_hash=$3",&[&key,&result,&hash],CAP_CONTROL).await.map_err(ApiError::authority)?;
        Self::finish(c, "COMMIT").await?;
        Ok(Out::Value(result))
    }
    pub async fn reconcile_registrations(&self) -> Result<usize> {
        let mut c = self.control_txn().await?;
        c.query("SELECT check_registration_admission()", &[], CAP_CONTROL)
            .await
            .map_err(db_error)?;
        let rows = c.query("SELECT user_id,handle,registration_key,request_hash,response FROM handles WHERE state='RESERVED' ORDER BY created_at LIMIT 16",&[],CAP_CONTROL).await.map_err(ApiError::authority)?;
        Self::finish(c, "COMMIT").await?;
        let mut count = 0;
        for row in rows {
            let user: Uuid = row.get(0);
            let handle: String = row.get(1);
            let key: Uuid = row.get(2);
            let hash: Vec<u8> = row.get(3);
            let pending: Option<Value> = row.get(4);
            let Some(display) = pending
                .as_ref()
                .and_then(|p| p["display_name"].as_str())
                .map(str::to_owned)
            else {
                continue;
            };
            let (mut owner, route) = self.authority_txn(Ns::User, user_bucket(user)).await?;
            let result: Value = owner
                .query(
                    "SELECT api_register_user($1,$2,$3,$4,$5,$6)",
                    &[&user, &handle, &display, &route.epoch, &key, &hash],
                    CAP_READ,
                )
                .await
                .map_err(db_error)?
                .first()
                .ok_or_else(ApiError::unavailable)?
                .get(0);
            Self::finish(owner, "COMMIT").await?;
            let mut c = self.control_txn().await?;
            c.query("SELECT check_registration_admission()", &[], CAP_CONTROL)
                .await
                .map_err(db_error)?;
            let changed = c.query("UPDATE handles SET state='ACTIVE',response=$2 WHERE registration_key=$1 AND state='RESERVED' AND request_hash=$3 RETURNING 1",&[&key,&result,&hash],CAP_CONTROL).await.map_err(ApiError::authority)?;
            Self::finish(c, "COMMIT").await?;
            count += changed.len();
        }
        Ok(count)
    }
    pub async fn request_result(
        &self,
        actor: Uuid,
        op: &str,
        scope: &str,
        key: Uuid,
        root_locator: Option<Uuid>,
    ) -> Result<Value> {
        let (ns, bucket) = if let Some(target) = scope.strip_prefix("block:") {
            (
                Ns::Pair,
                pair_bucket(actor, target.parse().map_err(|_| ApiError::invalid())?),
            )
        } else if op == "comment" || op == "comment-create" {
            let root = if op == "comment" {
                root_locator.ok_or_else(ApiError::invalid)?
            } else {
                scope
                    .split(':')
                    .next_back()
                    .ok_or_else(ApiError::invalid)?
                    .parse()
                    .map_err(|_| ApiError::invalid())?
            };
            (Ns::Thread, thread_bucket(root))
        } else {
            (Ns::User, user_bucket(actor))
        };
        let (mut c, _) = self.authority_txn(ns, bucket).await?;
        let rows = c.query("SELECT response FROM request_results WHERE actor_id=$1 AND operation=$2 AND scope_key=$3 AND request_key=$4",&[&actor,&op,&scope,&key],CAP_READ).await.map_err(ApiError::authority)?;
        Self::finish(c, "ROLLBACK").await?;
        rows.first()
            .map(|r| r.get(0))
            .ok_or(ApiError {
                status: 404,
                code: "NOT_FOUND",
            })
    }
    async fn comment_value(&self, viewer: Uuid, row: &Row) -> Result<Value> {
        let root: Uuid = row.get("root_id");
        let comment: Uuid = row.get("comment_id");
        let author: Uuid = row.get("author_id");
        let state: String = row.get("state");
        let visible = if state != "LIVE" {
            false
        } else {
            match self.user(author).await {
                Ok(_) => !self.blocked(viewer, author).await?,
                Err(e) if e.status == 404 => false,
                Err(e) => return Err(e),
            }
        };
        if !visible {
            return Ok(
                json!({"root_id":root,"comment_id":comment,"parent_id":row.get::<_,Option<Uuid>>("parent_id"),"path":row.get::<_,String>("path_text"),"placeholder":true}),
            );
        }
        Ok(
            json!({"root_id":root,"comment_id":comment,"author_id":author,"parent_id":row.get::<_,Option<Uuid>>("parent_id"),"path":row.get::<_,String>("path_text"),"body":row.get::<_,String>("body"),"placeholder":false}),
        )
    }
    async fn snapshot(&self, viewer: Uuid) -> Result<(i64, i64, Uuid)> {
        let open = self.viewer_round(viewer, None, false, CAP_READ).await?;
        Ok((open.graph, open.generation, open.epoch))
    }
    pub async fn roots(
        &self,
        viewer: Uuid,
        author: Uuid,
        post: Uuid,
        limit: usize,
        token: Option<&str>,
    ) -> Result<Value> {
        if !(1..=50).contains(&limit) {
            return Err(ApiError::invalid());
        }
        self.post_view(viewer, author, post).await?;
        let (g, generation, epoch) = self.snapshot(viewer).await?;
        let mut cur = Self::cursor(
            &self.signer,
            viewer,
            "roots",
            token,
            g,
            generation,
            epoch,
            Some(format!("{author}:{post}")),
        )?;
        let mut rows = vec![];
        for (shard, buckets, epochs) in self.router.groups(Ns::Thread).await? {
            let (mut c, first) = self.authority_txn(Ns::Thread, buckets[0]).await?;
            if first.shard != shard {
                return Err(ApiError::unavailable());
            }
            c.query("SELECT check_fence($1,x.bucket,x.epoch) FROM unnest($2::smallint[],$3::bigint[]) x(bucket,epoch) ORDER BY x.bucket",&[&"THREAD",&buckets,&epochs],CAP_READ).await.map_err(ApiError::authority)?;
            rows.extend(c.query("SELECT c.*,c.path::text AS path_text FROM comments c WHERE post_author_id=$1 AND post_id=$2 AND parent_id IS NULL AND comment_id <= $3 AND ($4::uuid IS NULL OR comment_id < $4) AND user_bucket(root_id)=ANY($5) ORDER BY comment_id DESC LIMIT $6",&[&author,&post,&cur.upper_id,&cur.last_consumed_id,&buckets,&((limit+1)as i64)],CAP_READ).await.map_err(ApiError::authority)?);
            Self::finish(c, "ROLLBACK").await?;
        }
        rows.sort_by_key(|r| std::cmp::Reverse(r.get::<_, Uuid>("comment_id")));
        let more = rows.len() > limit;
        let mut items = vec![];
        for row in rows.iter().take(limit) {
            cur.last_consumed_id = Some(row.get("comment_id"));
            items.push(self.comment_value(viewer, row).await?)
        }
        Ok(
            json!({"items":items,"partial":more,"next_cursor":if more{Some(self.signer.sign(&cur)?)}else{None}}),
        )
    }
    pub async fn subtree(
        &self,
        viewer: Uuid,
        root: Uuid,
        parent: Option<Uuid>,
        token: Option<&str>,
    ) -> Result<Value> {
        let parent = parent.unwrap_or(root);
        let (mut c, _) = self.authority_txn(Ns::Thread, thread_bucket(root)).await?;
        let row = c
            .query(
                "SELECT post_author_id,post_id,path::text FROM comments WHERE root_id=$1 AND comment_id=$2",
                &[&root, &parent],
                CAP_READ,
            )
            .await
            .map_err(ApiError::authority)?
            .into_iter()
            .next()
            .ok_or_else(ApiError::hidden)?;
        let author: Uuid = row.get(0);
        let post: Uuid = row.get(1);
        let path: String = row.get(2);
        Self::finish(c, "COMMIT").await?;
        self.post_view(viewer, author, post).await?;
        let (g, generation, epoch) = self.snapshot(viewer).await?;
        let mut cur = Self::cursor(
            &self.signer,
            viewer,
            "subtree",
            token,
            g,
            generation,
            epoch,
            Some(format!("{root}:{parent}")),
        )?;
        let (mut c, _) = self.authority_txn(Ns::Thread, thread_bucket(root)).await?;
        let rows=c.query("SELECT *,path::text AS path_text FROM comments WHERE root_id=$1 AND path <@ $2::text::ltree AND ($3::text IS NULL OR path > $3::text::ltree) ORDER BY path LIMIT 101",&[&root,&path,&cur.last_path],CAP_READ).await.map_err(ApiError::authority)?;
        let more = rows.len() > 100;
        Self::finish(c, "COMMIT").await?;
        let mut items = vec![];
        for row in rows.iter().take(100) {
            cur.last_path = Some(row.get("path_text"));
            items.push(self.comment_value(viewer, row).await?)
        }
        Ok(
            json!({"items":items,"partial":more,"next_cursor":if more{Some(self.signer.sign(&cur)?)}else{None}}),
        )
    }
    pub async fn ready(&self) -> Result<Value> {
        let control = &self.router.pools.control;
        let configuration: Value = control
            .query(
                "SELECT configuration FROM dataset_config WHERE singleton",
                &[],
                CAP_CONTROL,
            )
            .await
            .map_err(ApiError::authority)?
            .first()
            .ok_or_else(ApiError::unavailable)?
            .get(0);
        let checked = configuration["storage_last_checked_at"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc));
        let host = configuration["storage_observation"]["host_measurement_at"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc));
        if checked.is_none() || host.is_none() {
            return Err(ApiError {
                status: 503,
                code: "HOST_MEASUREMENT_MISSING",
            });
        }
        if Utc::now() - checked.unwrap() > Duration::seconds(10) {
            return Err(ApiError {
                status: 503,
                code: "STORAGE_MONITOR_STALE",
            });
        }
        if Utc::now() - host.unwrap() > Duration::seconds(10) {
            return Err(ApiError {
                status: 503,
                code: "HOST_MEASUREMENT_STALE",
            });
        }
        if configuration["storage_admission_rejected"] == true {
            let code = match configuration["storage_reason"].as_str() {
                Some("HOST_MEASUREMENT_MISSING") => "HOST_MEASUREMENT_MISSING",
                Some("HOST_MEASUREMENT_STALE") => "HOST_MEASUREMENT_STALE",
                Some("HOST_FREE_BELOW_10_GIB") => "HOST_FREE_BELOW_10_GIB",
                Some("GUEST_FREE_BELOW_15_PERCENT") => "GUEST_FREE_BELOW_15_PERCENT",
                Some("GUEST_RECOVERY_REQUIRED") => "GUEST_RECOVERY_REQUIRED",
                Some("STORAGE_MONITOR_UNAVAILABLE") => "STORAGE_MONITOR_UNAVAILABLE",
                Some("STORAGE_MONITOR_STALE") => "STORAGE_MONITOR_STALE",
                _ => "STORAGE_ADMISSION_REJECTED",
            };
            return Err(ApiError { status: 503, code });
        }
        let rows = control.query("SELECT namespace,bucket,shard_id,epoch FROM ownership WHERE state='ACTIVE' ORDER BY namespace,bucket",&[],CAP_CONTROL).await.map_err(ApiError::authority)?;
        if rows.len() != 768 {
            return Err(ApiError::unavailable());
        }
        let mut identities = vec![];
        for shard in 0..4usize {
            let c = self.shard(shard);
            let row = c
                .query(
                    "SELECT source_id,incarnation FROM source_identity WHERE singleton",
                    &[],
                    CAP_CONTROL,
                )
                .await
                .map_err(ApiError::authority)?
                .into_iter()
                .next()
                .ok_or_else(ApiError::unavailable)?;
            if row.get::<_, i16>(0) as usize != shard {
                return Err(ApiError::unavailable());
            }
            identities.push(row.get::<_, Uuid>(1));
            let functions = c
                .query(
                    "SELECT to_regprocedure('api_mutate(uuid,bigint,text,uuid,jsonb)') IS NOT NULL AND to_regprocedure('api_feed_owner(uuid,uuid[],smallint[],smallint[],uuid[],boolean,boolean,timestamptz,uuid,uuid,integer,uuid[],uuid[],smallint[],integer)') IS NOT NULL",
                    &[],
                    CAP_CONTROL,
                )
                .await
                .map_err(ApiError::authority)?;
            if !functions.first().is_some_and(|r| r.get::<_, bool>(0)) {
                return Err(ApiError::unavailable());
            }
            let fences = c
                .query(
                    "SELECT namespace,bucket,epoch,state FROM bucket_fences",
                    &[],
                    CAP_CONTROL,
                )
                .await
                .map_err(ApiError::authority)?;
            let fences: HashMap<(String, i16), (i64, String)> = fences
                .iter()
                .map(|r| ((r.get(0), r.get(1)), (r.get(2), r.get(3))))
                .collect();
            for route in rows.iter().filter(|r| r.get::<_, i16>(2) as usize == shard) {
                let ns: String = route.get(0);
                let bucket: i16 = route.get(1);
                let epoch: i64 = route.get(3);
                match fences.get(&(ns, bucket)) {
                    Some((e, s)) if *e == epoch && s == "ACTIVE" => {}
                    _ => return Err(ApiError::unavailable()),
                }
            }
        }
        for shard in 0..4usize {
            let c = self.shard(shard);
            for (source, incarnation) in identities.iter().enumerate() {
                if c.query(
                    "SELECT 1 FROM receive_state WHERE source_id=$1 AND incarnation=$2",
                    &[&(source as i16), incarnation],
                    CAP_CONTROL,
                )
                .await
                .map_err(ApiError::authority)?
                .is_empty()
                {
                    return Err(ApiError::unavailable());
                }
            }
        }
        Ok(json!({"ready":true,"shards":4,"routes":768,"lanes":16}))
    }
}
#[cfg(test)]
mod cursor_tests {
    use super::*;
    #[test]
    fn signed_cursor_binding_and_resets() {
        let signer = Signer::new(vec![3; 32], None);
        let viewer = Uuid::now_v7();
        let epoch = Uuid::now_v7();
        let c = Service::cursor(&signer, viewer, "feed", None, 7, 1, epoch, None).unwrap();
        let token = signer.sign(&c).unwrap();
        assert!(Service::cursor(&signer, viewer, "feed", Some(&token), 7, 1, epoch, None).is_ok());
        for (generation, graph, dataset, other) in [
            (2, 7, epoch, viewer),
            (1, 8, epoch, viewer),
            (1, 7, Uuid::now_v7(), viewer),
            (1, 7, epoch, Uuid::now_v7()),
        ] {
            assert_eq!(
                Service::cursor(&signer, other, "feed", Some(&token), graph, generation, dataset, None)
                    .unwrap_err()
                    .code,
                "CURSOR_RESET"
            );
        }
        let mut expired = c;
        expired.expires_at = Utc::now() - Duration::seconds(1);
        let token = signer.sign(&expired).unwrap();
        assert_eq!(
            Service::cursor(&signer, viewer, "feed", Some(&token), 7, 1, epoch, None)
                .unwrap_err()
                .code,
            "CURSOR_RESET"
        );
    }
}
