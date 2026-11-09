//! User driver (IMPLEMENTATION-SPEC-2.md section 10; USER-ACTIONS.md sections 1, 2, 5, 6).
//!
//! HTTP/1.1 on 7700 for the harness; one persistent binary connection per cell (port 7000) multiplexed by
//! req_id; pings every 100 ms decide which cells are up; the cluster map (type 5) says which cell is the
//! primary of each group. Every request is sent exactly once, whatever happens; the cell's answer is the
//! action's outcome. No retries, no answer caching, no per-user state beyond the credential.
use arc_swap::{ArcSwap, ArcSwapOption};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parking_lot::{Mutex, RwLock};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use synth::proto::{self, ReqHeader};
use synth::route::{self, Kind};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

const PING_EVERY: Duration = Duration::from_millis(25);
/// The cluster map is pulled this often (and at once when a pong announces a newer version).
const MAP_EVERY: Duration = Duration::from_millis(100);
/// Three missed pongs: a cell silent for longer than this is down.
const PONG_STALE_MS: u64 = 75;
/// A connection silent for this long is torn down and re-established.
const LINK_DEAD_MS: u64 = 5000;

// ------------------------------------------------------------------------------------------------ cells

/// One live connection to a cell.
struct Link {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    pending: Mutex<HashMap<u32, oneshot::Sender<Bytes>>>,
    dead: AtomicBool,
}

struct Cell {
    idx: usize,
    name: String,
    /// 1-based group number.
    group: usize,
    addr: String,
    link: ArcSwapOption<Link>,
    next_id: AtomicU32,
    up: AtomicBool,
    serving: AtomicBool,
    loaded: AtomicBool,
    /// map_version of the last pong
    map_version: AtomicU64,
    /// version of the map last pulled from this cell
    map_seen: AtomicU64,
    /// driver clock (ms since start) of the last pong
    last_pong: AtomicU64,
}

#[derive(Debug)]
enum CallErr {
    /// no connection, or the frame could not be queued: nothing was sent
    NotSent,
    /// the connection died after the frame was queued
    Lost,
    /// no answer in time
    Timeout,
}

#[derive(Clone, Default)]
struct GroupMap {
    epoch: u64,
    primary: Option<usize>,
}
#[derive(Clone, Default)]
struct MapState {
    groups: Vec<GroupMap>,
    raw: Value,
}

struct Counters {
    requests: AtomicU64,
    inflight: AtomicU64,
    by_outcome: [AtomicU64; 8],
    cell_sends: AtomicU64,
}

struct Driver {
    start: Instant,
    cells: Vec<Arc<Cell>>,
    /// cell indexes per zero-based group
    groups: Vec<Vec<usize>>,
    k: usize,
    creds: RwLock<HashMap<Uuid, [u8; 16]>>,
    creds_loaded: AtomicBool,
    map: ArcSwap<MapState>,
    rr: Vec<AtomicUsize>,
    pull_tx: mpsc::UnboundedSender<usize>,
    stats: Counters,
    /// experiments only (env READS_ALL=1): reads rotate over every up member, the primary included
    reads_all: bool,
}

impl Driver {
    fn now_ms(&self) -> u64 {
        self.start.elapsed().as_millis() as u64 + 1
    }

    fn up(&self, c: usize) -> bool {
        self.cells[c].up.load(Ordering::Relaxed)
    }

    /// The cell to send to, or None when no member of the group is up.
    /// Changes and request_outcome: the primary if up, else any up member (it forwards). Reads: round-robin over
    /// the up STANDBYS of the group (the members that are not the map's primary) while at least two are up, so that
    /// the primary's CPU stays for writes and replication; with fewer than two up standbys, over all up members
    /// including the primary. A cell is `up` only while it reports serving_allowed (lease and P in place) and loaded.
    fn pick(&self, shard: usize, kind: Kind) -> Option<usize> {
        let members = &self.groups[shard];
        let primary = self.map.load().groups.get(shard).and_then(|g| g.primary);
        if kind != Kind::Read {
            if let Some(p) = primary {
                if self.up(p) {
                    return Some(p);
                }
            }
        } else {
            let standbys_up = members.iter().filter(|&&c| Some(c) != primary && self.up(c)).count();
            if standbys_up >= 2 && !self.reads_all {
                let start = self.rr[shard].fetch_add(1, Ordering::Relaxed);
                let k = start % standbys_up;
                return members.iter().copied().filter(|&c| Some(c) != primary && self.up(c)).nth(k);
            }
        }
        let n = members.len();
        let start = self.rr[shard].fetch_add(1, Ordering::Relaxed);
        (0..n).map(|i| members[(start + i) % n]).find(|&c| self.up(c))
    }

    /// Send one frame to a cell and wait for the answer to its req_id. Exactly one send; never a resend.
    async fn call(&self, cell: usize, build: impl FnOnce(u32) -> Vec<u8>, wait: Duration) -> Result<Bytes, CallErr> {
        let c = &self.cells[cell];
        let Some(link) = c.link.load_full() else { return Err(CallErr::NotSent) };
        if link.dead.load(Ordering::Relaxed) {
            return Err(CallErr::NotSent);
        }
        let id = c.next_id.fetch_add(1, Ordering::Relaxed);
        let (otx, orx) = oneshot::channel();
        link.pending.lock().insert(id, otx);
        if link.tx.send(build(id)).is_err() {
            link.pending.lock().remove(&id);
            return Err(CallErr::NotSent);
        }
        self.stats.cell_sends.fetch_add(1, Ordering::Relaxed);
        match tokio::time::timeout(wait, orx).await {
            Ok(Ok(b)) => Ok(b),
            Ok(Err(_)) => Err(CallErr::Lost),
            Err(_) => {
                link.pending.lock().remove(&id);
                Err(CallErr::Timeout)
            }
        }
    }

    async fn admin(&self, cell: usize, cmd: &Value, wait: Duration) -> Result<Bytes, String> {
        let body = serde_json::to_vec(cmd).map_err(|e| e.to_string())?;
        self.call(cell, |id| proto::frame(id, proto::FT_ADMIN_REQ, &body), wait)
            .await
            .map_err(|e| format!("{}: {e:?}", self.cells[cell].name))
    }
    async fn admin_json(&self, cell: usize, cmd: &Value, wait: Duration) -> Result<Value, String> {
        let b = self.admin(cell, cmd, wait).await?;
        serde_json::from_slice(&b).map_err(|e| format!("{}: admin answer is not JSON: {e}", self.cells[cell].name))
    }

    /// An up cell of the group, preferring the primary (for admin reads that should not be stale).
    fn pick_for_admin(&self, shard: usize) -> Option<usize> {
        self.pick(shard, Kind::Change)
    }

    fn is_ready(&self) -> bool {
        if !self.creds_loaded.load(Ordering::Acquire) {
            return false;
        }
        let m = self.map.load();
        (0..self.k).all(|g| m.groups.get(g).and_then(|x| x.primary).is_some_and(|p| self.up(p)))
    }
}

fn kill_link(cell: &Cell, link: &Arc<Link>) {
    link.dead.store(true, Ordering::Relaxed);
    if let Some(cur) = cell.link.load_full() {
        if Arc::ptr_eq(&cur, link) {
            cell.link.store(None);
            cell.up.store(false, Ordering::Relaxed);
        }
    }
    // dropping the senders wakes every waiter with "lost"
    link.pending.lock().clear();
}

async fn reader(d: Arc<Driver>, cell: Arc<Cell>, link: Arc<Link>, mut rd: OwnedReadHalf) {
    let mut buf = BytesMut::with_capacity(64 * 1024);
    while let Ok((id, t, payload)) = proto::read_frame(&mut rd, &mut buf).await {
        match t {
            proto::FT_PONG => {
                if let Some(p) = proto::parse_pong(&payload) {
                    cell.serving.store(p.serving_allowed, Ordering::Relaxed);
                    cell.loaded.store(p.loaded, Ordering::Relaxed);
                    cell.map_version.store(p.map_version, Ordering::Relaxed);
                    cell.last_pong.store(d.now_ms(), Ordering::Relaxed);
                    cell.up.store(p.serving_allowed && p.loaded, Ordering::Relaxed);
                    if p.map_version != cell.map_seen.load(Ordering::Relaxed) {
                        let _ = d.pull_tx.send(cell.idx);
                    }
                }
            }
            proto::FT_RESPONSE | proto::FT_MAP_RESP | proto::FT_ADMIN_RESP => {
                if let Some(tx) = link.pending.lock().remove(&id) {
                    let _ = tx.send(payload);
                }
            }
            _ => {}
        }
    }
    kill_link(&cell, &link);
}

async fn writer(cell: Arc<Cell>, link: Arc<Link>, mut wr: OwnedWriteHalf, mut rx: mpsc::UnboundedReceiver<Vec<u8>>) {
    let mut out: Vec<u8> = Vec::with_capacity(16 * 1024);
    while let Some(first) = rx.recv().await {
        out.clear();
        out.extend_from_slice(&first);
        while out.len() < 256 * 1024 {
            match rx.try_recv() {
                Ok(more) => out.extend_from_slice(&more),
                Err(_) => break,
            }
        }
        if wr.write_all(&out).await.is_err() {
            break;
        }
    }
    kill_link(&cell, &link);
}

/// Keep a connection to one cell: connect, ping every 100 ms, reconnect after any failure.
async fn manage(d: Arc<Driver>, cell: Arc<Cell>) {
    loop {
        let conn = tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(&cell.addr)).await;
        if let Ok(Ok(s)) = conn {
            let _ = s.set_nodelay(true);
            let (rd, wr) = s.into_split();
            let (tx, rx) = mpsc::unbounded_channel();
            let link = Arc::new(Link { tx, pending: Mutex::new(HashMap::new()), dead: AtomicBool::new(false) });
            cell.last_pong.store(d.now_ms(), Ordering::Relaxed);
            cell.up.store(false, Ordering::Relaxed);
            cell.link.store(Some(link.clone()));
            tokio::spawn(reader(d.clone(), cell.clone(), link.clone(), rd));
            tokio::spawn(writer(cell.clone(), link.clone(), wr, rx));
            let mut tick = tokio::time::interval(PING_EVERY);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                if link.dead.load(Ordering::Relaxed) {
                    break;
                }
                let _ = link.tx.send(proto::frame(0, proto::FT_PING, &[]));
                let age = d.now_ms().saturating_sub(cell.last_pong.load(Ordering::Relaxed));
                if age > PONG_STALE_MS {
                    cell.up.store(false, Ordering::Relaxed);
                }
                if age > LINK_DEAD_MS {
                    kill_link(&cell, &link);
                    break;
                }
            }
        }
        tokio::time::sleep(PING_EVERY).await;
    }
}

// ------------------------------------------------------------------------------------------------ the map

/// Merge a cluster map (spec 5.4) into the driver's view. A group's entry is taken only if its epoch is not
/// older than the one already known.
fn merge_map(d: &Driver, raw: Value) -> Option<u64> {
    let version = raw.get("version")?.as_u64()?;
    let groups = raw.get("groups")?.as_array()?;
    let cur = d.map.load_full();
    let mut next: MapState = (*cur).clone();
    next.groups.resize(d.k, GroupMap::default());
    for g in groups {
        let gi = g.get("g").and_then(|x| x.as_u64())? as usize;
        if gi == 0 || gi > d.k {
            continue;
        }
        let epoch = g.get("epoch").and_then(|x| x.as_u64()).unwrap_or(0);
        let primary = g
            .get("primary")
            .and_then(|x| x.as_str())
            .and_then(|n| d.groups[gi - 1].iter().copied().find(|&c| d.cells[c].name == n));
        let slot = &mut next.groups[gi - 1];
        if epoch >= slot.epoch && (primary.is_some() || epoch > slot.epoch) {
            slot.epoch = epoch;
            slot.primary = primary;
        }
    }
    next.raw = raw;
    d.map.store(Arc::new(next));
    Some(version)
}

async fn pull_map(d: &Arc<Driver>, cell: usize) {
    if !d.up(cell) {
        return;
    }
    if let Ok(b) = d.call(cell, |id| proto::frame(id, proto::FT_MAP_REQ, &[]), Duration::from_millis(500)).await {
        if let Ok(v) = serde_json::from_slice::<Value>(&b) {
            if let Some(ver) = merge_map(d, v) {
                d.cells[cell].map_seen.store(ver, Ordering::Relaxed);
            }
        }
    }
}

/// Every MAP_EVERY pull the map from one up cell (rotating), and at once from a cell whose pong shows a newer version.
async fn map_puller(d: Arc<Driver>, mut rx: mpsc::UnboundedReceiver<usize>) {
    let mut tick = tokio::time::interval(MAP_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut next = 0usize;
    loop {
        tokio::select! {
            _ = tick.tick() => {
                let n = d.cells.len();
                if let Some(c) = (0..n).map(|i| (next + i) % n).find(|&c| d.up(c)) {
                    next = c + 1;
                    pull_map(&d, c).await;
                }
            }
            Some(c) = rx.recv() => {
                pull_map(&d, c).await;
                while rx.try_recv().is_ok() {}
            }
        }
    }
}

// ------------------------------------------------------------------------------------------------ actions

#[derive(Deserialize)]
struct RegBody {
    result: Option<RegResult>,
}
#[derive(Deserialize)]
struct RegResult {
    user_id: Uuid,
}

/// Read `user_id<TAB>credential` lines (credential = base64url of 16 bytes). False if the file is missing.
fn load_credentials(d: &Driver, path: &str) -> bool {
    let Ok(text) = std::fs::read_to_string(path) else { return false };
    let mut map = d.creds.write();
    for line in text.lines() {
        if let Some((u, c)) = line.split_once('\t') {
            if let (Ok(u), Ok(raw)) = (Uuid::parse_str(u), URL_SAFE_NO_PAD.decode(c.trim())) {
                if let Ok(c16) = <[u8; 16]>::try_from(&raw[..]) {
                    map.entry(u).or_insert(c16);
                }
            }
        }
    }
    drop(map);
    d.creds_loaded.store(true, Ordering::Release);
    true
}

/// Perform one action: encode, route, send exactly once, return the body to hand back to the harness.
async fn act(d: &Driver, body: &[u8]) -> Bytes {
    let a = match route::parse_act(body, d.k) {
        Ok(a) => a,
        Err(()) => return proto::outcome_body(proto::OC_INVALID),
    };
    d.stats.inflight.fetch_add(1, Ordering::Relaxed);
    let out = act_inner(d, a).await;
    d.stats.inflight.fetch_sub(1, Ordering::Relaxed);
    out
}

async fn act_inner(d: &Driver, a: route::Act) -> Bytes {
    let cred = match a.user {
        Some(u) => match d.creds.read().get(&u) {
            Some(c) => Some(*c),
            // this driver cannot act as a user it has no credential for; the cells would answer the same
            None => return proto::outcome_body(proto::OC_NOT_FOUND),
        },
        None => None,
    };
    let hdr = ReqHeader {
        deadline_ms: a.deadline_ms,
        user: a.user.unwrap_or(Uuid::nil()),
        key: a.key,
        cred,
        args_hash: a.args_hash,
    };
    let Some(payload) = proto::request_payload(&hdr, &a.fields) else {
        return proto::outcome_body(proto::OC_INVALID);
    };
    let Some(cell) = d.pick(a.home, a.kind) else {
        return finish(d, proto::outcome_body(proto::OC_UNAVAILABLE), proto::OC_UNAVAILABLE);
    };
    let is_change = a.kind == Kind::Change;
    let wait = Duration::from_millis(a.deadline_ms.max(1) as u64);
    let r = d.call(cell, |id| proto::frame(id, proto::FT_REQUEST, &payload), wait).await;
    match r {
        Ok(p) => match proto::parse_response(&p) {
            Some(resp) => {
                if a.fields.op() == proto::op::REGISTER && resp.outcome == proto::OC_OK {
                    if let Some(c) = resp.credential {
                        if let Ok(RegBody { result: Some(r) }) = serde_json::from_slice::<RegBody>(&resp.body) {
                            d.creds.write().insert(r.user_id, c);
                        }
                    }
                }
                finish(d, resp.body, resp.outcome)
            }
            None => finish(d, proto::outcome_body(proto::OC_UNAVAILABLE), proto::OC_UNAVAILABLE),
        },
        Err(CallErr::Timeout) => finish(d, proto::outcome_body(proto::OC_TIMED_OUT), proto::OC_TIMED_OUT),
        // the connection died with the change possibly applied: unknown outcome, resolved by a same-key retry
        Err(CallErr::Lost) if is_change => finish(d, proto::outcome_body(proto::OC_TIMED_OUT), proto::OC_TIMED_OUT),
        Err(_) => finish(d, proto::outcome_body(proto::OC_UNAVAILABLE), proto::OC_UNAVAILABLE),
    }
}

fn finish(d: &Driver, body: Bytes, outcome: u8) -> Bytes {
    d.stats.requests.fetch_add(1, Ordering::Relaxed);
    if let Some(c) = d.stats.by_outcome.get(outcome as usize) {
        c.fetch_add(1, Ordering::Relaxed);
    }
    body
}

// ------------------------------------------------------------------------------------------------ admin

fn query_num(q: Option<&str>, key: &str, default: u64) -> u64 {
    q.and_then(|q| q.split('&').find_map(|kv| kv.strip_prefix(key)?.strip_prefix('=')?.parse().ok())).unwrap_or(default)
}

fn cell_view(d: &Driver, c: &Cell) -> Value {
    let age = d.now_ms().saturating_sub(c.last_pong.load(Ordering::Relaxed));
    json!({
        "name": c.name,
        "group": c.group,
        "connected": c.link.load().is_some(),
        "up": c.up.load(Ordering::Relaxed),
        "serving_allowed": c.serving.load(Ordering::Relaxed),
        "loaded": c.loaded.load(Ordering::Relaxed),
        "map_version": c.map_version.load(Ordering::Relaxed),
        "pong_age_ms": age,
    })
}

fn admin_map(d: &Driver) -> Value {
    let m = d.map.load();
    let groups: Vec<Value> = (0..d.k)
        .map(|g| {
            let gm = m.groups.get(g).cloned().unwrap_or_default();
            json!({
                "g": g + 1,
                "epoch": gm.epoch,
                "primary": gm.primary.map(|p| d.cells[p].name.clone()),
                "cells": d.groups[g].iter().map(|&c| cell_view(d, &d.cells[c])).collect::<Vec<_>>(),
            })
        })
        .collect();
    json!({"k": d.k, "ready": d.is_ready(), "credentials_loaded": d.creds_loaded.load(Ordering::Relaxed), "groups": groups, "map": m.raw})
}

/// `up` (answers pings and serves), `nosrv` (answers pings but reports serving_allowed=0 or not loaded: a cell
/// that is alive and refuses to serve) or `down` (no connection, or no pong for two periods).
fn cell_state(d: &Driver, c: &Cell) -> &'static str {
    let age = d.now_ms().saturating_sub(c.last_pong.load(Ordering::Relaxed));
    if c.link.load().is_none() || age > PONG_STALE_MS {
        "down"
    } else if c.up.load(Ordering::Relaxed) {
        "up"
    } else {
        "nosrv"
    }
}

/// One line for the fault scripts: `ready=1 g1(epoch 1): cell1a*=up cell1b=nosrv cell1c=down | g2(epoch 1): ...`
/// (`*` marks the primary of the map).
fn admin_summary(d: &Driver) -> String {
    let m = d.map.load();
    let groups: Vec<String> = (0..d.k)
        .map(|g| {
            let gm = m.groups.get(g).cloned().unwrap_or_default();
            let cells: Vec<String> = d.groups[g]
                .iter()
                .map(|&c| {
                    let star = if gm.primary == Some(c) { "*" } else { "" };
                    format!("{}{}={}", d.cells[c].name, star, cell_state(d, &d.cells[c]))
                })
                .collect();
            format!("g{}(epoch {}): {}", g + 1, gm.epoch, cells.join(" "))
        })
        .collect();
    format!("ready={} {}\n", d.is_ready() as u8, groups.join(" | "))
}

async fn admin_sample(d: &Driver, users: u64, posts: u64) -> Value {
    let per_u = users.div_ceil(d.k as u64);
    let per_p = posts.div_ceil(d.k as u64);
    let futs = (0..d.k).map(|g| async move {
        let Some(c) = d.pick_for_admin(g) else { return Err(format!("group {} has no up cell", g + 1)) };
        d.admin_json(c, &json!({"cmd": "sample", "users": per_u, "posts": per_p}), Duration::from_secs(30)).await
    });
    let mut us: Vec<Value> = Vec::new();
    let mut ps: Vec<Value> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    for r in futures_util::future::join_all(futs).await {
        match r {
            Ok(v) => {
                us.extend(v["users"].as_array().cloned().unwrap_or_default());
                ps.extend(v["posts"].as_array().cloned().unwrap_or_default());
            }
            Err(e) => errors.push(e),
        }
    }
    json!({"users": us, "posts": ps, "errors": errors})
}

/// Run `cmd` on every cell (in parallel); a cell that is not up reports `Err("down")`.
async fn admin_all(d: &Driver, cmd: Value, wait: Duration) -> Vec<(String, Result<Value, String>)> {
    let futs = d.cells.iter().map(|c| {
        let cmd = &cmd;
        async move {
            if !c.up.load(Ordering::Relaxed) {
                return (c.name.clone(), Err("down".to_string()));
            }
            (c.name.clone(), d.admin_json(c.idx, cmd, wait).await)
        }
    });
    futures_util::future::join_all(futs).await
}

async fn admin_verify(d: &Driver) -> Value {
    let rs = admin_all(d, json!({"cmd": "verify"}), Duration::from_secs(240)).await;
    let mut all_equal = true;
    let mut cells = Vec::new();
    for (name, r) in rs {
        match r {
            Ok(v) => {
                let eq = v["equal"].as_bool().unwrap_or(false);
                all_equal &= eq;
                cells.push(json!({"cell": name, "equal": eq, "live": v["live"], "rebuilt": v["rebuilt"], "error": v["error"]}));
            }
            Err(e) => {
                all_equal = false;
                cells.push(json!({"cell": name, "equal": false, "error": e}));
            }
        }
    }
    json!({"all_equal": all_equal, "cells": cells})
}

async fn admin_rebuild(d: &Driver) -> Value {
    let rs = admin_all(d, json!({"cmd": "rebuild"}), Duration::from_secs(240)).await;
    let mut ok = true;
    let cells: Vec<Value> = rs
        .into_iter()
        .map(|(name, r)| match r {
            Ok(v) => json!({"cell": name, "result": v}),
            Err(e) => {
                ok = false;
                json!({"cell": name, "error": e})
            }
        })
        .collect();
    json!({"ok": ok, "cells": cells})
}

async fn admin_stats(d: &Driver) -> Value {
    let rs = admin_all(d, json!({"cmd": "stats"}), Duration::from_secs(30)).await;
    let mut cells = serde_json::Map::new();
    for (name, r) in rs {
        cells.insert(name, r.unwrap_or_else(|e| json!({"error": e})));
    }
    let s = &d.stats;
    let by_outcome: serde_json::Map<String, Value> = proto::OUTCOME_NAMES
        .iter()
        .enumerate()
        .map(|(i, n)| (n.to_string(), json!(s.by_outcome[i].load(Ordering::Relaxed))))
        .collect();
    json!({
        "driver": {
            "requests": s.requests.load(Ordering::Relaxed),
            "inflight": s.inflight.load(Ordering::Relaxed),
            "sent_to_cells": s.cell_sends.load(Ordering::Relaxed),
            "by_outcome": by_outcome,
            "credentials": d.creds.read().len(),
        },
        "cells": cells,
    })
}

/// `author\tpost\tcount` lines of every group, from the group's primary (or any up member).
async fn admin_like_counts(d: &Driver) -> Result<String, String> {
    let mut out = String::new();
    for g in 0..d.k {
        let c = d.pick_for_admin(g).ok_or_else(|| format!("group {} has no up cell", g + 1))?;
        let raw = d.admin(c, &json!({"cmd": "like_counts"}), Duration::from_secs(60)).await?;
        match serde_json::from_slice::<Value>(&raw) {
            Ok(Value::String(s)) => out.push_str(&s),
            Ok(v) => {
                if let Some(s) = v["lines"].as_str().or_else(|| v["text"].as_str()) {
                    out.push_str(s);
                } else if let Some(a) = v["lines"].as_array().or_else(|| v.as_array()) {
                    for l in a {
                        out.push_str(l.as_str().unwrap_or_default());
                        out.push('\n');
                    }
                } else {
                    return Err(format!("like_counts answer of group {} has an unknown shape: {v}", g + 1));
                }
            }
            Err(_) => out.push_str(&String::from_utf8_lossy(&raw)),
        }
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
    }
    Ok(out)
}

// ------------------------------------------------------------------------------------------------ HTTP

fn resp(status: StatusCode, ctype: &str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder().status(status).header("content-type", ctype).body(Full::new(body.into())).unwrap()
}
fn json_resp(status: StatusCode, v: &Value) -> Response<Full<Bytes>> {
    resp(status, "application/json", serde_json::to_vec(v).unwrap_or_default())
}

async fn handle(d: Arc<Driver>, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = req.uri().path().to_string();
    let query = req.uri().query().map(str::to_string);
    let r = match (req.method(), path.as_str()) {
        (&Method::POST, "/act") => {
            let body = match req.into_body().collect().await {
                Ok(b) => b.to_bytes(),
                Err(_) => return Ok(resp(StatusCode::BAD_REQUEST, "application/json", "{\"error\":\"body\"}")),
            };
            resp(StatusCode::OK, "application/json", act(&d, &body).await)
        }
        (&Method::GET, "/ready") => {
            if d.is_ready() {
                json_resp(StatusCode::OK, &json!({"ready": true}))
            } else {
                json_resp(StatusCode::SERVICE_UNAVAILABLE, &json!({"ready": false}))
            }
        }
        (&Method::GET, "/admin/map") => json_resp(StatusCode::OK, &admin_map(&d)),
        (&Method::GET, "/admin/summary") => resp(StatusCode::OK, "text/plain", admin_summary(&d)),
        (&Method::GET, "/admin/sample") => {
            let users = query_num(query.as_deref(), "users", 1000);
            let posts = query_num(query.as_deref(), "posts", 1000);
            json_resp(StatusCode::OK, &admin_sample(&d, users, posts).await)
        }
        (&Method::POST, "/admin/verify") => json_resp(StatusCode::OK, &admin_verify(&d).await),
        (&Method::POST, "/admin/rebuild") => json_resp(StatusCode::OK, &admin_rebuild(&d).await),
        (&Method::GET, "/admin/stats") => json_resp(StatusCode::OK, &admin_stats(&d).await),
        (&Method::GET, "/admin/like_counts") => match admin_like_counts(&d).await {
            Ok(t) => resp(StatusCode::OK, "text/plain", t),
            Err(e) => json_resp(StatusCode::SERVICE_UNAVAILABLE, &json!({"error": e})),
        },
        _ => json_resp(StatusCode::NOT_FOUND, &json!({})),
    };
    Ok(r)
}

/// Build the driver from the `CELLS` list (`name:group,...`). `addr_of(idx, name)` gives each cell's address
/// (default `name:7000`; the unit tests point it at mock cells).
fn build_driver(cells_env: &str, addr_of: impl Fn(usize, &str) -> String) -> (Arc<Driver>, mpsc::UnboundedReceiver<usize>) {
    let mut cells: Vec<Arc<Cell>> = Vec::new();
    let mut k = 0usize;
    for (idx, item) in cells_env.split(',').map(str::trim).filter(|s| !s.is_empty()).enumerate() {
        let (name, g) = item.split_once(':').unwrap_or_else(|| panic!("CELLS item {item:?} is not name:group"));
        let group: usize = g.parse().unwrap_or_else(|_| panic!("CELLS item {item:?} has a bad group"));
        k = k.max(group);
        cells.push(Arc::new(Cell {
            idx,
            name: name.to_string(),
            group,
            addr: addr_of(idx, name),
            link: ArcSwapOption::from(None),
            next_id: AtomicU32::new(1),
            up: AtomicBool::new(false),
            serving: AtomicBool::new(false),
            loaded: AtomicBool::new(false),
            map_version: AtomicU64::new(0),
            map_seen: AtomicU64::new(u64::MAX),
            last_pong: AtomicU64::new(0),
        }));
    }
    assert!(!cells.is_empty() && k > 0, "CELLS is empty");
    let groups: Vec<Vec<usize>> = (1..=k).map(|g| cells.iter().filter(|c| c.group == g).map(|c| c.idx).collect()).collect();
    assert!(groups.iter().all(|g| !g.is_empty()), "CELLS leaves a group without cells");
    let (pull_tx, pull_rx) = mpsc::unbounded_channel();
    let d = Arc::new(Driver {
        start: Instant::now(),
        cells,
        groups,
        k,
        creds: RwLock::new(HashMap::new()),
        creds_loaded: AtomicBool::new(false),
        map: ArcSwap::from_pointee(MapState { groups: vec![GroupMap::default(); k], raw: Value::Null }),
        rr: (0..k).map(|_| AtomicUsize::new(0)).collect(),
        pull_tx,
        stats: Counters {
            requests: AtomicU64::new(0),
            inflight: AtomicU64::new(0),
            by_outcome: Default::default(),
            cell_sends: AtomicU64::new(0),
        },
        reads_all: std::env::var("READS_ALL").is_ok_and(|v| v == "1"),
    });
    (d, pull_rx)
}

fn spawn_background(d: &Arc<Driver>, pull_rx: mpsc::UnboundedReceiver<usize>) {
    for c in &d.cells {
        tokio::spawn(manage(d.clone(), c.clone()));
    }
    tokio::spawn(map_puller(d.clone(), pull_rx));
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    let bind = std::env::var("DRIVER_BIND").unwrap_or_else(|_| "0.0.0.0:7700".into());
    let cells_env = std::env::var("CELLS").expect("CELLS=name:group,... is required");
    let cred_path = std::env::var("CREDENTIALS_FILE").unwrap_or_else(|_| "/secrets/credentials.tsv".into());
    let (d, pull_rx) = build_driver(&cells_env, |_, name| format!("{name}:7000"));
    spawn_background(&d, pull_rx);
    if load_credentials(&d, &cred_path) {
        eprintln!("[driver] loaded {} credentials", d.creds.read().len());
    } else {
        let d2 = d.clone();
        let path = cred_path.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if load_credentials(&d2, &path) {
                    eprintln!("[driver] loaded {} credentials", d2.creds.read().len());
                    break;
                }
            }
        });
    }
    let listener = tokio::net::TcpListener::bind(&bind).await.expect("bind");
    eprintln!("[driver] listening on {bind}; {} cells in {} groups", d.cells.len(), d.k);
    loop {
        let Ok((stream, _)) = listener.accept().await else { continue };
        let _ = stream.set_nodelay(true);
        let d = d.clone();
        tokio::spawn(async move {
            let svc = hyper::service::service_fn(move |req| handle(d.clone(), req));
            let _ = hyper::server::conn::http1::Builder::new()
                .keep_alive(true)
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        });
    }
}

// ------------------------------------------------------------------------------------------------ tests

#[cfg(test)]
mod tests {
    use super::*;
    use synth::proto::{Fields, Pong};

    /// What every mock cell reports as the cluster map.
    struct Topology {
        /// primary name and epoch per zero-based group
        primaries: Mutex<Vec<(String, u64)>>,
        version: AtomicU64,
    }

    /// A mock cell speaking the cell side of the protocol.
    struct Mock {
        name: String,
        group: usize,
        port: u16,
        requests: Arc<AtomicU64>,
        serving: Arc<AtomicBool>,
        /// answer type-1 requests (false: swallow them, as a hung cell does)
        answer: Arc<AtomicBool>,
        /// close the connection when a type-1 request arrives (a crash mid-request)
        crash_on_request: Arc<AtomicBool>,
        last: Arc<Mutex<Option<(ReqHeader, Fields)>>>,
    }

    async fn mock(name: &str, group: usize, topo: Arc<Topology>) -> Mock {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let m = Mock {
            name: name.to_string(),
            group,
            port: l.local_addr().unwrap().port(),
            requests: Arc::new(AtomicU64::new(0)),
            serving: Arc::new(AtomicBool::new(true)),
            answer: Arc::new(AtomicBool::new(true)),
            crash_on_request: Arc::new(AtomicBool::new(false)),
            last: Arc::new(Mutex::new(None)),
        };
        let (requests, serving, answer, crash, last) =
            (m.requests.clone(), m.serving.clone(), m.answer.clone(), m.crash_on_request.clone(), m.last.clone());
        let name = name.to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else { return };
                let (requests, serving, answer, crash, last, topo, name) =
                    (requests.clone(), serving.clone(), answer.clone(), crash.clone(), last.clone(), topo.clone(), name.clone());
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok((id, t, payload)) = proto::read_frame(&mut s, &mut buf).await {
                        match t {
                            proto::FT_PING => {
                                let p = Pong {
                                    serving_allowed: serving.load(Ordering::Relaxed),
                                    loaded: true,
                                    map_version: topo.version.load(Ordering::Relaxed),
                                };
                                let _ = s.write_all(&proto::frame(id, proto::FT_PONG, &proto::pong_payload(&p))).await;
                            }
                            proto::FT_MAP_REQ => {
                                let groups: Vec<Value> = topo
                                    .primaries
                                    .lock()
                                    .iter()
                                    .enumerate()
                                    .map(|(i, (p, e))| json!({"g": i + 1, "epoch": e, "primary": p, "members": []}))
                                    .collect();
                                let map = json!({"version": topo.version.load(Ordering::Relaxed), "k": groups.len(), "groups": groups});
                                let _ = s.write_all(&proto::frame(id, proto::FT_MAP_RESP, &serde_json::to_vec(&map).unwrap())).await;
                            }
                            proto::FT_REQUEST => {
                                requests.fetch_add(1, Ordering::Relaxed);
                                if crash.load(Ordering::Relaxed) {
                                    return;
                                }
                                if !answer.load(Ordering::Relaxed) {
                                    continue;
                                }
                                let (h, f) = proto::decode_request(&payload).expect("the driver sent a malformed request");
                                let register = matches!(f, Fields::Register { .. });
                                let body = if register {
                                    format!("{{\"outcome\":\"ok\",\"result\":{{\"user_id\":\"{}\"}}}}", Uuid::from_u128(0xabcdef))
                                } else {
                                    format!("{{\"outcome\":\"ok\",\"result\":{{\"by\":\"{name}\",\"op\":{}}}}}", f.op())
                                };
                                let cred = register.then_some([0x42u8; 16]);
                                *last.lock() = Some((h, f));
                                let pl = proto::response_payload(0, cred.as_ref(), body.as_bytes());
                                let _ = s.write_all(&proto::frame(id, proto::FT_RESPONSE, &pl)).await;
                            }
                            proto::FT_ADMIN_REQ => {
                                let _ = s.write_all(&proto::frame(id, proto::FT_ADMIN_RESP, format!("{{\"cell\":\"{name}\",\"equal\":true}}").as_bytes())).await;
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        m
    }

    struct Cluster {
        d: Arc<Driver>,
        mocks: Vec<Mock>,
        topo: Arc<Topology>,
    }
    /// K groups of three mock cells; the driver connects to the mocks' loopback ports.
    async fn cluster(k: usize) -> Cluster {
        let topo = Arc::new(Topology {
            primaries: Mutex::new((1..=k).map(|g| (format!("cell{g}a"), 1)).collect()),
            version: AtomicU64::new(1),
        });
        let mut mocks = Vec::new();
        for g in 1..=k {
            for m in ["a", "b", "c"] {
                mocks.push(mock(&format!("cell{g}{m}"), g, topo.clone()).await);
            }
        }
        let env: String = mocks.iter().map(|m| format!("{}:{}", m.name, m.group)).collect::<Vec<_>>().join(",");
        let ports: Vec<u16> = mocks.iter().map(|m| m.port).collect();
        let (d, rx) = build_driver(&env, |i, _| format!("127.0.0.1:{}", ports[i]));
        d.creds_loaded.store(true, Ordering::Release);
        spawn_background(&d, rx);
        Cluster { d, mocks, topo }
    }
    async fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
        for _ in 0..250 {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for {what}");
    }
    fn user_of_shard(k: usize, shard: usize) -> Uuid {
        (1u128..).map(Uuid::from_u128).find(|u| proto::shard_of_uuid(u, k) == shard).unwrap()
    }
    fn req(user: Uuid, action: &str, args: Value, key: Option<Uuid>) -> Vec<u8> {
        let mut v = json!({"user": user, "action": action, "args": args, "deadline_ms": 300});
        if let Some(k) = key {
            v["key"] = json!(k);
        }
        serde_json::to_vec(&v).unwrap()
    }
    fn outcome_of(b: &Bytes) -> String {
        serde_json::from_slice::<Value>(b).unwrap()["outcome"].as_str().unwrap().to_string()
    }
    fn sent(c: &Cluster) -> u64 {
        c.mocks.iter().map(|m| m.requests.load(Ordering::Relaxed)).sum()
    }

    #[tokio::test]
    async fn routes_changes_to_the_primary_and_reads_round_robin() {
        let c = cluster(2).await;
        wait_for("ready", || c.d.is_ready()).await;
        let me = user_of_shard(2, 1); // shard 1 = group 2
        c.d.creds.write().insert(me, [7; 16]);
        // a change by `me` goes to the primary of group 2: cell2a
        let out = act(&c.d, &req(me, "follow", json!({"target": Uuid::from_u128(5)}), Some(Uuid::from_u128(1)))).await;
        assert_eq!(outcome_of(&out), "ok");
        assert!(String::from_utf8_lossy(&out).contains("cell2a"), "{}", String::from_utf8_lossy(&out));
        let last = c.mocks.iter().find(|m| m.name == "cell2a").unwrap().last.lock().clone().unwrap();
        assert_eq!(last.0.user, me);
        assert_eq!(last.0.cred, Some([7; 16]));
        assert_eq!(last.0.key, Uuid::from_u128(1));
        assert!(last.0.args_hash.is_some());
        assert_eq!(last.1, Fields::Follow { target: Uuid::from_u128(5) });
        // reads of group 2 rotate over its two standbys only (the primary keeps its CPU for writes)
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..9 {
            let out = act(&c.d, &req(me, "read_feed", json!({}), None)).await;
            let v: Value = serde_json::from_slice(&out).unwrap();
            seen.insert(v["result"]["by"].as_str().unwrap().to_string());
        }
        assert_eq!(seen, ["cell2b".to_string(), "cell2c".to_string()].into_iter().collect(), "{seen:?}");
        // nothing was sent to group 1
        assert!(c.mocks.iter().filter(|m| m.group == 1).all(|m| m.requests.load(Ordering::Relaxed) == 0));
    }

    #[tokio::test]
    async fn reads_use_the_primary_only_while_fewer_than_two_standbys_are_up() {
        let c = cluster(1).await;
        wait_for("ready", || c.d.is_ready()).await;
        let me = Uuid::from_u128(79);
        c.d.creds.write().insert(me, [1; 16]);
        let mut seen_by = |n: usize| {
            let c = &c;
            async move {
                let mut seen = std::collections::BTreeSet::new();
                for _ in 0..n {
                    let out = act(&c.d, &req(me, "read_feed", json!({}), None)).await;
                    let v: Value = serde_json::from_slice(&out).unwrap();
                    seen.insert(v["result"]["by"].as_str().unwrap().to_string());
                }
                seen
            }
        };
        // two standbys up: the primary (cell1a) is never read from
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<std::collections::BTreeSet<_>>();
        assert_eq!(seen_by(8).await, names(&["cell1b", "cell1c"]));
        // one standby down: the remaining standby and the primary share the reads
        c.mocks[2].serving.store(false, Ordering::Relaxed);
        wait_for("cell1c down", || !c.d.cells[2].up.load(Ordering::Relaxed)).await;
        assert_eq!(seen_by(8).await, names(&["cell1a", "cell1b"]));
        // both standbys down: the primary alone
        c.mocks[1].serving.store(false, Ordering::Relaxed);
        wait_for("cell1b down", || !c.d.cells[1].up.load(Ordering::Relaxed)).await;
        assert_eq!(seen_by(4).await, names(&["cell1a"]));
        // the primary down, both standbys back: standbys only again
        c.mocks[1].serving.store(true, Ordering::Relaxed);
        c.mocks[2].serving.store(true, Ordering::Relaxed);
        c.mocks[0].serving.store(false, Ordering::Relaxed);
        wait_for("standbys up", || c.d.cells[1].up.load(Ordering::Relaxed) && c.d.cells[2].up.load(Ordering::Relaxed)).await;
        assert_eq!(seen_by(8).await, names(&["cell1b", "cell1c"]));
    }

    #[tokio::test]
    async fn down_cell_is_skipped_and_no_member_is_unavailable() {
        let c = cluster(1).await;
        wait_for("ready", || c.d.is_ready()).await;
        let me = Uuid::from_u128(77);
        c.d.creds.write().insert(me, [1; 16]);
        // the primary stops serving: changes go to another up member (which forwards)
        c.mocks[0].serving.store(false, Ordering::Relaxed);
        wait_for("primary down", || !c.d.cells[0].up.load(Ordering::Relaxed)).await;
        let out = act(&c.d, &req(me, "follow", json!({"target": Uuid::from_u128(5)}), Some(Uuid::from_u128(1)))).await;
        assert_eq!(outcome_of(&out), "ok");
        assert!(!String::from_utf8_lossy(&out).contains("cell1a"));
        // nobody serves: unavailable at once, nothing sent
        for m in &c.mocks {
            m.serving.store(false, Ordering::Relaxed);
        }
        wait_for("all down", || c.d.cells.iter().all(|x| !x.up.load(Ordering::Relaxed))).await;
        let before = sent(&c);
        let t = Instant::now();
        let out = act(&c.d, &req(me, "read_feed", json!({}), None)).await;
        assert_eq!(outcome_of(&out), "unavailable");
        assert!(t.elapsed() < Duration::from_millis(50));
        assert_eq!(before, sent(&c));
        // one comes back
        c.mocks[1].serving.store(true, Ordering::Relaxed);
        wait_for("one up", || c.d.cells[1].up.load(Ordering::Relaxed)).await;
        let out = act(&c.d, &req(me, "read_feed", json!({}), None)).await;
        assert_eq!(outcome_of(&out), "ok");
    }

    #[tokio::test]
    async fn exactly_one_send_even_when_the_cell_hangs_or_crashes() {
        let c = cluster(1).await;
        wait_for("ready", || c.d.is_ready()).await;
        let me = Uuid::from_u128(78);
        c.d.creds.write().insert(me, [1; 16]);
        // a hung cell: the request is swallowed; timed_out at the deadline; one send
        for m in &c.mocks {
            m.answer.store(false, Ordering::Relaxed);
        }
        let t = Instant::now();
        let out = act(&c.d, &req(me, "read_feed", json!({}), None)).await;
        assert_eq!(outcome_of(&out), "timed_out");
        assert!(t.elapsed() >= Duration::from_millis(280) && t.elapsed() < Duration::from_millis(700), "{:?}", t.elapsed());
        assert_eq!(sent(&c), 1);
        // a crash mid-change: unknown outcome (timed_out); sent once, never resent
        for m in &c.mocks {
            m.answer.store(true, Ordering::Relaxed);
            m.crash_on_request.store(true, Ordering::Relaxed);
        }
        let out = act(&c.d, &req(me, "follow", json!({"target": Uuid::from_u128(5)}), Some(Uuid::from_u128(2)))).await;
        assert_eq!(outcome_of(&out), "timed_out");
        assert_eq!(sent(&c), 2, "the change was sent once and never resent");
        // a crash mid-read: unavailable
        wait_for("a cell up again", || c.d.cells.iter().any(|x| x.up.load(Ordering::Relaxed))).await;
        let out = act(&c.d, &req(me, "read_feed", json!({}), None)).await;
        assert_eq!(outcome_of(&out), "unavailable");
        assert_eq!(sent(&c), 3);
    }

    #[tokio::test]
    async fn invalid_unknown_user_and_register_credential() {
        let c = cluster(2).await;
        wait_for("ready", || c.d.is_ready()).await;
        let out = act(&c.d, b"{\"action\":\"read_feed\"}").await;
        assert_eq!(outcome_of(&out), "invalid");
        let out = act(&c.d, &req(Uuid::from_u128(999), "read_feed", json!({}), None)).await;
        assert_eq!(outcome_of(&out), "not_found", "a user without a credential");
        assert_eq!(sent(&c), 0, "invalid and unknown-user requests are answered by the driver");
        // register: no credential in the request, one learned from the answer
        let body = serde_json::to_vec(&json!({"user": null, "action": "register", "args": {"handle": "bob_1", "display_name": "Bob"}, "key": Uuid::from_u128(3), "deadline_ms": 1000})).unwrap();
        let out = act(&c.d, &body).await;
        assert_eq!(outcome_of(&out), "ok");
        let uid = Uuid::from_u128(0xabcdef);
        assert_eq!(c.d.creds.read().get(&uid), Some(&[0x42u8; 16]));
        let home = proto::shard_of_handle("bob_1", 2);
        let m = c.mocks.iter().find(|m| m.group == home + 1 && m.name.ends_with('a')).unwrap();
        let last = m.last.lock().clone().unwrap();
        assert_eq!(last.0.cred, None);
        assert_eq!(last.0.user, Uuid::nil());
        assert!(matches!(last.1, Fields::Register { .. }));
        // the learned user can now act
        let out = act(&c.d, &req(uid, "read_feed", json!({}), None)).await;
        assert_eq!(outcome_of(&out), "ok");
    }

    #[tokio::test]
    async fn request_outcome_goes_to_the_home_of_the_named_request() {
        let c = cluster(3).await;
        wait_for("ready", || c.d.is_ready()).await;
        let actor = user_of_shard(3, 0);
        let author = user_of_shard(3, 2);
        c.d.creds.write().insert(actor, [9; 16]);
        let key = Uuid::from_u128(31337);
        let named = json!({"action": "comment", "args": {"post": {"author_id": author, "post_id": Uuid::from_u128(4242)}, "text": "x"}, "key": key});
        let out = act(&c.d, &req(actor, "request_outcome", named, None)).await;
        assert_eq!(outcome_of(&out), "ok");
        // the post's author is in shard 2 = group 3, whose primary is cell3a
        let (h, f) = c.mocks.iter().find(|m| m.name == "cell3a").unwrap().last.lock().clone().unwrap();
        assert_eq!(f, Fields::RequestOutcome);
        assert_eq!(h.key, key);
        assert_eq!(h.user, actor);
        assert!(h.args_hash.is_none());
    }

    #[tokio::test]
    async fn ready_follows_the_map_and_a_promotion_moves_the_primary() {
        let c = cluster(2).await;
        wait_for("ready", || c.d.is_ready()).await;
        let m = admin_map(&c.d);
        assert_eq!(m["ready"], json!(true));
        assert_eq!(m["groups"][0]["primary"], json!("cell1a"));
        assert_eq!(m["groups"][1]["primary"], json!("cell2a"));
        // promotion in group 1: cell1b at epoch 2; the pongs announce the new map version
        c.topo.primaries.lock()[0] = ("cell1b".into(), 2);
        c.topo.version.fetch_add(1, Ordering::Relaxed);
        wait_for("new primary", || c.d.map.load().groups[0].primary == Some(1)).await;
        assert_eq!(admin_map(&c.d)["groups"][0]["epoch"], json!(2));
        // a stale map (older epoch) is ignored
        let stale = json!({"version": 99, "groups": [{"g": 1, "epoch": 1, "primary": "cell1a"}]});
        assert_eq!(merge_map(&c.d, stale), Some(99));
        assert_eq!(c.d.map.load().groups[0].primary, Some(1));
        let line = admin_summary(&c.d);
        assert!(line.starts_with("ready=1 g1(epoch 2): cell1a=up cell1b*=up cell1c=up | g2(epoch 1): cell2a*=up"), "{line}");
        // not ready without credentials, or when the primary is down
        c.d.creds_loaded.store(false, Ordering::Release);
        assert!(!c.d.is_ready());
        c.d.creds_loaded.store(true, Ordering::Release);
        c.mocks[1].serving.store(false, Ordering::Relaxed);
        wait_for("primary of group 1 down", || !c.d.is_ready()).await;
    }

    #[tokio::test]
    async fn admin_endpoints_fan_out() {
        let c = cluster(2).await;
        wait_for("ready", || c.d.is_ready()).await;
        let v = admin_verify(&c.d).await;
        assert_eq!(v["all_equal"], json!(true));
        assert_eq!(v["cells"].as_array().unwrap().len(), 6);
        c.mocks[2].serving.store(false, Ordering::Relaxed);
        wait_for("cell down", || !c.d.cells[2].up.load(Ordering::Relaxed)).await;
        let v = admin_verify(&c.d).await;
        assert_eq!(v["all_equal"], json!(false), "a cell that is down is not verified");
        assert_eq!(query_num(Some("users=12&posts=7"), "posts", 1), 7);
        assert_eq!(query_num(None, "users", 5), 5);
    }

    #[tokio::test]
    async fn credentials_file_format() {
        let (d, _rx) = build_driver("cell1a:1,cell1b:1,cell1c:1", |_, n| format!("{n}:7000"));
        let dir = std::env::temp_dir().join(format!("synth-drv-{}-{}", std::process::id(), rand::random::<u32>()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("credentials.tsv");
        let u1 = Uuid::from_u128(1);
        let c1 = URL_SAFE_NO_PAD.encode([5u8; 16]);
        std::fs::write(&p, format!("{u1}\t{c1}\nnot a line\n{}\tshort\n", Uuid::from_u128(2))).unwrap();
        assert!(!load_credentials(&d, "/nonexistent/credentials.tsv"));
        assert!(!d.creds_loaded.load(Ordering::Relaxed));
        assert!(load_credentials(&d, p.to_str().unwrap()));
        assert_eq!(d.creds.read().get(&u1), Some(&[5u8; 16]));
        assert_eq!(d.creds.read().len(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
