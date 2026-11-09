//! Migrator (IMPLEMENTATION-SPEC-2.md section 11; USER-ACTIONS.md section 7).
//!
//! Loads the export into the K groups of the cluster: every row is routed by the shard of its owner (section 4),
//! the safety tables (`s_profiles`, `s_blocks`, `s_tombstones`) go into every group, likes are mirrored into
//! `like_marks` of the post's group, and request results land in the group that is their home. Then it writes
//! the credentials file, waits for the standbys, asks every cell to rebuild its serving memory and compares the
//! counts with the rows it loaded.
//!
//! Exit codes: 0 ok, 1 other failure, 2 database not empty, 3 export mismatch, 4 rebuild mismatch.
//! Flags: `--reference <conninfo>` also loads the whole export into a stock PostgreSQL with iteration 1's
//! schema (for the oracle); `--only-reference` loads only that; `--replace` truncates before loading;
//! `--no-rebuild` skips step 7.
use bytes::Bytes;
use futures_util::SinkExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use synth::proto::{self, shard_of_handle, shard_of_uuid};
use synth::{copytext, parse_ts_ms, uuid_ms};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

#[path = "migrate/common.rs"]
mod common;
#[path = "migrate/reference.rs"]
mod reference;
use common::*;

/// Every table of a group that the migrator fills (the empty check and `--replace` cover these).
const GROUP_TABLES: [&str; 13] = [
    "users", "handles", "follows", "posts", "likes", "blocks", "comments", "request_results", "s_profiles",
    "s_blocks", "s_tombstones", "like_marks", "post_counts",
];
const FLUSH_AT: usize = 256 * 1024;

// ------------------------------------------------------------------------------------------------ router

/// A message to a group's loader task (one task per group, owning that group's COPY streams).
enum Msg {
    Exec(String),
    Begin(String),
    Data(Bytes),
    End,
    Barrier(oneshot::Sender<Result<(), String>>),
}

async fn group_task(client: Arc<tokio_postgres::Client>, mut rx: mpsc::Receiver<Msg>) {
    let mut err: Option<String> = None;
    let mut sink: Option<Pin<Box<tokio_postgres::CopyInSink<Bytes>>>> = None;
    let fmt = |e: tokio_postgres::Error| match e.as_db_error() {
        Some(d) => format!("{} ({})", d.message(), d.code().code()),
        None => format!("{e:?}"),
    };
    while let Some(m) = rx.recv().await {
        match m {
            Msg::Exec(sql) => {
                if err.is_none() {
                    if let Err(e) = client.batch_execute(&sql).await {
                        err = Some(fmt(e));
                    }
                }
            }
            Msg::Begin(sql) => {
                if err.is_none() {
                    match client.copy_in::<_, Bytes>(&sql).await {
                        Ok(s) => sink = Some(Box::pin(s)),
                        Err(e) => err = Some(fmt(e)),
                    }
                }
            }
            Msg::Data(b) => {
                if let (None, Some(s)) = (&err, sink.as_mut()) {
                    if let Err(e) = s.send(b).await {
                        err = Some(fmt(e));
                        sink = None;
                    }
                }
            }
            Msg::End => {
                if let Some(mut s) = sink.take() {
                    if err.is_none() {
                        if let Err(e) = s.as_mut().finish().await {
                            err = Some(fmt(e));
                        }
                    }
                }
            }
            Msg::Barrier(tx) => {
                let _ = tx.send(match &err {
                    None => Ok(()),
                    Some(e) => Err(e.clone()),
                });
            }
        }
    }
}

/// Routes rows to the K group tasks. `main` buffers hold the rows of the COPY in progress; `side` buffers hold
/// the rows of a second target table that are sent in a COPY of their own after the main one (a connection can
/// run one COPY at a time).
struct Router {
    txs: Vec<mpsc::Sender<Msg>>,
    main: Vec<Vec<u8>>,
    side: Vec<Vec<u8>>,
    names: Vec<String>,
}

impl Router {
    fn k(&self) -> usize {
        self.txs.len()
    }
    fn main_row(&mut self, g: usize, fields: &[&[u8]]) {
        row(&mut self.main[g], fields);
    }
    fn side_row(&mut self, g: usize, fields: &[&[u8]]) {
        row(&mut self.side[g], fields);
    }
    fn side_row_all(&mut self, fields: &[&[u8]]) {
        for g in 0..self.k() {
            row(&mut self.side[g], fields);
        }
    }
    async fn send(&self, g: usize, m: Msg) -> R<()> {
        self.txs[g].send(m).await.map_err(|_| (1, format!("loader task of group {} stopped", g + 1)))
    }
    async fn flush(&mut self, force: bool) -> R<()> {
        for g in 0..self.k() {
            if self.main[g].len() >= FLUSH_AT || (force && !self.main[g].is_empty()) {
                let b = Bytes::from(std::mem::replace(&mut self.main[g], Vec::with_capacity(FLUSH_AT + 4096)));
                self.send(g, Msg::Data(b)).await?;
            }
        }
        Ok(())
    }
    async fn begin(&self, sql: &str) -> R<()> {
        for g in 0..self.k() {
            self.send(g, Msg::Begin(sql.to_string())).await?;
        }
        Ok(())
    }
    async fn barrier(&self) -> R<()> {
        let mut rxs = Vec::new();
        for g in 0..self.k() {
            let (tx, rx) = oneshot::channel();
            self.send(g, Msg::Barrier(tx)).await?;
            rxs.push(rx);
        }
        for (g, rx) in rxs.into_iter().enumerate() {
            match rx.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return fail(1, format!("group {} ({}): database error: {e}", g + 1, self.names[g])),
                Err(_) => return fail(1, format!("loader task of group {} stopped", g + 1)),
            }
        }
        Ok(())
    }
    /// Finish the COPY in progress on every group.
    async fn end(&mut self) -> R<()> {
        self.flush(true).await?;
        for g in 0..self.k() {
            self.send(g, Msg::End).await?;
        }
        self.barrier().await
    }
    /// Send the buffered side rows as a COPY of `sql` on every group (if any group has some).
    async fn run_side(&mut self, sql: &str) -> R<u64> {
        let total: u64 = self.side.iter().map(|b| b.iter().filter(|&&c| c == b'\n').count() as u64).sum();
        if total == 0 {
            return Ok(0);
        }
        self.begin(sql).await?;
        for g in 0..self.k() {
            let buf = std::mem::take(&mut self.side[g]);
            for chunk in buf.chunks(FLUSH_AT) {
                self.send(g, Msg::Data(Bytes::copy_from_slice(chunk))).await?;
            }
        }
        for g in 0..self.k() {
            self.send(g, Msg::End).await?;
        }
        self.barrier().await?;
        Ok(total)
    }
    async fn exec_all(&self, sql: &str) -> R<()> {
        for g in 0..self.k() {
            self.send(g, Msg::Exec(sql.to_string())).await?;
        }
        self.barrier().await
    }
}

/// Stream one export file through `f`, hashing it and counting its lines; verify against the manifest.
async fn stream_file(
    path: &str,
    table: &str,
    expect: &(u64, String),
    router: &mut Router,
    mut f: impl FnMut(&[u8], &mut Router) -> R<()>,
) -> R<u64> {
    let file = tokio::fs::File::open(path).await.map_err(|e| (1, format!("{path}: {e}")))?;
    let mut rd = BufReader::with_capacity(1 << 20, file);
    let mut hasher = Sha256::new();
    let mut line = Vec::with_capacity(4096);
    let mut rows = 0u64;
    loop {
        line.clear();
        if rd.read_until(b'\n', &mut line).await.map_err(ioe)? == 0 {
            break;
        }
        hasher.update(&line);
        let body = if line.last() == Some(&b'\n') { &line[..line.len() - 1] } else { &line[..] };
        rows += 1;
        f(body, router)?;
        router.flush(false).await?;
    }
    let digest: String = hasher.finalize().iter().map(|b| format!("{b:02x}")).collect();
    if digest != expect.1 {
        return fail(3, format!("{table}: sha256 mismatch (file {digest}, manifest {})", expect.1));
    }
    if rows != expect.0 {
        return fail(3, format!("{table}: {rows} rows, manifest says {}", expect.0));
    }
    Ok(rows)
}

// ------------------------------------------------------------------------------------------------ the load

/// Rows given to each group, per table (what the serving memory must hold after the rebuild).
#[derive(Default, Clone, Debug)]
struct Exp {
    users: u64,
    handles: u64,
    follows: u64,
    posts: u64,
    likes: u64,
    comments: u64,
    requests: u64,
    marks: u64,
    /// post_counts rows: the posts of this group with at least one active like
    counts: u64,
}

struct Loaded {
    user_ids: Vec<Uuid>,
    exp: Vec<Exp>,
    /// rows every group holds: s_profiles, s_blocks, s_tombstones
    profiles: u64,
    blocks: u64,
    tombs: u64,
    rows: HashMap<&'static str, u64>,
}

async fn load_cluster(router: &mut Router, dir: &str, m: &Manifest) -> R<Loaded> {
    let k = router.k();
    let path = |t: &str| format!("{dir}/{t}.tsv");
    let mut exp = vec![Exp::default(); k];
    let mut user_ids: Vec<Uuid> = Vec::new();
    let mut user_set: HashSet<Uuid> = HashSet::new();
    let mut rows: HashMap<&'static str, u64> = HashMap::new();
    let lap = |name: &str, t: Instant, n: u64| {
        eprintln!("[migrate]   {name:<16} {n:>9} rows {:>7.2}s", t.elapsed().as_secs_f64());
    };

    // ---- users: users by shard(id); every user into every group's s_profiles
    let t = Instant::now();
    router.begin("COPY users(id, handle, display_name, state, version, created_at, deleted_at) FROM STDIN").await?;
    let mut profiles = 0u64;
    let n = stream_file(&path("users"), "users", &m.tables["users"], router, |line, r| {
        let f = split::<9>(line, "users")?;
        let id = uuid_of(f[0], "users")?;
        user_ids.push(id);
        user_set.insert(id);
        let g = shard_of_uuid(&id, k);
        exp[g].users += 1;
        r.main_row(g, &[f[0], f[1], f[2], f[3], b"1", f[7], f[8]]);
        let active: &[u8] = if f[3] == b"ACTIVE" { b"t" } else { b"f" };
        r.side_row_all(&[f[0], f[1], f[2], active, b"1"]);
        profiles += 1;
        Ok(())
    })
    .await?;
    router.end().await?;
    router.run_side("COPY s_profiles(id, handle, display_name, active, version) FROM STDIN").await?;
    rows.insert("users", n);
    lap("users", t, n);

    // ---- handles by shard(handle), with the registration outcomes in that group's request_results
    let t = Instant::now();
    let mut seen: HashSet<(Uuid, Uuid)> = HashSet::new();
    let mut orphan = 0u64;
    router.begin("COPY handles(handle, user_id, created_at) FROM STDIN").await?;
    let n = stream_file(&path("handles"), "handles", &m.tables["handles"], router, |line, r| {
        let f = split::<7>(line, "handles")?;
        let g = shard_of_handle(&String::from_utf8_lossy(f[0]), k);
        exp[g].handles += 1;
        r.main_row(g, &[f[0], f[1], f[6]]);
        if f[4] == b"ACTIVE" {
            let uid = uuid_of(f[1], "handles")?;
            if user_set.contains(&uid) {
                let key = uuid_of(f[2], "handles")?;
                if seen.insert((ZERO, key)) {
                    let result = format!("{{\"user_id\":\"{uid}\"}}");
                    r.side_row(g, &[ZERO.to_string().as_bytes(), f[2], b"register", b"\\N", b"ok", result.as_bytes(), f[6]]);
                    exp[g].requests += 1;
                }
            } else {
                orphan += 1;
            }
        }
        Ok(())
    })
    .await?;
    router.end().await?;
    router
        .run_side("COPY request_results(actor_id, request_key, action, args_hash, outcome, result, created_at) FROM STDIN")
        .await?;
    rows.insert("handles", n);
    lap("handles", t, n);
    if orphan > 0 {
        eprintln!("[migrate] WARNING: {orphan} ACTIVE handles without a user row: registration key not recorded");
    }

    // ---- follows by shard(follower_id)
    let t = Instant::now();
    router.begin("COPY follows(follower_id, followee_id, active, edge_version, updated_at) FROM STDIN").await?;
    let n = stream_file(&path("follows"), "follows", &m.tables["follows"], router, |line, r| {
        let f = split::<5>(line, "follows")?;
        let g = shard_of_uuid(&uuid_of(f[0], "follows")?, k);
        exp[g].follows += 1;
        r.main_row(g, &[line]);
        Ok(())
    })
    .await?;
    router.end().await?;
    rows.insert("follows", n);
    lap("follows", t, n);

    // ---- posts by shard(author_id); every DELETED post into every group's s_tombstones
    let t = Instant::now();
    let mut post_author: HashMap<Uuid, Uuid> = HashMap::new();
    let mut tombs = 0u64;
    router
        .begin("COPY posts(author_id, post_id, post_ts, body, media_key, state, entity_version, deleted_at) FROM STDIN")
        .await?;
    let n = stream_file(&path("posts"), "posts", &m.tables["posts"], router, |line, r| {
        let f = split::<9>(line, "posts")?;
        let author = uuid_of(f[0], "posts")?;
        let id = uuid_of(f[1], "posts")?;
        let ts = parse_ts_ms(&String::from_utf8_lossy(f[2]));
        if ts != Some(uuid_ms(id)) {
            return fail(3, format!("posts: post_ts {:?} != uuid time of {id}", String::from_utf8_lossy(f[2])));
        }
        let g = shard_of_uuid(&author, k);
        exp[g].posts += 1;
        post_author.insert(id, author);
        r.main_row(g, &[f[0], f[1], f[2], f[4], f[5], f[6], f[7], f[8]]);
        if f[6] == b"DELETED" {
            r.side_row_all(&[f[0], f[1]]);
            tombs += 1;
        }
        Ok(())
    })
    .await?;
    router.end().await?;
    router.run_side("COPY s_tombstones(post_author_id, post_id) FROM STDIN").await?;
    rows.insert("posts", n);
    lap("posts", t, n);

    // ---- likes by shard(user_id); like_marks by shard(post_author_id); the active likes of each post are counted
    // for post_counts (below)
    let t = Instant::now();
    let mut active_likes: HashMap<Uuid, u32> = HashMap::new();
    router.begin("COPY likes(user_id, post_author_id, post_id, active, edge_version, updated_at) FROM STDIN").await?;
    let n = stream_file(&path("likes"), "likes", &m.tables["likes"], router, |line, r| {
        let f = split::<6>(line, "likes")?;
        let g = shard_of_uuid(&uuid_of(f[0], "likes")?, k);
        exp[g].likes += 1;
        r.main_row(g, &[line]);
        let gp = shard_of_uuid(&uuid_of(f[1], "likes")?, k);
        exp[gp].marks += 1;
        r.side_row(gp, &[f[1], f[2], f[0], f[3], f[4]]);
        if f[3] == b"t" {
            *active_likes.entry(uuid_of(f[2], "likes")?).or_insert(0) += 1;
        }
        Ok(())
    })
    .await?;
    router.end().await?;
    router.run_side("COPY like_marks(post_author_id, post_id, liker_id, active, edge_version) FROM STDIN").await?;
    rows.insert("likes", n);
    lap("likes", t, n);

    // ---- post_counts by shard(post author): (post, author, number of active likes, version 1) for every post that
    // has at least one active like
    let t = Instant::now();
    let mut unknown_posts = 0u64;
    router.begin("COPY post_counts(post_id, post_author_id, like_count, count_version) FROM STDIN").await?;
    let mut nc = 0u64;
    {
        let mut ordered: Vec<(&Uuid, &u32)> = active_likes.iter().collect();
        ordered.sort();
        for (post, n) in ordered {
            let Some(author) = post_author.get(post) else {
                unknown_posts += 1;
                continue;
            };
            let g = shard_of_uuid(author, k);
            exp[g].counts += 1;
            nc += 1;
            router.main_row(g, &[post.to_string().as_bytes(), author.to_string().as_bytes(), n.to_string().as_bytes(), b"1"]);
            router.flush(false).await?;
        }
    }
    router.end().await?;
    rows.insert("post_counts", nc);
    lap("post_counts", t, nc);
    if unknown_posts > 0 {
        eprintln!("[migrate] WARNING: {unknown_posts} liked posts are not in posts: no post_counts row");
    }

    // ---- blocks: into blocks of the group of the lower id; every pair into every group's s_blocks
    let t = Instant::now();
    router.begin("COPY blocks(lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version, updated_at) FROM STDIN").await?;
    let n = stream_file(&path("blocks"), "blocks", &m.tables["blocks"], router, |line, r| {
        let f = split::<6>(line, "blocks")?;
        let g = shard_of_uuid(&uuid_of(f[0], "blocks")?, k);
        r.main_row(g, &[line]);
        r.side_row_all(&[f[0], f[1], f[2], f[3], f[4]]);
        Ok(())
    })
    .await?;
    router.end().await?;
    router.run_side("COPY s_blocks(lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version) FROM STDIN").await?;
    rows.insert("blocks", n);
    lap("blocks", t, n);

    // ---- comments by shard(post_author_id); the comment -> post author map for request results
    let t = Instant::now();
    let mut comment_author: HashMap<Uuid, Uuid> = HashMap::new();
    router
        .begin("COPY comments(root_id, comment_id, post_author_id, post_id, author_id, parent_id, depth, body, state, entity_version, created_at) FROM STDIN")
        .await?;
    let n = stream_file(&path("comments"), "comments", &m.tables["comments"], router, |line, r| {
        let f = split::<12>(line, "comments")?;
        let pa = uuid_of(f[2], "comments")?;
        comment_author.insert(uuid_of(f[1], "comments")?, pa);
        let g = shard_of_uuid(&pa, k);
        exp[g].comments += 1;
        r.main_row(g, &[f[0], f[1], f[2], f[3], f[4], f[5], f[7], f[8], f[9], f[10], f[11]]);
        Ok(())
    })
    .await?;
    router.end().await?;
    rows.insert("comments", n);
    lap("comments", t, n);

    // ---- request results, translated as iteration 1 and routed to their home group
    let t = Instant::now();
    type Held = (HashMap<(Uuid, Uuid), (i64, usize, Vec<u8>)>, Vec<(Uuid, Uuid)>);
    let held: std::cell::RefCell<Held> = std::cell::RefCell::new((HashMap::new(), Vec::new()));
    let (mut skipped_status, mut skipped_reg, mut dup, mut unknown, mut unrouted) = (0u64, 0u64, 0u64, 0u64, 0u64);
    router
        .begin("COPY request_results(actor_id, request_key, action, args_hash, outcome, result, created_at) FROM STDIN")
        .await?;
    let n = stream_file(&path("request_results"), "request_results", &m.tables["request_results"], router, |line, _r| {
        let f = split::<9>(line, "request_results")?;
        let resp = copytext::unescape(f[7]).ok_or((3, "request_results: null response".to_string()))?;
        let v: Value = serde_json::from_slice(&resp).map_err(|e| (3, format!("request_results: response json: {e}")))?;
        let status = v["status"].as_i64().unwrap_or(0);
        if status != 200 && status != 201 {
            skipped_status += 1;
            return Ok(());
        }
        let op = String::from_utf8_lossy(f[1]).to_string();
        let Some((action, result)) = translate(&op, &v["body"]) else {
            unknown += 1;
            eprintln!("[migrate] WARNING: untranslatable request result operation {op:?}");
            return Ok(());
        };
        let actor = if op == "registration" { ZERO } else { uuid_of(f[0], "request_results")? };
        let key = uuid_of(f[3], "request_results")?;
        if seen.contains(&(actor, key)) {
            skipped_reg += 1;
            return Ok(());
        }
        // the home group: the actor, except comments (the post's author) and registrations (the handle)
        let home = match op.as_str() {
            "comment-create" => {
                let by_comment = v["body"]["comment_id"].as_str().and_then(|c| Uuid::parse_str(c).ok()).and_then(|c| comment_author.get(&c));
                let by_post = v["body"]["post_id"].as_str().and_then(|p| Uuid::parse_str(p).ok()).and_then(|p| post_author.get(&p));
                by_comment.or(by_post).map(|a| shard_of_uuid(a, k))
            }
            "comment" => comment_id_of_scope(f[2]).and_then(|c| comment_author.get(&c)).map(|a| shard_of_uuid(a, k)),
            "registration" => v["body"]["handle"].as_str().map(|h| shard_of_handle(h, k)),
            _ => Some(shard_of_uuid(&actor, k)),
        };
        let g = match home {
            Some(g) => g,
            None => {
                unrouted += 1;
                shard_of_uuid(&actor, k)
            }
        };
        let ts = parse_ts_ms(&String::from_utf8_lossy(f[8])).unwrap_or(0);
        let mut r = Vec::new();
        let mut res_esc = Vec::new();
        copytext::escape(result.as_bytes(), &mut res_esc);
        row(&mut r, &[actor.to_string().as_bytes(), key.to_string().as_bytes(), action.as_bytes(), b"\\N", b"ok", &res_esc, f[8]]);
        let (map, order) = &mut *held.borrow_mut();
        match map.get_mut(&(actor, key)) {
            Some(e) => {
                dup += 1;
                eprintln!("[migrate] duplicate request result ({actor}, {key}): keeping the earliest");
                if ts < e.0 {
                    *e = (ts, g, r);
                }
            }
            None => {
                order.push((actor, key));
                map.insert((actor, key), (ts, g, r));
            }
        }
        Ok(())
    })
    .await?;
    {
        let (map, order) = &*held.borrow();
        for key in order {
            let (_, g, r) = &map[key];
            router.main[*g].extend_from_slice(r);
            exp[*g].requests += 1;
        }
    }
    router.end().await?;
    rows.insert("request_results", n);
    lap("request_results", t, n);
    let loaded = held.borrow().1.len();
    eprintln!(
        "[migrate]   request_results: {loaded} loaded, {skipped_status} skipped (status), {skipped_reg} skipped (already registered), {dup} duplicates, {unknown} untranslatable, {unrouted} routed by actor (post unknown)"
    );

    Ok(Loaded { user_ids, exp, profiles, blocks: rows["blocks"], tombs, rows })
}

// ------------------------------------------------------------------------------------------------ cluster access

struct Cfg {
    /// (cell name, group 1..K) in CELLS order
    cells: Vec<(String, usize)>,
    k: usize,
    pg_params: String,
    pg_port: u16,
    cell_port: u16,
}

impl Cfg {
    fn from_env() -> R<Cfg> {
        let env = std::env::var("CELLS").map_err(|_| (1, "CELLS=name:group,... is required".to_string()))?;
        let mut cells = Vec::new();
        for item in env.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (n, g) = item.split_once(':').ok_or((1, format!("CELLS item {item:?} is not name:group")))?;
            let g: usize = g.parse().map_err(|_| (1, format!("CELLS item {item:?} has a bad group")))?;
            cells.push((n.to_string(), g));
        }
        let k = cells.iter().map(|c| c.1).max().unwrap_or(0);
        if k == 0 {
            return fail(1, "CELLS is empty");
        }
        Ok(Cfg {
            cells,
            k,
            pg_params: std::env::var("CELL_PG").unwrap_or_else(|_| "user=postgres dbname=postgres".into()),
            pg_port: std::env::var("CELL_PG_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(5432),
            cell_port: std::env::var("CELL_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(7000),
        })
    }
    fn members(&self, g: usize) -> Vec<&str> {
        self.cells.iter().filter(|c| c.1 == g).map(|c| c.0.as_str()).collect()
    }
    fn conninfo(&self, host: &str) -> String {
        format!("host={host} port={} {} connect_timeout=3 application_name=migrate", self.pg_port, self.pg_params)
    }
}

async fn connect_pg(conninfo: &str) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (c, conn) = tokio_postgres::connect(conninfo, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            eprintln!("[migrate] connection closed: {e}");
        }
    });
    Ok(c)
}

type Prims = Vec<(String, Arc<tokio_postgres::Client>)>;

/// The primary of each group (the member that is not in recovery), once it reports two streaming standbys.
async fn wait_primaries(cfg: &Cfg, limit: Duration) -> R<Prims> {
    let deadline = Instant::now() + limit;
    // two streaming standbys per group; MIGRATE_MIN_STANDBYS=0 loads plain PostgreSQL servers (a routing test)
    let min_standbys: i64 = std::env::var("MIGRATE_MIN_STANDBYS").ok().and_then(|v| v.parse().ok()).unwrap_or(2);
    let mut prim: Vec<Option<(String, Arc<tokio_postgres::Client>)>> = vec![None; cfg.k];
    let mut last = vec![String::from("not tried"); cfg.k];
    loop {
        let mut ready = true;
        for g in 1..=cfg.k {
            if prim[g - 1].is_none() {
                for member in cfg.members(g) {
                    match connect_pg(&cfg.conninfo(member)).await {
                        Ok(c) => match c.query_one("SELECT pg_is_in_recovery()", &[]).await {
                            Ok(r) if !r.get::<_, bool>(0) => {
                                prim[g - 1] = Some((member.to_string(), Arc::new(c)));
                                break;
                            }
                            Ok(_) => last[g - 1] = format!("{member} is a standby"),
                            Err(e) => last[g - 1] = format!("{member}: {e}"),
                        },
                        Err(e) => last[g - 1] = format!("{member}: {e}"),
                    }
                }
            }
            let Some((name, c)) = &prim[g - 1] else {
                ready = false;
                continue;
            };
            match c.query_one("SELECT count(*)::int8 FROM pg_stat_replication WHERE state = 'streaming'", &[]).await {
                Ok(r) if r.get::<_, i64>(0) >= min_standbys => {}
                Ok(r) => {
                    last[g - 1] = format!("{name} has {} streaming standbys", r.get::<_, i64>(0));
                    ready = false;
                }
                Err(e) => {
                    last[g - 1] = format!("{name}: {e}");
                    prim[g - 1] = None;
                    ready = false;
                }
            }
        }
        if ready {
            return Ok(prim.into_iter().map(|p| p.unwrap()).collect());
        }
        if Instant::now() > deadline {
            return fail(1, format!("groups not ready after {limit:?}: {}", last.join("; ")));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Wait until both standbys of every group have replayed everything the primary wrote.
async fn wait_replay(prims: &Prims, limit: Duration) -> R<()> {
    let deadline = Instant::now() + limit;
    for (name, c) in prims {
        let lsn: String = c.query_one("SELECT pg_current_wal_lsn()::text", &[]).await.map_err(dbe)?.get(0);
        loop {
            let r = c
                .query_one(
                    &format!(
                        "SELECT (count(*) FILTER (WHERE replay_lsn >= '{lsn}'::pg_lsn))::int8, count(*)::int8 FROM pg_stat_replication"
                    ),
                    &[],
                )
                .await
                .map_err(dbe)?;
            let (caught, n): (i64, i64) = (r.get(0), r.get(1));
            if caught >= 2 && n >= 2 {
                break;
            }
            if Instant::now() > deadline {
                return fail(1, format!("{name}: standbys did not replay up to {lsn} ({caught} of {n} caught up)"));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    Ok(())
}

/// Look up a count in a cell's `stats` answer under any of the names a cell may use.
fn stat(v: &Value, names: &[&str]) -> Option<u64> {
    names.iter().find_map(|n| find_num(v, n))
}

/// Compare the state counts of one cell with what its group was given. Returns the mismatches.
fn compare_counts(cell: &str, stats: &Value, e: &Exp, l: &Loaded) -> Vec<String> {
    let mut bad = Vec::new();
    let mut eq = |what: &str, names: &[&str], want: u64, required: bool| match stat(stats, names) {
        Some(got) if got == want => {}
        Some(got) => bad.push(format!("{cell}: {what} {got}, loaded {want}")),
        None if required => bad.push(format!("{cell}: stats lack {what} ({names:?})")),
        None => {}
    };
    eq("users", &["users"], e.users, true);
    eq("follows", &["follows"], e.follows, true);
    eq("posts", &["posts"], e.posts, true);
    eq("likes", &["likes"], e.likes, true);
    eq("comments", &["comments"], e.comments, true);
    eq("handles", &["handles"], e.handles, false);
    eq("like_marks", &["like_marks", "marks"], e.marks, false);
    eq("post_counts", &["post_counts"], e.counts, true);
    eq("profiles", &["profiles", "s_profiles"], l.profiles, false);
    eq("blocks", &["blocks", "s_blocks"], l.blocks, false);
    eq("tombstones", &["tombstones", "tombs", "s_tombstones"], l.tombs, false);
    // the recorded requests: at least the rows loaded (cells record new outcomes as well)
    match stat(stats, &["requests", "request_results"]) {
        Some(got) if got >= e.requests => {}
        got => bad.push(format!("{cell}: requests {got:?}, loaded {}", e.requests)),
    }
    bad
}

// ------------------------------------------------------------------------------------------------ main

struct Opts {
    reference: Option<String>,
    only_reference: bool,
    replace: bool,
    no_rebuild: bool,
}

fn parse_opts() -> Opts {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let val = |name: &str| args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned();
    Opts {
        reference: val("--reference"),
        only_reference: args.iter().any(|a| a == "--only-reference"),
        replace: args.iter().any(|a| a == "--replace"),
        no_rebuild: args.iter().any(|a| a == "--no-rebuild"),
    }
}

#[allow(unused_assignments)]
async fn run() -> R<()> {
    let opts = parse_opts();
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let sql_dir = env("SQL_DIR", "sql");
    let export = env("EXPORT_DIR", "/export");
    let secrets = env("SECRETS_DIR", "/secrets");
    let t0 = Instant::now();
    let mut lap = Instant::now();
    macro_rules! step {
        ($name:expr) => {{
            eprintln!("[migrate] {:<40} {:>7.2}s", $name, lap.elapsed().as_secs_f64());
            lap = Instant::now();
        }};
    }
    let manifest = read_manifest(&export)?;

    if opts.only_reference {
        let conn = opts.reference.clone().ok_or((1, "--only-reference needs --reference <conninfo>".to_string()))?;
        reference::run(&conn, &export, &sql_dir, opts.replace, &manifest).await?;
        step!("reference database");
        eprintln!("[migrate] total {:.2}s", t0.elapsed().as_secs_f64());
        return Ok(());
    }

    let cfg = Cfg::from_env()?;
    eprintln!("[migrate] {} cells in {} groups; driver at {}", cfg.cells.len(), cfg.k, env("DRIVER_URL", "(unset)"));

    // 1. the primaries, and the schema on each
    let prims = wait_primaries(&cfg, Duration::from_secs(180)).await?;
    for (g, (name, _)) in prims.iter().enumerate() {
        eprintln!("[migrate]   group {} primary {name}", g + 1);
    }
    let schema = std::fs::read_to_string(format!("{sql_dir}/schema.sql")).map_err(|e| (1, format!("{sql_dir}/schema.sql: {e}")))?;
    let functions = std::fs::read_to_string(format!("{sql_dir}/functions.sql")).map_err(|e| (1, format!("{sql_dir}/functions.sql: {e}")))?;
    for (_, c) in &prims {
        c.batch_execute(&schema).await.map_err(dbe)?;
        c.batch_execute(&functions).await.map_err(dbe)?;
    }
    step!("1 primaries + schema");

    // 2. every table of every group is empty
    if opts.replace {
        for (_, c) in &prims {
            c.batch_execute(&format!("TRUNCATE {}", GROUP_TABLES.join(", "))).await.map_err(dbe)?;
        }
    } else {
        for (name, c) in &prims {
            for t in GROUP_TABLES {
                let r = c.query_one(&format!("SELECT EXISTS(SELECT 1 FROM {t})"), &[]).await.map_err(dbe)?;
                if r.get::<_, bool>(0) {
                    return fail(2, format!("{name}: table {t} is not empty (use --replace to truncate first)"));
                }
            }
        }
    }
    step!("2 empty check");

    // 3+4. verify and load: one transaction per group, groups in parallel
    let mut txs = Vec::new();
    let mut tasks = Vec::new();
    for (_, c) in &prims {
        let (tx, rx) = mpsc::channel(8);
        txs.push(tx);
        tasks.push(tokio::spawn(group_task(c.clone(), rx)));
    }
    let mut router = Router {
        txs,
        main: (0..cfg.k).map(|_| Vec::with_capacity(FLUSH_AT + 4096)).collect(),
        side: (0..cfg.k).map(|_| Vec::new()).collect(),
        names: prims.iter().map(|p| p.0.clone()).collect(),
    };
    router.exec_all("BEGIN").await?;
    let loaded = match load_cluster(&mut router, &export, &manifest).await {
        Ok(l) => {
            router.exec_all("COMMIT").await?;
            l
        }
        Err(e) => {
            let _ = router.exec_all("ROLLBACK").await;
            return Err(e);
        }
    };
    drop(router);
    for t in tasks {
        let _ = t.await;
    }
    step!("3-4 verify + load (all tables, all groups)");

    // 5. analyze
    let futs = prims.iter().map(|(_, c)| {
        let c = c.clone();
        async move { c.batch_execute("ANALYZE").await }
    });
    for r in futures_util::future::join_all(futs).await {
        r.map_err(dbe)?;
    }
    step!("5 analyze");

    // 6. credentials
    let secret = std::env::var("CLUSTER_SECRET").map_err(|_| (1, "CLUSTER_SECRET is required".to_string()))?;
    let key = cluster_key(&secret);
    {
        let mut out = String::with_capacity(loaded.user_ids.len() * 60);
        for u in &loaded.user_ids {
            out.push_str(&format!("{u}\t{}\n", synth::cred::credential(&key, *u)));
        }
        let tmp = format!("{secrets}/credentials.tsv.tmp");
        std::fs::write(&tmp, out).map_err(ioe)?;
        std::fs::rename(&tmp, format!("{secrets}/credentials.tsv")).map_err(ioe)?;
    }
    step!("6 credentials");

    // 7. standbys caught up, every cell rebuilds, counts compared, P streams caught up
    let mut mismatch: Vec<String> = Vec::new();
    if opts.no_rebuild {
        eprintln!("[migrate] --no-rebuild: step 7 skipped");
    } else {
        wait_replay(&prims, Duration::from_secs(180)).await?;
        step!("7a standbys replayed");
        let addr = |name: &str| format!("{name}:{}", cfg.cell_port);
        let futs = cfg.cells.iter().map(|(name, _)| {
            let a = addr(name);
            async move { (a.clone(), proto::admin_call(&a, &json!({"cmd": "rebuild"}), Duration::from_secs(240)).await) }
        });
        for (a, r) in futures_util::future::join_all(futs).await {
            let v = r.map_err(|e| (1, format!("rebuild {a}: {e}")))?;
            if let Some(s) = v.get("seconds") {
                eprintln!("[migrate]   rebuilt {a} in {s} s");
            }
        }
        step!("7b rebuild (every cell)");
        // loaded + counts + P caught up, polling every cell up to 120 s
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            mismatch.clear();
            let mut pending: Vec<String> = Vec::new();
            let futs = cfg.cells.iter().map(|(name, g)| {
                let a = addr(name);
                let name = name.clone();
                let g = *g;
                async move { (name, g, proto::admin_call(&a, &json!({"cmd": "stats"}), Duration::from_secs(30)).await) }
            });
            for (name, g, r) in futures_util::future::join_all(futs).await {
                let stats = match r {
                    Ok(s) => s,
                    Err(e) => {
                        pending.push(format!("{name}: {e}"));
                        continue;
                    }
                };
                if find_bool(&stats, "loaded") != Some(true) {
                    pending.push(format!("{name}: not loaded"));
                    continue;
                }
                mismatch.extend(compare_counts(&name, &stats, &loaded.exp[g - 1], &loaded));
                match find_bool(&stats, "p_caught_up") {
                    Some(true) => {}
                    Some(false) => pending.push(format!("{name}: P not caught up")),
                    None => pending.push(format!("{name}: stats lack p_caught_up")),
                }
            }
            if pending.is_empty() || !mismatch.is_empty() {
                mismatch.extend(pending);
                break;
            }
            if Instant::now() > deadline {
                mismatch.extend(pending);
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        step!("7c counts + P caught up");
    }

    // 8. the reference database, if asked
    if let Some(conn) = &opts.reference {
        reference::run(conn, &export, &sql_dir, opts.replace, &manifest).await?;
        step!("8 reference database");
    }

    eprintln!("[migrate] rows read from the export:");
    for t in TABLES {
        eprintln!("[migrate]   {:<16} {}", t, loaded.rows[t]);
    }
    for (g, e) in loaded.exp.iter().enumerate() {
        eprintln!("[migrate]   group {}: {:?}", g + 1, e);
    }
    eprintln!("[migrate] total {:.2}s", t0.elapsed().as_secs_f64());
    if !mismatch.is_empty() {
        return fail(4, format!("cells differ from the loaded rows: {}", mismatch.join("; ")));
    }
    Ok(())
}

/// The HMAC key of credentials, derived from the cluster secret exactly as `load_key()` in ext/reads.c does: the
/// raw bytes of the hex-decoded secret (at most 256 bytes), or the string's own bytes if it is not valid hex.
fn cluster_key(secret: &str) -> Vec<u8> {
    let b = secret.as_bytes();
    let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    if !b.is_empty() && b.len() % 2 == 0 && b.len() / 2 <= 256 {
        let decoded: Option<Vec<u8>> = b.chunks(2).map(|p| Some(hex(p[0])? << 4 | hex(p[1])?)).collect();
        if let Some(k) = decoded {
            return k;
        }
    }
    b[..b.len().min(256)].to_vec()
}

#[tokio::main]
async fn main() {
    match run().await {
        Ok(()) => eprintln!("[migrate] done"),
        Err((code, msg)) => {
            eprintln!("[migrate] FAILED (exit {code}): {msg}");
            std::process::exit(code);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_keys_match_the_cells() {
        // the same function the driver uses: fnv1a64 over the 16 raw uuid bytes / the handle's UTF-8 bytes
        let id = Uuid::from_u128(0x000000000001700080000000000000ff);
        assert_eq!(shard_of_uuid(&id, 6), (proto::fnv1a64(id.as_bytes()) % 6) as usize);
        assert_eq!(shard_of_handle("user_4127", 4), (proto::fnv1a64(b"user_4127") % 4) as usize);
    }

    #[test]
    fn cluster_key_matches_the_cells() {
        assert_eq!(cluster_key("ab12"), vec![0xab, 0x12]);
        assert_eq!(cluster_key("AB12"), vec![0xab, 0x12]);
        assert_eq!(cluster_key("zz"), b"zz".to_vec(), "not hex: the string's own bytes");
        assert_eq!(cluster_key("abc"), b"abc".to_vec(), "odd length: the string's own bytes");
        assert_eq!(cluster_key(""), Vec::<u8>::new());
        let default = "4f7c1d9a52e86b03a1c47fd2905be8316d0a7c4e2f9b58a3e1d60c7b94f2a85d";
        assert_eq!(cluster_key(default).len(), 32);
    }

    #[test]
    fn counts_comparison_names_the_differences() {
        let stats = json!({"counts": {"users": 10, "follows": 20, "posts": 5, "likes": 7, "comments": 3, "requests": 12, "post_counts": 4}});
        let e = Exp { users: 10, follows: 20, posts: 5, likes: 7, comments: 3, requests: 9, counts: 4, ..Default::default() };
        let l = Loaded { user_ids: vec![], exp: vec![], profiles: 99, blocks: 0, tombs: 0, rows: HashMap::new() };
        assert!(compare_counts("c", &stats, &e, &l).is_empty());
        let e2 = Exp { users: 11, ..e.clone() };
        let bad = compare_counts("c", &stats, &e2, &l);
        assert_eq!(bad.len(), 1);
        assert!(bad[0].contains("users 10, loaded 11"));
        let e3 = Exp { requests: 13, ..e };
        assert!(compare_counts("c", &stats, &e3, &l)[0].contains("requests"));
        assert!(!compare_counts("c", &json!({}), &e3, &l).is_empty());
    }

    #[test]
    fn router_buffers_rows_per_group() {
        let (tx1, _rx1) = mpsc::channel(1);
        let (tx2, _rx2) = mpsc::channel(1);
        let mut r = Router {
            txs: vec![tx1, tx2],
            main: vec![vec![], vec![]],
            side: vec![vec![], vec![]],
            names: vec!["a".into(), "b".into()],
        };
        r.main_row(1, &[b"x", b"y"]);
        r.side_row_all(&[b"p"]);
        assert_eq!(r.main[1], b"x\ty\n");
        assert!(r.main[0].is_empty());
        assert_eq!(r.side[0], b"p\n");
        assert_eq!(r.side[1], b"p\n");
    }
}
