//! Migrator (IMPLEMENTATION-SPEC section 8). Owner: Coder 3.
//! Exit codes: 0 ok, 1 other failure, 2 database not empty, 3 export mismatch, 4 rebuild mismatch.
use bytes::Bytes;
use futures_util::SinkExt;
use http_body_util::{BodyExt, Full};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use synth::{copytext, parse_ts_ms, rfc3339_ms, uuid_ms};
use tokio::io::{AsyncBufReadExt, BufReader};
use uuid::Uuid;

type R<T> = Result<T, (i32, String)>;

fn fail<T>(code: i32, msg: impl Into<String>) -> R<T> {
    Err((code, msg.into()))
}
fn dbe(e: tokio_postgres::Error) -> (i32, String) {
    let detail = match e.as_db_error() {
        Some(d) => format!("{} ({})", d.message(), d.code().code()),
        None => format!("{e:?}"),
    };
    (1, format!("database error: {detail}"))
}
fn ioe(e: std::io::Error) -> (i32, String) {
    (1, format!("io error: {e}"))
}

const ZERO: Uuid = Uuid::nil();
const TABLES: [&str; 8] = ["users", "handles", "follows", "posts", "likes", "blocks", "comments", "request_results"];

fn row(out: &mut Vec<u8>, fields: &[&[u8]]) {
    for (i, f) in fields.iter().enumerate() {
        if i > 0 {
            out.push(b'\t');
        }
        out.extend_from_slice(f);
    }
    out.push(b'\n');
}

fn split<'a, const N: usize>(line: &'a [u8], table: &str) -> R<[&'a [u8]; N]> {
    let mut a: [&[u8]; N] = [&[]; N];
    let mut n = 0;
    for part in line.split(|&b| b == b'\t') {
        if n >= N {
            return fail(3, format!("{table}: more than {N} columns in a line"));
        }
        a[n] = part;
        n += 1;
    }
    if n != N {
        return fail(3, format!("{table}: expected {N} columns, got {n}"));
    }
    Ok(a)
}

fn uuid_of(f: &[u8], table: &str) -> R<Uuid> {
    std::str::from_utf8(f)
        .ok()
        .and_then(|s| Uuid::parse_str(s).ok())
        .map(Ok)
        .unwrap_or_else(|| fail(3, format!("{table}: bad uuid {:?}", String::from_utf8_lossy(f))))
}

struct Counts {
    rows: HashMap<&'static str, u64>,
    secs: Vec<(String, f64)>,
}

struct Manifest {
    tables: HashMap<String, (u64, String)>, // rows, sha256
}

fn read_manifest(dir: &str) -> R<Manifest> {
    let text = std::fs::read_to_string(format!("{dir}/manifest.json")).map_err(ioe)?;
    let v: Value = serde_json::from_str(&text).map_err(|e| (3, format!("manifest.json: {e}")))?;
    let mut tables = HashMap::new();
    for t in TABLES {
        let e = &v["tables"][t];
        let rows = e["rows"].as_u64();
        let sha = e["sha256"].as_str();
        match (rows, sha) {
            (Some(r), Some(s)) => {
                tables.insert(t.to_string(), (r, s.to_string()));
            }
            _ => return fail(3, format!("manifest.json: table {t} missing rows/sha256")),
        }
    }
    Ok(Manifest { tables })
}

/// Stream one export file, transform each line with `f`, and COPY the produced rows into `table`.
/// `tail` runs after the last line (for tables that emit at the end). Returns the line count.
#[allow(clippy::too_many_arguments)]
async fn copy_table(
    client: &tokio_postgres::Client,
    table: &str,
    cols: &str,
    path: String,
    expect: &(u64, String),
    mut f: impl FnMut(&[u8], &mut Vec<u8>) -> R<()>,
    tail: impl FnOnce(&mut Vec<u8>) -> R<()>,
) -> R<u64> {
    let file = tokio::fs::File::open(&path).await.map_err(ioe)?;
    let mut rd = BufReader::with_capacity(1 << 20, file);
    let sink = client
        .copy_in::<_, Bytes>(&format!("COPY {table}({cols}) FROM STDIN"))
        .await
        .map_err(dbe)?;
    tokio::pin!(sink);
    let mut hasher = Sha256::new();
    let mut line = Vec::with_capacity(4096);
    let mut out: Vec<u8> = Vec::with_capacity(1 << 20);
    let mut rows = 0u64;
    loop {
        line.clear();
        let n = rd.read_until(b'\n', &mut line).await.map_err(ioe)?;
        if n == 0 {
            break;
        }
        hasher.update(&line);
        let body = if line.last() == Some(&b'\n') { &line[..line.len() - 1] } else { &line[..] };
        rows += 1;
        f(body, &mut out)?;
        if out.len() >= 1 << 19 {
            let b = Bytes::from(std::mem::replace(&mut out, Vec::with_capacity(1 << 20)));
            sink.send(b).await.map_err(dbe)?;
        }
    }
    let digest: String = hasher.finalize().iter().map(|b| format!("{b:02x}")).collect();
    if digest != expect.1 {
        return fail(3, format!("{table}: sha256 mismatch (file {digest}, manifest {})", expect.1));
    }
    if rows != expect.0 {
        return fail(3, format!("{table}: {rows} rows, manifest says {}", expect.0));
    }
    tail(&mut out)?;
    if !out.is_empty() {
        sink.send(Bytes::from(out)).await.map_err(dbe)?;
    }
    sink.as_mut().finish().await.map_err(dbe)?;
    Ok(rows)
}

/// Translate one stored old-system response into (action, result json text).
fn translate(op: &str, body: &Value) -> Option<(String, String)> {
    let active = body["active"].as_bool().unwrap_or(false);
    let s = |k: &str| body[k].as_str().map(str::to_string);
    let pair = |a: &str, r: &str| Some((a.to_string(), r.to_string()));
    match op {
        "create-post" => {
            let id = s("post_id")?;
            let ts = parse_ts_ms(&s("post_ts")?)?;
            pair("create_post", &format!("{{\"post_id\":\"{id}\",\"created_at\":\"{}\"}}", rfc3339_ms(ts)))
        }
        "post" => pair("delete_post", "{}"),
        "follow" => pair(if active { "follow" } else { "unfollow" }, "{}"),
        "like" => pair(if active { "like" } else { "unlike" }, "{}"),
        "block" => pair(if active { "block" } else { "unblock" }, "{}"),
        "profile" => pair("change_display_name", "{}"),
        "account" => pair("delete_account", "{}"),
        "comment-create" => {
            let c = s("comment_id")?;
            let root = s("root_id")?;
            pair(if c == root { "comment" } else { "reply" }, &format!("{{\"comment_id\":\"{c}\"}}"))
        }
        "comment" => pair("delete_comment", "{}"),
        "registration" => {
            let u = s("user_id")?;
            pair("register", &format!("{{\"user_id\":\"{u}\"}}"))
        }
        _ => None,
    }
}

async fn http(method: &str, url: &str, timeout: Duration) -> R<(u16, Vec<u8>)> {
    use hyper_util::client::legacy::{Client, connect::HttpConnector};
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(hyper_util::rt::TokioExecutor::new()).build_http();
    let req = hyper::Request::builder()
        .method(method)
        .uri(url)
        .body(Full::new(Bytes::new()))
        .map_err(|e| (1, format!("request: {e}")))?;
    let fut = async {
        let resp = client.request(req).await.map_err(|e| (1, format!("{method} {url}: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp.into_body().collect().await.map_err(|e| (1, format!("{url}: {e}")))?.to_bytes();
        Ok::<_, (i32, String)>((status, body.to_vec()))
    };
    match tokio::time::timeout(timeout, fut).await {
        Ok(r) => r,
        Err(_) => fail(1, format!("{method} {url}: timed out after {timeout:?}")),
    }
}

fn find_num(v: &Value, key: &str) -> Option<u64> {
    match v {
        Value::Object(m) => {
            if let Some(n) = m.get(key).and_then(|x| x.as_u64()) {
                return Some(n);
            }
            m.values().find_map(|x| find_num(x, key))
        }
        _ => None,
    }
}

async fn run() -> R<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let replace = args.iter().any(|a| a == "--replace");
    let no_rebuild = args.iter().any(|a| a == "--no-rebuild");
    let env = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    let dburl = env("DATABASE_URL", "host=db user=synth password=synth dbname=synth");
    let engine_url = env("ENGINE_URL", "http://engine:8080");
    let sql_dir = env("SQL_DIR", "sql");
    let export = env("EXPORT_DIR", "/export");
    let secrets = env("SECRETS_DIR", "/secrets");
    let t0 = Instant::now();
    let mut counts = Counts { rows: HashMap::new(), secs: vec![] };
    let mut lap = Instant::now();
    macro_rules! step {
        ($name:expr) => {{
            let s = lap.elapsed().as_secs_f64();
            eprintln!("[migrate] {:<34} {:>7.2}s", $name, s);
            counts.secs.push(($name.to_string(), s));
            lap = Instant::now();
        }};
    }

    // 1. database + schema
    let deadline = Instant::now() + Duration::from_secs(120);
    let client = loop {
        match tokio_postgres::connect(&dburl, tokio_postgres::NoTls).await {
            Ok((c, conn)) => {
                tokio::spawn(async move {
                    if let Err(e) = conn.await {
                        eprintln!("[migrate] connection closed: {e}");
                    }
                });
                match c.simple_query("SELECT 1").await {
                    Ok(_) => break c,
                    Err(e) if Instant::now() < deadline => eprintln!("[migrate] waiting for database: {e}"),
                    Err(e) => return Err(dbe(e)),
                }
            }
            Err(e) if Instant::now() < deadline => eprintln!("[migrate] waiting for database: {e}"),
            Err(e) => return Err(dbe(e)),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    let schema = std::fs::read_to_string(format!("{sql_dir}/schema.sql"))
        .map_err(|e| (1, format!("{sql_dir}/schema.sql: {e}")))?;
    client.batch_execute(&schema).await.map_err(dbe)?;
    match std::fs::read_to_string(format!("{sql_dir}/functions.sql")) {
        Ok(f) => client.batch_execute(&f).await.map_err(dbe)?,
        Err(e) => eprintln!("[migrate] WARNING: {sql_dir}/functions.sql not applied: {e}"),
    }
    step!("1 database + schema");

    // 2. empty check
    if replace {
        client
            .batch_execute(&format!("TRUNCATE {}", TABLES.join(", ")))
            .await
            .map_err(dbe)?;
    } else {
        for t in TABLES {
            let r = client
                .query_one(&format!("SELECT EXISTS(SELECT 1 FROM {t})"), &[])
                .await
                .map_err(dbe)?;
            if r.get::<_, bool>(0) {
                return fail(2, format!("table {t} is not empty (use --replace to truncate first)"));
            }
        }
    }
    step!("2 empty check");

    // 3+4. verify and load, in one transaction
    let manifest = read_manifest(&export)?;
    client.batch_execute("BEGIN").await.map_err(dbe)?;
    let loaded = load_all(&client, &export, &manifest, &mut counts).await;
    let user_ids = match loaded {
        Ok(u) => {
            client.batch_execute("COMMIT").await.map_err(dbe)?;
            u
        }
        Err(e) => {
            let _ = client.batch_execute("ROLLBACK").await;
            return Err(e);
        }
    };
    step!("3-4 verify + load (all tables)");

    // 5. analyze
    client.batch_execute("ANALYZE").await.map_err(dbe)?;
    step!("5 analyze");

    // 6. credentials
    let key = synth::cred::load_or_create_key(std::path::Path::new(&format!("{secrets}/engine-key"))).map_err(ioe)?;
    {
        let mut out = String::with_capacity(user_ids.len() * 60);
        for u in &user_ids {
            out.push_str(&format!("{u}\t{}\n", synth::cred::credential(&key, *u)));
        }
        let tmp = format!("{secrets}/credentials.tsv.tmp");
        std::fs::write(&tmp, out).map_err(ioe)?;
        std::fs::rename(&tmp, format!("{secrets}/credentials.tsv")).map_err(ioe)?;
    }
    step!("6 credentials");

    // 7. rebuild
    let mut mismatch = Vec::new();
    if no_rebuild {
        eprintln!("[migrate] --no-rebuild: step 7 skipped");
    } else {
        let (st, body) = http("POST", &format!("{engine_url}/admin/rebuild"), Duration::from_secs(240)).await?;
        if st != 200 {
            return fail(1, format!("rebuild answered {st}: {}", String::from_utf8_lossy(&body)));
        }
        let (st, body) = http("GET", &format!("{engine_url}/admin/stats"), Duration::from_secs(30)).await?;
        if st != 200 {
            return fail(1, format!("stats answered {st}"));
        }
        let stats: Value = serde_json::from_slice(&body).map_err(|e| (1, format!("stats json: {e}")))?;
        let stats = if stats["counts"].is_object() { stats["counts"].clone() } else { stats };
        for t in ["users", "follows", "posts", "likes", "blocks", "comments"] {
            let want = counts.rows[t];
            match find_num(&stats, t) {
                Some(got) if got == want => {}
                got => mismatch.push(format!("{t}: engine {got:?}, export {want}")),
            }
        }
        let want = counts.rows["request_results_loaded"];
        match find_num(&stats, "requests").or_else(|| find_num(&stats, "request_results")) {
            Some(got) if got >= want => {}
            got => mismatch.push(format!("requests: engine {got:?}, loaded {want}")),
        }
    }
    step!("7 engine rebuild + compare");
    let _ = &lap;

    // 8. summary
    eprintln!("[migrate] rows:");
    for t in TABLES {
        eprintln!("[migrate]   {:<16} {}", t, counts.rows[t]);
    }
    eprintln!("[migrate]   {:<16} {}", "request_results", counts.rows["request_results_loaded"]);
    eprintln!("[migrate] total {:.2}s", t0.elapsed().as_secs_f64());
    if !mismatch.is_empty() {
        return fail(4, format!("engine counts differ from the export: {}", mismatch.join("; ")));
    }
    Ok(())
}

async fn load_all(
    client: &tokio_postgres::Client,
    dir: &str,
    m: &Manifest,
    counts: &mut Counts,
) -> R<Vec<Uuid>> {
    let path = |t: &str| format!("{dir}/{t}.tsv");
    let mut user_ids: Vec<Uuid> = Vec::new();
    let mut user_set: HashSet<Uuid> = HashSet::new();
    let timings = |name: &str, t: Instant, n: u64| {
        eprintln!("[migrate]   {name:<16} {n:>9} rows {:>7.2}s", t.elapsed().as_secs_f64());
    };

    // users
    let t = Instant::now();
    let n = copy_table(
        client,
        "users",
        "id, handle, display_name, state, version, created_at, deleted_at",
        path("users"),
        &m.tables["users"],
        |line, out| {
            let f = split::<9>(line, "users")?;
            let id = uuid_of(f[0], "users")?;
            user_ids.push(id);
            user_set.insert(id);
            row(out, &[f[0], f[1], f[2], f[3], b"1", f[7], f[8]]);
            Ok(())
        },
        |_| Ok(()),
    )
    .await?;
    counts.rows.insert("users", n);
    timings("users", t, n);

    // handles (+ registration request results)
    let t = Instant::now();
    let mut seen: HashSet<(Uuid, Uuid)> = HashSet::new();
    let mut side: Vec<u8> = Vec::new();
    let mut orphan = 0u64;
    let n = copy_table(
        client,
        "handles",
        "handle, user_id, created_at",
        path("handles"),
        &m.tables["handles"],
        |line, out| {
            let f = split::<7>(line, "handles")?;
            row(out, &[f[0], f[1], f[6]]);
            if f[4] == b"ACTIVE" {
                let uid = uuid_of(f[1], "handles")?;
                if user_set.contains(&uid) {
                    let key = uuid_of(f[2], "handles")?;
                    if seen.insert((ZERO, key)) {
                        let result = format!("{{\"user_id\":\"{uid}\"}}");
                        row(
                            &mut side,
                            &[
                                ZERO.to_string().as_bytes(),
                                f[2],
                                b"register",
                                b"\\N",
                                b"ok",
                                result.as_bytes(),
                                f[6],
                            ],
                        );
                    }
                } else {
                    orphan += 1;
                }
            }
            Ok(())
        },
        |_| Ok(()),
    )
    .await?;
    counts.rows.insert("handles", n);
    timings("handles", t, n);
    if orphan > 0 {
        eprintln!("[migrate] WARNING: {orphan} ACTIVE handles without a user row: registration key not recorded");
    }
    let t = Instant::now();
    let reg_rows = side.iter().filter(|&&b| b == b'\n').count() as u64;
    {
        let sink = client
            .copy_in::<_, Bytes>("COPY request_results(actor_id, request_key, action, args_hash, outcome, result, created_at) FROM STDIN")
            .await
            .map_err(dbe)?;
        tokio::pin!(sink);
        sink.send(Bytes::from(std::mem::take(&mut side))).await.map_err(dbe)?;
        sink.as_mut().finish().await.map_err(dbe)?;
    }
    counts.rows.insert("handles_registrations", reg_rows);
    timings("reg results", t, reg_rows);

    // pass-through tables
    for (table, cols, ncols) in [
        ("follows", "follower_id, followee_id, active, edge_version, updated_at", 5usize),
        ("likes", "user_id, post_author_id, post_id, active, edge_version, updated_at", 6),
    ] {
        let t = Instant::now();
        let n = copy_table(
            client,
            table,
            cols,
            path(table),
            &m.tables[table],
            |line, out| {
                if line.iter().filter(|&&b| b == b'\t').count() + 1 != ncols {
                    return fail(3, format!("{table}: expected {ncols} columns"));
                }
                out.extend_from_slice(line);
                out.push(b'\n');
                Ok(())
            },
            |_| Ok(()),
        )
        .await?;
        counts.rows.insert(if table == "follows" { "follows" } else { "likes" }, n);
        timings(table, t, n);
    }

    // posts
    let t = Instant::now();
    let n = copy_table(
        client,
        "posts",
        "author_id, post_id, post_ts, body, media_key, state, entity_version, deleted_at",
        path("posts"),
        &m.tables["posts"],
        |line, out| {
            let f = split::<9>(line, "posts")?;
            let id = uuid_of(f[1], "posts")?;
            let ts = parse_ts_ms(&String::from_utf8_lossy(f[2]));
            if ts != Some(uuid_ms(id)) {
                return fail(3, format!("posts: post_ts {:?} != uuid time of {id}", String::from_utf8_lossy(f[2])));
            }
            row(out, &[f[0], f[1], f[2], f[4], f[5], f[6], f[7], f[8]]);
            Ok(())
        },
        |_| Ok(()),
    )
    .await?;
    counts.rows.insert("posts", n);
    timings("posts", t, n);

    // blocks
    let t = Instant::now();
    let n = copy_table(
        client,
        "blocks",
        "lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version, updated_at",
        path("blocks"),
        &m.tables["blocks"],
        |line, out| {
            if line.iter().filter(|&&b| b == b'\t').count() + 1 != 6 {
                return fail(3, "blocks: expected 6 columns");
            }
            out.extend_from_slice(line);
            out.push(b'\n');
            Ok(())
        },
        |_| Ok(()),
    )
    .await?;
    counts.rows.insert("blocks", n);
    timings("blocks", t, n);

    // comments
    let t = Instant::now();
    let n = copy_table(
        client,
        "comments",
        "root_id, comment_id, post_author_id, post_id, author_id, parent_id, depth, body, state, entity_version, created_at",
        path("comments"),
        &m.tables["comments"],
        |line, out| {
            let f = split::<12>(line, "comments")?;
            row(out, &[f[0], f[1], f[2], f[3], f[4], f[5], f[7], f[8], f[9], f[10], f[11]]);
            Ok(())
        },
        |_| Ok(()),
    )
    .await?;
    counts.rows.insert("comments", n);
    timings("comments", t, n);

    // request_results
    let t = Instant::now();
    let st: std::cell::RefCell<(HashMap<(Uuid, Uuid), (i64, Vec<u8>)>, Vec<(Uuid, Uuid)>)> =
        std::cell::RefCell::new((HashMap::new(), Vec::new()));
    let (mut skipped_status, mut skipped_reg, mut dup, mut unknown) = (0u64, 0u64, 0u64, 0u64);
    let n = copy_table(
        client,
        "request_results",
        "actor_id, request_key, action, args_hash, outcome, result, created_at",
        path("request_results"),
        &m.tables["request_results"],
        |line, _out| {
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
            let ts = parse_ts_ms(&String::from_utf8_lossy(f[8])).unwrap_or(0);
            let mut r = Vec::new();
            let mut res_esc = Vec::new();
            copytext::escape(result.as_bytes(), &mut res_esc);
            row(
                &mut r,
                &[actor.to_string().as_bytes(), key.to_string().as_bytes(), action.as_bytes(), b"\\N", b"ok", &res_esc, f[8]],
            );
            let (held, order) = &mut *st.borrow_mut();
            match held.get_mut(&(actor, key)) {
                Some(e) => {
                    dup += 1;
                    eprintln!("[migrate] duplicate request result ({actor}, {key}): keeping the earliest");
                    if ts < e.0 {
                        *e = (ts, r);
                    }
                }
                None => {
                    order.push((actor, key));
                    held.insert((actor, key), (ts, r));
                }
            }
            Ok(())
        },
        |out| {
            let (held, order) = &*st.borrow();
            for k in order {
                out.extend_from_slice(&held[k].1);
            }
            Ok(())
        },
    )
    .await?;
    let loaded = st.borrow().1.len() as u64;
    counts.rows.insert("request_results", n);
    counts.rows.insert("request_results_loaded", loaded + reg_rows);
    timings("request_results", t, n);
    eprintln!(
        "[migrate]   request_results: {loaded} loaded, {skipped_status} skipped (status), {skipped_reg} skipped (already registered), {dup} duplicates, {unknown} untranslatable"
    );
    Ok(user_ids)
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
