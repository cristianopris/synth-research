//! `--reference <conninfo>`: load the whole export into one stock PostgreSQL with `sql/reference_schema.sql`
//! (iteration 1's single-database schema), exactly as iteration 1's migrator did, for the oracle.
//! One addition: the table `oracle_hints(actor_id, request_key, post_author_id, post_id)` records, for the
//! recorded comment requests, the post they were made on, so that the oracle can route `request_outcome`
//! (whose home is the post author's group) without guessing.
use super::common::*;
use bytes::Bytes;
use futures_util::SinkExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use synth::{copytext, parse_ts_ms, uuid_ms};
use tokio::io::{AsyncBufReadExt, BufReader};
use uuid::Uuid;

const REF_TABLES: [&str; 8] = ["users", "handles", "follows", "posts", "likes", "blocks", "comments", "request_results"];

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
    let sink = client.copy_in::<_, Bytes>(&format!("COPY {table}({cols}) FROM STDIN")).await.map_err(dbe)?;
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

async fn copy_bytes(client: &tokio_postgres::Client, sql: &str, data: Vec<u8>) -> R<()> {
    let sink = client.copy_in::<_, Bytes>(sql).await.map_err(dbe)?;
    tokio::pin!(sink);
    if !data.is_empty() {
        sink.send(Bytes::from(data)).await.map_err(dbe)?;
    }
    sink.as_mut().finish().await.map_err(dbe)?;
    Ok(())
}

pub async fn run(conninfo: &str, export: &str, sql_dir: &str, replace: bool, manifest: &Manifest) -> R<()> {
    let t0 = Instant::now();
    let deadline = Instant::now() + Duration::from_secs(120);
    let client = loop {
        match tokio_postgres::connect(conninfo, tokio_postgres::NoTls).await {
            Ok((c, conn)) => {
                tokio::spawn(async move {
                    if let Err(e) = conn.await {
                        eprintln!("[migrate] reference connection closed: {e}");
                    }
                });
                match c.simple_query("SELECT 1").await {
                    Ok(_) => break c,
                    Err(e) if Instant::now() < deadline => eprintln!("[migrate] waiting for the reference database: {e}"),
                    Err(e) => return Err(dbe(e)),
                }
            }
            Err(e) if Instant::now() < deadline => eprintln!("[migrate] waiting for the reference database: {e}"),
            Err(e) => return Err(dbe(e)),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    let schema = std::fs::read_to_string(format!("{sql_dir}/reference_schema.sql"))
        .map_err(|e| (1, format!("{sql_dir}/reference_schema.sql: {e}")))?;
    client.batch_execute(&schema).await.map_err(dbe)?;
    client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS oracle_hints(actor_id uuid NOT NULL, request_key uuid NOT NULL, \
             post_author_id uuid NOT NULL, post_id uuid NOT NULL, PRIMARY KEY(actor_id, request_key))",
        )
        .await
        .map_err(dbe)?;
    if replace {
        client
            .batch_execute(&format!("TRUNCATE {}, oracle_hints", REF_TABLES.join(", ")))
            .await
            .map_err(dbe)?;
    } else {
        for t in REF_TABLES {
            let r = client.query_one(&format!("SELECT EXISTS(SELECT 1 FROM {t})"), &[]).await.map_err(dbe)?;
            if r.get::<_, bool>(0) {
                return fail(2, format!("reference table {t} is not empty (use --replace to truncate first)"));
            }
        }
    }
    client.batch_execute("BEGIN").await.map_err(dbe)?;
    match load_all(&client, export, manifest).await {
        Ok(()) => client.batch_execute("COMMIT").await.map_err(dbe)?,
        Err(e) => {
            let _ = client.batch_execute("ROLLBACK").await;
            return Err(e);
        }
    }
    client.batch_execute("ANALYZE").await.map_err(dbe)?;
    eprintln!("[migrate] reference database loaded in {:.2}s", t0.elapsed().as_secs_f64());
    Ok(())
}

async fn load_all(client: &tokio_postgres::Client, dir: &str, m: &Manifest) -> R<()> {
    let path = |t: &str| format!("{dir}/{t}.tsv");
    let mut user_set: HashSet<Uuid> = HashSet::new();
    let timings = |name: &str, t: Instant, n: u64| {
        eprintln!("[migrate]   ref {name:<16} {n:>9} rows {:>7.2}s", t.elapsed().as_secs_f64());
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
            user_set.insert(uuid_of(f[0], "users")?);
            row(out, &[f[0], f[1], f[2], f[3], b"1", f[7], f[8]]);
            Ok(())
        },
        |_| Ok(()),
    )
    .await?;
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
                        row(&mut side, &[ZERO.to_string().as_bytes(), f[2], b"register", b"\\N", b"ok", result.as_bytes(), f[6]]);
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
    timings("handles", t, n);
    if orphan > 0 {
        eprintln!("[migrate] WARNING: {orphan} ACTIVE handles without a user row: registration key not recorded");
    }
    let reg_rows = side.iter().filter(|&&b| b == b'\n').count() as u64;
    copy_bytes(
        client,
        "COPY request_results(actor_id, request_key, action, args_hash, outcome, result, created_at) FROM STDIN",
        std::mem::take(&mut side),
    )
    .await?;
    eprintln!("[migrate]   ref registration results {reg_rows}");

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
    timings("blocks", t, n);

    // comments (and the comment -> (post author, post) map for the oracle hints)
    let t = Instant::now();
    let mut cmap: HashMap<Uuid, (Uuid, Uuid)> = HashMap::new();
    let n = copy_table(
        client,
        "comments",
        "root_id, comment_id, post_author_id, post_id, author_id, parent_id, depth, body, state, entity_version, created_at",
        path("comments"),
        &m.tables["comments"],
        |line, out| {
            let f = split::<12>(line, "comments")?;
            cmap.insert(uuid_of(f[1], "comments")?, (uuid_of(f[2], "comments")?, uuid_of(f[3], "comments")?));
            row(out, &[f[0], f[1], f[2], f[3], f[4], f[5], f[7], f[8], f[9], f[10], f[11]]);
            Ok(())
        },
        |_| Ok(()),
    )
    .await?;
    timings("comments", t, n);

    // request_results
    let t = Instant::now();
    type Held = (HashMap<(Uuid, Uuid), (i64, Vec<u8>)>, Vec<(Uuid, Uuid)>, HashMap<(Uuid, Uuid), (Uuid, Uuid)>);
    let st: std::cell::RefCell<Held> = std::cell::RefCell::new((HashMap::new(), Vec::new(), HashMap::new()));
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
            // the post a comment request was made on (for the oracle)
            let hint = match op.as_str() {
                "comment-create" => v["body"]["comment_id"].as_str().and_then(|c| Uuid::parse_str(c).ok()).and_then(|c| cmap.get(&c).copied()),
                "comment" => comment_id_of_scope(f[2]).and_then(|c| cmap.get(&c).copied()),
                _ => None,
            };
            let ts = parse_ts_ms(&String::from_utf8_lossy(f[8])).unwrap_or(0);
            let mut r = Vec::new();
            let mut res_esc = Vec::new();
            copytext::escape(result.as_bytes(), &mut res_esc);
            row(&mut r, &[actor.to_string().as_bytes(), key.to_string().as_bytes(), action.as_bytes(), b"\\N", b"ok", &res_esc, f[8]]);
            let (held, order, hints) = &mut *st.borrow_mut();
            match held.get_mut(&(actor, key)) {
                Some(e) => {
                    dup += 1;
                    eprintln!("[migrate] duplicate request result ({actor}, {key}): keeping the earliest");
                    if ts < e.0 {
                        *e = (ts, r);
                        if let Some(h) = hint {
                            hints.insert((actor, key), h);
                        }
                    }
                }
                None => {
                    order.push((actor, key));
                    held.insert((actor, key), (ts, r));
                    if let Some(h) = hint {
                        hints.insert((actor, key), h);
                    }
                }
            }
            Ok(())
        },
        |out| {
            let (held, order, _) = &*st.borrow();
            for k in order {
                out.extend_from_slice(&held[k].1);
            }
            Ok(())
        },
    )
    .await?;
    let loaded = st.borrow().1.len() as u64;
    timings("request_results", t, n);
    eprintln!(
        "[migrate]   ref request_results: {loaded} loaded, {skipped_status} skipped (status), {skipped_reg} skipped (already registered), {dup} duplicates, {unknown} untranslatable"
    );
    let mut hint_rows: Vec<u8> = Vec::new();
    {
        let (_, order, hints) = &*st.borrow();
        for k in order {
            if let Some((pa, p)) = hints.get(k) {
                row(&mut hint_rows, &[k.0.to_string().as_bytes(), k.1.to_string().as_bytes(), pa.to_string().as_bytes(), p.to_string().as_bytes()]);
            }
        }
    }
    let n_hints = hint_rows.iter().filter(|&&b| b == b'\n').count();
    copy_bytes(client, "COPY oracle_hints(actor_id, request_key, post_author_id, post_id) FROM STDIN", hint_rows).await?;
    eprintln!("[migrate]   ref oracle_hints {n_hints}");
    Ok(())
}
