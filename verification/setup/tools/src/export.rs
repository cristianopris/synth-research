//! The export writer. Runs against a freshly reseeded stage 5 stack: adds a burst of recent
//! activity through the reference driver (registrations, renames, posts and deletions, likes,
//! follows, blocks, comment threads to depth 63, account deletions, all with request keys),
//! then dumps stage 5's authoritative tables, in stage 5's own format, to the export volume.
use crate::client::{Driver, History};
use crate::util::{Clock, Pcg64, Res, secret_seed};
use postgres::{Client, NoTls};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::{BufRead, Write};
use uuid::Uuid;

fn db(host: &str) -> Res<Client> {
    let password = std::fs::read_to_string("/secrets/db-password")?.trim().to_owned();
    Ok(postgres::Config::new().host(host).user("postgres").password(password).dbname("social").connect(NoTls)?)
}
fn shards() -> Res<Vec<Client>> {
    (0..4).map(|i| db(&format!("shard{i}"))).collect()
}

/// What the prelude picks from: a sample of the seeded state.
struct Sample {
    users: Vec<Uuid>,
    posts: Vec<(Uuid, Uuid)>,
    follows: Vec<(Uuid, Uuid)>,
    likes: Vec<(Uuid, Uuid, Uuid)>,
    blocks: Vec<(Uuid, Uuid)>,
    roots: Vec<(Uuid, Uuid, Uuid)>,
    /// Users with between 50 and 500 followers and some posts.
    mid_authors: Vec<(Uuid, Vec<Uuid>)>,
}

fn sample() -> Res<Sample> {
    let mut s = Sample { users: vec![], posts: vec![], follows: vec![], likes: vec![], blocks: vec![], roots: vec![], mid_authors: vec![] };
    let mut candidates = vec![];
    for mut c in shards()? {
        for r in c.query("SELECT id FROM users WHERE state='ACTIVE' ORDER BY id", &[])? {
            s.users.push(r.get(0));
        }
        for r in c.query("SELECT author_id,post_id FROM posts WHERE state='LIVE' ORDER BY md5(post_id::text) LIMIT 600", &[])? {
            s.posts.push((r.get(0), r.get(1)));
        }
        for r in c.query("SELECT follower_id,followee_id FROM follows WHERE active ORDER BY md5(follower_id::text||followee_id::text) LIMIT 60", &[])? {
            s.follows.push((r.get(0), r.get(1)));
        }
        for r in c.query("SELECT user_id,post_author_id,post_id FROM likes WHERE active ORDER BY md5(user_id::text||post_id::text) LIMIT 60", &[])? {
            s.likes.push((r.get(0), r.get(1), r.get(2)));
        }
        for r in c.query("SELECT lo_id,hi_id FROM blocks WHERE lo_blocks_hi AND NOT hi_blocks_lo ORDER BY md5(lo_id::text) LIMIT 20", &[])? {
            s.blocks.push((r.get(0), r.get(1)));
        }
        for r in c.query("SELECT post_author_id,post_id,root_id FROM comments WHERE parent_id IS NULL AND state='LIVE' ORDER BY md5(root_id::text) LIMIT 60", &[])? {
            s.roots.push((r.get(0), r.get(1), r.get(2)));
        }
        for r in c.query(
            "SELECT followee_id FROM follows WHERE active GROUP BY followee_id HAVING count(*) BETWEEN 50 AND 500 ORDER BY md5(followee_id::text) LIMIT 40",
            &[],
        )? {
            candidates.push(r.get::<_, Uuid>(0));
        }
    }
    let mut shard = shards()?;
    for a in candidates {
        let mut posts = vec![];
        for c in shard.iter_mut() {
            for r in c.query("SELECT post_id FROM posts WHERE author_id=$1 AND state='LIVE' ORDER BY post_id DESC LIMIT 5", &[&a])? {
                posts.push(r.get(0));
            }
        }
        if posts.len() >= 2 {
            s.mid_authors.push((a, posts));
        }
    }
    Ok(s)
}

fn pref(a: Uuid, p: Uuid) -> Value {
    json!({"author_id": a, "post_id": p})
}

pub fn run(args: &[String]) -> Res<()> {
    let out = crate::util::arg(args, "--out").unwrap_or("/out").to_owned();
    let driver_url = std::env::var("DRIVER_URL").unwrap_or_else(|_| "http://s5driver:7700".into());
    let started = chrono::Utc::now();
    let s = sample()?;
    eprintln!(
        "export: sampled {} users, {} posts, {} mid authors",
        s.users.len(),
        s.posts.len(),
        s.mid_authors.len()
    );
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
    let summary = rt.block_on(prelude(&driver_url, &out, &s))?;
    eprintln!("export: prelude done: {summary}");
    let manifest = dump(started)?;
    std::fs::write(format!("{out}/export-manifest.json"), serde_json::to_vec_pretty(&manifest)?)?;
    std::fs::write(format!("{out}/prelude-summary.json"), serde_json::to_vec_pretty(&summary)?)?;
    println!("export complete: {}", manifest["tables"].as_object().map(|t| t.iter().map(|(k, v)| format!("{k}={}", v["rows"])).collect::<Vec<_>>().join(" ")).unwrap_or_default());
    Ok(())
}

async fn prelude(url: &str, out: &str, s: &Sample) -> Res<Value> {
    let history = History::open(&format!("{out}/prelude.jsonl"))?;
    let d = Driver::new(url, Clock::new(), history.clone())?;
    let mut ready = false;
    for _ in 0..60 {
        if d.ready().await {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    if !ready {
        return Err("reference driver not ready".into());
    }
    let mut rng = Pcg64::new(secret_seed());
    let tag = format!("{:04x}", rng.next() & 0xffff);
    let mut counts = std::collections::BTreeMap::<String, (u32, u32)>::new();
    macro_rules! go {
        ($user:expr, $action:expr, $args:expr) => {{
            let key = Some(rng.uuid4());
            let done = d.act("prelude", Some($user), $action, $args, key, None, None, Value::Null).await;
            let e = counts.entry($action.to_string()).or_default();
            e.0 += 1;
            if done.answer.outcome == "ok" {
                e.1 += 1;
            }
            done
        }};
    }
    let pick = |rng: &mut Pcg64, v: &[Uuid]| v[rng.below(v.len())];
    // Registrations: new accounts that then post, follow, comment and in part are deleted.
    let mut fresh = vec![];
    for i in 0..40 {
        let args = json!({"handle": format!("p{tag}_{i}"), "display_name": format!("Prelude {i} ✓")});
        let done = d.act("prelude", None, "register", args, Some(rng.uuid4()), None, None, Value::Null).await;
        let e = counts.entry("register".into()).or_default();
        e.0 += 1;
        if done.answer.outcome == "ok" {
            e.1 += 1;
            if let Some(id) = done.answer.result["user_id"].as_str().and_then(|x| x.parse().ok()) {
                fresh.push(id);
            }
        }
    }
    if fresh.len() < 20 {
        return Err(format!("only {} prelude registrations succeeded", fresh.len()).into());
    }
    for (i, u) in fresh.iter().take(20).enumerate() {
        go!(*u, "change_display_name", json!({"display_name": format!("Renamed prelude {i}")}));
    }
    for i in 0..20 {
        let u = pick(&mut rng, &s.users);
        go!(u, "change_display_name", json!({"display_name": format!("Renamed {i} \\ \"quoted\"\ttab")}));
    }
    // Follows: new accounts follow existing ones and each other; existing users follow them.
    for (i, u) in fresh.iter().enumerate() {
        for _ in 0..5 {
            let t = pick(&mut rng, &s.users);
            go!(*u, "follow", json!({"target": t}));
        }
        for j in 1..=2 {
            go!(*u, "follow", json!({"target": fresh[(i + j) % fresh.len()]}));
        }
        let (a, _) = &s.mid_authors[i % s.mid_authors.len()];
        go!(*u, "follow", json!({"target": a}));
    }
    for _ in 0..40 {
        let u = pick(&mut rng, &s.users);
        go!(u, "follow", json!({"target": fresh[rng.below(fresh.len())]}));
    }
    for (a, b) in s.follows.iter().take(40) {
        go!(*a, "unfollow", json!({"target": b}));
    }
    // Posts, with text that exercises the export's escaping, some with media.
    let mut new_posts = vec![];
    for i in 0..120 {
        let author = if i % 2 == 0 { fresh[i % fresh.len()] } else { pick(&mut rng, &s.users) };
        let text = match i % 6 {
            0 => format!("prelude post {i}"),
            1 => format!("line one\nline two\ttabbed \\ backslash {i}"),
            2 => format!("unicode é ü 你好 🚀 {i}"),
            3 => "x".repeat(2040) + &format!("{i:04}"),
            4 => format!("{{\"json\": [1, 2]}} {i}"),
            _ => format!("  spaces  {i}  "),
        };
        let media = if i % 7 == 0 { json!(format!("prelude/media/{i}")) } else { Value::Null };
        let done = go!(author, "create_post", json!({"text": text, "media": media}));
        if let Some(p) = done.answer.result["post_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) {
            new_posts.push((author, p));
        }
    }
    for (a, p) in new_posts.iter().step_by(6).take(20) {
        go!(*a, "delete_post", json!({"post": pref(*a, *p)}));
    }
    for (a, p) in s.posts.iter().take(20) {
        go!(*a, "delete_post", json!({"post": pref(*a, *p)}));
    }
    // Likes and unlikes.
    for i in 0..440 {
        let u = pick(&mut rng, &s.users);
        let (a, p) = if i % 11 == 0 && !new_posts.is_empty() { new_posts[rng.below(new_posts.len())] } else { s.posts[20 + rng.below(s.posts.len() - 20)] };
        go!(u, "like", json!({"post": pref(a, p)}));
    }
    for (u, a, p) in s.likes.iter().take(60) {
        go!(*u, "unlike", json!({"post": pref(*a, *p)}));
    }
    // Blocks, among them between a new account and someone who follows it, and unblocks.
    for i in 0..30 {
        let (x, y) = if i < 10 { (fresh[i], pick(&mut rng, &s.users)) } else { (pick(&mut rng, &s.users), pick(&mut rng, &s.users)) };
        if x != y {
            go!(x, "block", json!({"target": y}));
        }
    }
    for (lo, hi) in s.blocks.iter().take(10) {
        go!(*lo, "unblock", json!({"target": hi}));
    }
    // Comments: top-level, replies, one thread to the depth limit, deletions.
    let mut threads: Vec<(Uuid, Uuid, Uuid, Uuid, Uuid)> = vec![]; // (post author, post, top, comment, comment author)
    for (pa, p, root) in s.roots.iter().take(20) {
        threads.push((*pa, *p, *root, *root, Uuid::nil()));
    }
    for i in 0..60 {
        let (a, p) = if i % 3 == 0 && !new_posts.is_empty() { new_posts[(i * 7) % new_posts.len()] } else { s.posts[20 + rng.below(s.posts.len() - 20)] };
        let u = if i % 2 == 0 { fresh[i % fresh.len()] } else { pick(&mut rng, &s.users) };
        let done = go!(u, "comment", json!({"post": pref(a, p), "text": format!("prelude comment {i}\nsecond line")}));
        if let Some(c) = done.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) {
            threads.push((a, p, c, c, u));
        }
    }
    for i in 0..100 {
        if threads.is_empty() {
            break;
        }
        let (a, p, top, parent, _) = threads[rng.below(threads.len())];
        let u = if i % 3 == 0 { fresh[i % fresh.len()] } else { pick(&mut rng, &s.users) };
        let done = go!(u, "reply", json!({"post": pref(a, p), "parent": {"comment_id": parent, "top_comment_id": top}, "text": format!("prelude reply {i}")}));
        if let Some(c) = done.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) {
            threads.push((a, p, top, c, u));
        }
    }
    let mut chain = vec![];
    // new_posts[0] is among those deleted above (every sixth); [1] stays.
    if let Some(&(a, p)) = new_posts.get(1) {
        let u = fresh[0];
        let done = go!(u, "comment", json!({"post": pref(a, p), "text": "deep thread"}));
        if let Some(top) = done.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) {
            let mut parent = top;
            chain.push(top);
            for depth in 1..=63 {
                let replier = fresh[depth % 5];
                let done = go!(replier, "reply", json!({"post": pref(a, p), "parent": {"comment_id": parent, "top_comment_id": top}, "text": format!("depth {depth}")}));
                match done.answer.result["comment_id"].as_str().and_then(|x| x.parse::<Uuid>().ok()) {
                    Some(c) => {
                        parent = c;
                        chain.push(c);
                    }
                    None => break,
                }
            }
            // One past the limit: must be rejected, and leaves nothing behind.
            go!(fresh[0], "reply", json!({"post": pref(a, p), "parent": {"comment_id": parent, "top_comment_id": top}, "text": "depth 64"}));
            if chain.len() > 31 {
                let middle = chain[30];
                let author = fresh[30 % 5];
                go!(author, "delete_comment", json!({"post": pref(a, p), "comment": {"comment_id": middle, "top_comment_id": top}}));
            }
        }
    }
    let mine: Vec<_> = threads.iter().filter(|t| !t.4.is_nil()).copied().collect();
    for (a, p, top, c, u) in mine.iter().step_by(5).take(15) {
        go!(*u, "delete_comment", json!({"post": pref(*a, *p), "comment": {"comment_id": c, "top_comment_id": top}}));
    }
    // Account deletions: some new accounts (with posts, comments, likes and followers) and two
    // seeded authors with followers.
    for u in fresh.iter().skip(34) {
        go!(*u, "delete_account", json!({}));
    }
    for (a, _) in s.mid_authors.iter().rev().take(2) {
        go!(*a, "delete_account", json!({}));
    }
    history.close();
    Ok(json!({"tag": tag, "registered": fresh.len(), "posts_created": new_posts.len(), "deep_chain": chain.len(), "actions": counts}))
}

/// (name, source database, primary key ORDER BY)
const TABLES: [(&str, &str, &str); 8] = [
    ("handles", "control", "handle COLLATE \"C\""),
    ("users", "shards", "id"),
    ("follows", "shards", "follower_id,followee_id"),
    ("posts", "shards", "author_id,post_id"),
    ("likes", "shards", "user_id,post_author_id,post_id"),
    ("blocks", "shards", "lo_id,hi_id"),
    ("comments", "shards", "root_id,comment_id"),
    ("request_results", "shards", "actor_id,operation COLLATE \"C\",scope_key COLLATE \"C\",request_key"),
];

fn dump(started: chrono::DateTime<chrono::Utc>) -> Res<Value> {
    for e in std::fs::read_dir("/export")? {
        let p = e?.path();
        if p.is_file() {
            std::fs::remove_file(p)?;
        }
    }
    let fixture: Value = serde_json::from_slice(&std::fs::read("/s5results/fixture.json")?)?;
    let anchor = fixture["anchor"].clone();
    let mut tables = serde_json::Map::new();
    let mut control = db("control")?;
    for (name, source, order) in TABLES {
        let t0 = std::time::Instant::now();
        let mut cols = vec![];
        let mut probe = if source == "control" { db("control")? } else { db("shard0")? };
        for r in probe.query(
            "SELECT attname::text,format_type(atttypid,atttypmod) FROM pg_attribute WHERE attrelid=$1::text::regclass AND attnum>0 AND NOT attisdropped ORDER BY attnum",
            &[&name],
        )? {
            cols.push(json!({"name": r.get::<_, String>(0), "type": r.get::<_, String>(1)}));
        }
        let sql = format!("COPY (SELECT * FROM {name} ORDER BY {order}) TO STDOUT");
        let file = std::fs::File::create(format!("/export/{name}.tsv"))?;
        let mut w = std::io::BufWriter::with_capacity(1 << 20, file);
        let mut hash = Sha256::new();
        let mut rows = 0u64;
        let mut emit = |line: &[u8], w: &mut std::io::BufWriter<std::fs::File>| -> Res<()> {
            w.write_all(line)?;
            hash.update(line);
            rows += 1;
            Ok(())
        };
        if source == "control" {
            let mut reader = std::io::BufReader::new(control.copy_out(&sql)?);
            let mut line = vec![];
            while reader.read_until(b'\n', &mut line)? > 0 {
                emit(&line, &mut w)?;
                line.clear();
            }
        } else {
            let mut clients = shards()?;
            let mut readers: Vec<_> = clients
                .iter_mut()
                .map(|c| c.copy_out(&sql).map(|r| std::io::BufReader::with_capacity(1 << 20, r)))
                .collect::<Result<_, _>>()?;
            let mut heads: Vec<Option<Vec<u8>>> = readers.iter_mut().map(|r| next_line(r)).collect::<Res<_>>()?;
            loop {
                let mut best: Option<usize> = None;
                for (i, h) in heads.iter().enumerate() {
                    if let Some(l) = h {
                        if best.is_none_or(|b| l < heads[b].as_ref().unwrap()) {
                            best = Some(i);
                        }
                    }
                }
                let Some(i) = best else { break };
                let line = heads[i].take().unwrap();
                emit(&line, &mut w)?;
                heads[i] = next_line(&mut readers[i])?;
            }
        }
        w.flush()?;
        crate::util::drop_cache(w.get_ref());
        tables.insert(
            name.to_owned(),
            json!({"file": format!("{name}.tsv"), "source": if source == "control" {"control database"} else {"union of shard0..shard3"},
                   "columns": cols, "rows": rows, "sha256": format!("{:x}", hash.finalize())}),
        );
        eprintln!("export: {name} {rows} rows in {:.1}s", t0.elapsed().as_secs_f64());
    }
    let manifest = json!({
        "format": "stage 5 authoritative tables, PostgreSQL COPY TEXT, rows sorted by primary key",
        "anchor": anchor, "activity_started_at": started, "exported_at": chrono::Utc::now(), "tables": tables,
    });
    std::fs::write("/export/manifest.json", serde_json::to_vec_pretty(&manifest)?)?;
    Ok(manifest)
}

fn next_line(r: &mut impl BufRead) -> Res<Option<Vec<u8>>> {
    let mut line = vec![];
    Ok(if r.read_until(b'\n', &mut line)? == 0 { None } else { Some(line) })
}
