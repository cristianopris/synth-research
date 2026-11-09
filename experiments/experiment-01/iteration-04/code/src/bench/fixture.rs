use crate::common::{AnyError, Config, pair_bucket, user_bucket};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, fs, io::Write};
use uuid::Uuid;
/// Wall-clock progress of a seed or reseed, on stderr, so slow steps are visible.
fn seed_timing(step: &str) {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = START.get_or_init(std::time::Instant::now);
    eprintln!("seed timing {:>7.1}s {step}", start.elapsed().as_secs_f64());
}
/// PCG XSL RR 128/64, fixed multiplier, independently seeded stream.
pub struct Pcg64 {
    state: u128,
    inc: u128,
}
impl Pcg64 {
    pub fn new(seed: u128) -> Self {
        let mut r = Self { state: 0, inc: 109 };
        r.next();
        r.state = r.state.wrapping_add(seed);
        r.next();
        r
    }
    pub fn next(&mut self) -> u64 {
        let old = self.state;
        self.state = old
            .wrapping_mul(47026247687942121848144207491837523525)
            .wrapping_add(self.inc);
        ((old as u64) ^ ((old >> 64) as u64)).rotate_right((old >> 122) as u32)
    }
    pub fn uniform(&mut self) -> f64 {
        ((self.next() >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }
    fn normal(&mut self) -> f64 {
        (-2.0 * self.uniform().ln()).sqrt() * (std::f64::consts::TAU * self.uniform()).cos()
    }
}
#[derive(Clone)]
pub struct Post {
    pub author: usize,
    pub id: Uuid,
    pub timestamp: DateTime<Utc>,
    pub body: String,
    pub media: bool,
}
pub struct Fixture {
    pub users: Vec<Uuid>,
    pub graph: Vec<HashSet<usize>>,
    pub posts: Vec<Post>,
    pub blocks: HashSet<(usize, usize)>,
    pub likes: HashSet<(usize, usize)>,
    pub threshold: usize,
    pub anchor: DateTime<Utc>,
    pub comments: usize,
}
/// laptop-v4 seeded posts for each forced author: one per hour over the seven-day window.
const FORCED_AUTHOR_POSTS: usize = 168;
fn generator_version(name: &str) -> (&'static str, &'static str) {
    if name == "laptop-v4" {
        ("pcg-xsl-rr128-64-v4-independent-activity", "pcg64-v4")
    } else {
        ("pcg-xsl-rr128-64-v3", "pcg64-v3")
    }
}
fn id(ms: i64, r: &mut Pcg64) -> Uuid {
    let mut b = [0u8; 16];
    b[..6].copy_from_slice(&(ms as u64).to_be_bytes()[2..]);
    b[6..14].copy_from_slice(&r.next().to_be_bytes());
    b[14..].copy_from_slice(&(r.next() as u16).to_be_bytes());
    b[6] = (b[6] & 15) | 0x70;
    b[8] = (b[8] & 63) | 0x80;
    Uuid::from_bytes(b)
}
fn zipf(n: usize, e: f64) -> Vec<f64> {
    let mut v = Vec::with_capacity(n);
    let mut total = 0.;
    for i in 1..=n {
        total += 1. / (i as f64).powf(e);
        v.push(total)
    }
    for x in &mut v {
        *x /= total
    }
    v
}
fn draw(cdf: &[f64], r: &mut Pcg64) -> usize {
    let u = r.uniform();
    cdf.partition_point(|x| *x < u).min(cdf.len() - 1)
}
pub fn generate(name: &str, anchor: DateTime<Utc>) -> Result<Fixture, AnyError> {
    if name == "acceptance-large" {
        // Acceptance-only graph; never substitutes for the standard laptop fixture.
        let mut rng = Pcg64::new(42);
        let users = (0..28002)
            .map(|_| id(10000020000, &mut rng))
            .collect::<Vec<_>>();
        let mut graph = (0..28002).map(|_| HashSet::new()).collect::<Vec<_>>();
        for g in graph.iter_mut().take(20002).skip(2) {
            g.insert(0);
        }
        for g in graph.iter_mut().skip(20002) {
            g.insert(1);
        }
        let timestamp = DateTime::from_timestamp_millis(anchor.timestamp_millis() - 1000)
            .ok_or("acceptance fixture timestamp is outside the supported range")?;
        let posts = (0..2)
            .map(|author| Post {
                author,
                id: id(timestamp.timestamp_millis(), &mut rng),
                timestamp,
                body: "acceptance-only seeded history".into(),
                media: false,
            })
            .collect();
        return Ok(Fixture {
            users,
            graph,
            posts,
            blocks: HashSet::new(),
            likes: HashSet::new(),
            threshold: 10000,
            anchor,
            comments: 0,
        });
    }
    let (n, edges, pcount, lcount, bcount, comments, threshold, hub, push, median, mean) =
        match name {
            "smoke" => (
                5000, 100000, 20000, 40000, 500, 2000, 1000, 2000, 800, 12f64, 20f64,
            ),
            "laptop" | "laptop-v4" => (
                50000, 2500000, 250000, 500000, 5000, 25000, 10000, 20000, 8000, 32f64, 50f64,
            ),
            _ => return Err("fixture must be smoke, laptop, laptop-v4 or acceptance-large".into()),
        };
    let mut r = Pcg64::new(42);
    let users = (0..n)
        .map(|_| id(10000020000, &mut r))
        .collect::<Vec<_>>();
    let mut graph = (0..n).map(|_| HashSet::new()).collect::<Vec<_>>();
    let cdf = zipf(n, 1.1);
    let sigma = (2. * (mean / median).ln()).sqrt();
    let mut total = 0;
    for (viewer, g) in graph.iter_mut().enumerate() {
        let degree = (median.ln() + sigma * r.normal())
            .exp()
            .round()
            .clamp(0., 5000.) as usize;
        while g.len() < degree {
            let target = draw(&cdf, &mut r);
            if target != viewer && target > 1 {
                g.insert(target);
            }
        }
        total += g.len();
    }
    // Forced hub and PUSH author have exactly specified follower counts.
    for target in [0, 1] {
        let count = if target == 0 { hub } else { push };
        let mut recipients = HashSet::new();
        while recipients.len() < count {
            let v = (r.next() as usize) % n;
            if v != target {
                recipients.insert(v);
            }
        }
        for v in recipients {
            if graph[v].len() == 5000 {
                let old = *graph[v].iter().max().unwrap();
                graph[v].remove(&old);
                total -= 1;
            }
            graph[v].insert(target);
            total += 1;
        }
    }
    while total < edges {
        let viewer = (r.next() as usize) % n;
        let target = draw(&cdf, &mut r);
        if target > 1
            && target != viewer
            && graph[viewer].len() < 5000
            && graph[viewer].insert(target)
        {
            total += 1
        }
    }
    while total > edges {
        let viewer = (r.next() as usize) % n;
        if let Some(target) = graph[viewer].iter().filter(|x| **x > 1).max().copied() {
            graph[viewer].remove(&target);
            total -= 1;
        }
    }
    let activity = zipf(n, 1.05);
    // v3 indexes activity and follower popularity by the same user order, so the most
    // followed PUSH authors are also the most active. laptop-v4 draws activity ranks from
    // an independent permutation and pins the forced hub and PUSH author to hourly posts.
    let independent = name == "laptop-v4";
    let mut activity_user: Vec<usize> = (0..n).collect();
    if independent {
        for i in (1..n).rev() {
            activity_user.swap(i, r.next() as usize % (i + 1));
        }
    }
    let pinned = if independent { FORCED_AUTHOR_POSTS } else { 0 };
    let mut counts = vec![0; n];
    let mut posts = Vec::with_capacity(pcount);
    for i in 0..pcount {
        let author = if i < 2 * pinned {
            i % 2
        } else {
            loop {
                let a = activity_user[draw(&activity, &mut r)];
                if counts[a] < pcount / 20 && (!independent || a > 1) {
                    break a;
                }
            }
        };
        counts[author] += 1;
        let ms = anchor.timestamp_millis() - ((r.uniform() * 604800000.) as i64) - 1;
        let pid = id(ms, &mut r);
        posts.push(Post {
            author,
            id: pid,
            timestamp: DateTime::from_timestamp_millis(ms).unwrap(),
            body: "s".repeat(280),
            media: r.uniform() < 0.1,
        });
    }
    let mut media = HashSet::new();
    while media.len() < pcount / 10 {
        media.insert(r.next() as usize % pcount);
    }
    for (i, p) in posts.iter_mut().enumerate() {
        p.media = media.contains(&i);
    }
    let mut blocks = HashSet::new();
    while blocks.len() < bcount {
        let a = r.next() as usize % n;
        let b = r.next() as usize % n;
        if a != b {
            blocks.insert((a.min(b), a.max(b)));
        }
    }
    let mut likes = HashSet::new();
    while likes.len() < lcount {
        let v = r.next() as usize % n;
        let p = r.next() as usize % pcount;
        let a = posts[p].author;
        if v == a || !blocks.contains(&(v.min(a), v.max(a))) {
            likes.insert((v, p));
        }
    }
    Ok(Fixture {
        users,
        graph,
        posts,
        blocks,
        likes,
        threshold,
        anchor,
        comments,
    })
}
fn copy(
    db: &mut postgres::Client,
    table: &str,
    rows: impl IntoIterator<Item = String>,
) -> Result<(), AnyError> {
    let mut writer = db.copy_in(&format!("COPY {table} FROM STDIN"))?;
    for line in rows {
        writer.write_all(line.as_bytes())?;
    }
    writer.finish()?;
    Ok(())
}
fn at(t: DateTime<Utc>) -> String {
    t.to_rfc3339()
}
pub fn seed_feed_projection(f: &Fixture) -> [u64; 4] {
    let mut degrees = vec![0usize; f.users.len()];
    let mut posts = vec![0u64; f.users.len()];
    for g in &f.graph {
        for a in g {
            degrees[*a] += 1;
        }
    }
    for post in &f.posts {
        posts[post.author] += 1;
    }
    let mut rows = [0u64; 4];
    for (viewer, g) in f.graph.iter().enumerate() {
        let shard = user_bucket(f.users[viewer]) as usize % 4;
        for author in g {
            if degrees[*author] < f.threshold {
                rows[shard] += posts[*author];
            }
        }
    }
    rows
}
fn seed_storage_preflight(f: &Fixture) -> Result<[u64; 4], AnyError> {
    let rows = seed_feed_projection(f);
    let total = rows.iter().sum::<u64>();
    let minimum = total.checked_mul(68).ok_or("seed cardinality overflow")?;
    if minimum > 10 * 1024 * 1024 * 1024 {
        return Err(format!("seed exceeds 10GiB before loading: expected feed_rows={rows:?}, total={total}, raw fixed-field lower bound={minimum} bytes (68 bytes/row, excludes heap/index/authority overhead). Standard laptop fixture cannot fit frozen M1 storage budget; use declared smoke fallback for benchmark and acceptance-large for A11/A12 only. No database mutation performed.").into());
    }
    Ok(rows)
}
pub fn seed(name: &str) -> Result<(), AnyError> {
    seed_impl(name, false)
}
fn seed_impl(name: &str, restoring: bool) -> Result<(), AnyError> {
    let config = Config::from_env()?;
    let anchor = std::env::var("RUN_ANCHOR")
        .ok()
        .map(|s| s.parse())
        .transpose()?
        .unwrap_or_else(Utc::now);
    let f = generate(name, anchor)?;
    let expected_feed_rows = seed_storage_preflight(&f)?;
    seed_timing("fixture generated");
    let mut control = config.control()?;
    let occupied = control
        .query_one("SELECT count(*) FROM handles", &[])?
        .get::<_, i64>(0);
    if occupied != 0 {
        return Err(
            "seed requires empty authority; restore/reset explicitly before seeding again".into(),
        );
    }
    for i in 0..4 {
        if !restoring && config.shard(i)?.query_one("SELECT count(*) FROM consumer_health WHERE last_success_at>now()-interval '10 seconds'",&[])?.get::<_,i64>(0)>0{return Err("seed requires worker loops stopped".into())}
    }
    control.execute("UPDATE dataset_config SET policy_threshold=$1, configuration=configuration||jsonb_build_object('admission_fenced',true,'seed_incomplete',true,'fixture',$2::text)",&[&(f.threshold as i32),&name])?;
    for i in 0..4 {
        config
            .shard(i)?
            .batch_execute("UPDATE feed_state SET admission_fenced=true")?;
    }
    let epoch: Uuid = control
        .query_one("SELECT dataset_epoch FROM dataset_config", &[])?
        .get(0);
    let mut degrees = vec![0usize; f.users.len()];
    for g in &f.graph {
        for a in g {
            degrees[*a] += 1
        }
    }
    let modes: Vec<_> = degrees
        .iter()
        .map(|d| if *d >= f.threshold { "PULL" } else { "PUSH" })
        .collect();
    let mut token_map = serde_json::Map::new();
    for (i, u) in f.users.iter().enumerate() {
        token_map.insert(format!("fixture-{i}"), json!(u));
    }
    // Atomic replace: the API reloads this file while running.
    fs::write(
        "/secrets/auth-tokens.json.tmp",
        serde_json::to_vec(&token_map)?,
    )?;
    fs::rename("/secrets/auth-tokens.json.tmp", "/secrets/auth-tokens.json")?;
    copy(&mut control,"handles",f.users.iter().enumerate().map(|(i,u)|format!("user_{i}\t{u}\t{u}\t\\\\x00\tACTIVE\t{{\"user_id\":\"{u}\",\"handle\":\"user_{i}\"}}\t{}\n","1970-04-26T17:47:00Z")))?;
    let mut physical = Sha256::new();
    let mut logical = Sha256::new();
    let (generator, generator_tag) = generator_version(name);
    logical.update(format!(
        "fixture={name};threshold={};hash=sha256-first-byte;generator={generator_tag}\n",
        f.threshold
    ));
    for u in &f.users {
        logical.update(u.as_bytes());
    }
    for (i, g) in f.graph.iter().enumerate() {
        let mut edges: g_placeholder::Edges = g.iter().copied().collect();
        edges.sort_unstable();
        for a in edges {
            logical.update(format!("F{i}:{a}\n"));
        }
    }
    for p in &f.posts {
        logical.update(&p.id.as_bytes()[6..]);
        logical.update(p.body.as_bytes());
        logical.update(format!(
            "P{}:{}:{}\n",
            p.author,
            p.timestamp.timestamp_millis() - anchor.timestamp_millis(),
            p.media
        ));
        physical.update(p.id.as_bytes());
    }
    let mut bl: Vec<_> = f.blocks.iter().copied().collect();
    bl.sort_unstable();
    for (a, b) in bl {
        logical.update(format!("B{a}:{b}\n"));
    }
    let mut ls: Vec<_> = f.likes.iter().copied().collect();
    ls.sort_unstable();
    for (v, p) in ls {
        logical.update(format!("L{v}:{p}\n"));
    }
    logical.update(format!("C{}\n", f.comments));
    // Each loader owns one connection and borrows the same immutable model.
    // All joins finish before counters, comments, hashes or admission reopening.
    let feed_rows = std::thread::scope(|scope| -> Result<Vec<i64>, AnyError> {
        let mut loaders = Vec::with_capacity(4);
        for shard in 0..4 {
            let config = &config;
            let f = &f;
            let modes = &modes;
            loaders.push(scope.spawn(move || -> Result<i64, AnyError> {
                let mut db = config.shard(shard)?;
                db.execute(
                    "UPDATE feed_state SET dataset_epoch=$1,changed_at=now()",
                    &[&epoch],
                )?;
                db.execute("SELECT ensure_feed_weeks($1)", &[&anchor])?;
                copy(
                    &mut db,
                    "users",
                    f.users
                        .iter()
                        .enumerate()
                        .filter(|(_, u)| user_bucket(**u) as usize % 4 == shard)
                        .map(|(i, u)| {
                            format!(
                                "{u}\tuser_{i}\tUser {i}\tACTIVE\t{}\t0\t{}\t{}\t\\N\n",
                                modes[i],
                                f.graph[i].len(),
                                "1970-04-26T17:47:00Z"
                            )
                        }),
                )?;
                copy(
                    &mut db,
                    "follows",
                    f.graph
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| user_bucket(f.users[*i]) as usize % 4 == shard)
                        .flat_map(|(i, g)| {
                            let mut v: Vec<_> = g.iter().copied().collect();
                            v.sort_unstable();
                            let users = &f.users;
                            v.into_iter().map(move |a| {
                                format!(
                                    "{}\t{}\tt\t1\t{}\n",
                                    users[i], users[a], "1970-04-26T17:47:00Z"
                                )
                            })
                        }),
                )?;
                copy(
                    &mut db,
                    "posts",
                    f.posts
                        .iter()
                        .filter(|p| user_bucket(f.users[p.author]) as usize % 4 == shard)
                        .map(|p| {
                            format!(
                                "{}\t{}\t{}\t{}\t{}\t{}\tLIVE\t1\t\\N\n",
                                f.users[p.author],
                                p.id,
                                at(p.timestamp),
                                p.timestamp.date_naive()
                                    - chrono::Duration::days(
                                        p.timestamp.format("%u").to_string().parse::<i64>().unwrap() - 1
                                    ),
                                p.body,
                                if p.media { "fixture/media" } else { "\\N" }
                            )
                        }),
                )?;
                copy(
                    &mut db,
                    "blocks",
                    f.blocks
                        .iter()
                        .filter(|(a, b)| pair_bucket(f.users[*a], f.users[*b]) as usize % 4 == shard)
                        .map(|(a, b)| {
                            let (lo, hi) = if f.users[*a] < f.users[*b] {
                                (f.users[*a], f.users[*b])
                            } else {
                                (f.users[*b], f.users[*a])
                            };
                            format!("{lo}\t{hi}\tt\tf\t1\t{}\n", "1970-04-26T17:47:00Z")
                        }),
                )?;
                copy(
                    &mut db,
                    "likes",
                    f.likes
                        .iter()
                        .filter(|(v, _)| user_bucket(f.users[*v]) as usize % 4 == shard)
                        .map(|(v, p)| {
                            format!(
                                "{}\t{}\t{}\tt\t1\t{}\n",
                                f.users[*v],
                                f.users[f.posts[*p].author],
                                f.posts[*p].id,
                                "1970-04-26T17:47:00Z"
                            )
                        }),
                )?;
                db.batch_execute("CREATE TEMP TABLE seed_posts(author_id uuid,post_id uuid,post_ts timestamptz,post_week date,mode text); INSERT INTO local_like_parts SELECT user_bucket(user_id),post_author_id,post_id,count(*),1 FROM likes WHERE active GROUP BY 1,2,3")?;
                copy(
                    &mut db,
                    "seed_posts",
                    f.posts.iter().map(|p| {
                        format!(
                            "{}\t{}\t{}\t{}\t{}\n",
                            f.users[p.author],
                            p.id,
                            at(p.timestamp),
                            p.timestamp.date_naive()
                                - chrono::Duration::days(
                                    p.timestamp.format("%u").to_string().parse::<i64>().unwrap() - 1
                                ),
                            modes[p.author]
                        )
                    }),
                )?;
                seed_timing(&format!("shard{shard} base tables copied"));
                // Fresh statistics make the join plan independent of autovacuum timing: the
                // temp table is never auto-analysed and follows was just truncated and
                // reloaded. Loading in primary-key order appends to the covering index
                // instead of scattering random leaf writes. Same rows; only load order differs.
                db.batch_execute("ANALYZE seed_posts; ANALYZE follows; SET work_mem='64MB'")?;
                db.batch_execute("INSERT INTO feed_g_1 SELECT p.post_week,f.follower_id,p.post_id,p.author_id,f.edge_version,p.post_ts FROM follows f JOIN seed_posts p ON p.author_id=f.followee_id WHERE f.active AND p.mode='PUSH' ORDER BY 1,2,3")?;
                db.batch_execute("RESET work_mem")?;
                seed_timing(&format!("shard{shard} feed materialised"));
                Ok(db.query_one("SELECT count(*) FROM feed_g_1", &[])?.get::<_, i64>(0))
            }));
        }
        let mut counts = Vec::with_capacity(4);
        let mut first_error: Option<AnyError> = None;
        // Spawn/join order is shard order, independent of completion order.
        for (shard, loader) in loaders.into_iter().enumerate() {
            match loader.join() {
                Ok(Ok(count)) => counts.push(count),
                Ok(Err(error)) => {
                    if first_error.is_none() {
                        first_error =
                            Some(format!("fixture shard {shard} load failed: {error:?}").into());
                    }
                }
                Err(_) => {
                    if first_error.is_none() {
                        first_error = Some(format!("fixture shard {shard} loader panicked").into());
                    }
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(counts)
    })?;
    if feed_rows.iter().map(|n| *n as u64).collect::<Vec<_>>() != expected_feed_rows {
        return Err(
            "seed feed row counts differ from immutable model projection; admission remains fenced"
                .into(),
        );
    }
    // Absolute components are copied to post owner, independently of runtime relay.
    for source in 0..4 {
        let rows = config.shard(source)?.query(
            "SELECT source_bucket,post_author_id,post_id,n,version FROM local_like_parts",
            &[],
        )?;
        for dest in 0..4 {
            let mut db = config.shard(dest)?;
            copy(
                &mut db,
                "like_parts",
                rows.iter()
                    .filter(|r| user_bucket(r.get::<_, Uuid>(1)) as usize % 4 == dest)
                    .map(|r| {
                        format!(
                            "{}\t{}\t{}\t{}\t1\t{}\n",
                            r.get::<_, Uuid>(1),
                            r.get::<_, Uuid>(2),
                            r.get::<_, i16>(0),
                            r.get::<_, i64>(3),
                            r.get::<_, i64>(4)
                        )
                    }),
            )?;
        }
    }
    seed_timing("like parts copied");
    let comment_hash = seed_comments(&config, &f)?;
    seed_timing("comments copied");
    logical.update(comment_hash.as_bytes());
    physical = Sha256::new();
    use std::io::Read;
    for shard in 0..4 {
        let mut db = config.shard(shard)?;
        for (table, keys) in [
            ("users", "id"),
            ("follows", "follower_id,followee_id"),
            ("posts", "author_id,post_id"),
            ("likes", "user_id,post_author_id,post_id"),
            ("blocks", "lo_id,hi_id"),
            ("comments", "root_id,comment_id"),
        ] {
            let mut out = db.copy_out(&format!(
                "COPY (SELECT row_to_json(t)::text FROM {table} t ORDER BY {keys}) TO STDOUT"
            ))?;
            let mut b = [0u8; 65536];
            loop {
                let n = out.read(&mut b)?;
                if n == 0 {
                    break;
                }
                physical.update(&b[..n]);
            }
        }
    }
    seed_timing("physical hash computed");
    let mut size = 0i64;
    for n in 0..4 {
        let mut db = config.shard(n)?;
        db.batch_execute("VACUUM ANALYZE")?;
        db.query("SELECT pg_create_logical_replication_slot('social_capture','pgoutput') WHERE NOT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='social_capture')",&[])?;
    }
    let mut database_sizes = serde_json::Map::new();
    let mut database_storage = serde_json::Map::new();
    let mut feed_rows_by_shard_week = serde_json::Map::new();
    for database in 0..5 {
        let label = if database == 0 {
            "control".to_owned()
        } else {
            format!("shard{}", database - 1)
        };
        let mut db = if database == 0 {
            config.control()?
        } else {
            config.shard(database - 1)?
        };
        let bytes: i64 = db
            .query_one("SELECT pg_database_size(current_database())", &[])?
            .get(0);
        size += bytes;
        database_sizes.insert(label.clone(), json!(bytes));
        let wal: String = db
            .query_one("SELECT pg_current_wal_lsn()::text", &[])?
            .get(0);
        let relations:Vec<Value>=db.query("SELECT c.relname,pg_table_size(c.oid),pg_indexes_size(c.oid),pg_total_relation_size(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','m','p') ORDER BY c.relname", &[])?.iter().map(|r|json!({"relation":r.get::<_,String>(0),"table_bytes_including_toast":r.get::<_,i64>(1),"index_bytes":r.get::<_,i64>(2),"total_relation_bytes":r.get::<_,i64>(3)})).collect();
        database_storage.insert(
            label.clone(),
            json!({"database_bytes":bytes,"wal_position":wal,"relations":relations}),
        );
        if database > 0 {
            let weeks:Vec<Value>=db.query("SELECT post_week,count(*) FROM feed_g_1 GROUP BY post_week ORDER BY post_week", &[])?.iter().map(|r|json!({"post_week":r.get::<_,chrono::NaiveDate>(0),"rows":r.get::<_,i64>(1)})).collect();
            feed_rows_by_shard_week.insert(label, json!(weeks));
        }
    }
    let id_time_ranges = json!({"user_id_min":f.users.iter().min(),"user_id_max":f.users.iter().max(),"post_id_min":f.posts.iter().map(|p|p.id).min(),"post_id_max":f.posts.iter().map(|p|p.id).max(),"post_ts_min":f.posts.iter().map(|p|p.timestamp).min(),"post_ts_max":f.posts.iter().map(|p|p.timestamp).max()});
    if size > 10 * 1024 * 1024 * 1024 {
        return Err("seed exceeded 10GiB declared storage budget".into());
    }
    let mut hist = std::collections::BTreeMap::new();
    for g in &f.graph {
        *hist.entry(g.len()).or_insert(0usize) += 1;
    }
    let scope = match name {
        "acceptance-large" => {
            "acceptance-only A11/A12 graph; not standard laptop benchmark fixture"
        }
        "laptop-v4" => {
            "laptop-v4: section 25 laptop cardinalities and graph; activity ranks independent of follower ranks; forced hub and PUSH author pinned to 168 seeded posts each; disclosed deviation from generator v3"
        }
        _ => "standard normative fixture",
    };
    let manifest = json!({"fixture":name,"generator":generator,"seed":42,"anchor":anchor,"users":f.users.len(),"edges":f.graph.iter().map(HashSet::len).sum::<usize>(),"posts":f.posts.len(),"likes":f.likes.len(),"comments":f.comments,"blocks":f.blocks.len(),"logical_hash":format!("{:x}",logical.finalize()),"physical_hash":format!("{:x}",physical.finalize()),"pull_authors":modes.iter().filter(|m|**m=="PULL").count(),"degree_histogram":hist,"feed_rows":feed_rows,"expected_feed_rows":expected_feed_rows,"fixture_scope":scope,"disk_bytes":size,"database_sizes":database_sizes,"database_storage":database_storage,"feed_rows_by_shard_week":feed_rows_by_shard_week,"id_time_ranges":id_time_ranges,"hash_scope":{"logical_hash":"generator semantic content including relative post times and comments; anchor-rebase stable","physical_hash":"canonical ordered authority row JSON bytes in shard0..3/table order; not PGDATA, feed tables, indexes or WAL"},"storage_snapshot_at":Utc::now()});
    seed_timing("vacuumed and measured");
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/fixture.json",
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    // A reset re-verifies after rebootstrap; checking here too would scan every viewer twice.
    if !restoring {
        crate::bench::oracle::verify(false)?;
        control.batch_execute(
            "UPDATE dataset_config SET configuration=configuration-'seed_incomplete'",
        )?;
    }
    if !restoring {
        control.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":false}'::jsonb")?;
    }
    if !restoring {
        for i in 0..4 {
            config
                .shard(i)?
                .batch_execute("UPDATE feed_state SET admission_fenced=false")?;
        }
    }
    println!("{manifest}");
    Ok(())
}
mod g_placeholder {
    pub type Edges = Vec<usize>;
}
fn seed_comments(config: &Config, f: &Fixture) -> Result<String, AnyError> {
    let (rows, hash) = comment_rows(f);
    for (i, rows) in rows.into_iter().enumerate() {
        copy(&mut config.shard(i)?, "comments", rows)?;
    }
    Ok(hash)
}
pub(crate) fn comment_rows(f: &Fixture) -> ([Vec<String>; 4], String) {
    let mut logical = Sha256::new();
    let mut ids = std::collections::HashMap::new();
    let mut r = Pcg64::new(42);
    let mut roots: Vec<(Uuid, usize)> = vec![];
    let mut rows: [Vec<String>; 4] = std::array::from_fn(|_| vec![]);
    for i in 0..f.comments {
        let pidx = r.next() as usize % f.posts.len();
        let mut p = &f.posts[pidx];
        let user_index = r.next() as usize % f.users.len();
        let uid = f.users[user_index];
        let age_ms = (r.next() % 604800000) as i64;
        let timestamp =
            DateTime::from_timestamp_millis(f.anchor.timestamp_millis() - age_ms).unwrap();
        let comment = id(timestamp.timestamp_millis(), &mut r);
        let (root, parent, path, depth) = if i % 5 == 4 && !roots.is_empty() {
            let &(root, pi) = &roots[r.next() as usize % roots.len()];
            p = &f.posts[pi];
            (
                root,
                Some(root),
                format!("c{}.c{}", root.simple(), comment.simple()),
                1,
            )
        } else {
            roots.push((comment, pidx));
            (comment, None, format!("c{}", comment.simple()), 0)
        };
        ids.insert(comment, i);
        logical.update(format!(
            "C{i}:{user_index}:{age_ms}:{}:{}:{depth}:seed comment\n",
            p.id.as_bytes()[6..]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            parent
                .and_then(|u| ids.get(&u).copied())
                .map(|x| x.to_string())
                .unwrap_or_else(|| "root".into())
        ));
        logical.update(&comment.as_bytes()[6..]);
        let shard = user_bucket(root) as usize % 4;
        rows[shard].push(format!(
            "{root}\t{comment}\t{}\t{}\t{uid}\t{}\t{path}\t{depth}\tseed comment\tLIVE\t1\t{}\n",
            f.users[p.author],
            p.id,
            parent
                .map(|u| u.to_string())
                .unwrap_or_else(|| "\\N".into()),
            at(timestamp)
        ));
    }
    (rows, format!("{:x}", logical.finalize()))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn storage_preflight_and_dedicated_large_graph() {
        let anchor = "1977-01-31T05:47:00Z".parse().unwrap();
        let laptop = generate("laptop", anchor).unwrap();
        assert_eq!(
            seed_feed_projection(&laptop),
            [86214189, 89139945, 87872266, 88157851] // Golden projection for the fixture identities.
        );
        assert!(
            seed_storage_preflight(&laptop)
                .unwrap_err()
                .to_string()
                .contains("No database mutation performed")
        );
        drop(laptop);
        let dedicated = generate(
            "acceptance-large",
            anchor + chrono::Duration::nanoseconds(123456789),
        )
        .unwrap();
        for post in &dedicated.posts {
            let (seconds, nanos) = post.id.get_timestamp().unwrap().to_unix();
            assert_eq!(post.timestamp.timestamp(), seconds as i64);
            assert_eq!(post.timestamp.timestamp_subsec_nanos(), nanos);
        }
        assert_eq!(dedicated.users.len(), 28002);
        assert_eq!(
            dedicated.graph.iter().filter(|g| g.contains(&0)).count(),
            20000
        );
        assert_eq!(
            dedicated.graph.iter().filter(|g| g.contains(&1)).count(),
            8000
        );
        assert_eq!(
            dedicated.graph.iter().map(HashSet::len).sum::<usize>(),
            28000
        );
        assert_eq!(dedicated.posts.len(), 2);
        assert_eq!(
            seed_storage_preflight(&dedicated)
                .unwrap()
                .iter()
                .sum::<u64>(),
            8000
        );
    }
    #[test]
    fn laptop_v4_independent_activity_fits_budget() {
        let anchor = "1977-01-31T05:47:00Z".parse().unwrap();
        let f = generate("laptop-v4", anchor).unwrap();
        assert_eq!(f.users.len(), 50000);
        assert_eq!(f.graph.iter().map(HashSet::len).sum::<usize>(), 2500000);
        assert_eq!(f.posts.len(), 250000);
        assert_eq!(f.likes.len(), 500000);
        assert_eq!(f.blocks.len(), 5000);
        assert_eq!(f.comments, 25000);
        assert_eq!(f.posts.iter().filter(|p| p.media).count(), 25000);
        let mut followers = vec![0; 50000];
        for g in &f.graph {
            for a in g {
                followers[*a] += 1
            }
        }
        assert_eq!(followers[0], 20000);
        assert_eq!(followers[1], 8000);
        let mut activity = vec![0; 50000];
        for p in &f.posts {
            activity[p.author] += 1;
            assert_eq!(p.body.len(), 280);
            assert!(p.timestamp < anchor);
            assert!(p.timestamp >= anchor - chrono::Duration::days(7));
        }
        assert_eq!(activity[0], FORCED_AUTHOR_POSTS);
        assert_eq!(activity[1], FORCED_AUTHOR_POSTS);
        assert!(activity.iter().all(|n| *n <= 12500));
        let rows = seed_storage_preflight(&f).unwrap();
        let total = rows.iter().sum::<u64>();
        println!("laptop-v4 projected feed rows {rows:?} total {total}");
        assert!(total < 20_000_000);
        // Only activity changes: users and graph match the v3 laptop fixture.
        let v3 = generate("laptop", anchor).unwrap();
        assert_eq!(f.users, v3.users);
        assert_eq!(f.graph, v3.graph);
        let again = generate("laptop-v4", anchor).unwrap();
        assert_eq!(
            f.posts.iter().map(|p| p.id).collect::<Vec<_>>(),
            again.posts.iter().map(|p| p.id).collect::<Vec<_>>()
        );
    }
    #[test]
    fn smoke_exact_graph_and_activity() {
        let anchor = "1977-01-31T05:47:00Z".parse().unwrap();
        let f = generate("smoke", anchor).unwrap();
        assert_eq!(f.users.len(), 5000);
        assert_eq!(f.graph.iter().map(HashSet::len).sum::<usize>(), 100000);
        assert_eq!(f.posts.len(), 20000);
        assert_eq!(f.likes.len(), 40000);
        assert_eq!(f.blocks.len(), 500);
        assert_eq!(f.comments, 2000);
        assert_eq!(f.posts.iter().filter(|p| p.media).count(), 2000);
        let mut followers = vec![0; 5000];
        for (v, g) in f.graph.iter().enumerate() {
            assert!(!g.contains(&v));
            assert!(g.len() <= 5000);
            for a in g {
                followers[*a] += 1
            }
        }
        assert_eq!(followers[0], 2000);
        assert_eq!(followers[1], 800);
        let mut activity = vec![0; 5000];
        for p in &f.posts {
            activity[p.author] += 1;
            assert_eq!(p.body.len(), 280);
            assert!(p.timestamp < anchor);
            assert!(p.timestamp >= anchor - chrono::Duration::days(7));
        }
        assert!(activity.iter().all(|n| *n <= 1000));
        let g = generate("smoke", anchor).unwrap();
        assert_eq!(f.users, g.users);
        let rebased = generate("smoke", anchor + chrono::Duration::days(3)).unwrap();
        assert_eq!(f.users, rebased.users);
        assert_eq!(f.graph, rebased.graph);
        assert_eq!(f.likes, rebased.likes);
        assert_eq!(f.blocks, rebased.blocks);
        for (a, b) in f.posts.iter().zip(&rebased.posts) {
            assert_eq!(&a.id.as_bytes()[6..], &b.id.as_bytes()[6..]);
            assert_eq!(b.timestamp - a.timestamp, chrono::Duration::days(3));
        }
        assert_eq!(comment_rows(&f).1, comment_rows(&rebased).1);
        assert_eq!(f.graph, g.graph);
        assert_eq!(f.likes, g.likes);
        assert_eq!(f.blocks, g.blocks);
        assert_eq!(
            f.posts.iter().map(|p| p.id).collect::<Vec<_>>(),
            g.posts.iter().map(|p| p.id).collect::<Vec<_>>()
        );
    }
}

/// Restore the same logical seed while workers pause at durable transaction boundaries.
pub fn reset_seed(name: &str) -> Result<(), AnyError> {
    reset_seed_with(name, true)
}
/// `verify_old` re-checks every viewer of the dataset being replaced before clearing it;
/// without it the old dataset is only drained (quick hill-climbing runs, whose previous
/// run already verified that state).
pub fn reset_seed_with(name: &str, verify_old: bool) -> Result<(), AnyError> {
    // Reject an impossible target before clearing the existing complete dataset.
    {
        let anchor = std::env::var("RUN_ANCHOR")
            .ok()
            .map(|s| s.parse())
            .transpose()?
            .unwrap_or_else(Utc::now);
        let projected = generate(name, anchor)?;
        seed_storage_preflight(&projected)?;
    }
    seed_timing("reseed started");
    let c = Config::from_env()?;
    let _coordinator = crate::admin::coordinator(&c)?;
    if c.control()?
        .query_one(
            "SELECT count(*) FROM maintenance_runs WHERE finished_at IS NULL",
            &[],
        )?
        .get::<_, i64>(0)
        > 0
    {
        return Err(
            "finish or resume the active maintenance run before resetting the fixture".into(),
        );
    }
    let partial_seed:bool=c.control()?.query_one("SELECT coalesce((configuration->>'seed_incomplete')::boolean,false) FROM dataset_config",&[])?.get(0);
    if partial_seed {
        let closed:bool=c.control()?.query_one("SELECT coalesce((configuration->>'admission_fenced')::boolean,false) AND coalesce((configuration->>'workers_paused')::boolean,false) FROM dataset_config",&[])?.get(0);
        if !closed {
            return Err(
                "partial seed reset requires global admission fence and paused workers".into(),
            );
        }
        for shard in 0..4 {
            let mut db = c.shard(shard)?;
            let fenced: bool = db
                .query_one("SELECT admission_fenced FROM feed_state", &[])?
                .get(0);
            let paused:bool=db.query_one("SELECT count(*)=9 FROM consumer_health WHERE consumer_name IN ('capture','heartbeat','FANOUT','BACKFILL','relay-0','relay-1','relay-2','relay-3','maintenance') AND details->>'paused'='true' AND last_success_at>now()-interval '3 seconds'",&[])?.get(0);
            if !fenced || !paused {
                return Err(format!("partial seed reset requires shard{shard} admission fence and all nine fresh paused loops").into());
            }
        }
        println!(
            "reset recovering explicitly marked incomplete seed; global/local fences and all36 fresh paused loops certified"
        );
    } else if verify_old {
        crate::bench::oracle::verify_candidates_drained()?;
    } else {
        crate::bench::oracle::drain_only()?;
    }
    seed_timing("previous dataset checked");
    c.control()?.batch_execute(
        "UPDATE dataset_config SET configuration=configuration||'{\"workers_paused\":true}'::jsonb",
    )?;
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let mut paused = true;
        for n in 0..4 {
            paused &=c.shard(n)?.query_one("SELECT count(*)=9 FROM consumer_health WHERE consumer_name IN ('capture','heartbeat','FANOUT','BACKFILL','relay-0','relay-1','relay-2','relay-3','maintenance') AND details->>'paused'='true' AND last_success_at>now()-interval '3 seconds'",&[])?.get::<_,bool>(0);
        }
        if paused {
            break;
        }
        if std::time::Instant::now() > until {
            return Err("seed restore worker pause timeout; admission remains fenced".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(250));
    }
    c.control()?.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"seed_incomplete\":true}'::jsonb")?;
    for n in 0..4 {
        let mut db = c.shard(n)?;
        db.batch_execute("TRUNCATE users,follows,posts,likes,blocks,comments,local_like_parts,like_parts,request_results,feed_g_1")?;
        db.batch_execute("UPDATE feed_state SET active_generation=1")?;
        let retired: Vec<String> = db.query("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename~'^feed_g_[0-9]+$' AND tablename<>'feed_g_1'", &[])?.iter().map(|r|r.get(0)).collect();
        for table in retired {
            db.batch_execute(&format!("DROP TABLE {table} CASCADE"))?;
        }
    }
    // Dataset restore is offline: restore the frozen initial routing as part of the seed.
    for n in 0..4 {
        let mut db = c.shard(n)?;
        db.batch_execute("TRUNCATE bucket_fences")?;
        db.execute("INSERT INTO bucket_fences SELECT ns,b,1,'ACTIVE' FROM unnest(ARRAY['USER','PAIR','THREAD'])ns CROSS JOIN generate_series(0,255)b WHERE b%4=$1",&[&(n as i32)])?;
    }
    c.control()?.batch_execute("TRUNCATE ownership;INSERT INTO ownership SELECT ns,b,b%4,1,'ACTIVE',NULL FROM unnest(ARRAY['USER','PAIR','THREAD'])ns CROSS JOIN generate_series(0,255)b")?;
    let epoch = Uuid::now_v7();
    let mut ctl = c.control()?;
    ctl.batch_execute("TRUNCATE handles")?;
    ctl.execute("UPDATE dataset_config SET dataset_epoch=$1", &[&epoch])?;
    seed_timing("old dataset cleared");
    seed_impl(name, true)?;
    crate::maintenance::rebootstrap(&c, &mut json!({}))?;
    seed_timing("capture rebootstrapped");
    crate::bench::oracle::verify(false)?;
    seed_timing("seed oracle passed");
    ctl.batch_execute("UPDATE dataset_config SET configuration=configuration-'seed_incomplete'")?;
    ctl.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"workers_paused\":false}'::jsonb")?;
    for n in 0..4 {
        c.shard(n)?
            .batch_execute("UPDATE feed_state SET admission_fenced=false")?;
    }
    ctl.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":false}'::jsonb")?;
    Ok(())
}
