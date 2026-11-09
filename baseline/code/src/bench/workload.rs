use super::fixture::Pcg64;
use crate::common::{AnyError, Config};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;
#[derive(Clone, serde::Serialize)]
struct Request {
    at: f64,
    op: String,
    actor: usize,
    target: usize,
    post: usize,
    key: Uuid,
    active: bool,
}
#[derive(Clone, serde::Serialize)]
struct Observation {
    request: Request,
    phase: String,
    schedule_delay_ms: f64,
    latency_ms: f64,
    status: u16,
    error: Option<String>,
    partial: bool,
    response: Value,
    start_utc: String,
    end_utc: String,
    viewer_followees: usize,
    author_followers: usize,
    owner_shard: usize,
    post_id: Uuid,
}
struct Resources {
    users: Vec<Uuid>,
    viewer_degrees: Vec<usize>,
    author_degrees: std::collections::HashMap<Uuid, usize>,
    owner_shards: Vec<usize>,
    tokens: Vec<String>,
    posts: Vec<(Uuid, Uuid)>,
    author_choices: Vec<usize>,
    degree_choices: Vec<usize>,
    likes: Vec<(usize, usize)>,
    follows: Vec<(usize, usize)>,
    blocks: Vec<(usize, usize)>,
    hottest: Vec<usize>,
    roots: Vec<(Uuid, Uuid, Uuid)>,
}
fn resources() -> Result<Resources, AnyError> {
    let c = Config::from_env()?;
    let mut users = vec![];
    let mut posts = vec![];
    let mut edges = std::collections::HashMap::new();
    for n in 0..4 {
        let mut d = c.shard(n)?;
        for r in d.query(
            "SELECT id,active_followees FROM users WHERE state='ACTIVE'",
            &[],
        )? {
            let u: Uuid = r.get(0);
            users.push(u);
            edges.insert(u, r.get::<_, i32>(1) as usize);
        }
        for r in d.query(
            "SELECT author_id,post_id FROM posts WHERE state='LIVE' ORDER BY post_id",
            &[],
        )? {
            posts.push((r.get::<_, Uuid>(0), r.get::<_, Uuid>(1)));
        }
    }
    users.sort();
    posts.sort_by_key(|x| x.1);
    if users.is_empty() || posts.is_empty() {
        return Err("benchmark requires full seeded authority".into());
    }
    let map: std::collections::HashMap<_, _> =
        users.iter().enumerate().map(|(i, u)| (*u, i)).collect();
    let author_choices = posts
        .iter()
        .filter_map(|p| map.get(&p.0).copied())
        .collect();
    let degree_choices = users
        .iter()
        .enumerate()
        .flat_map(|(i, u)| std::iter::repeat_n(i, *edges.get(u).unwrap_or(&0)))
        .collect();
    let post_map: std::collections::HashMap<Uuid, usize> =
        posts.iter().enumerate().map(|(i, p)| (p.1, i)).collect();
    let mut likes = vec![];
    let mut follows = vec![];
    let mut blocks = vec![];
    let mut roots = vec![];
    let mut heat = std::collections::HashMap::<usize, i64>::new();
    for n in 0..4 {
        let mut db = c.shard(n)?;
        for row in db.query("SELECT user_id,post_id FROM likes WHERE active", &[])? {
            let u: Uuid = row.get(0);
            let p: Uuid = row.get(1);
            if let (Some(a), Some(p)) = (map.get(&u), post_map.get(&p)) {
                likes.push((*a, *p));
                *heat.entry(*p).or_default() += 1;
            }
        }
        for row in db.query(
            "SELECT follower_id,followee_id FROM follows WHERE active",
            &[],
        )? {
            let a: Uuid = row.get(0);
            let b: Uuid = row.get(1);
            if let (Some(a), Some(b)) = (map.get(&a), map.get(&b)) {
                follows.push((*a, *b));
            }
        }
        for row in db.query("SELECT lo_id,hi_id FROM blocks WHERE lo_blocks_hi", &[])? {
            let a: Uuid = row.get(0);
            let b: Uuid = row.get(1);
            if let (Some(a), Some(b)) = (map.get(&a), map.get(&b)) {
                blocks.push((*a, *b));
            }
        }
        for row in db.query("SELECT post_author_id,post_id,root_id FROM comments WHERE parent_id IS NULL AND state='LIVE' ORDER BY root_id",&[])?{roots.push((row.get(0),row.get(1),row.get(2)));}
    }
    likes.sort_unstable();
    follows.sort_unstable();
    blocks.sort_unstable();
    roots.sort_by_key(|r| r.2);
    let mut hottest: Vec<_> = heat.into_iter().collect();
    hottest.sort_by_key(|(p, n)| (std::cmp::Reverse(*n), *p));
    let hottest = hottest.into_iter().take(100).map(|(p, _)| p).collect();
    let auth: std::collections::HashMap<String, Uuid> =
        serde_json::from_slice(&fs::read("/secrets/auth-tokens.json")?)?;
    let inverse: std::collections::HashMap<Uuid, String> =
        auth.into_iter().map(|(t, u)| (u, t)).collect();
    let tokens = users
        .iter()
        .map(|u| {
            inverse
                .get(u)
                .cloned()
                .ok_or("missing synthetic credential")
        })
        .collect::<Result<Vec<_>, _>>()?;
    let viewer_degrees = users.iter().map(|u| edges[u]).collect();
    let mut author_degrees = std::collections::HashMap::new();
    for (_, target) in &follows {
        *author_degrees.entry(users[*target]).or_insert(0) += 1;
    }
    let mut owners = [0usize; 256];
    for row in c.control()?.query(
        "SELECT bucket,shard_id FROM ownership WHERE namespace='USER'",
        &[],
    )? {
        owners[row.get::<_, i16>(0) as usize] = row.get::<_, i16>(1) as usize;
    }
    let owner_shards = users
        .iter()
        .map(|u| owners[crate::common::user_bucket(*u) as usize])
        .collect();
    Ok(Resources {
        viewer_degrees,
        author_degrees,
        owner_shards,
        users,
        tokens,
        posts,
        author_choices,
        degree_choices,
        likes,
        follows,
        blocks,
        hottest,
        roots,
    })
}
/// Responses that indicate a misconfigured run rather than load: rejected credentials,
/// malformed or forbidden requests, and failures to connect to the API at all.
/// Timeouts, 429 and 5xx are performance outcomes and never abort a run.
#[derive(Default)]
struct TraceHealth {
    completed: std::sync::atomic::AtomicUsize,
    config_errors: std::sync::atomic::AtomicUsize,
    unauthorized: std::sync::atomic::AtomicUsize,
    first: Mutex<Option<String>>,
}
impl TraceHealth {
    fn observe(&self, op: &str, result: &Result<(u16, Value), AnyError>) {
        use std::sync::atomic::Ordering::Relaxed;
        self.completed.fetch_add(1, Relaxed);
        let failure = match result {
            Ok((status @ (400 | 401 | 403), body)) => {
                if *status == 401 {
                    self.unauthorized.fetch_add(1, Relaxed);
                }
                Some(format!("{op} -> {status} {}", body["error"]["code"]))
            }
            Err(e)
                if e.downcast_ref::<reqwest::Error>()
                    .is_some_and(|r| r.is_connect() || r.is_builder()) =>
            {
                Some(format!("{op} -> cannot reach API: {e:?}"))
            }
            _ => None,
        };
        if let Some(failure) = failure {
            self.config_errors.fetch_add(1, Relaxed);
            self.first.lock().unwrap().get_or_insert(failure);
        }
    }
    fn abort_reason(&self) -> Option<String> {
        use std::sync::atomic::Ordering::Relaxed;
        let completed = self.completed.load(Relaxed);
        let errors = self.config_errors.load(Relaxed);
        let first = self.first.lock().unwrap().clone().unwrap_or_default();
        if self.unauthorized.load(Relaxed) > 0 {
            return Some(format!(
                "aborting run: API rejected a fixture credential ({first}); credentials do not match the seeded fixture"
            ));
        }
        if completed >= 100 && errors * 4 >= completed {
            return Some(format!(
                "aborting run: {errors} of {completed} responses were connection/400/403 failures (first: {first}); check configuration"
            ));
        }
        None
    }
}
/// The API loads synthetic credentials at startup and reloads them when a reseed rewrites
/// the token file; refuse to start a trace if it still rejects the seeded users.
async fn require_current_credentials(
    client: &reqwest::Client,
    base: &str,
    r: &Resources,
) -> Result<(), AnyError> {
    let n = r.users.len();
    for i in [0, n / 2, n - 1] {
        let status = client
            .get(format!("{base}/users/{}", r.users[i]))
            .bearer_auth(&r.tokens[i])
            .send()
            .await?
            .status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err(format!(
                "API rejected fixture credential {} (401) after reseed; it did not reload /secrets/auth-tokens.json (docker compose restart api)",
                r.tokens[i]
            )
            .into());
        }
    }
    Ok(())
}
fn trace(seed: u128, mult: f64, seconds: f64, r: &Resources) -> Vec<Request> {
    let operations = [
        ("home", 160.),
        ("continuation", 40.),
        ("post", 2.),
        ("like", 50.),
        ("follow", 2.),
        ("block", 0.5),
        ("comment", 2.),
        ("delete", 0.1),
        ("direct", 10.),
        ("timeline", 10.),
    ];
    let mut rng = Pcg64::new(seed);
    let mut v = vec![];
    for (op, rate) in operations {
        let interval = 1. / (rate * mult);
        let mut at = 0.;
        let mut operation_index = 0usize;
        while at < seconds {
            let mut actor = rng.next() as usize % r.users.len();
            if op == "home" && rng.uniform() < 0.2 && !r.degree_choices.is_empty() {
                actor = r.degree_choices[rng.next() as usize % r.degree_choices.len()]
            }
            if op == "post" {
                actor = r.author_choices[rng.next() as usize % r.author_choices.len()]
            }
            let mut b = [0u8; 16];
            b[..8].copy_from_slice(&rng.next().to_be_bytes());
            b[8..].copy_from_slice(&rng.next().to_be_bytes());
            b[6] = (b[6] & 15) | 0x40;
            b[8] = (b[8] & 63) | 0x80;
            v.push(Request {
                at,
                op: op.into(),
                actor,
                target: if op == "comment" {
                    (operation_index + 1) % 5
                } else {
                    rng.next() as usize % r.users.len()
                },
                post: rng.next() as usize % r.posts.len(),
                key: Uuid::from_bytes(b),
                active: if op == "like" {
                    operation_index % 5 != 4
                } else {
                    operation_index % 2 == 0
                },
            });
            operation_index += 1;
            at += interval;
        }
    }
    v.sort_by(|a, b| a.at.total_cmp(&b.at).then(a.op.cmp(&b.op)));
    let mut like_rows = r.likes.clone();
    let mut likes: std::collections::HashSet<_> = like_rows.iter().copied().collect();
    let mut follow_rows = r.follows.clone();
    let mut follows: std::collections::HashSet<_> = follow_rows.iter().copied().collect();
    let mut blocked: std::collections::HashSet<_> = r
        .blocks
        .iter()
        .map(|(a, b)| ((*a).min(*b), (*a).max(*b)))
        .collect();
    let mut degrees = vec![0usize; r.users.len()];
    for (a, _) in &follow_rows {
        degrees[*a] += 1;
    }
    let mut block_step = 0usize;
    let mut deleted = std::collections::HashSet::new();
    let author_index: std::collections::HashMap<_, _> =
        r.users.iter().enumerate().map(|(i, u)| (*u, i)).collect();
    for q in &mut v {
        match q.op.as_str() {
            "like" => {
                if q.active {
                    loop {
                        if rng.uniform() < 0.2 && !r.hottest.is_empty() {
                            q.post = r.hottest[rng.next() as usize % r.hottest.len()];
                        }
                        let a = author_index[&r.posts[q.post].0];
                        let pair = (q.actor.min(a), q.actor.max(a));
                        if !deleted.contains(&q.post)
                            && !blocked.contains(&pair)
                            && likes.insert((q.actor, q.post))
                        {
                            like_rows.push((q.actor, q.post));
                            break;
                        }
                        q.actor = rng.next() as usize % r.users.len();
                        q.post = rng.next() as usize % r.posts.len();
                    }
                } else {
                    loop {
                        let (a, p) = like_rows[rng.next() as usize % like_rows.len()];
                        let target = author_index[&r.posts[p].0];
                        if !deleted.contains(&p)
                            && !blocked.contains(&(a.min(target), a.max(target)))
                            && likes.remove(&(a, p))
                        {
                            q.actor = a;
                            q.post = p;
                            break;
                        }
                    }
                }
            }
            "follow" => {
                if q.active {
                    loop {
                        if q.actor != q.target
                            && degrees[q.actor] < 5000
                            && !blocked.contains(&(q.actor.min(q.target), q.actor.max(q.target)))
                            && follows.insert((q.actor, q.target))
                        {
                            degrees[q.actor] += 1;
                            follow_rows.push((q.actor, q.target));
                            break;
                        }
                        q.actor = rng.next() as usize % r.users.len();
                        q.target = rng.next() as usize % r.users.len();
                    }
                } else {
                    loop {
                        let (a, b) = follow_rows[rng.next() as usize % follow_rows.len()];
                        if follows.remove(&(a, b)) {
                            q.actor = a;
                            q.target = b;
                            degrees[a] -= 1;
                            break;
                        }
                    }
                }
            }
            "block" => {
                if !r.blocks.is_empty() {
                    let (a, b) = r.blocks[(block_step / 2) % r.blocks.len().min(32)];
                    q.actor = a;
                    q.target = b;
                    q.active = block_step % 2 == 1;
                    let pair = (a.min(b), a.max(b));
                    if q.active {
                        blocked.insert(pair);
                    } else {
                        blocked.remove(&pair);
                    }
                    block_step += 1;
                }
            }
            "delete" => {
                while deleted.contains(&q.post) {
                    q.post = rng.next() as usize % r.posts.len();
                }
                q.actor = author_index[&r.posts[q.post].0];
                deleted.insert(q.post);
            }
            "direct" | "timeline" | "comment" => {
                while deleted.contains(&q.post) {
                    q.post = rng.next() as usize % r.posts.len();
                }
                let target = author_index[&r.posts[q.post].0];
                if blocked.contains(&(q.actor.min(target), q.actor.max(target))) {
                    q.actor = target;
                }
            }
            _ => {}
        }
    }
    v
}
async fn execute(
    client: &reqwest::Client,
    base: &str,
    r: &Resources,
    q: &Request,
    cursors: &Mutex<Vec<(usize, String)>>,
    roots: &Mutex<Vec<(Uuid, Uuid, Uuid)>>,
) -> Result<(u16, Value), AnyError> {
    let actor = r.users[q.actor];
    let token = r.tokens[q.actor].clone();
    let (author, post) = r.posts[q.post];
    let mut body = json!({});
    let mut method = reqwest::Method::GET;
    let mut new_root = None;
    let mut intent_latency_ms = None;
    let path = match q.op.as_str() {
        "home" => "/feed?limit=50".into(),
        "continuation" => {
            let pair = cursors.lock().unwrap().pop();
            let (viewer, cursor) = pair.ok_or("no completed first-page cursor available")?;
            let url = format!("{base}/feed?limit=50&cursor={cursor}");
            let resp = client
                .get(url)
                .bearer_auth(r.tokens[viewer].clone())
                .send()
                .await?;
            let code = resp.status().as_u16();
            let mut value: Value = resp.json().await?;
            value["_wire"] =
                json!({"method":"GET","path":"/feed?cursor=continuation","actor":r.users[viewer]});
            return Ok((code, value));
        }
        "post" => {
            method = reqwest::Method::POST;
            body = json!({"body":"p".repeat(280)});
            "/posts".into()
        }
        "like" => {
            method = reqwest::Method::PUT;
            body = json!({"active":q.active});
            format!("/posts/{author}/{post}/like")
        }
        "follow" => {
            method = reqwest::Method::PUT;
            body = json!({"active":q.active});
            format!("/me/follows/{}", r.users[q.target])
        }
        "block" => {
            method = reqwest::Method::PUT;
            body = json!({"active":q.active});
            format!("/me/blocks/{}", r.users[q.target])
        }
        "comment" => {
            method = reqwest::Method::POST;
            let root = if q.target % 5 == 0 {
                roots.lock().unwrap().last().copied()
            } else {
                None
            };
            if let Some((a, p, root)) = root {
                body = json!({"body":"benchmark reply","root_id":root,"parent_id":root});
                format!("/posts/{a}/{p}/comments")
            } else {
                let intent_started = Instant::now();
                let response = client
                    .post(format!("{base}/posts/{author}/{post}/comment-intents"))
                    .bearer_auth(&token)
                    .json(&json!({"request_key":q.key}))
                    .send()
                    .await?;
                let status = response.status().as_u16();
                let intent: Value = response.json().await?;
                intent_latency_ms = Some(intent_started.elapsed().as_secs_f64() * 1000.);
                if status != 200 {
                    let mut intent = intent;
                    intent["_intent_latency_ms"] = json!(intent_latency_ms);
                    intent["_wire"] = json!({"method":"POST","path":format!("/posts/{author}/{post}/comment-intents"),"actor":actor,"key":q.key,"body":{"request_key":q.key},"intent_only":true});
                    return Ok((status, intent));
                }
                body = json!({"body":"benchmark root","token":intent["token"]});
                if let Some(root) = intent["root_id"].as_str().and_then(|s| s.parse().ok()) {
                    new_root = Some((author, post, root));
                }
                format!("/posts/{author}/{post}/comments")
            }
        }
        "delete" => {
            method = reqwest::Method::DELETE;
            format!("/posts/{author}/{post}")
        }
        "direct" => format!("/posts/{author}/{post}"),
        "timeline" => format!("/users/{author}/posts?limit=50"),
        _ => return Err("unknown workload operation".into()),
    };
    let mut request = client
        .request(method.clone(), format!("{base}{path}"))
        .bearer_auth(&token);
    if method != reqwest::Method::GET {
        request = request
            .header("Idempotency-Key", q.key.to_string())
            .json(&body);
    }
    let response = request.send().await?;
    let code = response.status().as_u16();
    let identity = response
        .headers()
        .get("x-owner-commit-identity")
        .and_then(|v| v.to_str().ok())
        .map(serde_json::from_str::<Value>)
        .transpose()?;
    let mut value: Value = response.json().await?;
    if let Some(ms) = intent_latency_ms {
        value["_intent_latency_ms"] = json!(ms);
    }
    if let Some(identity) = identity {
        value["_owner_commit_identity"] = identity;
    }
    if (200..300).contains(&code) {
        if let Some(root) = new_root {
            roots.lock().unwrap().push(root);
        }
    }
    value["_wire"] =
        json!({"method":method.as_str(),"path":path,"actor":actor,"key":q.key,"body":body});
    if q.op == "home" && code == 200 {
        if let Some(cursor) = value["next_cursor"].as_str() {
            cursors.lock().unwrap().push((q.actor, cursor.into()));
        }
    }
    Ok((code, value))
}
fn quantile(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    if v.is_empty() {
        return 0.;
    }
    v[((v.len() - 1) as f64 * p).ceil() as usize]
}
/// Short load probe against the current dataset: no reseed and no correctness checks, so a
/// fix can be checked in under a minute. Its mutations persist until a benchmark run reseeds.
fn run_probe(
    args: &[String],
    runtime: &tokio::runtime::Runtime,
    client: reqwest::Client,
    base: String,
    mult: f64,
    multiplier: f64,
) -> Result<(), AnyError> {
    let seconds = args
        .windows(2)
        .find(|a| a[0] == "--seconds")
        .map(|a| a[1].parse::<f64>())
        .transpose()?
        .unwrap_or(30.);
    if !seconds.is_finite() || seconds <= 0. {
        return Err("--seconds must be finite and positive".into());
    }
    let r = Arc::new(resources()?);
    runtime.block_on(require_current_credentials(&client, &base, &r))?;
    let (samples, _ignored) = std::sync::mpsc::channel();
    runtime.block_on(run_trace(
        "probe", 0, mult, multiplier, 5., seconds, 5., client, base, r, samples,
    ))?;
    let benchmark: Value = serde_json::from_slice(&fs::read("/results/benchmark-probe-0.json")?)?;
    super::evaluation::export_service_series(&benchmark, "/results/services-probe-0.jsonl")?;
    let cpu = service_cpu("/results/services-probe-0.jsonl")?;
    let mut total = 0;
    let mut errors = 0;
    let mut statuses = std::collections::BTreeMap::<String, u64>::new();
    println!(
        "{:<13}{:>8}{:>8}{:>9}{:>9}{:>10}  statuses",
        "endpoint", "offered", "err%", "p50", "p95", "succ_p95"
    );
    for (op, e) in benchmark["endpoints"].as_object().ok_or("endpoints")? {
        let offered = e["offered"].as_u64().unwrap_or(0);
        let failed = e["errors"].as_u64().unwrap_or(0);
        total += offered;
        errors += failed;
        for (code, n) in e["status_counts"].as_object().into_iter().flatten() {
            *statuses.entry(code.clone()).or_default() += n.as_u64().unwrap_or(0);
        }
        let ms = |k: &str| e[k].as_f64().map_or("-".into(), |v| format!("{v:.0}"));
        println!(
            "{op:<13}{offered:>8}{:>8.1}{:>9}{:>9}{:>10}  {}",
            100. * failed as f64 / offered.max(1) as f64,
            ms("p50_ms"),
            ms("p95_ms"),
            ms("successful_p95_ms"),
            e["status_counts"]
        );
    }
    println!(
        "probe {seconds:.0}s at {:.2}x laptop rates: {total} requests, {:.1}% errors, statuses {}",
        mult * multiplier,
        100. * errors as f64 / total.max(1) as f64,
        json!(statuses)
    );
    println!("{:<10}{:>7}{:>12}", "service", "cores", "throttled%");
    for (name, v) in cpu.as_object().ok_or("cpu")? {
        println!(
            "{name:<10}{:>7.2}{:>12.0}",
            v["cores"].as_f64().unwrap_or(0.),
            100. * v["throttled_fraction"].as_f64().unwrap_or(0.)
        );
    }
    fs::write(
        "/results/probe-summary.json",
        serde_json::to_vec_pretty(
            &json!({"seconds":seconds,"multiplier":mult*multiplier,"requests":total,"errors":errors,"statuses":statuses,"service_cpu":cpu}),
        )?,
    )?;
    Ok(())
}
/// CPU cores used and fraction of CFS periods throttled per service over a services series.
fn service_cpu(path: &str) -> Result<Value, AnyError> {
    let stat = |text: &str, key: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(key)?.trim().parse::<f64>().ok())
    };
    let mut first = std::collections::BTreeMap::<String, (f64, f64, f64, f64)>::new();
    let mut last = first.clone();
    for line in fs::read_to_string(path)?.lines() {
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(at) = record["at"]
            .as_str()
            .and_then(|t| t.parse::<chrono::DateTime<chrono::Utc>>().ok())
        else {
            continue;
        };
        let t = at.timestamp_micros() as f64 / 1e6;
        for (name, service) in record["services"].as_object().into_iter().flatten() {
            let Some(text) = service["cpu"].as_str().or(service["cgroup"].as_str()) else {
                continue;
            };
            let (Some(usage), Some(periods), Some(throttled)) = (
                stat(text, "usage_usec"),
                stat(text, "nr_periods"),
                stat(text, "nr_throttled"),
            ) else {
                continue;
            };
            first
                .entry(name.clone())
                .or_insert((t, usage, periods, throttled));
            last.insert(name.clone(), (t, usage, periods, throttled));
        }
    }
    let mut out = serde_json::Map::new();
    for (name, (t0, u0, p0, h0)) in first {
        let (t1, u1, p1, h1) = last[&name];
        if t1 > t0 {
            out.insert(
                name,
                json!({"cores":(u1-u0)/1e6/(t1-t0),"throttled_fraction":if p1>p0{(h1-h0)/(p1-p0)}else{0.}}),
            );
        }
    }
    Ok(Value::Object(out))
}
/// Wall-clock seconds per benchmark phase, printed as each finishes and kept per run.
struct Phases {
    path: String,
    started: Instant,
    last: Instant,
    done: Vec<(&'static str, f64)>,
}
impl Phases {
    fn start(path: String) -> Self {
        let now = Instant::now();
        Self {
            path,
            started: now,
            last: now,
            done: vec![],
        }
    }
    fn mark(&mut self, phase: &'static str) -> Result<(), AnyError> {
        let seconds = self.last.elapsed().as_secs_f64();
        self.last = Instant::now();
        self.done.push((phase, seconds));
        let total = self.started.elapsed().as_secs_f64();
        eprintln!("phase {phase}: {seconds:.0}s (run total {total:.0}s)");
        let phases: serde_json::Map<_, _> = self
            .done
            .iter()
            .map(|(p, s)| (p.to_string(), json!(s)))
            .collect();
        fs::write(
            &self.path,
            serde_json::to_vec_pretty(&json!({"seconds":phases,"total_seconds":total}))?,
        )?;
        Ok(())
    }
}
/// A benchmark profile: which fixture it seeds, its trace timing and its rate multiplier.
/// `full` profiles follow the SPEC section 26 protocol; quick profiles are hill-climbing
/// iterations with shorter windows and a lighter pre-reset check, labelled as such.
pub(crate) struct Profile {
    pub fixture: &'static str,
    pub warm: f64,
    pub measure: f64,
    pub drain: f64,
    pub mult: f64,
    pub full: bool,
}
pub(crate) fn profile_spec(profile: &str) -> Result<Profile, AnyError> {
    let (fixture, warm, measure, drain, mult, full) = match profile {
        "smoke" => ("smoke", 30., 60., 30., 0.1, true),
        "laptop" => ("laptop", 120., 300., 60., 1., true),
        "laptop-v4" => ("laptop-v4", 120., 300., 60., 1., true),
        "laptop-v4-quick" => ("laptop-v4", 30., 120., 30., 1., false),
        _ => return Err("profile must be smoke, laptop, laptop-v4 or laptop-v4-quick".into()),
    };
    Ok(Profile {
        fixture,
        warm,
        measure,
        drain,
        mult,
        full,
    })
}
pub fn run(args: &[String]) -> Result<(), AnyError> {
    let run_indices = selected_run_indices(args)?;
    if let Some(pos) = args.iter().position(|a| a == "--sweep") {
        return sweep(args, pos);
    }

    let profile = args
        .windows(2)
        .find(|a| a[0] == "--profile")
        .map(|a| a[1].as_str())
        .unwrap_or("laptop");
    let Profile {
        fixture,
        warm,
        measure,
        drain,
        mult,
        full,
    } = profile_spec(profile)?;
    let run_indices = profile_run_indices(args, full, run_indices);
    let multiplier = args
        .windows(2)
        .find(|a| a[0] == "--multiplier")
        .map(|a| a[1].parse::<f64>())
        .transpose()?
        .unwrap_or(1.);
    if !multiplier.is_finite() || multiplier <= 0. {
        return Err("multiplier must finite and positive".into());
    }
    let cert = reqwest::Certificate::from_pem(&fs::read("/secrets/ca.crt")?)?;
    let client = reqwest::Client::builder()
        .add_root_certificate(cert)
        .timeout(Duration::from_secs(5))
        .build()?;
    let base = std::env::var("API_BASE_URL").unwrap_or_else(|_| "https://api:8443".into());
    fs::create_dir_all("/results")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let probe = args.iter().any(|a| a == "--probe");
    super::preflight::run(profile, &runtime, &client, &base, !probe)?;
    if args.iter().any(|a| a == "--preflight-only") {
        println!("preflight passed for profile {profile}; see /results/preflight-{profile}.json");
        return Ok(());
    }
    if probe {
        return run_probe(args, &runtime, client, base, mult, multiplier);
    }
    let mut run_results = vec![];
    for &run in &run_indices {
        let mut phases = Phases::start(format!("/results/phases-{profile}-{run}.json"));
        super::fixture::reset_seed_with(fixture, full)?;
        phases.mark("reseed")?;
        let r = Arc::new(resources()?);
        runtime.block_on(require_current_credentials(&client, &base, &r))?;
        crate::admin::manifest(&format!("/results/manifest-{profile}-{run}.json"))?;
        fs::copy(
            "/results/fixture.json",
            format!("/results/fixture-{profile}-{run}.json"),
        )?;
        let sampler =
            super::sampler::Sampler::start(format!("/results/freshness-{profile}-{run}.jsonl"))?;
        let samples_sender = sampler.sender();
        let monitor =
            super::evaluation::Monitor::start(format!("/results/resources-{profile}-{run}.jsonl"))?;
        runtime.block_on(run_trace(
            profile,
            run,
            mult,
            multiplier,
            warm,
            measure,
            drain,
            client.clone(),
            base.clone(),
            r.clone(),
            samples_sender,
        ))?;
        phases.mark("trace")?;

        let series = monitor.finish()?;
        crate::admin::manifest(&format!("/results/manifest-after-{profile}-{run}.json"))?;
        let freshness = sampler.finish()?;
        let mut benchmark: Value = serde_json::from_slice(&fs::read(format!(
            "/results/benchmark-{profile}-{run}.json"
        ))?)?;
        benchmark["protocol"] = json!({"run_indices":[run],"trace_seeds":[100+run],"complete_three_seed_protocol":false,"full_protocol_profile":full,"scope":if full {"This indexed run alone; protocol completion is declared only by the completed summary."} else {"Quick hill-climbing profile: shortened windows and drain-only pre-reset check; not the SPEC section 26 protocol."}});
        fs::write(
            format!("/results/benchmark-{profile}-{run}.json"),
            serde_json::to_vec_pretty(&benchmark)?,
        )?;
        let service_evidence = super::evaluation::export_service_series(
            &benchmark,
            &format!("/results/services-{profile}-{run}.jsonl"),
        )?;
        let mut gates = super::evaluation::evaluate(&benchmark, &freshness, &series);
        gates["service_evidence"] = service_evidence;
        fs::write(
            format!("/results/gates-{profile}-{run}.json"),
            serde_json::to_vec_pretty(&gates)?,
        )?;
        run_results.push(json!({"benchmark":benchmark,"gates":gates}));
        fs::write(
            format!("/results/freshness-{profile}-{run}.json"),
            serde_json::to_vec_pretty(&freshness)?,
        )?;
        super::oracle::verify(true)?;
        phases.mark("oracle")?;
        let history_result = super::history::verify(
            &format!("/results/fixture-{profile}-{run}.json"),
            &format!("/results/history-{profile}-{run}.jsonl"),
        )?;
        fs::write(
            format!("/results/history-oracle-{profile}-{run}.json"),
            serde_json::to_vec_pretty(&history_result)?,
        )?;
        let live = super::history::verify_live(
            &format!("/results/fixture-{profile}-{run}.json"),
            &format!("/results/history-{profile}-{run}.jsonl"),
        )?;
        fs::write(
            format!("/results/live-history-{profile}-{run}.json"),
            serde_json::to_vec_pretty(&live)?,
        )?;
        fs::copy(
            "/results/oracle.json",
            format!("/results/oracle-{profile}-{run}.json"),
        )?;
        phases.mark("history")?;
    }
    let mut summary = super::evaluation::summarize(&run_results);
    summary["protocol"] = json!({"run_indices":run_indices,"trace_seeds":run_indices.iter().map(|i|100+i).collect::<Vec<_>>(),"complete_three_seed_protocol":run_indices == vec![0,1,2],"scope":"Completed indexed runs in this invocation; a single-run replay is not a complete three-seed protocol."});
    fs::write(
        format!("/results/summary-{profile}.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    Ok(())
}

async fn run_trace(
    profile: &str,
    run: u128,
    mult: f64,
    multiplier: f64,
    warm: f64,
    measure: f64,
    drain: f64,
    client: reqwest::Client,
    base: String,
    r: Arc<Resources>,
    samples_sender: std::sync::mpsc::Sender<Option<super::sampler::Sample>>,
) -> Result<(), AnyError> {
    let requests = trace(100 + run, mult * multiplier, warm + measure, &r);
    let trace_bytes = serde_json::to_vec(&requests)?;
    use sha2::{Digest, Sha256};
    let hash = format!("{:x}", Sha256::digest(&trace_bytes));
    fs::write(format!("/results/trace-{profile}-{run}.json"), trace_bytes)?;
    let cursors = Arc::new(Mutex::new(vec![]));
    let roots = Arc::new(Mutex::new(r.roots.clone()));
    let output = Arc::new(Mutex::new(
        fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(format!("/results/history-{profile}-{run}.jsonl"))?,
    ));
    let stats = Arc::new(Mutex::new(Vec::<Observation>::new()));
    let health = Arc::new(TraceHealth::default());
    let run_started_at = chrono::Utc::now();
    let start = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for q in requests {
        let arrival = start + Duration::from_secs_f64(q.at);
        tokio::time::sleep_until(arrival.into()).await;
        if let Some(reason) = health.abort_reason() {
            return Err(reason.into());
        }
        let delay = Instant::now()
            .saturating_duration_since(arrival)
            .as_secs_f64()
            * 1000.;
        let client = client.clone();
        let base = base.clone();
        let r = r.clone();
        let cursors = cursors.clone();
        let roots = roots.clone();
        let output = output.clone();
        let stats = stats.clone();
        let measured = q.at >= warm;
        let samples_sender = samples_sender.clone();
        let health = health.clone();
        tasks.spawn(async move {
            let began = Instant::now();
            let utc = chrono::Utc::now();
            let result = execute(&client, &base, &r, &q, &cursors, &roots).await;
            health.observe(&q.op, &result);
            let (status, response, error) = match result {
                Ok((s, v)) => (s, v, None),
                Err(e) => (0, Value::Null, Some(e.to_string())),
            };
            if measured && (q.op == "post" || q.op == "like" || (q.op=="follow"&&q.active)) && (200..300).contains(&status) {
                let identity = &response["_owner_commit_identity"];
                let _ = samples_sender.send(Some(super::sampler::Sample {
                    identity:identity.clone(),operation:q.op.clone(),
                    cohort:json!({"method":"originating offered-arrival cohort; slow completions during drain retained","scheduled_seconds":q.at,"offered_at":run_started_at+chrono::Duration::microseconds((q.at*1_000_000.)as i64),"measurement_start_seconds":warm,"measurement_end_seconds":warm+measure,"trace_seed":100+run,"request_key":q.key}),
                }));
            }
            let viewer_followees=r.viewer_degrees[q.actor];
            let author_followers=r.author_degrees.get(&r.posts[q.post].0).copied().unwrap_or(0);
            let owner_shard=r.owner_shards[q.actor];let post_id=r.posts[q.post].1;
            let mut o = Observation {
                viewer_followees,author_followers,owner_shard,post_id,
                request: q,
                phase: if measured { "measure" } else { "warm" }.into(),
                schedule_delay_ms: delay,
                latency_ms: delay + began.elapsed().as_secs_f64() * 1000.,
                status,
                error,
                partial: response["partial"].as_bool().unwrap_or(false),
                response,
                start_utc: utc.to_rfc3339(),
                end_utc: chrono::Utc::now().to_rfc3339(),
            };
            let _ = writeln!(
                output.lock().unwrap(),
                "{}",
                serde_json::to_string(&o).unwrap()
            );
            if measured {
                let count = o.response["items"].as_array().map(Vec::len);
                let intent = o.response["_intent_latency_ms"].clone();
                o.response = json!({
                "items_count":count,"intent_latency_ms":intent,"candidates_examined":o.response["candidates_examined"]}
                );
                stats.lock().unwrap().push(o)
            }
        });
        while let Some(res) = tasks.try_join_next() {
            res?;
        }
    }
    while let Some(res) = tasks.join_next().await {
        res?;
    }
    if let Some(reason) = health.abort_reason() {
        return Err(reason.into());
    }
    tokio::time::sleep(Duration::from_secs_f64(drain)).await;
    let samples = stats.lock().unwrap();
    let mut endpoints = serde_json::Map::new();
    for op in [
        "home",
        "continuation",
        "post",
        "like",
        "follow",
        "block",
        "comment",
        "delete",
        "direct",
        "timeline",
    ] {
        let values: Vec<_> = samples.iter().filter(|o| o.request.op == op).collect();
        let mut lat: Vec<_> = values.iter().map(|o| o.latency_ms).collect();
        let errors = values
            .iter()
            .filter(|o| !(200..300).contains(&o.status))
            .count();
        let partial = values.iter().filter(|o| o.partial).count();
        let mut successful: Vec<_> = values
            .iter()
            .filter(|o| (200..300).contains(&o.status))
            .map(|o| o.latency_ms)
            .collect();
        let mut full: Vec<_> = values
            .iter()
            .filter(|o| {
                o.status == 200 && !o.partial && o.response["items_count"].as_u64().is_some()
            })
            .map(|o| o.latency_ms)
            .collect();
        let mut status_counts = std::collections::BTreeMap::<String, usize>::new();
        for o in &values {
            *status_counts.entry(o.status.to_string()).or_default() += 1;
        }
        endpoints.insert(op.into(),json!({
"status_counts":status_counts,"offered":values.len(),"offered_per_second":values.len()as f64/measure,"completed_per_second":values.iter().filter(|o|o.status>0).count()as f64/measure,"timeouts":values.iter().filter(|o|o.error.as_ref().is_some_and(|e|e.contains("timed out")||e.contains("timeout"))).count(),"cursor_resets":values.iter().filter(|o|o.status==409).count(),"unavailable_continuations":values.iter().filter(|o|o.error.as_ref().is_some_and(|e|e.contains("no completed first-page cursor"))).count(),"completed":values.iter().filter(|o|o.status>0).count(),"errors":errors,"partials":partial,"p50_ms":if lat.is_empty(){None}else{Some(quantile(&mut lat,0.5))},"p95_ms":if lat.is_empty(){None}else{Some(quantile(&mut lat,0.95))},"p99_ms":if lat.is_empty(){None}else{Some(quantile(&mut lat,0.99))},"p999_ms":if lat.is_empty(){None}else{Some(quantile(&mut lat,0.999))},"successful_p95_ms":if successful.is_empty(){None}else{Some(quantile(&mut successful,0.95))},"full_page_p95_ms":if full.is_empty(){None}else{Some(quantile(&mut full,0.95))},"full_page_raw_latency_ms":full,"raw_latency_ms":lat}
));
    }
    let mut cohorts = serde_json::Map::new();
    for (label, kind, lower, upper) in [
        ("viewer_0_50", 0, 0, 50),
        ("viewer_51_500", 0, 51, 500),
        ("viewer_501_5000", 0, 501, 5000),
        ("author_lt1k", 1, 0, 999),
        ("author_1k_10k", 1, 1000, 9999),
        ("author_10k_100k", 1, 10000, 100000),
        ("author_gt100k", 1, 100001, usize::MAX),
    ] {
        let rows: Vec<_> = samples
            .iter()
            .filter(|o| {
                let n = if kind == 0 {
                    o.viewer_followees
                } else {
                    o.author_followers
                };
                n >= lower && n <= upper
            })
            .collect();
        let mut lat: Vec<_> = rows.iter().map(|o| o.latency_ms).collect();
        cohorts.insert(label.into(),json!({"attempts":rows.len(),"p95_ms":if lat.is_empty(){None}else{Some(quantile(&mut lat,0.95))},"errors":rows.iter().filter(|o|!(200..300).contains(&o.status)).count()}));
    }
    let mut shard_tails = vec![];
    for shard in 0..4 {
        let mut lat: Vec<_> = samples
            .iter()
            .filter(|o| o.owner_shard == shard)
            .map(|o| o.latency_ms)
            .collect();
        shard_tails.push(json!({"actor_owner_shard":shard,"p99_ms":if lat.is_empty(){None}else{Some(quantile(&mut lat,0.99))}}));
    }
    let expected_samples = samples
        .iter()
        .filter(|o| {
            (200..300).contains(&o.status)
                && (o.request.op == "post"
                    || o.request.op == "like"
                    || (o.request.op == "follow" && o.request.active))
        })
        .count();
    let expected_post_samples = samples
        .iter()
        .filter(|o| (200..300).contains(&o.status) && o.request.op == "post")
        .count();
    let mut hotposts = std::collections::HashMap::<Uuid, (usize, Vec<f64>)>::new();
    for observation in samples.iter().filter(|o| o.request.op == "like") {
        let value = hotposts.entry(observation.post_id).or_default();
        value.0 += 1;
        value.1.push(observation.latency_ms);
    }
    let mut hotposts: Vec<_> = hotposts.into_iter().collect();
    hotposts.sort_by_key(|(post, (count, _))| (std::cmp::Reverse(*count), *post));
    let hottest = hotposts.first_mut().map(
        |(post, (count, lat))| json!({"post_id":post,"attempts":count,"p99_ms":quantile(lat,0.99)}),
    );
    let candidate_amplification = candidate_amplification(samples.iter().map(|o| {
        (
            o.request.op.as_str(),
            o.status,
            o.error.is_some(),
            &o.response,
        )
    }));
    let intent_latencies: Vec<_> = samples
        .iter()
        .filter_map(|o| o.response["intent_latency_ms"].as_f64())
        .collect();
    let result = json!({
    "expected_freshness_samples":expected_samples,"expected_post_visibility_samples":expected_post_samples,"freshness_cohort":"originating offered arrivals in measurement window; drain completions remain in population","run_started_at":run_started_at,"measurement_started_at":run_started_at+chrono::Duration::milliseconds((warm*1000.)as i64),"measurement_ended_at":run_started_at+chrono::Duration::milliseconds(((warm+measure)*1000.)as i64),"hottest_observed_like_post":hottest,"cohorts":cohorts,"shard_tails":shard_tails,"candidate_amplification":candidate_amplification,"comment_intent_raw_latency_ms":intent_latencies,"profile":profile,"run":run,"trace_seed":100+run,"trace_hash":hash,"multiplier":mult*multiplier,"warm_seconds":warm,"measure_seconds":measure,"drain_seconds":drain,"endpoints":endpoints,"max_schedule_delay_ms":samples.iter().map(|o|o.schedule_delay_ms).fold(0.,f64::max),"generator_cpu":fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok(),"generator_memory_peak":fs::read_to_string("/sys/fs/cgroup/memory.peak").ok(),"capacity_valid":false,"acceptance_pending":["verified standard M1 VM allocation and host swap/pressure","independent actual run gate audit"]}
    );
    fs::write(
        format!("/results/benchmark-{profile}-{run}.json"),
        serde_json::to_vec_pretty(&result)?,
    )?;
    println!("recorded benchmark run {run}; capacity validity pending acceptance checks");
    Ok::<(), AnyError>(())
}

fn sweep(args: &[String], position: usize) -> Result<(), AnyError> {
    let text = args
        .get(position + 1)
        .ok_or("--sweep requires comma-separated positive multipliers")?;
    let mut loads = text
        .split(',')
        .map(str::parse::<f64>)
        .collect::<Result<Vec<_>, _>>()?;
    if loads.is_empty() || loads.iter().any(|m| !m.is_finite() || *m <= 0.) {
        return Err("sweep multipliers must finite positive values".into());
    }
    let mut rng = Pcg64::new(4242);
    for i in (1..loads.len()).rev() {
        let j = rng.next() as usize % (i + 1);
        loads.swap(i, j);
    }
    let profile = args
        .windows(2)
        .find(|a| a[0] == "--profile")
        .map(|a| a[1].clone())
        .unwrap_or("laptop".into());
    let mut base = vec![];
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--sweep" || args[i] == "--multiplier" {
            i += 2;
        } else {
            base.push(args[i].clone());
            i += 1;
        }
    }
    let root = format!(
        "/results/sweep-{profile}-{}",
        chrono::Utc::now().format("%Y%m%dT%H%M%SZ")
    );
    fs::create_dir_all(&root)?;
    let mut outcomes = vec![];
    for (order, multiplier) in loads.iter().enumerate() {
        let mut next = base.clone();
        next.extend(["--multiplier".into(), multiplier.to_string()]);
        run(&next)?;
        let destination = format!("{root}/{order}-multiplier-{multiplier}");
        fs::create_dir_all(&destination)?;
        for entry in fs::read_dir("/results")? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type()?.is_file() && name.contains(&format!("-{profile}")) {
                fs::copy(entry.path(), format!("{destination}/{name}"))?;
            }
        }
        let mut pass = true;
        for run in 0..3 {
            let g: Value =
                serde_json::from_slice(&fs::read(format!("/results/gates-{profile}-{run}.json"))?)?;
            pass &= g["gates"]["all_observed_gates_pass"] == true;
        }
        outcomes.push(json!({"order":order,"multiplier":multiplier,"all_three_observed_gates_pass":pass,"bundle":destination}));
    }
    let max = outcomes
        .iter()
        .filter(|o| o["all_three_observed_gates_pass"] == true)
        .filter_map(|o| o["multiplier"].as_f64())
        .max_by(f64::total_cmp);
    fs::write(
        format!("{root}/sweep.json"),
        serde_json::to_vec_pretty(
            &json!({"profile":profile,"shuffle_seed":4242,"load_order":loads,"runs":outcomes,"maximum_observed_stable_multiplier":max,"capacity_valid":false,"scope":"fixed deployment load sweep; comparison of implementation variants requires separate frozen runs with randomized variant order"}),
        )?,
    )?;
    Ok(())
}

fn candidate_amplification<'a>(
    rows: impl Iterator<Item = (&'a str, u16, bool, &'a Value)>,
) -> Value {
    let (mut successful, mut excluded, mut malformed) = (0usize, 0usize, 0usize);
    let (mut examined, mut returned) = (0u64, 0u64);
    for (op, status, error, response) in rows {
        if !matches!(op, "home" | "continuation") {
            continue;
        }
        if status != 200 || error {
            excluded += 1;
            continue;
        }
        successful += 1;
        match (
            response["candidates_examined"].as_u64(),
            response["items_count"].as_u64(),
        ) {
            (Some(c), Some(r)) => match (examined.checked_add(c), returned.checked_add(r)) {
                (Some(c), Some(r)) => {
                    examined = c;
                    returned = r;
                }
                _ => malformed += 1,
            },
            _ => malformed += 1,
        }
    }
    let available = successful > 0 && malformed == 0;
    json!({"available":available,"successful_home_feed_pages":successful,"excluded_failed_home_feed_attempts":excluded,"malformed_successful_pages":malformed,"examined":available.then_some(examined),"returned":available.then_some(returned),"candidates_per_returned_item":if available && returned>0 {Some(examined as f64/returned as f64)}else{None},"scope":"Measured offered-arrival cohort; successful HTTP200 home and continuation feed pages, including partial pages. Logical consumed candidates, not physical SQL rows fetched. Numerator and denominator use identical pages; failures excluded and missing/malformed metadata invalidates aggregate."})
}
#[cfg(test)]
mod candidate_tests {
    use super::*;
    #[test]
    fn mixed_timeline_and_failed_feed_cannot_dilute_home_ratio() {
        let feed = json!({"candidates_examined":8,"items_count":4});
        let timeline = json!({"items_count":100});
        let rows = vec![
            ("home", 200, false, &feed),
            ("continuation", 200, false, &feed),
            ("timeline", 200, false, &timeline),
            ("home", 503, false, &timeline),
        ];
        let metric = candidate_amplification(rows.into_iter());
        assert_eq!(metric["examined"], 16);
        assert_eq!(metric["returned"], 8);
        assert_eq!(metric["candidates_per_returned_item"], 2.0);
        let metric = candidate_amplification(vec![("home", 200, false, &timeline)].into_iter());
        assert_eq!(metric["available"], false);
        assert!(metric["examined"].is_null());
    }
}

/// Quick profiles are single-seed iterations; only full profiles default to the
/// three-seed protocol. An explicit --run-index still selects one seed.
fn profile_run_indices(args: &[String], full: bool, selected: Vec<u128>) -> Vec<u128> {
    if !full && !args.iter().any(|a| a == "--run-index") {
        vec![0]
    } else {
        selected
    }
}
fn selected_run_indices(args: &[String]) -> Result<Vec<u128>, AnyError> {
    let flags: Vec<_> = args
        .iter()
        .enumerate()
        .filter(|(_, a)| a.starts_with("--run-index"))
        .collect();
    if flags.is_empty() {
        return Ok(vec![0, 1, 2]);
    }
    if flags.len() != 1 {
        return Err("--run-index must occur exactly once".into());
    }
    let (index, flag) = flags[0];
    if flag.as_str() != "--run-index" {
        return Err("use --run-index followed by 0, 1 or 2".into());
    }
    if args.iter().any(|a| a == "--sweep") {
        return Err("--run-index cannot be combined with --sweep".into());
    }
    let run = match args.get(index + 1).map(String::as_str) {
        Some("0") => 0,
        Some("1") => 1,
        Some("2") => 2,
        _ => return Err("--run-index requires exactly 0, 1 or 2".into()),
    };
    if args.get(index + 2).is_some_and(|a| !a.starts_with("--")) {
        return Err("unexpected argument after --run-index value".into());
    }
    Ok(vec![run])
}
#[cfg(test)]
mod trace_health_tests {
    use super::*;
    fn status(code: u16) -> Result<(u16, Value), AnyError> {
        Ok((code, json!({"error":{"code":"X"}})))
    }
    #[test]
    fn one_unauthorized_response_aborts() {
        let h = TraceHealth::default();
        h.observe("home", &status(200));
        assert!(h.abort_reason().is_none());
        h.observe("home", &status(401));
        assert!(h.abort_reason().unwrap().contains("credential"));
    }
    #[test]
    fn overload_and_server_errors_never_abort() {
        let h = TraceHealth::default();
        for code in [429, 503, 504] {
            for _ in 0..500 {
                h.observe("home", &status(code));
            }
        }
        h.observe(
            "home",
            &Err("no completed first-page cursor available".into()),
        );
        assert!(h.abort_reason().is_none());
    }
    #[test]
    fn request_errors_abort_only_after_quarter_of_first_hundred() {
        let h = TraceHealth::default();
        for _ in 0..24 {
            h.observe("like", &status(400));
        }
        assert!(h.abort_reason().is_none());
        for _ in 0..75 {
            h.observe("home", &status(200));
        }
        assert!(h.abort_reason().is_none());
        h.observe("post", &status(403));
        assert!(h.abort_reason().unwrap().contains("25 of 100"));
    }
}
#[cfg(test)]
mod run_index_tests {
    use super::*;
    #[test]
    fn quick_profiles_default_to_one_seed_and_full_to_three() {
        let args = |s: &str| s.split_whitespace().map(str::to_owned).collect::<Vec<_>>();
        let pick = |s: &str| {
            let a = args(s);
            let full = profile_spec(&a[2]).unwrap().full;
            profile_run_indices(&a, full, selected_run_indices(&a).unwrap())
        };
        assert_eq!(pick("run --profile laptop-v4-quick"), vec![0]);
        assert_eq!(pick("run --profile laptop-v4-quick --run-index 2"), vec![2]);
        assert_eq!(pick("run --profile laptop-v4"), vec![0, 1, 2]);
        assert_eq!(pick("run --profile laptop-v4 --run-index 1"), vec![1]);
    }
    #[test]
    fn explicit_replay_and_invalid_flags_before_reset() {
        let args = |s: &str| s.split_whitespace().map(str::to_owned).collect::<Vec<_>>();
        assert_eq!(
            selected_run_indices(&args("run --profile smoke")).unwrap(),
            vec![0, 1, 2]
        );
        assert_eq!(
            selected_run_indices(&args("run --run-index 0")).unwrap(),
            vec![0]
        );
        assert_eq!(
            selected_run_indices(&args("run --run-index 2")).unwrap(),
            vec![2]
        );
        for invalid in [
            "--run-index",
            "--run-index --profile smoke",
            "--run-index 3",
            "--run-index 0 1",
            "--run-index +1",
            "--run-index=1",
            "--run-index 0 --run-index 1",
            "--run-index 0 --sweep 1,2",
        ] {
            assert!(selected_run_indices(&args(invalid)).is_err(), "{invalid}");
        }
    }
}
