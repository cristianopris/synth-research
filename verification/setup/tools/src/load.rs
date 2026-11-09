//! A load run: the open-loop trace through the driver, with freshness probes and canaries in
//! the measurement window, then a quiet phase (outcome lookups and exact reads) after the
//! drain. Everything is recorded in the history for the checker; latency, errors and
//! generator health are summarised here.
use crate::client::{Driver, History};
use crate::data::Dataset;
use crate::trace::{Req, Resources};
use crate::util::{Clock, Pcg64, Res, arg, flag, own_cgroup_cpu, precise_timers, quantile, secret_seed, sleep_until_precise};
use serde_json::{Value, json};
use std::{collections::{BTreeMap, HashSet}, sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}}, time::{Duration, Instant}};
use uuid::Uuid;

pub struct Ctx {
    pub d: Driver,
    pub ds: Dataset,
    pub r: Resources,
    pub cursors: Mutex<Vec<(usize, String)>>,
    pub roots: Mutex<Vec<(Uuid, Uuid, Uuid)>>,
    pub stats: Mutex<Vec<Stat>>,
    pub live: Mutex<Vec<(f64, String, f64, bool)>>,
    pub skipped: AtomicUsize,
    pub driver_errors: AtomicUsize,
    pub completed: AtomicUsize,
    pub stop: AtomicBool,
    pub followers: Vec<Vec<u32>>,
}

#[derive(Clone)]
pub struct Stat {
    pub op: &'static str,
    pub outcome: String,
    pub latency: f64,
    pub lag: f64,
    pub sch: f64,
    pub full_page: bool,
    pub degraded: bool,
}

impl Ctx {
    pub fn uid(&self, users_ix: usize) -> Uuid {
        self.ds.users[self.r.users[users_ix] as usize].id
    }
}

pub fn pref(a: Uuid, p: Uuid) -> Value {
    json!({"author_id": a, "post_id": p})
}

/// One trace request, as the action it stands for.
async fn exec(c: &Ctx, d: &Driver, q: &Req, sch: f64, measured: bool) {
    let actor = c.uid(q.actor);
    let (author, post) = c.r.posts[q.post];
    let tags = if measured { json!({"m": 1, "op": q.op}) } else { json!({"op": q.op}) };
    let key = Some(q.key);
    let mut user = actor;
    let (action, args, key) = match q.op {
        "home" => ("read_feed", json!({}), None),
        "continuation" => {
            let Some((viewer, cursor)) = c.cursors.lock().unwrap().pop() else {
                c.skipped.fetch_add(1, Ordering::Relaxed);
                return;
            };
            user = c.uid(viewer);
            ("read_feed", json!({"cursor": cursor}), None)
        }
        "post" => ("create_post", json!({"text": "p".repeat(280), "media": null}), key),
        "like" => (if q.active { "like" } else { "unlike" }, json!({"post": pref(author, post)}), key),
        "follow" => (if q.active { "follow" } else { "unfollow" }, json!({"target": c.uid(q.target)}), key),
        "block" => (if q.active { "block" } else { "unblock" }, json!({"target": c.uid(q.target)}), key),
        "comment" => {
            let root = if q.target % 5 == 0 { c.roots.lock().unwrap().last().copied() } else { None };
            match root {
                Some((a, p, root)) => (
                    "reply",
                    json!({"post": pref(a, p), "parent": {"comment_id": root, "top_comment_id": root}, "text": "benchmark reply"}),
                    key,
                ),
                None => ("comment", json!({"post": pref(author, post), "text": "benchmark root"}), key),
            }
        }
        "delete" => ("delete_post", json!({"post": pref(author, post)}), key),
        "direct" => ("read_post", json!({"post": pref(author, post)}), None),
        "timeline" => ("read_author_posts", json!({"author_id": author}), None),
        _ => return,
    };
    let done = d.act_trace(Some(user), action, args, key, sch, tags).await;
    let o = done.outcome.clone();
    if o.starts_with("driver_") {
        c.driver_errors.fetch_add(1, Ordering::Relaxed);
    }
    c.completed.fetch_add(1, Ordering::Relaxed);
    if o == "ok" {
        if q.op == "home" {
            if let Some(cur) = &done.next_cursor {
                c.cursors.lock().unwrap().push((q.actor, cur.clone()));
            }
        }
        if action == "comment" {
            if let Some(id) = done.comment_id {
                c.roots.lock().unwrap().push((author, post, id));
            }
        }
    }
    let latency = done.end - sch;
    let degraded = action == "read_feed" && done.degraded;
    let full_page = action == "read_feed" && o == "ok" && !degraded;
    c.live.lock().unwrap().push((done.end, q.op.to_owned(), latency, system_error(&o)));
    if measured {
        c.stats.lock().unwrap().push(Stat { op: q.op, outcome: o, latency, lag: done.start - sch, sch, full_page, degraded });
    }
}

pub fn system_error(o: &str) -> bool {
    !matches!(o, "ok" | "invalid" | "not_found" | "forbidden")
}

/// A second of the measurement in which the generator started some action this late is a
/// generator stall: latency there partly measures the harness.
const STALL_MS: f64 = 2.;

fn summarize(stats: &[Stat], measure: f64, m0: f64) -> Value {
    let mut endpoints = serde_json::Map::new();
    for (op, _) in crate::trace::OPERATIONS {
        let v: Vec<&Stat> = stats.iter().filter(|s| s.op == op).collect();
        let mut outcomes = BTreeMap::<String, usize>::new();
        for s in &v {
            *outcomes.entry(s.outcome.clone()).or_default() += 1;
        }
        let mut lat: Vec<f64> = v.iter().map(|s| s.latency).collect();
        let mut ok: Vec<f64> = v.iter().filter(|s| s.outcome == "ok").map(|s| s.latency).collect();
        let mut full: Vec<f64> = v.iter().filter(|s| s.full_page).map(|s| s.latency).collect();
        endpoints.insert(op.to_owned(), json!({
            "offered": v.len(), "per_second": v.len() as f64 / measure, "outcomes": outcomes,
            "system_errors": v.iter().filter(|s| system_error(&s.outcome)).count(),
            "degraded_pages": v.iter().filter(|s| s.degraded).count(),
            "p50_ms": quantile(&mut lat, 0.5), "p95_ms": quantile(&mut lat, 0.95), "p99_ms": quantile(&mut lat, 0.99),
            "p999_ms": quantile(&mut lat, 0.999), "max_ms": quantile(&mut lat, 1.0),
            "ok_p95_ms": quantile(&mut ok, 0.95), "full_page_p95_ms": quantile(&mut full, 0.95),
        }));
    }
    let total = stats.len();
    let errors = stats.iter().filter(|s| system_error(&s.outcome)).count();
    let pages: Vec<&Stat> = stats.iter().filter(|s| (s.op == "home" || s.op == "continuation") && s.outcome == "ok").collect();
    let degraded = pages.iter().filter(|s| s.degraded).count();
    let mut lag: Vec<f64> = stats.iter().map(|s| s.lag).collect();
    let mut feed_full: Vec<f64> = stats.iter().filter(|s| s.full_page).map(|s| s.latency).collect();
    let mut post_ok: Vec<f64> = stats.iter().filter(|s| s.op == "post" && s.outcome == "ok").map(|s| s.latency).collect();
    json!({
        "actions": total, "system_errors": errors, "system_error_rate": errors as f64 / total.max(1) as f64,
        "semantic_rejections": stats.iter().filter(|s| matches!(s.outcome.as_str(), "invalid" | "not_found" | "forbidden")).count(),
        "feed_pages_ok": pages.len(), "feed_pages_degraded": degraded, "degraded_rate": degraded as f64 / pages.len().max(1) as f64,
        "feed_full_page_p95_ms": quantile(&mut feed_full, 0.95), "post_ok_p95_ms": quantile(&mut post_ok, 0.95),
        "schedule_lag_ms": {"p50": quantile(&mut lag.clone(), 0.5), "p99": quantile(&mut lag.clone(), 0.99), "max": quantile(&mut lag, 1.0)},
        "generator": generator_health(stats, measure, m0),
        "endpoints": endpoints,
    })
}

/// Per second of the measurement: how late the generator started actions. Seconds with a
/// start later than `STALL_MS` are listed.
fn generator_health(stats: &[Stat], measure: f64, m0: f64) -> Value {
    let n = measure.ceil().max(1.) as usize;
    let mut max = vec![0f64; n];
    let mut count = vec![0usize; n];
    for s in stats {
        let i = (((s.sch - m0) / 1000.).floor().max(0.) as usize).min(n - 1);
        max[i] = max[i].max(s.lag);
        count[i] += 1;
    }
    let stalled: Vec<Value> = (0..n).filter(|&i| max[i] > STALL_MS).map(|i| json!({"second": i, "lag_max_ms": max[i], "actions": count[i]})).collect();
    json!({"seconds": n, "stall_threshold_ms": STALL_MS, "stalled_seconds": stalled.len(), "stalled_fraction": stalled.len() as f64 / n as f64, "stalls": stalled})
}

/// Prints live progress every 10 s: offered and completed rates, system errors, feed p95.
async fn progress(c: Arc<Ctx>, t0: f64) {
    let mut last = Instant::now();
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        if c.stop.load(Ordering::Relaxed) {
            return;
        }
        let window: Vec<_> = std::mem::take(&mut *c.live.lock().unwrap());
        let n = window.len();
        let errors = window.iter().filter(|x| x.3).count();
        let mut feed: Vec<f64> = window.iter().filter(|x| x.1 == "home" || x.1 == "continuation").map(|x| x.2).collect();
        let mut post: Vec<f64> = window.iter().filter(|x| x.1 == "post").map(|x| x.2).collect();
        println!(
            "live t={:.0}s completed/s={:.0} system_errors={:.2}% feed_p95={:.0}ms post_p95={:.0}ms driver_errors={} skipped_continuations={}",
            (c.d.clock.now() - t0) / 1000.,
            n as f64 / last.elapsed().as_secs_f64(),
            100. * errors as f64 / n.max(1) as f64,
            quantile(&mut feed, 0.95).unwrap_or(0.),
            quantile(&mut post, 0.95).unwrap_or(0.),
            c.driver_errors.load(Ordering::Relaxed),
            c.skipped.load(Ordering::Relaxed),
        );
        last = Instant::now();
    }
}

const DRIVER_ABORT: &str = "aborting: more than a quarter of actions failed inside the driver (configuration?)";

fn driver_failing(c: &Ctx) -> bool {
    let completed = c.completed.load(Ordering::Relaxed);
    if completed >= 200 && c.driver_errors.load(Ordering::Relaxed) * 4 > completed {
        c.stop.store(true, Ordering::Relaxed);
        return true;
    }
    false
}

/// Follows the schedule on a dedicated thread with precise sleeps, handing each action to the
/// runtime's workers.
async fn dispatch_thread(c: Arc<Ctx>, trace: Vec<Req>, base: Instant, t0: f64, warm: f64) -> Res<()> {
    let inflight = Arc::new(AtomicUsize::new(0));
    let dispatcher = {
        let (c, inflight, handle) = (c.clone(), inflight.clone(), tokio::runtime::Handle::current());
        std::thread::spawn(move || -> Result<(), String> {
            precise_timers();
            for q in trace {
                sleep_until_precise(base + Duration::from_secs_f64(q.at));
                if driver_failing(&c) {
                    return Err(DRIVER_ABORT.into());
                }
                let sch = t0 + q.at * 1000.;
                let measured = q.at >= warm;
                let (c, inflight) = (c.clone(), inflight.clone());
                inflight.fetch_add(1, Ordering::Relaxed);
                handle.spawn(async move {
                    exec(&c, &c.d, &q, sch, measured).await;
                    inflight.fetch_sub(1, Ordering::Relaxed);
                });
            }
            Ok(())
        })
    };
    while !dispatcher.is_finished() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    dispatcher.join().map_err(|_| "dispatcher panicked")??;
    while inflight.load(Ordering::Relaxed) > 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

/// Runs one share of the trace on the current (single-threaded) runtime, never parking: the
/// loop yields to the runtime, which polls for I/O on every yield, and starts each action
/// when its time comes. Uses its own HTTP client, so its connections live on this runtime.
async fn spin_part(c: Arc<Ctx>, part: Vec<Req>, base: Instant, t0: f64, warm: f64) -> Result<(), String> {
    let d = c.d.fresh().map_err(|e| e.to_string())?;
    let inflight = Arc::new(AtomicUsize::new(0));
    let mut next = part.into_iter().peekable();
    loop {
        let now = Instant::now();
        while let Some(q) = next.next_if(|q| base + Duration::from_secs_f64(q.at) <= now) {
            if driver_failing(&c) {
                return Err(DRIVER_ABORT.into());
            }
            let sch = t0 + q.at * 1000.;
            let measured = q.at >= warm;
            let (c, d, inflight) = (c.clone(), d.clone(), inflight.clone());
            inflight.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                exec(&c, &d, &q, sch, measured).await;
                inflight.fetch_sub(1, Ordering::Relaxed);
            });
        }
        if next.peek().is_none() && inflight.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}

pub fn run(args: &[String]) -> Res<()> {
    let threads: usize = arg(args, "--threads").unwrap_or("2").parse()?;
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build()?;
    rt.block_on(run_async(args))
}

async fn run_async(args: &[String]) -> Res<()> {
    let export = arg(args, "--export").unwrap_or("/export");
    let out = arg(args, "--out").unwrap_or("/out").to_owned();
    let label = arg(args, "--label").unwrap_or("load").to_owned();
    let url = std::env::var("DRIVER_URL").unwrap_or_else(|_| "http://driver:7700".into());
    let mult: f64 = arg(args, "--mult").unwrap_or("4").parse()?;
    let warm: f64 = arg(args, "--warm").unwrap_or("30").parse()?;
    let measure: f64 = arg(args, "--measure").unwrap_or("120").parse()?;
    let drain: f64 = arg(args, "--drain").unwrap_or("30").parse()?;
    let seed: u128 = arg(args, "--seed").unwrap_or("100").parse()?;
    let extras = !flag(args, "--no-extras");
    let quiet = !flag(args, "--no-quiet");
    let t_load = Instant::now();
    let ds = crate::data::load(export)?;
    let r = crate::trace::resources(&ds);
    let poisson = arg(args, "--arrivals").unwrap_or("fixed") == "poisson";
    let trace = crate::trace::trace(seed, mult, warm + measure, &r, poisson);
    let trace_hash = {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        for q in &trace {
            h.update(format!("{:.6}|{}|{}|{}|{}|{}|{}\n", q.at, q.op, q.actor, q.target, q.post, q.key, q.active));
        }
        format!("{:x}", h.finalize())
    };
    let mut followers = vec![vec![]; ds.users.len()];
    for &(a, b, active) in &ds.follows {
        if active {
            followers[b as usize].push(a);
        }
    }
    eprintln!("{label}: export and trace ready in {:.1}s: {} requests at {mult}x, trace {}", t_load.elapsed().as_secs_f64(), trace.len(), &trace_hash[..12]);
    let history = History::open(&format!("{out}/history-{label}.jsonl"))?;
    let clock = Clock::new();
    let d = Driver::new(&url, clock, history.clone())?;
    let mut ready = false;
    for _ in 0..120 {
        if d.ready().await {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    if !ready {
        return Err("driver not ready".into());
    }
    let c = Arc::new(Ctx {
        d,
        ds,
        r,
        cursors: Mutex::new(vec![]),
        roots: Mutex::new(vec![]),
        stats: Mutex::new(vec![]),
        live: Mutex::new(vec![]),
        skipped: AtomicUsize::new(0),
        driver_errors: AtomicUsize::new(0),
        completed: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        followers,
    });
    {
        let roots = c.r.roots.clone();
        *c.roots.lock().unwrap() = roots;
    }
    let mut rng = Pcg64::new(secret_seed());
    let mut setup = if extras { Some(crate::canary::setup(&c, &mut rng).await?) } else { None };
    // Probes avoid followers whose follow or blocks the trace changes, so a probe never waits
    // for a post its follower may legitimately not see.
    if let Some(s) = setup.as_mut() {
        for &(lo, hi, lb, hb) in &c.ds.blocks {
            if lb || hb {
                s.avoid_users.insert(c.ds.users[lo as usize].id);
                s.avoid_users.insert(c.ds.users[hi as usize].id);
            }
        }
        for q in &trace {
            match q.op {
                "follow" => {
                    s.avoid_pairs.insert((c.uid(q.actor), c.uid(q.target)));
                }
                "block" => {
                    s.avoid_users.insert(c.uid(q.actor));
                    s.avoid_users.insert(c.uid(q.target));
                }
                "delete" => {
                    s.avoid_users.insert(c.r.posts[q.post].0);
                }
                _ => {}
            }
        }
    }
    let t0 = c.d.clock.now() + 1000.;
    std::fs::write(format!("{out}/t0-{label}"), format!("{}\n", t0 / 1000.))?;
    println!("{label}: trace starts at {t0:.0} (warm {warm}s, measure {measure}s, drain {drain}s)");
    let p = tokio::spawn(progress(c.clone(), t0));
    let extra_task = setup.map(|s| {
        let c = c.clone();
        let seed = rng.next() as u128;
        tokio::spawn(async move { crate::canary::run_extras(c, s, t0 + warm * 1000., t0 + (warm + measure) * 1000., seed).await })
    });
    // A dedicated thread follows the schedule: tokio's timer has millisecond granularity, which
    // alone would add up to 1 ms to latencies counted from the scheduled time. With --spin K,
    // K threads each run their share of the trace on their own busy-polling runtime instead,
    // so no action waits for a parked thread to wake.
    let base = c.d.clock.instant(t0);
    let spin: usize = arg(args, "--spin").unwrap_or("0").parse()?;
    if spin > 0 {
        let mut parts: Vec<Vec<Req>> = (0..spin).map(|_| vec![]).collect();
        for (i, q) in trace.into_iter().enumerate() {
            parts[i % spin].push(q);
        }
        let spinners: Vec<_> = parts.into_iter().map(|part| {
            let c = c.clone();
            std::thread::spawn(move || -> Result<(), String> {
                let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
                rt.block_on(spin_part(c, part, base, t0, warm))
            })
        }).collect();
        while !spinners.iter().all(|t| t.is_finished()) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for t in spinners {
            t.join().map_err(|_| "spinner panicked")??;
        }
    } else {
        dispatch_thread(c.clone(), trace, base, t0, warm).await?;
    }
    let extras_result = match extra_task {
        Some(t) => t.await?,
        None => Value::Null,
    };
    println!("{label}: trace complete; draining {drain}s");
    tokio::time::sleep(Duration::from_secs_f64(drain)).await;
    c.stop.store(true, Ordering::Relaxed);
    p.abort();
    let generator_cpu = own_cgroup_cpu();
    let stats = c.stats.lock().unwrap().clone();
    let summary = summarize(&stats, measure, t0 + warm * 1000.);
    let quiet_result = if quiet { quiet_phase(&c, &mut rng, &label, &out).await } else { Value::Null };
    history.close();
    let run = json!({
        "label": label, "multiplier": mult, "warm_s": warm, "measure_s": measure, "drain_s": drain,
        "trace_seed": seed, "trace_hash": trace_hash, "arrivals": if poisson { "poisson" } else { "fixed" }, "t0_ms": t0,
        "measurement_start_ms": t0 + warm * 1000., "measurement_end_ms": t0 + (warm + measure) * 1000.,
        "skipped_continuations": c.skipped.load(Ordering::Relaxed),
        "summary": summary, "extras": extras_result, "quiet": quiet_result,
        "generator_cpu": generator_cpu,
    });
    std::fs::write(format!("{out}/run-{label}.json"), serde_json::to_vec_pretty(&run)?)?;
    println!(
        "{label}: done. actions={} system_error_rate={:.4} degraded_rate={:.4} feed_full_p95={:?}ms post_p95={:?}ms lag_p99={:?}ms",
        summary["actions"], summary["system_error_rate"].as_f64().unwrap_or(0.), summary["degraded_rate"].as_f64().unwrap_or(0.),
        summary["feed_full_page_p95_ms"].as_f64().map(|x| x.round()), summary["post_ok_p95_ms"].as_f64().map(|x| x.round()),
        summary["schedule_lag_ms"]["p99"].as_f64().map(|x| x.round())
    );
    Ok(())
}

/// After the drain: settle every change whose outcome was not "ok" (and a sample of
/// acknowledged ones) by request key, then read exactly what must have converged.
async fn quiet_phase(c: &Arc<Ctx>, rng: &mut Pcg64, label: &str, out: &str) -> Value {
    let _ = label;
    // Faults injected during the run (written by the coordinator's runner): changes acknowledged
    // from 3 s before to 2 s after a fault are the ones most at risk of being lost.
    let faults: Vec<f64> = std::fs::read(format!("{out}/fault-events.json"))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| v.as_array().map(|a| a.iter().filter_map(|e| e["at_ms"].as_f64()).collect()))
        .unwrap_or_default();
    let at_risk = |end: f64| faults.iter().any(|&t| end >= t - 3000. && end <= t + 2000.);
    // The last attempt per request key (setup retries reuse keys).
    let mut last: std::collections::HashMap<Uuid, crate::client::Change> = std::collections::HashMap::new();
    for x in c.d.changes.lock().unwrap().iter() {
        last.insert(x.key, x.clone());
    }
    let mut changes: Vec<crate::client::Change> = last.into_values().collect();
    changes.sort_by_key(|x| x.key);
    let mut failed: Vec<&crate::client::Change> = changes.iter().filter(|x| x.outcome != "ok" && x.action != "register").collect();
    let mut acked: Vec<&crate::client::Change> = changes.iter().filter(|x| x.outcome == "ok" && x.action != "register").collect();
    rng.shuffle(&mut failed);
    rng.shuffle(&mut acked);
    failed.sort_by_key(|x| (x.outcome != "timed_out") as u8);
    acked.sort_by_key(|x| !at_risk(x.end));
    let acked_at_risk = acked.iter().filter(|x| at_risk(x.end)).count();
    let lookups: Vec<crate::client::Change> = failed.iter().take(3000).chain(acked.iter().take(2000.max(acked_at_risk.min(6000)))).map(|x| (*x).clone()).collect();
    let n_lookups = lookups.len();
    run_parallel(c, lookups.into_iter().map(|x| {
        let c = c.clone();
        async move {
            let args = json!({"action": x.action, "args": x.args, "key": x.key});
            c.d.act("resolve", Some(x.user), "request_outcome", args, None, x.client_state.clone(), None, Value::Null).await;
        }
    }), 32).await;
    // A sign-up that was answered with a "no effect" outcome must not exist afterwards.
    let taken: HashSet<&str> = changes.iter().filter(|x| x.action == "register" && x.outcome != "invalid" && x.outcome != "overloaded" && x.outcome != "unavailable").filter_map(|x| x.args["handle"].as_str()).collect();
    let failed_signups: Vec<String> = changes
        .iter()
        .filter(|x| x.action == "register" && matches!(x.outcome.as_str(), "overloaded" | "unavailable"))
        .filter_map(|x| x.args["handle"].as_str())
        .filter(|h| !taken.contains(h))
        .map(str::to_owned)
        .collect();
    let n_signups = failed_signups.len();
    let asker = c.uid(0);
    run_parallel(c, failed_signups.into_iter().map(|h| {
        let c = c.clone();
        async move {
            c.d.act("quiet", Some(asker), "lookup_handle", json!({"handle": h}), None, None, None, json!({"check": "failed_signup_absent"})).await;
        }
    }), 8).await;
    // Like counts: every post liked or unliked in the run, read by its author.
    let mut posts: HashSet<(Uuid, Uuid)> = HashSet::new();
    for x in &changes {
        if x.action == "like" || x.action == "unlike" {
            if let (Some(a), Some(p)) = (x.args["post"]["author_id"].as_str().and_then(|s| s.parse().ok()), x.args["post"]["post_id"].as_str().and_then(|s| s.parse().ok())) {
                posts.insert((a, p));
            }
        }
    }
    for p in &c.r.hottest {
        posts.insert(c.r.posts[*p]);
    }
    let mut posts: Vec<_> = posts.into_iter().collect();
    posts.sort();
    rng.shuffle(&mut posts);
    posts.truncate(3000);
    let n_posts = posts.len();
    run_parallel(c, posts.into_iter().map(|(a, p)| {
        let c = c.clone();
        async move {
            c.d.act("quiet", Some(a), "read_post", json!({"post": pref(a, p)}), None, None, None, json!({"check": "like_convergence"})).await;
        }
    }), 32).await;
    // Feeds: viewers touched by the run (followers of authors who posted, who changed follows
    // or blocks) and random viewers; a few followed to the third page.
    let mut viewers: Vec<Uuid> = vec![];
    let mut seen = HashSet::new();
    for x in &changes {
        match x.action.as_str() {
            "follow" | "unfollow" | "block" | "unblock" => viewers.push(x.user),
            "create_post" | "delete_post" => {
                if let Some(&i) = c.ds.user_ix.get(&x.user) {
                    let f = &c.followers[i as usize];
                    for _ in 0..2 {
                        if !f.is_empty() {
                            viewers.push(c.ds.users[f[rng.below(f.len())] as usize].id);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    rng.shuffle(&mut viewers);
    viewers.truncate(200);
    for _ in 0..100 {
        viewers.push(c.uid(rng.below(c.r.users.len())));
    }
    viewers.retain(|v| seen.insert(*v));
    let n_viewers = viewers.len();
    let deep: HashSet<Uuid> = viewers.iter().step_by(6).copied().collect();
    run_parallel(c, viewers.into_iter().map(|v| {
        let c = c.clone();
        let pages = if deep.contains(&v) { 3 } else { 1 };
        async move {
            let mut cursor = Value::Null;
            for _ in 0..pages {
                let done = c.d.act("quiet", Some(v), "read_feed", json!({"cursor": cursor}), None, None, None, json!({"check": "feed_convergence"})).await;
                cursor = done.answer.result["next_cursor"].clone();
                if cursor.is_null() {
                    break;
                }
            }
        }
    }), 16).await;
    json!({"outcome_lookups": n_lookups, "acknowledged_near_faults": acked_at_risk, "faults_seen": faults.len(), "failed_signup_lookups": n_signups, "like_convergence_reads": n_posts, "feed_viewers": n_viewers})
}

pub async fn run_parallel<F: std::future::Future<Output = ()> + Send + 'static>(_c: &Arc<Ctx>, futs: impl Iterator<Item = F>, width: usize) {
    let mut set = tokio::task::JoinSet::new();
    for f in futs {
        while set.len() >= width {
            set.join_next().await;
        }
        set.spawn(f);
    }
    while set.join_next().await.is_some() {}
}

