//! Seconds-long configuration checks run before a benchmark reseeds or offers load.
//! Each failure names its fix; a run only starts when every check passes.
use crate::common::{AnyError, Config, file_sha256};
use serde_json::{Value, json};
use std::{fs, time::Duration};

const LOOPS: [&str; 9] = [
    "capture",
    "heartbeat",
    "FANOUT",
    "BACKFILL",
    "relay-0",
    "relay-1",
    "relay-2",
    "relay-3",
    "maintenance",
];
/// Running services and the image binary each one executes.
const SERVICES: [(&str, &str); 7] = [
    ("api", "api"),
    ("worker0", "worker"),
    ("worker1", "worker"),
    ("worker2", "worker"),
    ("worker3", "worker"),
    ("metrics", "admin"),
    ("media", "admin"),
];

/// `with_oracle` is false for probes, which run no post-load correctness checks.
pub fn run(
    profile: &str,
    runtime: &tokio::runtime::Runtime,
    client: &reqwest::Client,
    base: &str,
    with_oracle: bool,
) -> Result<Value, AnyError> {
    let mut checks = serde_json::Map::new();
    let mut failures = vec![];
    let mut record = |name: &str, result: Result<Value, String>| match result {
        Ok(detail) => {
            checks.insert(name.into(), json!({"ok":true,"detail":detail}));
        }
        Err(problem) => {
            checks.insert(name.into(), json!({"ok":false,"problem":problem}));
            failures.push(format!("{name}: {problem}"));
        }
    };
    if with_oracle {
        record("oracle_sample", oracle_sample(profile));
    }
    record("vm_resources", vm_resources());
    let probe = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()?;
    record(
        "service_binaries",
        runtime.block_on(service_binaries(&probe)),
    );
    record("api_ready", runtime.block_on(api_ready(client, base)));
    let fixture = super::workload::profile_spec(profile).map_or(profile, |p| p.fixture);
    record("dataset_and_workers", dataset_and_workers(fixture));
    let report = json!({"profile":profile,"at":chrono::Utc::now(),"pass":failures.is_empty(),"checks":checks});
    fs::create_dir_all("/results")?;
    fs::write(
        format!("/results/preflight-{profile}.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    if failures.is_empty() {
        Ok(report)
    } else {
        Err(format!("preflight failed:\n  {}", failures.join("\n  ")).into())
    }
}

fn oracle_sample(profile: &str) -> Result<Value, String> {
    let exhaustive = std::env::var("ORACLE_EXHAUSTIVE_TLS").is_ok_and(|v| v == "1");
    match std::env::var("ORACLE_SAMPLE_VIEWERS") {
        Ok(text) => {
            let n: usize = text
                .parse()
                .map_err(|_| format!("ORACLE_SAMPLE_VIEWERS={text:?} is not a count"))?;
            // SPEC section 27: laptop-scale performance runs sample at least 10,000 viewers.
            // Quick hill-climbing profiles are labelled as not following that protocol.
            let full = super::workload::profile_spec(profile).is_ok_and(|p| p.full);
            if full && profile != "smoke" && n < 10000 {
                return Err(format!(
                    "ORACLE_SAMPLE_VIEWERS={n}; full laptop-scale runs require at least 10000"
                ));
            }
            Ok(json!({"mode":"sampled","viewers":n}))
        }
        Err(_) if exhaustive => Ok(json!({"mode":"exhaustive TLS"})),
        Err(_) => Err("set ORACLE_SAMPLE_VIEWERS (>=10000 for laptop-scale profiles) or ORACLE_EXHAUSTIVE_TLS=1; unset, the post-run oracle pages every viewer over TLS, which can take hours".into()),
    }
}

fn vm_resources() -> Result<Value, String> {
    let cpus = fs::read_to_string("/proc/cpuinfo")
        .map_err(|e| e.to_string())?
        .lines()
        .filter(|l| l.starts_with("processor"))
        .count();
    let kib: u64 = fs::read_to_string("/proc/meminfo")
        .map_err(|e| e.to_string())?
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))
        .and_then(|l| l.split_whitespace().next()?.parse().ok())
        .ok_or("MemTotal missing from /proc/meminfo")?;
    let gib = kib as f64 / 1048576.;
    let detail = json!({"vm_cpus":cpus,"vm_memory_gib":gib,"m1":{"vm_cpus":6,"vm_memory_gib":10}});
    // Docker Desktop reports slightly less than the configured allocation.
    if cpus == 6 && (9.0..=10.5).contains(&gib) {
        return Ok(detail);
    }
    if std::env::var("ALLOW_NONSTANDARD_VM").is_ok_and(|v| v == "1") {
        return Ok(json!({"nonstandard_vm_allowed":true,"m1_comparable":false,"observed":detail}));
    }
    Err(format!(
        "Docker VM has {cpus} CPUs / {gib:.2} GiB; M1 requires 6 CPUs / 10 GiB (Docker Desktop > Settings > Resources). Set ALLOW_NONSTANDARD_VM=1 to run anyway; results are then not M1-comparable"
    ))
}

async fn service_binaries(probe: &reqwest::Client) -> Result<Value, String> {
    let mut stale = vec![];
    let mut detail = serde_json::Map::new();
    for (service, binary) in SERVICES {
        let expected = file_sha256(&format!("/app/bin/{binary}"))
            .ok_or_else(|| format!("cannot read /app/bin/{binary} in bench image"))?;
        let running = match probe
            .get(format!("http://{service}:9181/metrics"))
            .send()
            .await
        {
            Ok(response) => response
                .json::<Value>()
                .await
                .ok()
                .and_then(|v| v["binary_sha256"].as_str().map(str::to_owned)),
            Err(_) => {
                return Err(format!(
                    "{service} is not running; docker compose up -d --no-deps {service}"
                ));
            }
        };
        if running.as_deref() != Some(expected.as_str()) {
            stale.push(service);
        }
        detail.insert(service.into(), json!({"binary":binary,"sha256":running}));
    }
    if stale.is_empty() {
        Ok(Value::Object(detail))
    } else {
        Err(format!(
            "{} run a binary that differs from the current image; docker compose up -d --no-deps {}",
            stale.join(", "),
            stale.join(" ")
        ))
    }
}

async fn api_ready(client: &reqwest::Client, base: &str) -> Result<Value, String> {
    let response = client
        .get(format!("{base}/ready"))
        .send()
        .await
        .map_err(|e| format!("API unreachable over TLS: {e}"))?;
    let status = response.status().as_u16();
    let body: Value = response.json().await.unwrap_or(Value::Null);
    if status == 200 && body["ready"] == true {
        return Ok(body);
    }
    let code = body["error"]["code"].as_str().unwrap_or("unknown");
    let hint = match code {
        "HOST_MEASUREMENT_STALE" | "HOST_MEASUREMENT_MISSING" => {
            "; start the host storage monitor: ./scripts/start-host-monitor.sh"
        }
        _ => "",
    };
    Err(format!("API /ready returned {status} {code}{hint}"))
}

fn dataset_and_workers(fixture: &str) -> Result<Value, String> {
    let config = Config::from_env().map_err(|e| e.to_string())?;
    let mut control = config.control().map_err(|e| format!("control: {e}"))?;
    let configuration: Value = control
        .query_one(
            "SELECT configuration FROM dataset_config WHERE singleton",
            &[],
        )
        .map_err(|e| format!("control: {e}"))?
        .get(0);
    for (flag, problem) in [
        (
            "seed_incomplete",
            format!("dataset is an incomplete seed; run admin reset-seed --fixture {fixture}"),
        ),
        (
            "admission_fenced",
            "global admission is fenced; finish maintenance or run admin resume".into(),
        ),
        (
            "workers_paused",
            "workers are paused; run admin resume".into(),
        ),
    ] {
        if configuration[flag] == true {
            return Err(problem);
        }
    }
    let unfinished: i64 = control
        .query_one(
            "SELECT count(*) FROM maintenance_runs WHERE finished_at IS NULL",
            &[],
        )
        .map_err(|e| format!("control: {e}"))?
        .get(0);
    if unfinished > 0 {
        return Err(format!(
            "{unfinished} unfinished maintenance run(s); resume or finish them first"
        ));
    }
    let mut problems = vec![];
    for shard in 0..4 {
        let mut db = config
            .shard(shard)
            .map_err(|e| format!("shard{shard}: {e}"))?;
        let rows = db
            .query(
                // The maintenance loop reports once per minute; every other loop each second.
                "SELECT consumer_name FROM consumer_health WHERE consumer_name=ANY($1) AND last_success_at>now()-CASE WHEN consumer_name='maintenance' THEN interval '90 seconds' ELSE interval '10 seconds' END AND coalesce(details->>'paused','false')<>'true'",
                &[&LOOPS.to_vec()],
            )
            .map_err(|e| format!("shard{shard}: {e}"))?;
        let live: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
        let missing: Vec<_> = LOOPS
            .iter()
            .filter(|l| !live.iter().any(|x| x == *l))
            .collect();
        if !missing.is_empty() {
            problems.push(format!("worker{shard} loops stale or paused: {missing:?}"));
        }
    }
    if problems.is_empty() {
        Ok(json!({"fixture":configuration["fixture"],"live_worker_loops":36}))
    } else {
        Err(format!(
            "{}; check docker compose ps and worker logs",
            problems.join("; ")
        ))
    }
}
