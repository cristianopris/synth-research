//! check: smoke scenario, probe, differential oracle and the fault-scenario write helper
//! (IMPLEMENTATION-SPEC-2.md section 12), all through the driver (HTTP on 7700, including its /admin endpoints).
//!   check smoke      --driver URL [--cap]
//!   check probe      --driver URL [--seconds N] [--multiplier X]
//!   check oracle     --driver URL --database REFERENCE_CONNSTR [--viewers N]
//!   check faultwrite --driver URL [--seconds N] [--rate R] [--wait S]
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use synth::{new_uuid_v7, now_ms};
use uuid::Uuid;

mod common {
    use super::*;

    pub struct Http {
        client: Client<HttpConnector, Full<Bytes>>,
    }
    impl Http {
        pub fn new() -> Self {
            let mut c = HttpConnector::new();
            c.set_nodelay(true);
            Self {
                client: Client::builder(TokioExecutor::new())
                    .pool_idle_timeout(Duration::from_secs(60))
                    .build(c),
            }
        }
        pub async fn request(
            &self,
            method: &str,
            url: &str,
            body: Option<Vec<u8>>,
            timeout: Duration,
        ) -> Result<(u16, Bytes), String> {
            let req = hyper::Request::builder()
                .method(method)
                .uri(url)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(body.unwrap_or_default())))
                .map_err(|e| e.to_string())?;
            let fut = async {
                let resp = self.client.request(req).await.map_err(|e| e.to_string())?;
                let st = resp.status().as_u16();
                let b = resp.into_body().collect().await.map_err(|e| e.to_string())?.to_bytes();
                Ok::<_, String>((st, b))
            };
            match tokio::time::timeout(timeout, fut).await {
                Ok(r) => r,
                Err(_) => Err("client timeout".to_string()),
            }
        }
        pub async fn get_json(&self, url: &str) -> Result<Value, String> {
            let (st, b) = self.request("GET", url, None, Duration::from_secs(120)).await?;
            if st != 200 {
                return Err(format!("GET {url}: HTTP {st}"));
            }
            serde_json::from_slice(&b).map_err(|e| format!("GET {url}: {e}"))
        }
    }

    /// One driver answer.
    #[derive(Debug, Clone)]
    pub struct Ans {
        pub outcome: String,
        pub result: Value,
    }
    impl Ans {
        pub fn ok(&self) -> bool {
            self.outcome == "ok"
        }
        pub fn id(&self, k: &str) -> Uuid {
            self.result[k].as_str().and_then(|s| Uuid::parse_str(s).ok()).unwrap_or(Uuid::nil())
        }
        pub fn list(&self, k: &str) -> Vec<Value> {
            self.result[k].as_array().cloned().unwrap_or_default()
        }
        pub fn ids(&self, list: &str, field: &str) -> Vec<Uuid> {
            self.list(list)
                .iter()
                .filter_map(|v| v[field].as_str().and_then(|s| Uuid::parse_str(s).ok()))
                .collect()
        }
        pub fn cursor(&self) -> Option<String> {
            self.result["next_cursor"].as_str().map(str::to_string)
        }
    }

    pub struct Api {
        pub http: Http,
        pub driver: String,
    }
    impl Api {
        pub fn new(driver: &str) -> Self {
            Self { http: Http::new(), driver: driver.trim_end_matches('/').to_string() }
        }
        /// The driver's `/admin/*` endpoints: JSON in, JSON out. `None` on any failure.
        pub async fn admin(&self, method: &str, path: &str, timeout: Duration) -> Option<Value> {
            let r = self.http.request(method, &format!("{}{}", self.driver, path), None, timeout).await.ok()?;
            if r.0 != 200 {
                return None;
            }
            serde_json::from_slice(&r.1).ok()
        }
        /// Number of groups K, from the driver's map.
        pub async fn groups(&self) -> usize {
            self.admin("GET", "/admin/map", Duration::from_secs(10)).await.and_then(|m| m["k"].as_u64()).unwrap_or(1) as usize
        }
        pub fn deadline(action: &str) -> u64 {
            match action {
                "read_feed" => 500,
                a if synth::wire::is_change(a) => 1000,
                _ => 5000,
            }
        }
        pub fn new_key() -> Uuid {
            new_uuid_v7(now_ms())
        }
        /// Perform one action; a change gets a fresh key.
        pub async fn act(&self, user: Option<Uuid>, action: &str, args: Value) -> Ans {
            let key = if synth::wire::is_change(action) { Some(Self::new_key()) } else { None };
            self.act_key(user, action, args, key).await
        }
        pub async fn act_key(&self, user: Option<Uuid>, action: &str, args: Value, key: Option<Uuid>) -> Ans {
            let dl = Self::deadline(action);
            let mut req = json!({"user": user, "action": action, "args": args, "deadline_ms": dl});
            if let Some(k) = key {
                req["key"] = json!(k);
            }
            let body = serde_json::to_vec(&req).unwrap();
            let r = self
                .http
                .request("POST", &format!("{}/act", self.driver), Some(body), Duration::from_millis(dl + 3000))
                .await;
            match r {
                Ok((200, b)) => match serde_json::from_slice::<Value>(&b) {
                    Ok(v) => Ans {
                        outcome: v["outcome"].as_str().unwrap_or("malformed").to_string(),
                        result: v["result"].clone(),
                    }
                    .with_flags(&v),
                    Err(_) => Ans { outcome: "malformed".into(), result: Value::Null },
                },
                Ok((st, _)) => Ans { outcome: format!("http_{st}"), result: Value::Null },
                Err(e) => Ans { outcome: if e == "client timeout" { "client_timeout".into() } else { "client_error".into() }, result: Value::Null },
            }
        }
    }
    impl Ans {
        fn with_flags(mut self, v: &Value) -> Self {
            // keep partial/incomplete reachable even if the engine put them beside `result`
            if self.result.is_null() && v.get("outcome").is_some() {
                self.result = Value::Null;
            }
            self
        }
    }

    pub fn post_ref(author: Uuid, post: Uuid) -> Value {
        json!({"author_id": author, "post_id": post})
    }
    pub fn comment_ref(c: Uuid, top: Uuid) -> Value {
        json!({"comment_id": c, "top_comment_id": top})
    }
    pub fn pct(sorted: &[f64], p: f64) -> f64 {
        if sorted.is_empty() {
            return 0.0;
        }
        let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
        sorted[i.min(sorted.len() - 1)]
    }
    pub fn uuids_of(v: &Value) -> Vec<Uuid> {
        v.as_array()
            .map(|a| a.iter().filter_map(|x| x.as_str().and_then(|s| Uuid::parse_str(s).ok())).collect())
            .unwrap_or_default()
    }

    /// The driver's `/admin/sample?users=N&posts=N`: users (ids) and post references of every group.
    pub struct Sample {
        pub users: Vec<Uuid>,
        pub posts: Vec<(Uuid, Uuid)>, // (author, post)
    }
    pub async fn sample(api: &Api, users: usize, posts: usize) -> Result<Sample, String> {
        let v = api.http.get_json(&format!("{}/admin/sample?users={users}&posts={posts}", api.driver)).await?;
        let us: Vec<Uuid> = v["users"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|x| {
                        x.as_str()
                            .or_else(|| x["user_id"].as_str())
                            .or_else(|| x["id"].as_str())
                            .and_then(|s| Uuid::parse_str(s).ok())
                    })
                    .collect()
            })
            .unwrap_or_default();
        let ps: Vec<(Uuid, Uuid)> = v["posts"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|x| {
                        let au = x["author_id"].as_str().and_then(|s| Uuid::parse_str(s).ok())?;
                        let po = x["post_id"].as_str().and_then(|s| Uuid::parse_str(s).ok())?;
                        Some((au, po))
                    })
                    .collect()
            })
            .unwrap_or_default();
        if us.is_empty() {
            return Err(format!("/admin/sample returned no users: {v}"));
        }
        if let Some(errs) = v["errors"].as_array().filter(|e| !e.is_empty()) {
            eprintln!("note: /admin/sample could not ask every group: {errs:?}");
        }
        Ok(Sample { users: us, posts: ps })
    }
    pub static SEQ: AtomicU64 = AtomicU64::new(0);
    pub fn fresh_handle(prefix: &str) -> String {
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}{:x}_{n}", now_ms())
    }
}
use common::*;

#[path = "check/smoke.rs"]
mod smoke;
#[path = "check/probe.rs"]
mod probe;
#[path = "check/oracle.rs"]
mod oracle;
#[path = "check/faultwrite.rs"]
mod faultwrite;
#[path = "check/bench.rs"]
mod bench;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned()
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().cloned().unwrap_or_default();
    let driver = arg(&args, "--driver").unwrap_or_else(|| "http://driver:7700".into());
    let code = match cmd.as_str() {
        "smoke" => smoke::run(Api::new(&driver), args.iter().any(|a| a == "--cap")).await,
        "probe" => {
            let secs: f64 = arg(&args, "--seconds").and_then(|s| s.parse().ok()).unwrap_or(30.0);
            let mult: f64 = arg(&args, "--multiplier").and_then(|s| s.parse().ok()).unwrap_or(1.0);
            probe::run(Api::new(&driver), secs, mult).await
        }
        "oracle" => {
            let db = arg(&args, "--database")
                .or_else(|| std::env::var("DATABASE_URL").ok())
                .unwrap_or_else(|| "host=reference user=synth password=synth dbname=synth".into());
            let viewers: usize = arg(&args, "--viewers").and_then(|s| s.parse().ok()).unwrap_or(400);
            oracle::run(Api::new(&driver), &db, viewers).await
        }
        "bench" => {
            let secs: f64 = arg(&args, "--seconds").and_then(|s| s.parse().ok()).unwrap_or(60.0);
            let warm: f64 = arg(&args, "--warmup").and_then(|s| s.parse().ok()).unwrap_or(10.0);
            let mult: f64 = arg(&args, "--multiplier").and_then(|s| s.parse().ok()).unwrap_or(4.0);
            let conns: usize = arg(&args, "--conns").and_then(|s| s.parse().ok()).unwrap_or(128);
            let seed: u64 = arg(&args, "--seed").and_then(|s| s.parse().ok()).unwrap_or(42);
            let mut windows: Vec<(String, f64, f64)> = Vec::new();
            for (i, a) in args.iter().enumerate() {
                if a == "--window" {
                    let v: Vec<&str> = args.get(i + 1).map(|s| s.split(':').collect()).unwrap_or_default();
                    if v.len() == 3 {
                        if let (Ok(f), Ok(t)) = (v[1].parse::<f64>(), v[2].parse::<f64>()) {
                            windows.push((v[0].to_string(), f, t));
                        }
                    }
                }
            }
            bench::run(Api::new(&driver), secs, mult, warm, conns, args.iter().any(|a| a == "--per-second"), seed, windows).await
        }
        "faultwrite" => {
            let secs: f64 = arg(&args, "--seconds").and_then(|s| s.parse().ok()).unwrap_or(40.0);
            let rate: f64 = arg(&args, "--rate").and_then(|s| s.parse().ok()).unwrap_or(20.0);
            let wait: u64 = arg(&args, "--wait").and_then(|s| s.parse().ok()).unwrap_or(180);
            faultwrite::run(Api::new(&driver), secs, rate, wait).await
        }
        _ => {
            eprintln!("usage: check smoke|probe|bench|oracle|faultwrite --driver URL [--database CONNSTR] [--seconds N] [--multiplier X] [--cap] [--viewers N] [--rate R] [--wait S]");
            2
        }
    };
    std::process::exit(code);
}
