//! engine binary: HTTP server, admission, admin endpoints, database health, rebuild control
//! (IMPLEMENTATION-SPEC.md sections 5.1, 5.3, 5.5, 5.9). Owner: Coder 2.
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rand::Rng;
use std::convert::Infallible;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;
use synth::cred;
use synth::write::{Config, Engine, connect_plain, hex, log};
use uuid::Uuid;

type Resp = Response<Full<Bytes>>;

fn main() {
    let cfg = Config::from_env();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.threads)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(run(cfg));
}

async fn run(cfg: Config) {
    log(&format!(
        "engine starting: threads={} admission={} write_connections={} bind={}",
        cfg.threads, cfg.admission, cfg.write_connections, cfg.bind
    ));
    let key = match cred::load_or_create_key(&Path::new(&cfg.secrets_dir).join("engine-key")) {
        Ok(k) => k,
        Err(e) => {
            log(&format!("fatal: engine key: {e}"));
            std::process::exit(1);
        }
    };
    let eng = Engine::new(cfg.clone(), key);

    // Serve at once: every request answers 503 until the first rebuild completes.
    let listener = match tokio::net::TcpListener::bind(&cfg.bind).await {
        Ok(l) => l,
        Err(e) => {
            log(&format!("fatal: bind {}: {e}", cfg.bind));
            std::process::exit(1);
        }
    };
    {
        let eng = eng.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(x) => x,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let eng = eng.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |req| handle(eng.clone(), req));
                    let _ = hyper::server::conn::http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
    }

    // Startup: database (retrying), schema, functions, first rebuild.
    let schema = read_sql(&cfg.sql_dir, "schema.sql");
    let functions = read_sql(&cfg.sql_dir, "functions.sql");
    let mut announced = false;
    loop {
        match connect_plain(&cfg.database_url).await {
            Ok(c) => {
                let r = async {
                    c.batch_execute(&schema).await?;
                    c.batch_execute(&functions).await
                }
                .await;
                match r {
                    Ok(()) => {
                        log("database connected; schema and functions applied");
                        break;
                    }
                    Err(e) => log(&format!("applying sql failed: {e}; retrying")),
                }
            }
            Err(e) => {
                if !announced {
                    log(&format!("waiting for database: {e}"));
                    announced = true;
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    loop {
        match eng.rebuild_swap(false).await {
            Ok(r) => {
                log(&format!("initial rebuild done in {:.2}s", r.seconds));
                break;
            }
            Err(e) => {
                log(&format!("initial rebuild failed: {e}; retrying"));
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    eng.db_up.store(true, SeqCst);
    eng.ready.store(true, SeqCst);
    log("ready: serving");
    health_task(eng).await;
}

fn read_sql(dir: &str, name: &str) -> String {
    let p = Path::new(dir).join(name);
    match std::fs::read_to_string(&p) {
        Ok(s) => s,
        Err(e) => {
            log(&format!("fatal: cannot read {}: {e}", p.display()));
            std::process::exit(1);
        }
    }
}

/// Spec 5.5: ping every 500 ms; 3 failures = down, 1 success = up; repair unresolved keys by rebuild.
async fn health_task(eng: Arc<Engine>) {
    let mut conn: Option<tokio_postgres::Client> = None;
    let mut fails = 0u32;
    let repairing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let url = eng.cfg.database_url.clone();
        let ok = tokio::time::timeout(Duration::from_millis(300), async {
            if conn.as_ref().is_none_or(|c| c.is_closed()) {
                conn = Some(connect_plain(&url).await?);
            }
            conn.as_ref().unwrap().simple_query("SELECT 1").await?;
            Ok::<_, tokio_postgres::Error>(())
        })
        .await
        .is_ok_and(|r| r.is_ok());
        let up = eng.db_up.load(SeqCst);
        if ok {
            fails = 0;
            if !up {
                eng.db_up.store(true, SeqCst);
                log("database up");
            }
        } else {
            conn = None;
            fails += 1;
            if fails >= 3 && up {
                eng.db_up.store(false, SeqCst);
                log("database down");
            }
        }
        // Repair: an unknown outcome older than the statement timeout is settled in the tables.
        if eng.db_up.load(SeqCst)
            && !eng.unresolved.lock().is_empty()
            && synth::now_ms() - eng.last_unresolved_ms.load(SeqCst) > 1200
            && !repairing.swap(true, SeqCst)
        {
            let eng = eng.clone();
            let repairing = repairing.clone();
            tokio::spawn(async move {
                let n = eng.unresolved.lock().len();
                match eng.rebuild_swap(false).await {
                    Ok(r) => log(&format!("rebuilt after {n} unresolved request(s) in {:.2}s", r.seconds)),
                    Err(e) => log(&format!("rebuild after unresolved requests failed: {e}")),
                }
                repairing.store(false, SeqCst);
            });
        }
    }
}

// ---------------------------------------------------------------------------------------------
// HTTP

fn resp(status: StatusCode, ctype: &str, body: impl Into<Bytes>) -> Resp {
    Response::builder()
        .status(status)
        .header("content-type", ctype)
        .body(Full::new(body.into()))
        .unwrap()
}
fn empty(status: StatusCode) -> Resp {
    Response::builder().status(status).body(Full::new(Bytes::new())).unwrap()
}
fn json(v: serde_json::Value) -> Resp {
    resp(StatusCode::OK, "application/json", serde_json::to_vec(&v).unwrap_or_default())
}
fn query_param(q: Option<&str>, k: &str) -> Option<String> {
    q?.split('&').find_map(|kv| {
        let (a, b) = kv.split_once('=').unwrap_or((kv, ""));
        (a == k).then(|| b.to_string())
    })
}

async fn handle(eng: Arc<Engine>, req: Request<Incoming>) -> Result<Resp, Infallible> {
    if !eng.ready.load(SeqCst) {
        return Ok(empty(StatusCode::SERVICE_UNAVAILABLE));
    }
    let (parts, body) = req.into_parts();
    let path = parts.uri.path();
    let query = parts.uri.query();
    Ok(match (&parts.method, path) {
        (&Method::POST, "/v1/act") => {
            let bytes = match Limited::new(body, 1 << 20).collect().await {
                Ok(b) => b.to_bytes(),
                Err(_) => {
                    return Ok(resp(StatusCode::OK, "application/json", &b"{\"outcome\":\"invalid\"}"[..]));
                }
            };
            let bearer = parts
                .headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
                .map(|s| s.trim().to_string());
            let a = eng.act(&bytes, bearer.as_deref()).await;
            let mut b = Response::builder().status(StatusCode::OK).header("content-type", "application/json");
            if let Some(c) = &a.credential {
                b = b.header("X-Credential", c.as_str());
            }
            b.body(Full::new(Bytes::from(a.body))).unwrap()
        }
        (&Method::GET, "/health") => resp(StatusCode::OK, "text/plain", &b"ok\n"[..]),
        (&Method::GET, "/admin/stats") => {
            let mut v = eng.stats.to_json();
            {
                let st = eng.state.load();
                let g = st.read();
                let c = g.counts;
                v["counts"] = serde_json::json!({
                    "users": c.users, "handles": c.handles, "follows": c.follows, "posts": c.posts,
                    "likes": c.likes, "blocks": c.blocks, "comments": c.comments, "requests": c.requests,
                });
            }
            v["db_up"] = eng.db_up.load(SeqCst).into();
            v["unresolved"] = eng.unresolved.lock().len().into();
            v["writes_paused"] = eng.writes_paused.load(SeqCst).into();
            v["last_rebuild_seconds"] = f64::from_bits(eng.last_rebuild_s.load(SeqCst)).into();
            v["last_rebuild_tables"] = eng
                .last_rebuild_tables
                .lock()
                .iter()
                .map(|(n, s)| serde_json::json!({"table": n, "seconds": s}))
                .collect::<Vec<_>>()
                .into();
            json(v)
        }
        (&Method::POST, "/admin/rebuild") => {
            let verify = query_param(query, "verify").is_some_and(|v| v == "1");
            match eng.rebuild_swap(verify).await {
                Ok(r) => {
                    log(&format!("admin rebuild done in {:.2}s (verify={verify})", r.seconds));
                    if verify {
                        json(serde_json::json!({
                            "equal": r.equal, "live": r.live, "rebuilt": r.rebuilt, "seconds": r.seconds
                        }))
                    } else {
                        json(serde_json::json!({"seconds": r.seconds}))
                    }
                }
                Err(e) => {
                    log(&format!("admin rebuild failed: {e}"));
                    resp(StatusCode::INTERNAL_SERVER_ERROR, "text/plain", e.into_bytes())
                }
            }
        }
        (&Method::GET, "/admin/hash") => {
            let st = eng.state.load();
            let h = hex(&st.read().canonical_hash());
            resp(StatusCode::OK, "text/plain", format!("{h}\n").into_bytes())
        }
        (&Method::GET, "/admin/sample") => {
            let nu: usize = query_param(query, "users").and_then(|s| s.parse().ok()).unwrap_or(100);
            let np: usize = query_param(query, "posts").and_then(|s| s.parse().ok()).unwrap_or(100);
            let st = eng.state.load();
            let g = st.read();
            let mut rng = rand::thread_rng();
            let mut users = Vec::new();
            let mut posts = Vec::new();
            if !g.users.is_empty() {
                let mut tries = nu.saturating_mul(50).max(100);
                while users.len() < nu && tries > 0 {
                    tries -= 1;
                    let u = &g.users[rng.gen_range(0..g.users.len())];
                    if u.active {
                        users.push(u.id.to_string());
                    }
                }
            }
            if !g.posts.is_empty() {
                let mut tries = np.saturating_mul(50).max(100);
                while posts.len() < np && tries > 0 {
                    tries -= 1;
                    let p = &g.posts[rng.gen_range(0..g.posts.len())];
                    if p.live && g.users[p.author as usize].active {
                        posts.push(serde_json::json!({
                            "author_id": g.users[p.author as usize].id.to_string(),
                            "post_id": p.id.to_string(),
                        }));
                    }
                }
            }
            json(serde_json::json!({"users": users, "posts": posts}))
        }
        (&Method::GET, "/admin/like_counts") => {
            let st = eng.state.load();
            let g = st.read();
            let mut out = String::with_capacity(g.posts.len() * 42);
            for p in g.posts.iter().filter(|p| p.live) {
                out.push_str(&p.id.to_string());
                out.push('\t');
                out.push_str(&p.like_count.to_string());
                out.push('\n');
            }
            resp(StatusCode::OK, "text/plain", out.into_bytes())
        }
        (&Method::GET, p) if p.starts_with("/admin/credential/") => {
            match Uuid::parse_str(&p["/admin/credential/".len()..]) {
                Ok(id) => resp(StatusCode::OK, "text/plain", cred::credential(&eng.key, id).into_bytes()),
                Err(_) => empty(StatusCode::BAD_REQUEST),
            }
        }
        _ => empty(StatusCode::NOT_FOUND),
    })
}
