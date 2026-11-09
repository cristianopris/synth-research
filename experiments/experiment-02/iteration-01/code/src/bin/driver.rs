//! User driver (IMPLEMENTATION-SPEC section 7, pass-through). Owner: Coder 3.
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::{Mutex, RwLock};
use serde::Deserialize;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use synth::wire::ActHeader;
use uuid::Uuid;

struct Shared {
    engine: String,
    creds: RwLock<HashMap<Uuid, String>>,
    loaded: AtomicBool,
    ready: Mutex<(Option<Instant>, bool)>,
    client: Client<HttpConnector, Full<Bytes>>,
}

#[derive(Deserialize)]
struct RegBody {
    result: Option<RegResult>,
}
#[derive(Deserialize)]
struct RegResult {
    user_id: Uuid,
}

fn json_response(status: StatusCode, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(body.into()))
        .unwrap()
}
fn outcome(o: &'static str) -> Response<Full<Bytes>> {
    json_response(StatusCode::OK, format!("{{\"outcome\":\"{o}\"}}"))
}

fn load_credentials(sh: &Shared, path: &str) -> bool {
    let Ok(text) = std::fs::read_to_string(path) else { return false };
    let mut map = sh.creds.write();
    for line in text.lines() {
        if let Some((u, c)) = line.split_once('\t') {
            if let Ok(u) = Uuid::parse_str(u) {
                map.entry(u).or_insert_with(|| c.to_string());
            }
        }
    }
    drop(map);
    sh.loaded.store(true, Ordering::Release);
    true
}

async fn engine_healthy(sh: &Shared) -> bool {
    let req = Request::builder()
        .uri(format!("{}/health", sh.engine))
        .body(Full::new(Bytes::new()))
        .unwrap();
    match tokio::time::timeout(Duration::from_millis(400), sh.client.request(req)).await {
        Ok(Ok(r)) => {
            let ok = r.status() == StatusCode::OK;
            let _ = r.into_body().collect().await;
            ok
        }
        _ => false,
    }
}

async fn ready(sh: &Shared) -> Response<Full<Bytes>> {
    let cached = {
        let g = sh.ready.lock();
        match g.0 {
            Some(t) if t.elapsed() < Duration::from_millis(500) => Some(g.1),
            _ => None,
        }
    };
    let healthy = match cached {
        Some(v) => v,
        None => {
            let v = engine_healthy(sh).await;
            *sh.ready.lock() = (Some(Instant::now()), v);
            v
        }
    };
    if healthy && sh.loaded.load(Ordering::Acquire) {
        json_response(StatusCode::OK, "{\"ready\":true}")
    } else {
        json_response(StatusCode::SERVICE_UNAVAILABLE, "{\"ready\":false}")
    }
}

async fn act(sh: &Shared, req: Request<Incoming>) -> Response<Full<Bytes>> {
    let body = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(_) => return json_response(StatusCode::BAD_REQUEST, "{\"error\":\"body\"}"),
    };
    let Ok(h) = serde_json::from_slice::<ActHeader>(&body) else {
        return json_response(StatusCode::BAD_REQUEST, "{\"error\":\"malformed request\"}");
    };
    let cred = match h.user {
        Some(u) => match sh.creds.read().get(&u) {
            Some(c) => Some(c.clone()),
            None => return outcome("not_found"),
        },
        None => None,
    };
    let is_register = h.action.as_deref() == Some("register");
    let deadline = Duration::from_millis(h.deadline_ms.unwrap_or(5000));
    let mut rb = Request::builder()
        .method(Method::POST)
        .uri(format!("{}/v1/act", sh.engine))
        .header("content-type", "application/json");
    if let Some(c) = &cred {
        rb = rb.header("authorization", format!("Bearer {c}"));
    }
    let ereq = rb.body(Full::new(body)).unwrap();
    let fut = async {
        let resp = sh.client.request(ereq).await.map_err(|_| ())?;
        let status = resp.status();
        let credential = resp
            .headers()
            .get("x-credential")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = resp.into_body().collect().await.map_err(|_| ())?.to_bytes();
        Ok::<_, ()>((status, credential, bytes))
    };
    match tokio::time::timeout(deadline, fut).await {
        Err(_) => outcome("timed_out"),
        Ok(Err(_)) => outcome("unavailable"),
        Ok(Ok((status, credential, bytes))) => {
            if status != StatusCode::OK {
                return outcome("unavailable");
            }
            if is_register {
                if let Some(c) = credential {
                    if let Ok(RegBody { result: Some(r) }) = serde_json::from_slice::<RegBody>(&bytes) {
                        sh.creds.write().insert(r.user_id, c);
                    }
                }
            }
            json_response(StatusCode::OK, bytes)
        }
    }
}

async fn handle(sh: Arc<Shared>, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let r = match (req.method(), req.uri().path()) {
        (&Method::GET, "/ready") => ready(&sh).await,
        (&Method::POST, "/act") => act(&sh, req).await,
        _ => json_response(StatusCode::NOT_FOUND, "{}"),
    };
    Ok(r)
}

#[tokio::main]
async fn main() {
    let bind = std::env::var("DRIVER_BIND").unwrap_or_else(|_| "0.0.0.0:7700".into());
    let engine = std::env::var("ENGINE_URL").unwrap_or_else(|_| "http://engine:8080".into());
    let cred_path = std::env::var("CREDENTIALS_FILE").unwrap_or_else(|_| "/secrets/credentials.tsv".into());
    let client = Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(4096)
        .build_http();
    let sh = Arc::new(Shared {
        engine: engine.trim_end_matches('/').to_string(),
        creds: RwLock::new(HashMap::new()),
        loaded: AtomicBool::new(false),
        ready: Mutex::new((None, false)),
        client,
    });
    if load_credentials(&sh, &cred_path) {
        eprintln!("[driver] loaded {} credentials", sh.creds.read().len());
    } else {
        let sh2 = sh.clone();
        let path = cred_path.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if load_credentials(&sh2, &path) {
                    eprintln!("[driver] loaded {} credentials", sh2.creds.read().len());
                    break;
                }
            }
        });
    }
    let listener = tokio::net::TcpListener::bind(&bind).await.expect("bind");
    eprintln!("[driver] listening on {bind}, engine {}", sh.engine);
    loop {
        let Ok((stream, _)) = listener.accept().await else { continue };
        let _ = stream.set_nodelay(true);
        let sh = sh.clone();
        tokio::spawn(async move {
            let svc = hyper::service::service_fn(move |req| handle(sh.clone(), req));
            let _ = hyper::server::conn::http1::Builder::new()
                .keep_alive(true)
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        });
    }
}
