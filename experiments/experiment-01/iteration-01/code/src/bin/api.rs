use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::any,
};
use serde_json::{Value, json};
use std::{collections::HashMap, env, fs, sync::Arc};
use synth_social::{
    api::{
        router::Router as OwnerRouter,
        service::{ApiError, Intent, Service, id},
        tokens::Signer,
    },
    common::Config,
};
use uuid::Uuid;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    let key = fs::read(
        env::var("API_SIGNING_KEY_FILE").unwrap_or_else(|_| "/secrets/api-signing-key".into()),
    )?;
    let tokens_file =
        env::var("AUTH_TOKENS_FILE").unwrap_or_else(|_| "/secrets/auth-tokens.json".into());
    let tokens_modified = fs::metadata(&tokens_file)?.modified()?;
    let credentials: HashMap<String, Uuid> = serde_json::from_slice(&fs::read(&tokens_file)?)?;
    if key.len() < 32 {
        return Err("API signing key must contain at least 32 bytes".into());
    }
    let mut signer = Signer::new(key, None);
    if let Ok(path) = env::var("API_PREVIOUS_SIGNING_KEY_FILE") {
        let until = chrono::DateTime::parse_from_rfc3339(&env::var(
            "API_PREVIOUS_SIGNING_KEY_VALID_UNTIL",
        )?)?
        .with_timezone(&chrono::Utc);
        if until > chrono::Utc::now() + chrono::Duration::minutes(5) {
            return Err("previous signing key overlap exceeds five minutes".into());
        }
        signer = signer.with_previous(fs::read(path)?, until);
    }
    let service = Arc::new(Service {
        router: OwnerRouter::new(Config::from_env()?),
        signer,
        credentials: std::sync::RwLock::new(credentials),
    });
    // A reseed rewrites the token file; reload it so a fixture change needs no API restart.
    let reloader = service.clone();
    std::thread::spawn(move || {
        let mut loaded = tokens_modified;
        loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            let Ok(modified) = fs::metadata(&tokens_file).and_then(|m| m.modified()) else {
                continue;
            };
            if modified == loaded {
                continue;
            }
            // A partially written file fails to parse; keep the old map and retry.
            if let Ok(fresh) = fs::read(&tokens_file)
                .map_err(|e| e.to_string())
                .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
            {
                *reloader.credentials.write().unwrap() = fresh;
                loaded = modified;
            }
        }
    });
    let reconciler = service.clone();
    tokio::spawn(async move {
        loop {
            let s = reconciler.clone();
            let _ = tokio::task::spawn_blocking(move || s.reconcile_registrations()).await;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    });
    synth_social::common::start_telemetry(9181)?;
    // Concurrent requests admitted before an immediate 429. Database concurrency stays
    // bounded by PgBouncer's per-shard server pools, not by this count.
    let admission_permits: usize = env::var("API_ADMISSION_PERMITS")
        .ok()
        .map(|v| v.parse())
        .transpose()?
        .unwrap_or(64);
    let app = Router::new().fallback(any(handle)).with_state(AppState {
        service,
        admission: Arc::new(tokio::sync::Semaphore::new(admission_permits)),
    });
    let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(
        env::var("API_CERT_FILE").unwrap_or_else(|_| "/secrets/api.crt".into()),
        env::var("API_KEY_FILE").unwrap_or_else(|_| "/secrets/api.key".into()),
    )
    .await?;
    axum_server::bind_rustls(
        env::var("API_BIND")
            .unwrap_or_else(|_| "0.0.0.0:8443".into())
            .parse()?,
        tls,
    )
    .serve(app.into_make_service())
    .await?;
    Ok(())
}
#[derive(Clone)]
struct AppState {
    service: Arc<Service>,
    admission: Arc<tokio::sync::Semaphore>,
}
async fn handle(State(state): State<AppState>, request: Request) -> Response {
    let started = std::time::Instant::now();
    let service = state.service;
    let permit = match state.admission.try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            return error(ApiError {
                status: 429,
                code: "OVERLOADED",
            });
        }
    };
    let method = request.method().to_string();
    let path = request.uri().path().to_owned();
    let query = request.uri().query().unwrap_or("").to_owned();
    let headers = request.headers().clone();
    let is_feed = path == "/feed";
    let request_budget = if is_feed {
        Some(std::time::Duration::from_millis(500))
    } else if method == "POST" && path == "/users" {
        Some(std::time::Duration::from_secs(5))
    } else {
        Some(std::time::Duration::from_secs(5))
    };
    let body_future = to_bytes(request.into_body(), 16 * 1024);
    let body_result = if let Some(budget) = request_budget {
        match tokio::time::timeout(budget, body_future).await {
            Ok(b) => b,
            Err(_) => {
                return error(ApiError {
                    status: 504,
                    code: "DEADLINE",
                });
            }
        }
    } else {
        body_future.await
    };
    let bytes = match body_result {
        Ok(b) => b,
        Err(_) => return error(ApiError::invalid()),
    };
    let pending_authority = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let operation_authority = pending_authority.clone();
    let operation = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _authority_observer =
            synth_social::api::router::AuthorityObserver::new(operation_authority);
        let _budget =
            request_budget.map(|budget| synth_social::api::router::Budget::until(started + budget));
        if path == "/health" {
            return Ok(json!({"status":200,"body":{"alive":true}}));
        }
        if path == "/ready" {
            return Ok(json!({"status":200,"body":service.ready()?}));
        }
        let actor = service.actor(
            headers
                .get(header::AUTHORIZATION)
                .and_then(|h| h.to_str().ok())
                .unwrap_or(""),
        )?;
        let body = if bytes.is_empty() {
            json!({})
        } else {
            serde_json::from_slice::<Value>(&bytes).map_err(|_| ApiError::invalid())?
        };
        if !body.is_object() {
            return Err(ApiError::invalid());
        }
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        let q = query_fields(&method, &parts, &query)?;
        let limit = q
            .get("limit")
            .map(|v| v.parse::<usize>())
            .transpose()
            .map_err(|_| ApiError::invalid())?
            .unwrap_or(50);
        let cursor = q.get("cursor").map(String::as_str);
        let parse = |s: &str| s.parse::<Uuid>().map_err(|_| ApiError::invalid());
        if method == "GET" {
            let result = match parts.as_slice() {
                ["feed"] => service.feed(actor, limit, cursor),
                ["users", user] => service.visible_profile(actor, parse(user)?),
                ["posts", author, post] => {
                    service.visible_post(actor, parse(author)?, parse(post)?)
                }
                ["handles", handle] => service.visible_handle(actor, handle),
                ["me", "follows"] => service.follows(actor, cursor),
                ["users", author, "posts"] => {
                    service.timeline(actor, parse(author)?, limit, cursor)
                }
                ["posts", author, post, "comments"] => {
                    service.roots(actor, parse(author)?, parse(post)?, limit, cursor)
                }
                ["comments", root, "subtree"] => service.subtree(
                    actor,
                    parse(root)?,
                    q.get("parent").map(|v| parse(v)).transpose()?,
                    cursor,
                ),
                ["me", "requests", op, scope, key] => service.request_result(
                    actor,
                    op,
                    scope,
                    parse(key)?,
                    q.get("root_id").map(|v| parse(v)).transpose()?,
                ),
                _ => Err(ApiError {
                    status: 404,
                    code: "NOT_FOUND",
                }),
            }?;
            return Ok(json!({"status":200,"body":result}));
        }
        let key = || {
            headers
                .get("idempotency-key")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(ApiError::invalid)?
                .parse::<Uuid>()
                .map_err(|_| ApiError::invalid())
        };
        let (mut payload, op) = match (method.as_str(), parts.as_slice()) {
            ("POST", ["users"]) => {
                fields(
                    &body,
                    &["handle", "display_name"],
                    &["handle", "display_name"],
                )?;
                return service.register(key()?, body);
            }
            ("PATCH", ["me"]) => {
                fields(&body, &["display_name"], &["display_name"])?;
                (body, "profile")
            }
            ("DELETE", ["me"]) => {
                fields(&body, &[], &[])?;
                (body, "account")
            }
            ("POST", ["posts"]) => {
                fields(&body, &["body", "media_key"], &["body"])?;
                (body, "create-post")
            }
            ("PUT", ["me", "follows", target]) => {
                fields(&body, &["active"], &["active"])?;
                let mut p = body;
                p["target_id"] = json!(parse(target)?);
                (p, "follow")
            }
            ("PUT", ["me", "blocks", target]) => {
                fields(&body, &["active"], &["active"])?;
                let mut p = body;
                p["target_id"] = json!(parse(target)?);
                (p, "block")
            }
            ("DELETE", ["posts", author, post]) => {
                fields(&body, &[], &[])?;
                (
                    json!({"author_id":parse(author)?,"post_id":parse(post)?}),
                    "post",
                )
            }
            ("PUT", ["posts", author, post, "like"]) => {
                fields(&body, &["active"], &["active"])?;
                let mut p = body;
                p["author_id"] = json!(parse(author)?);
                p["post_id"] = json!(parse(post)?);
                (p, "like")
            }
            ("POST", ["posts", author, post, "comment-intents"]) => {
                fields(&body, &["request_key"], &["request_key"])?;
                return Ok(
                    json!({"status":200,"body":service.intent(actor,parse(author)?,parse(post)?,id(&body,"request_key")?)?}),
                );
            }
            ("POST", ["posts", author, post, "comments"]) => {
                fields(&body, &["body", "token", "root_id", "parent_id"], &["body"])?;
                let mut p = body;
                let author = parse(author)?;
                let post = parse(post)?;
                if let Some(token) = p.get("token") {
                    if p.get("root_id").is_some() || p.get("parent_id").is_some() {
                        return Err(ApiError::invalid());
                    }
                    let token: Intent = service
                        .signer
                        .verify(token.as_str().ok_or_else(ApiError::invalid)?)?;
                    if token.version != 1
                        || token.actor != actor
                        || token.author_id != author
                        || token.post_id != post
                        || token.request_key != key()?
                    {
                        return Err(ApiError::invalid());
                    }
                    p.as_object_mut().unwrap().remove("token");
                    p["root_id"] = json!(token.root_id);
                    p["intent_expires_at"] = json!(token.expires_at);
                } else {
                    id(&p, "root_id")?;
                    id(&p, "parent_id")?;
                }
                p["author_id"] = json!(author);
                p["post_id"] = json!(post);
                (p, "comment-create")
            }
            ("DELETE", ["comments", root, comment]) => {
                fields(&body, &[], &[])?;
                (
                    json!({"root_id":parse(root)?,"comment_id":parse(comment)?}),
                    "comment",
                )
            }
            _ => {
                return Err(ApiError {
                    status: 404,
                    code: "NOT_FOUND",
                });
            }
        };
        validate(&payload)?;
        service.mutation(actor, op, key()?, payload.take())
    });
    let result = if let Some(budget) = request_budget {
        match tokio::time::timeout(
            (started + budget).saturating_duration_since(std::time::Instant::now()),
            operation,
        )
        .await
        {
            Ok(r) => r,
            Err(_) => {
                return error(
                    if pending_authority.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                        ApiError::unavailable()
                    } else {
                        ApiError {
                            status: 504,
                            code: "DEADLINE",
                        }
                    },
                );
            }
        }
    } else {
        operation.await
    };
    match result {
        Ok(Ok(v)) => {
            let status = v["status"].as_u64().unwrap_or(200) as u16;
            let mut response = (
                StatusCode::from_u16(status).unwrap_or(StatusCode::OK),
                axum::Json(if status >= 400 {
                    json!({"error":{"code":v["body"]["code"]}})
                } else {
                    v["body"].clone()
                }),
            )
                .into_response();
            if status == 429 {
                response
                    .headers_mut()
                    .insert("retry-after", header::HeaderValue::from_static("1"));
            }
            if let Some(identity) = v.get("owner_commit_identity") {
                if let Ok(value) = header::HeaderValue::from_str(&identity.to_string()) {
                    response
                        .headers_mut()
                        .insert("x-owner-commit-identity", value);
                }
            }
            if status == 429 {
                response
                    .headers_mut()
                    .insert("retry-after", header::HeaderValue::from_static("1"));
            }
            response
        }
        Ok(Err(e)) => error(e),
        Err(_) => error(ApiError::unavailable()),
    }
}
fn error(e: ApiError) -> Response {
    let mut response = (
        StatusCode::from_u16(e.status).unwrap(),
        axum::Json(json!({"error":{"code":e.code}})),
    )
        .into_response();
    if e.status == 429 {
        response
            .headers_mut()
            .insert("retry-after", header::HeaderValue::from_static("1"));
    }
    response
}
fn fields(v: &Value, allowed: &[&str], required: &[&str]) -> Result<(), ApiError> {
    let m = v.as_object().ok_or_else(ApiError::invalid)?;
    if m.keys().any(|k| !allowed.contains(&k.as_str()))
        || required.iter().any(|k| !m.contains_key(*k))
    {
        Err(ApiError::invalid())
    } else {
        Ok(())
    }
}
fn validate(v: &Value) -> Result<(), ApiError> {
    if v.get("active").is_some_and(|x| !x.is_boolean())
        || v.get("body")
            .is_some_and(|x| x.as_str().is_none_or(|s| s.len() > 2048))
        || v.get("media_key")
            .is_some_and(|x| !x.is_null() && x.as_str().is_none_or(|s| s.len() > 512))
        || v.get("display_name")
            .is_some_and(|x| x.as_str().is_none_or(|s| s.chars().count() > 80))
    {
        return Err(ApiError::invalid());
    }
    Ok(())
}

fn query_fields(
    method: &str,
    parts: &[&str],
    query: &str,
) -> Result<HashMap<String, String>, ApiError> {
    let allowed: &[&str] = match (method, parts) {
        ("GET", ["feed"])
        | ("GET", ["users", _, "posts"])
        | ("GET", ["posts", _, _, "comments"]) => &["limit", "cursor"],
        ("GET", ["me", "follows"]) => &["cursor"],
        ("GET", ["comments", _, "subtree"]) => &["parent", "cursor"],
        ("GET", ["me", "requests", _, _, _]) => &["root_id"],
        _ => &[],
    };
    let pairs: Vec<(String, String)> =
        serde_urlencoded::from_str(query).map_err(|_| ApiError::invalid())?;
    let mut result = HashMap::new();
    for (key, value) in pairs {
        if !allowed.contains(&key.as_str()) || result.insert(key, value).is_some() {
            return Err(ApiError::invalid());
        }
    }
    Ok(result)
}
