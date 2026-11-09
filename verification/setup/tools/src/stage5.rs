//! Reference user driver for the stage 5 system (the `synth-public-reference` stack): implements
//! USER-ACTIONS.md against stage 5's HTTPS API. It translates only: no caching, no retries,
//! no filtering. It is the yardstick every check is validated with.
use crate::util::{Res, ms_rfc3339, parse_ts_ms};
use crate::wire::{Act, Answer, PostRef};
use axum::{Json, Router, extract::State, http::StatusCode, routing::{get, post}};
use reqwest::Method;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::{Arc, Mutex, RwLock}, time::{Duration, Instant, SystemTime}};
use uuid::Uuid;

const TOKENS: &str = "/secrets/auth-tokens.json";

struct Driver {
    http: reqwest::Client,
    base: String,
    tokens: RwLock<(Option<SystemTime>, HashMap<Uuid, String>)>,
    provision: Mutex<()>,
}

pub fn run() -> Res<()> {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
    rt.block_on(serve())
}

async fn serve() -> Res<()> {
    let cert = reqwest::Certificate::from_pem(&std::fs::read("/secrets/ca.crt")?)?;
    let http = reqwest::Client::builder()
        .add_root_certificate(cert)
        .pool_max_idle_per_host(512)
        .build()?;
    let base = std::env::var("API_BASE_URL").unwrap_or_else(|_| "https://api:8443".into());
    let d = Arc::new(Driver { http, base, tokens: RwLock::new((None, HashMap::new())), provision: Mutex::new(()) });
    d.reload_tokens()?;
    let app = Router::new()
        .route("/ready", get(ready))
        .route("/act", post(act))
        .with_state(d);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:7700").await?;
    eprintln!("stage 5 reference driver listening on 7700");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn ready(State(d): State<Arc<Driver>>) -> StatusCode {
    let _ = d.reload_tokens();
    let r = d.http.get(format!("{}/ready", d.base)).timeout(Duration::from_secs(3)).send().await;
    match r {
        Ok(r) if r.status().is_success() && !d.tokens.read().unwrap().1.is_empty() => StatusCode::OK,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}

async fn act(State(d): State<Arc<Driver>>, Json(a): Json<Act>) -> Json<Answer> {
    let deadline = Instant::now() + Duration::from_millis(a.deadline_ms);
    Json(match d.perform(&a, deadline).await {
        Ok(answer) => answer,
        Err(e) => {
            eprintln!("driver error on {}: {e}", a.action);
            Answer::of("unavailable")
        }
    })
}

/// What one HTTP exchange with stage 5 came to.
enum Reply {
    Status(u16, Value),
    /// Never connected: nothing was sent.
    Refused,
    /// Sent, but no complete answer: the outcome is unknown.
    Lost,
    Deadline,
}

fn outcome(status: u16, body: &Value) -> &'static str {
    let code = body["error"]["code"].as_str().unwrap_or("");
    match status {
        200..=299 => "ok",
        400 | 422 => "invalid",
        // A rejected credential is the driver's own failure, never a user outcome.
        401 => "driver_unauthenticated",
        403 => "forbidden",
        404 => "not_found",
        409 if code == "CURSOR_RESET" => "restart_paging",
        409 => "invalid",
        429 => "overloaded",
        503 => "unavailable",
        504 => "timed_out",
        _ => "unavailable",
    }
}

fn s(v: &Value, k: &str) -> Res<String> {
    Ok(v[k].as_str().ok_or_else(|| format!("missing {k}"))?.to_owned())
}
fn post_ref(v: &Value) -> Res<PostRef> {
    Ok(serde_json::from_value(v.clone())?)
}
fn ts(v: &Value) -> Value {
    v.as_str().and_then(parse_ts_ms).map(|ms| json!(ms_rfc3339(ms))).unwrap_or(Value::Null)
}
fn post_view(item: &Value) -> Value {
    json!({
        "post_id": item["post_id"], "author_id": item["author_id"],
        "author_handle": item["handle"], "author_display_name": item["display_name"],
        "text": item["body"], "media": item["media_key"], "created_at": ts(&item["post_ts"]),
        "like_count": item["like_count"], "viewer_liked": item["viewer_liked"],
    })
}
fn comment_view(row: &Value) -> Value {
    let mut v = json!({
        "comment_id": row["comment_id"], "parent_id": row["parent_id"],
        "top_comment_id": row["root_id"], "placeholder": row["placeholder"],
    });
    if row["placeholder"] == false {
        v["author_id"] = row["author_id"].clone();
        v["text"] = row["body"].clone();
    }
    v
}
fn profile(v: &Value) -> Value {
    json!({"user_id": v["user_id"], "handle": v["handle"], "display_name": v["display_name"]})
}
fn q(cursor: &Value) -> String {
    cursor.as_str().map(|c| format!("&cursor={c}")).unwrap_or_default()
}

impl Driver {
    fn reload_tokens(&self) -> Res<()> {
        let modified = std::fs::metadata(TOKENS)?.modified()?;
        if self.tokens.read().unwrap().0 == Some(modified) {
            return Ok(());
        }
        let map: HashMap<String, Uuid> = serde_json::from_slice(&std::fs::read(TOKENS)?)?;
        let inverse = map.into_iter().map(|(t, u)| (u, t)).collect();
        *self.tokens.write().unwrap() = (Some(modified), inverse);
        Ok(())
    }
    fn token(&self, user: Option<Uuid>) -> Res<String> {
        let tokens = &self.tokens.read().unwrap().1;
        match user {
            Some(u) => tokens.get(&u).cloned().ok_or_else(|| format!("no credential for user {u}").into()),
            // Stage 5 requires an authenticated caller for registration; any account will do.
            None => tokens.values().min().cloned().ok_or_else(|| "no credentials".into()),
        }
    }
    /// Stage 5's synthetic bearer credentials live in a file the API reloads every second;
    /// a newly registered user gets one there, as its device would after signing up.
    async fn provision(&self, user: Uuid, deadline: Instant) -> Res<()> {
        let _ = self.reload_tokens();
        if self.tokens.read().unwrap().1.contains_key(&user) {
            return Ok(());
        }
        let token = format!("registered-{}", user.simple());
        {
            let _guard = self.provision.lock().unwrap();
            let mut map: HashMap<String, Uuid> = serde_json::from_slice(&std::fs::read(TOKENS)?)?;
            map.insert(token.clone(), user);
            let tmp = format!("{TOKENS}.driver.tmp");
            std::fs::write(&tmp, serde_json::to_vec(&map)?)?;
            std::fs::rename(&tmp, TOKENS)?;
        }
        self.reload_tokens()?;
        // Wait until the API has reloaded the file, so the new user can act at once.
        let until = deadline.max(Instant::now() + Duration::from_secs(4));
        while Instant::now() < until {
            let r = self.http.get(format!("{}/users/{user}", self.base)).bearer_auth(&token).send().await;
            if let Ok(r) = r {
                if r.status().as_u16() != 401 {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err("registered user's credential was not accepted".into())
    }

    async fn call(&self, user: Option<Uuid>, method: Method, path: &str, key: Option<Uuid>, body: Option<Value>, deadline: Instant) -> Res<Reply> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(Reply::Deadline);
        }
        let mut r = self.http.request(method, format!("{}{path}", self.base)).bearer_auth(self.token(user)?).timeout(remaining);
        if let Some(k) = key {
            r = r.header("Idempotency-Key", k.to_string());
        }
        if let Some(b) = body {
            r = r.json(&b);
        }
        match r.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                match resp.bytes().await {
                    Ok(bytes) => Ok(Reply::Status(status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))),
                    Err(e) if e.is_timeout() => Ok(Reply::Deadline),
                    Err(_) => Ok(Reply::Lost),
                }
            }
            Err(e) if e.is_timeout() => Ok(Reply::Deadline),
            Err(e) if e.is_connect() => Ok(Reply::Refused),
            Err(_) => Ok(Reply::Lost),
        }
    }

    /// The answer for an exchange, with `ok` bodies converted by `f`.
    fn answer(reply: Reply, change: bool, f: impl FnOnce(&Value) -> Value) -> Answer {
        match reply {
            Reply::Status(status, body) => {
                let o = outcome(status, &body);
                if o == "ok" { Answer::ok(f(&body)) } else { Answer::of(o) }
            }
            Reply::Refused => Answer::of("unavailable"),
            Reply::Lost => Answer::of(if change { "timed_out" } else { "unavailable" }),
            Reply::Deadline => Answer::of("timed_out"),
        }
    }

    async fn perform(&self, a: &Act, deadline: Instant) -> Res<Answer> {
        let x = &a.args;
        let u = a.user;
        let key = a.key;
        let empty = |_: &Value| json!({});
        let change = crate::wire::is_change(&a.action);
        let put = |path: String, active: bool| (Method::PUT, path, Some(json!({"active": active})));
        let simple = match a.action.as_str() {
            "change_display_name" => Some((Method::PATCH, "/me".to_owned(), Some(json!({"display_name": x["display_name"]})))),
            "delete_account" => Some((Method::DELETE, "/me".to_owned(), Some(json!({})))),
            "follow" | "unfollow" => Some(put(format!("/me/follows/{}", s(x, "target")?), a.action == "follow")),
            "block" | "unblock" => Some(put(format!("/me/blocks/{}", s(x, "target")?), a.action == "block")),
            "like" | "unlike" => {
                let p = post_ref(&x["post"])?;
                Some(put(format!("/posts/{}/{}/like", p.author_id, p.post_id), a.action == "like"))
            }
            "delete_post" => {
                let p = post_ref(&x["post"])?;
                Some((Method::DELETE, format!("/posts/{}/{}", p.author_id, p.post_id), Some(json!({}))))
            }
            "delete_comment" => Some((
                Method::DELETE,
                format!("/comments/{}/{}", s(&x["comment"], "top_comment_id")?, s(&x["comment"], "comment_id")?),
                Some(json!({})),
            )),
            _ => None,
        };
        if let Some((method, path, body)) = simple {
            let r = self.call(u, method, &path, key, body, deadline).await?;
            return Ok(Self::answer(r, change, empty));
        }
        Ok(match a.action.as_str() {
            "register" => {
                let body = json!({"handle": x["handle"], "display_name": x["display_name"]});
                let r = self.call(None, Method::POST, "/users", key, Some(body), deadline).await?;
                let answer = Self::answer(r, true, |b| json!({"user_id": b["user_id"]}));
                if answer.outcome == "ok" {
                    let id: Uuid = s(&answer.result, "user_id")?.parse()?;
                    if self.provision(id, deadline).await.is_err() {
                        return Ok(Answer::of("timed_out"));
                    }
                }
                answer
            }
            "lookup_user" => {
                let r = self.call(u, Method::GET, &format!("/users/{}", s(x, "user_id")?), None, None, deadline).await?;
                Self::answer(r, false, profile)
            }
            "lookup_handle" => {
                let h = s(x, "handle")?;
                if h.is_empty() || !h.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
                    // Not a handle stage 5 could hold, and not expressible in its URL.
                    return Ok(Answer::of("not_found"));
                }
                let r = self.call(u, Method::GET, &format!("/handles/{h}"), None, None, deadline).await?;
                Self::answer(r, false, profile)
            }
            "list_following" => {
                let path = format!("/me/follows?{}", q(&x["cursor"]).trim_start_matches('&'));
                let r = self.call(u, Method::GET, path.trim_end_matches('?'), None, None, deadline).await?;
                Self::answer(r, false, |b| json!({"users": b["items"], "next_cursor": b["next_cursor"]}))
            }
            "create_post" => {
                let body = json!({"body": x["text"], "media_key": x["media"]});
                let r = self.call(u, Method::POST, "/posts", key, Some(body), deadline).await?;
                Self::answer(r, true, |b| json!({"post_id": b["post_id"], "created_at": ts(&b["post_ts"])}))
            }
            "read_post" => {
                let p = post_ref(&x["post"])?;
                let r = self.call(u, Method::GET, &format!("/posts/{}/{}", p.author_id, p.post_id), None, None, deadline).await?;
                Self::answer(r, false, |b| json!({"post": post_view(b)}))
            }
            "comment" => {
                // Stage 5 creates a thread in two steps: an intent names the new thread, then the
                // comment is posted with it. The intent travels with the request key as
                // client_state, so a retry or a lookup names the same thread.
                let p = post_ref(&x["post"])?;
                let intent = match &a.client_state {
                    Some(cs) => serde_json::from_str::<Value>(cs)?,
                    None => {
                        let r = self
                            .call(u, Method::POST, &format!("/posts/{}/{}/comment-intents", p.author_id, p.post_id), None, Some(json!({"request_key": key})), deadline)
                            .await?;
                        let ans = Self::answer(r, false, |b| b.clone());
                        if ans.outcome != "ok" {
                            return Ok(ans);
                        }
                        json!({"token": ans.result["token"], "root_id": ans.result["root_id"]})
                    }
                };
                let body = json!({"body": x["text"], "token": intent["token"]});
                let r = self.call(u, Method::POST, &format!("/posts/{}/{}/comments", p.author_id, p.post_id), key, Some(body), deadline).await?;
                let mut ans = Self::answer(r, true, |b| json!({"comment_id": b["comment_id"]}));
                ans.client_state = Some(intent.to_string());
                ans
            }
            "reply" => {
                let p = post_ref(&x["post"])?;
                let body = json!({"body": x["text"], "root_id": x["parent"]["top_comment_id"], "parent_id": x["parent"]["comment_id"]});
                let r = self.call(u, Method::POST, &format!("/posts/{}/{}/comments", p.author_id, p.post_id), key, Some(body), deadline).await?;
                Self::answer(r, true, |b| json!({"comment_id": b["comment_id"]}))
            }
            "read_comments" => {
                let p = post_ref(&x["post"])?;
                let path = format!("/posts/{}/{}/comments?limit=50{}", p.author_id, p.post_id, q(&x["cursor"]));
                let r = self.call(u, Method::GET, &path, None, None, deadline).await?;
                Self::answer(r, false, |b| json!({
                    "comments": b["items"].as_array().map(|v| v.iter().map(comment_view).collect::<Vec<_>>()).unwrap_or_default(),
                    "next_cursor": b["next_cursor"],
                }))
            }
            "read_replies" => {
                let c = &x["comment"];
                let path = format!("/comments/{}/subtree?parent={}{}", s(c, "top_comment_id")?, s(c, "comment_id")?, q(&x["cursor"]));
                let r = self.call(u, Method::GET, &path, None, None, deadline).await?;
                Self::answer(r, false, |b| json!({
                    "comments": b["items"].as_array().map(|v| v.iter().map(comment_view).collect::<Vec<_>>()).unwrap_or_default(),
                    "next_cursor": b["next_cursor"],
                }))
            }
            "read_feed" => {
                let path = format!("/feed?limit=50{}", q(&x["cursor"]));
                let r = self.call(u, Method::GET, &path, None, None, deadline).await?;
                Self::answer(r, false, |b| json!({
                    "posts": b["items"].as_array().map(|v| v.iter().map(post_view).collect::<Vec<_>>()).unwrap_or_default(),
                    "next_cursor": b["next_cursor"], "partial": b["partial"], "incomplete": b["degraded"],
                }))
            }
            "read_author_posts" => {
                let path = format!("/users/{}/posts?limit=50{}", s(x, "author_id")?, q(&x["cursor"]));
                let r = self.call(u, Method::GET, &path, None, None, deadline).await?;
                Self::answer(r, false, |b| json!({
                    "posts": b["items"].as_array().map(|v| v.iter().map(post_view).collect::<Vec<_>>()).unwrap_or_default(),
                    "next_cursor": b["next_cursor"],
                }))
            }
            "request_outcome" => self.request_outcome(a, deadline).await?,
            other => return Err(format!("unknown action {other}").into()),
        })
    }

    async fn request_outcome(&self, a: &Act, deadline: Instant) -> Res<Answer> {
        let x = &a.args;
        let orig = s(x, "action")?;
        let oa = &x["args"];
        let key: Uuid = s(x, "key")?.parse()?;
        let mut root = None;
        let (op, scope) = match orig.as_str() {
            "change_display_name" => ("profile", "profile".to_owned()),
            "delete_account" => ("account", "account".to_owned()),
            "follow" | "unfollow" => ("follow", format!("follow:{}", s(oa, "target")?)),
            "block" | "unblock" => ("block", format!("block:{}", s(oa, "target")?)),
            "create_post" => ("create-post", "create-post".to_owned()),
            "delete_post" => ("post", format!("post:{}", post_ref(&oa["post"])?.post_id)),
            "like" | "unlike" => {
                let p = post_ref(&oa["post"])?;
                ("like", format!("like:{}:{}", p.author_id, p.post_id))
            }
            "comment" => match &a.client_state {
                Some(cs) => ("comment-create", format!("comment-create:{}", s(&serde_json::from_str(cs)?, "root_id")?)),
                // Without an intent the comment was never sent.
                None => return Ok(Answer::of("not_found")),
            },
            "reply" => ("comment-create", format!("comment-create:{}", s(&oa["parent"], "top_comment_id")?)),
            "delete_comment" => {
                root = Some(s(&oa["comment"], "top_comment_id")?);
                ("comment", format!("comment:{}", s(&oa["comment"], "comment_id")?))
            }
            other => return Err(format!("request_outcome does not cover {other}").into()),
        };
        let path = format!("/me/requests/{op}/{scope}/{key}{}", root.map(|r| format!("?root_id={r}")).unwrap_or_default());
        let r = self.call(a.user, Method::GET, &path, None, None, deadline).await?;
        let ans = Self::answer(r, false, |saved| saved.clone());
        if ans.outcome != "ok" {
            return Ok(ans);
        }
        let saved = ans.result;
        let status = saved["status"].as_u64().unwrap_or(0) as u16;
        let body = &saved["body"];
        let original = outcome(status, &json!({"error": {"code": body["code"]}}));
        let result = if original != "ok" {
            Value::Null
        } else {
            match orig.as_str() {
                "create_post" => json!({"post_id": body["post_id"], "created_at": ts(&body["post_ts"])}),
                "comment" | "reply" => json!({"comment_id": body["comment_id"]}),
                _ => json!({}),
            }
        };
        let mut out = Answer::ok(json!({"outcome": original, "result": result}));
        out.client_state = a.client_state.clone();
        Ok(out)
    }
}
