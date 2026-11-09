//! A null driver, for measuring the harness's own latency floor. It answers every action at
//! once with a fixed answer of realistic size (a full 50-post page for feed and author reads).
//! With --forward it passes each request unparsed to another null instance instead, which is
//! the extra hop of a pass-through driver in front of an engine. --work-us spins that long per
//! answered request, standing in for CPU work under a container CPU limit.
use crate::util::{Res, arg};
use axum::{Router, body::Bytes, extract::State, http::header, response::IntoResponse, routing::{get, post}};
use serde_json::{Value, json};
use std::{sync::Arc, time::{Duration, Instant}};

struct Null {
    page: Bytes,
    post: Bytes,
    change: Bytes,
    comment: Bytes,
    other: Bytes,
    forward: Option<(reqwest::Client, String)>,
    work: Duration,
}

/// With --spin, one thread busy-polls (a task that only yields keeps the runtime from parking),
/// so no request waits for a parked thread to wake.
pub fn run(args: &[String]) -> Res<()> {
    if crate::util::flag(args, "--spin") {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        return rt.block_on(async {
            tokio::spawn(async {
                loop {
                    tokio::task::yield_now().await;
                }
            });
            serve(args).await
        });
    }
    let threads: usize = arg(args, "--threads").unwrap_or("2").parse()?;
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build()?;
    rt.block_on(serve(args))
}

fn post_view(i: u128) -> Value {
    json!({
        "post_id": uuid::Uuid::from_u128(0x1000 + i),
        "author_id": uuid::Uuid::from_u128(0x2000 + i),
        "author_handle": format!("user{i:05}"),
        "author_display_name": format!("User {i}"),
        "text": "p".repeat(280),
        "media": null,
        "created_at": "1970-04-29T19:47:00.000Z",
        "like_count": 3,
        "viewer_liked": false,
    })
}

fn ok(result: Value) -> Bytes {
    Bytes::from(json!({"outcome": "ok", "result": result}).to_string())
}

async fn serve(args: &[String]) -> Res<()> {
    let port = arg(args, "--port").unwrap_or("7700");
    let forward = match arg(args, "--forward") {
        Some(u) => Some((
            reqwest::Client::builder().pool_max_idle_per_host(4096).tcp_nodelay(true).build()?,
            format!("{}/act", u.trim_end_matches('/')),
        )),
        None => None,
    };
    let null = Arc::new(Null {
        page: ok(json!({"posts": (0..50).map(post_view).collect::<Vec<_>>(), "next_cursor": "c".repeat(64)})),
        post: ok(json!({"post": post_view(0)})),
        change: ok(json!({"post_id": uuid::Uuid::from_u128(1)})),
        comment: ok(json!({"comment_id": uuid::Uuid::from_u128(2)})),
        other: ok(json!({})),
        forward,
        work: Duration::from_micros(arg(args, "--work-us").unwrap_or("0").parse()?),
    });
    let app = Router::new().route("/ready", get(|| async { "ready" })).route("/act", post(act)).with_state(null);
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn act(State(n): State<Arc<Null>>, body: Bytes) -> impl IntoResponse {
    let json_type = [(header::CONTENT_TYPE, "application/json")];
    let unavailable = Bytes::from_static(br#"{"outcome":"unavailable"}"#);
    if let Some((http, url)) = &n.forward {
        let answer = match http.post(url).header(header::CONTENT_TYPE, "application/json").body(body).send().await {
            Ok(r) => r.bytes().await.unwrap_or(unavailable),
            Err(_) => unavailable,
        };
        return (json_type, answer);
    }
    let Ok(act) = serde_json::from_slice::<crate::wire::Act>(&body) else {
        return (json_type, Bytes::from_static(br#"{"outcome":"invalid"}"#));
    };
    let t = Instant::now();
    while t.elapsed() < n.work {
        std::hint::spin_loop();
    }
    let answer = match act.action.as_str() {
        "read_feed" | "read_author_posts" => n.page.clone(),
        "read_post" => n.post.clone(),
        "comment" | "reply" => n.comment.clone(),
        a if crate::wire::is_change(a) => n.change.clone(),
        _ => n.other.clone(),
    };
    (json_type, answer)
}
