//! TLS endpoint checks run after seeding and before a fresh benchmark reseed.
use crate::common::{AnyError, Config, user_bucket};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    env, fs,
    io::Write,
    sync::{Mutex, OnceLock},
};
use uuid::Uuid;
async fn call(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    method: reqwest::Method,
    path: &str,
    key: Option<Uuid>,
    body: Value,
) -> Result<(u16, Value), AnyError> {
    let start = chrono::Utc::now();
    let method_text = method.to_string();
    let mut request = client
        .request(method, format!("{base}{path}"))
        .bearer_auth(token);
    if let Some(k) = key {
        request = request.header("Idempotency-Key", k.to_string())
    }
    let response = request.json(&body).send().await?;
    let status = response.status().as_u16();
    let identity = response
        .headers()
        .get("x-owner-commit-identity")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| serde_json::from_str::<Value>(s).ok());
    let value = response.json::<Value>().await?;
    record(
        json!({"request_start":start,"response_end":chrono::Utc::now(),"actor_id":ACTORS.get().and_then(|a|a.get(token)),"method":method_text,"path":path.split('?').next().unwrap_or(path),"request_key":key,"payload":redact_intent(body),"status":status,"response":redact_intent(value.clone()),"owner_commit_identity":identity}),
    )?;
    Ok((status, value))
}
fn require(condition: bool, label: &str) -> Result<(), AnyError> {
    if condition {
        Ok(())
    } else {
        Err(format!("API acceptance assertion failed: {label}").into())
    }
}
async fn lose_response_after_commit(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    key: Uuid,
    payload: Value,
    ca: &[u8],
) -> Result<Value, AnyError> {
    use axum::{Json, Router, routing::post};
    use std::{
        net::{Ipv4Addr, SocketAddr, TcpListener},
        sync::Arc,
        time::Duration,
    };
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(
        "/secrets/api.crt",
        "/secrets/api.key",
    )
    .await?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;
    let (sender, receiver) =
        tokio::sync::oneshot::channel::<Result<(Value, Option<Value>), String>>();
    let sender = Arc::new(Mutex::new(Some(sender)));
    let upstream = client.clone();
    let upstream_base = base.to_owned();
    let upstream_token = token.to_owned();
    let expected = payload.clone();
    let start = chrono::Utc::now();
    let app = Router::new().route(
        "/posts",
        post(move |Json(received): Json<Value>| {
            let client = upstream.clone();
            let base = upstream_base.clone();
            let token = upstream_token.clone();
            let sender = sender.clone();
            let expected = expected.clone();
            async move {
                let outcome: Result<(Value, Option<Value>), String> = async {
                    if received != expected {
                        return Err("A03 proxy payload mismatch".to_owned());
                    }
                    let response = client
                        .post(format!("{base}/posts"))
                        .bearer_auth(token)
                        .header("Idempotency-Key", key.to_string())
                        .json(&received)
                        .send()
                        .await
                        .map_err(|e| e.to_string())?;
                    if response.status().as_u16() != 201 {
                        return Err(format!("A03 upstream status{}", response.status()));
                    }
                    let identity = response
                        .headers()
                        .get("x-owner-commit-identity")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|s| serde_json::from_str(s).ok());
                    let body = response.json::<Value>().await.map_err(|e| e.to_string())?;
                    Ok((body, identity))
                }
                .await;
                if let Some(sender) = sender.lock().unwrap().take() {
                    let _ = sender.send(outcome);
                }
                // No downstream HTTP status, headers or body can escape this handler.
                std::future::pending::<axum::response::Response>().await
            }
        }),
    );
    let handle = axum_server::Handle::new();
    let server_handle = handle.clone();
    let server = tokio::spawn(async move {
        axum_server::from_tcp_rustls(listener, tls)
            .handle(server_handle)
            .serve(app.into_make_service())
            .await
    });
    require(
        handle.listening().await == Some(addr),
        "A03 TLS loss proxy listening",
    )?;
    let downstream = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(ca)?)
        .resolve("api", SocketAddr::from((Ipv4Addr::LOCALHOST, addr.port())))
        .timeout(Duration::from_secs(8))
        .build()?;
    let downstream_token = token.to_owned();
    let downstream_body = payload.clone();
    let request = tokio::spawn(async move {
        downstream
            .post(format!("https://api:{}/posts", addr.port()))
            .bearer_auth(downstream_token)
            .header("Idempotency-Key", key.to_string())
            .json(&downstream_body)
            .send()
            .await
    });
    let outcome = tokio::time::timeout(Duration::from_secs(7), receiver).await;
    handle.shutdown();
    let response = request.await?;
    let _ = server.await;
    let (body, identity) = outcome???;
    require(
        response.is_err(),
        "A03 client received no HTTP response after commit",
    )?;
    record(
        json!({"request_start":start,"response_end":chrono::Utc::now(),"actor_id":ACTORS.get().and_then(|a|a.get(token)),"method":"POST","path":"/posts","request_key":key,"payload":payload,"status":null,"transport_error":response.err().map(|e|e.to_string()),"upstream_committed_status":201,"response":body,"owner_commit_identity":identity,"fault":"TLS response suppressed, downstream connection terminated only after durable upstream response"}),
    )?;
    Ok(body)
}
async fn run_inner(config: Config) -> Result<Value, AnyError> {
    let ca = fs::read(env::var("API_CA_FILE").unwrap_or_else(|_| "/secrets/ca.crt".into()))?;
    let client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(&ca)?)
        .timeout(std::time::Duration::from_secs(6))
        .build()?;
    let base = env::var("API_URL").unwrap_or_else(|_| "https://api:8443".into());
    let credentials: HashMap<String, Uuid> = serde_json::from_slice(&fs::read(
        env::var("AUTH_TOKENS_FILE").unwrap_or_else(|_| "/secrets/auth-tokens.json".into()),
    )?)?;
    fs::create_dir_all("/results")?;
    let _ = HISTORY.set(Mutex::new(fs::File::create(
        "/results/api-acceptance-history.jsonl",
    )?));
    let _ = ACTORS.set(credentials.clone());
    let account_credentials = credentials.clone();
    let selection_config = config.clone();
    let ((author_token, author), (viewer_token, viewer)) =
        tokio::task::spawn_blocking(move || select_actors(selection_config, credentials)).await??;
    let mut cases = vec![];
    for (token, target) in [(&viewer_token, author), (&author_token, viewer)] {
        let (s, _) = call(
            &client,
            &base,
            token,
            reqwest::Method::PUT,
            &format!("/me/blocks/{target}"),
            Some(Uuid::now_v7()),
            json!({"active":false}),
        )
        .await?;
        require(s == 200, "unblock test pair")?;
    }
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PUT,
        &format!("/me/follows/{author}"),
        Some(Uuid::now_v7()),
        json!({"active":true}),
    )
    .await?;
    require(s == 200, "follow PULL author")?;
    let key = Uuid::now_v7();
    let mut tasks = vec![];
    for _ in 0..6 {
        let c = client.clone();
        let b = base.clone();
        let t = author_token.clone();
        tasks.push(tokio::spawn(async move {
            call(
                &c,
                &b,
                &t,
                reqwest::Method::POST,
                "/posts",
                Some(key),
                json!({"body":"A01 concurrent"}),
            )
            .await
        }));
    }
    let mut results = vec![];
    for task in tasks {
        results.push(task.await??)
    }
    require(
        results.iter().all(|r| r.0 == 201 && r.1 == results[0].1),
        "A01 exactly one stable response",
    )?;
    let post: Uuid = results[0].1["post_id"]
        .as_str()
        .ok_or("missingpost")?
        .parse()?;
    let identity_config = config.clone();
    tokio::task::spawn_blocking(move||->Result<(),AnyError>{let mut db=identity_config.shard(user_bucket(author)as usize%4)?;let n:i64=db.query_one("SELECT count(*) FROM posts WHERE author_id=$1 AND post_id=$2",&[&author,&post])?.get(0);require(n==1,"A01 one authoritative post")?;let requests:i64=db.query_one("SELECT count(*) FROM request_results WHERE actor_id=$1 AND operation='create-post' AND request_key=$2",&[&author,&key])?.get(0);require(requests==1,"A01 one committed request result")?;let events:i64=db.query_one("SELECT count(*) FROM outbox WHERE kind='PostCreated' AND payload->>'post_id'=$1",&[&post.to_string()])?.get(0);require(events==1,"A01 one outbox transition")?;Ok(())}).await??;
    checkpoint(&mut cases, "A01")?;
    let (s, _) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        "/posts",
        Some(key),
        json!({"body":"A02 changed"}),
    )
    .await?;
    require(s == 409, "A02 changedpayload conflict")?;
    checkpoint(&mut cases, "A02")?;
    let lost = Uuid::now_v7();
    let dropped = lose_response_after_commit(
        &client,
        &base,
        &author_token,
        lost,
        json!({"body":"A03 transport response loss"}),
        &ca,
    )
    .await?;
    let (s, saved) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::GET,
        &format!("/me/requests/create-post/create-post/{lost}"),
        None,
        json!({}),
    )
    .await?;
    require(s == 200, "A03 request result lookup")?;
    let (s, retried) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        "/posts",
        Some(lost),
        json!({"body":"A03 transport response loss"}),
    )
    .await?;
    require(
        s == 201 && saved["body"] == retried && dropped == retried,
        "A03 transport response loss resolved by same-key retry",
    )?;
    let loss_config = config.clone();
    let loss_id: Uuid = retried["post_id"].as_str().ok_or("lost post id")?.parse()?;
    tokio::task::spawn_blocking(move || -> Result<(),AnyError>{let mut db=loss_config.shard(user_bucket(author)as usize%4)?;
        let counts=db.query_one("SELECT (SELECT count(*) FROM posts WHERE author_id=$1 AND post_id=$2),(SELECT count(*) FROM request_results WHERE actor_id=$1 AND operation='create-post' AND request_key=$3),(SELECT count(*) FROM outbox WHERE kind='PostCreated' AND payload->>'post_id'=$4)", &[&author,&loss_id,&lost,&loss_id.to_string()])?;
        require((0..3).all(|i|counts.get::<_,i64>(i)==1),"A03 one post/result/outbox after transport loss")?;Ok(())}).await??;
    checkpoint(&mut cases, "A03")?;
    let like_key = Uuid::now_v7();
    let (s, liked) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PUT,
        &format!("/posts/{author}/{post}/like"),
        Some(like_key),
        json!({"active":true}),
    )
    .await?;
    require(s == 200, "like before delete")?;
    let (s, _) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::DELETE,
        &format!("/posts/{author}/{post}"),
        Some(Uuid::now_v7()),
        json!({}),
    )
    .await?;
    require(s == 200, "delete post")?;
    let (s, retry) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PUT,
        &format!("/posts/{author}/{post}/like"),
        Some(like_key),
        json!({"active":true}),
    )
    .await?;
    require(
        s == 200 && retry == liked,
        "A04 retry precedes deleted target check",
    )?;
    checkpoint(&mut cases, "A04")?;
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/posts/{author}/{post}"),
        None,
        json!({}),
    )
    .await?;
    require(s == 404, "A24 acknowledged post deletion hidden")?;
    checkpoint(&mut cases, "A24")?;
    let mut expected = vec![];
    for _ in 0..70 {
        let (s, p) = call(
            &client,
            &base,
            &author_token,
            reqwest::Method::POST,
            "/posts",
            Some(Uuid::now_v7()),
            json!({"body":"A17 timeline refill"}),
        )
        .await?;
        require(s == 201, "create pagingposts")?;
        expected.push(p["post_id"].as_str().ok_or("postid")?.to_owned());
    }
    expected.sort_by(|a, b| b.cmp(a));
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let mut seen = vec![];
    let mut cursor = None;
    for _ in 0..12 {
        let path = if let Some(t) = &cursor {
            format!("/feed?limit=13&cursor={t}")
        } else {
            "/feed?limit=13".into()
        };
        let (s, p) = call(
            &client,
            &base,
            &viewer_token,
            reqwest::Method::GET,
            &path,
            None,
            json!({}),
        )
        .await?;
        require(
            s == 200 && !p["partial"].as_bool().unwrap_or(true),
            "full pagingresponse",
        )?;
        for item in p["items"].as_array().ok_or("items")? {
            let id = item["post_id"].as_str().ok_or("id")?;
            if expected.iter().any(|p| p == id) {
                seen.push(id.to_owned())
            }
        }
        cursor = p["next_cursor"].as_str().map(str::to_owned);
        if seen.len() >= expected.len() {
            break;
        }
        if cursor.is_none() {
            break;
        }
    }
    require(
        seen == expected,
        "A17/A21 refill and no skipped/repeated consumed ID",
    )?;
    require(
        seen.iter().collect::<HashSet<_>>().len() == seen.len(),
        "A21 unique IDs",
    )?;
    checkpoint(&mut cases, "A17")?;
    checkpoint(&mut cases, "A21")?;
    let (s, p) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        "/feed?limit=1",
        None,
        json!({}),
    )
    .await?;
    require(s == 200, "cursor firstpage")?;
    let cursor = p["next_cursor"].as_str().ok_or("cursorrequired")?;
    let (unfollow_status, unfollow) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PUT,
        &format!("/me/follows/{author}"),
        Some(Uuid::now_v7()),
        json!({"active":false}),
    )
    .await?;
    require(
        unfollow_status == 200
            && unfollow["active"] == false
            && unfollow["graph_version"]
                .as_i64()
                .ok_or("unfollow graphversion")?
                > p["graph_version"].as_i64().ok_or("feed graphversion")?,
        "A20 acknowledged actual graph transition",
    )?;
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/feed?limit=1&cursor={cursor}"),
        None,
        json!({}),
    )
    .await?;
    require(s == 409, "A20 graphcursor reset")?;
    checkpoint(&mut cases, "A20")?;
    let (refollow_status, refollow) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PUT,
        &format!("/me/follows/{author}"),
        Some(Uuid::now_v7()),
        json!({"active":true}),
    )
    .await?;
    require(
        refollow_status == 200
            && refollow["active"] == true
            && refollow["edge_version"]
                .as_i64()
                .ok_or("refollow version")?
                > unfollow["edge_version"]
                    .as_i64()
                    .ok_or("unfollow version")?,
        "successful refollow",
    )?;
    let live = expected[0].parse::<Uuid>()?;
    for (case, token, target) in [
        ("A22", &viewer_token, author),
        ("A23", &author_token, viewer),
    ] {
        let (s, _) = call(
            &client,
            &base,
            token,
            reqwest::Method::PUT,
            &format!("/me/blocks/{target}"),
            Some(Uuid::now_v7()),
            json!({"active":true}),
        )
        .await?;
        require(s == 200, "blockacknowledged")?;
        for path in [
            format!("/posts/{author}/{live}"),
            format!("/users/{author}"),
        ] {
            let (s, _) = call(
                &client,
                &base,
                &viewer_token,
                reqwest::Method::GET,
                &path,
                None,
                json!({}),
            )
            .await?;
            require(s == 404, "both blockdirections hide post/profile")?;
        }
        let (s, p) = call(
            &client,
            &base,
            &viewer_token,
            reqwest::Method::GET,
            "/feed?limit=50",
            None,
            json!({}),
        )
        .await?;
        require(
            s == 200
                && p["items"]
                    .as_array()
                    .ok_or("items")?
                    .iter()
                    .all(|i| i["author_id"] != author.to_string()),
            "acknowledged block reflected in feed",
        )?;
        checkpoint(&mut cases, case)?;
        call(
            &client,
            &base,
            token,
            reqwest::Method::PUT,
            &format!("/me/blocks/{target}"),
            Some(Uuid::now_v7()),
            json!({"active":false}),
        )
        .await?;
    }
    let overlap_report = overlap_visibility(
        &client,
        &base,
        &viewer_token,
        &author_token,
        viewer,
        author,
        &ca,
    )
    .await?;
    fs::write(
        "/results/api-acceptance-A28.json",
        serde_json::to_vec_pretty(&overlap_report)?,
    )?;
    checkpoint(&mut cases, "A28")?;
    // Independent account deletion coverage precedes depth/path tests.
    let account_config = config.clone();
    let (account_token, account) =
        tokio::task::spawn_blocking(move || -> Result<(String, Uuid), AnyError> {
            let mut ordered: Vec<_> = account_credentials.into_iter().collect();
            ordered.sort_by(|a, b| a.0.cmp(&b.0));
            for (token, id) in ordered {
                if id == author || id == viewer {
                    continue;
                }
                if account_config
                    .shard(user_bucket(id) as usize % 4)?
                    .query_opt("SELECT 1 FROM users WHERE id=$1 AND state='ACTIVE'", &[&id])?
                    .is_some()
                {
                    return Ok((token, id));
                }
            }
            Err("independent ACTIVE account credential required".into())
        })
        .await??;
    let (s, account_post) = call(
        &client,
        &base,
        &account_token,
        reqwest::Method::POST,
        "/posts",
        Some(Uuid::now_v7()),
        json!({"body":"A25 independent account deletion"}),
    )
    .await?;
    require(s == 201, "A25 independent post commit")?;
    let account_post = account_post["post_id"].as_str().ok_or("account post id")?;
    let (s, _) = call(
        &client,
        &base,
        &account_token,
        reqwest::Method::DELETE,
        "/me",
        Some(Uuid::now_v7()),
        json!({}),
    )
    .await?;
    require(s == 200, "A25 account delete acknowledged")?;
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/posts/{account}/{account_post}"),
        None,
        json!({}),
    )
    .await?;
    require(s == 404, "A25 deleted account body hidden")?;
    checkpoint(&mut cases, "A25")?;
    let create_key = Uuid::now_v7();
    let (s, intent) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{live}/comment-intents"),
        None,
        json!({"request_key":create_key}),
    )
    .await?;
    require(s == 200, "rootintent")?;
    let (s, root) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{live}/comments"),
        Some(create_key),
        json!({"body":"root","token":intent["token"]}),
    )
    .await?;
    require(s == 201, "rootcreation")?;
    let rootid: Uuid = root["root_id"].as_str().ok_or("rootid")?.parse()?;
    let mut parent = rootid;
    for depth in 1..=63 {
        let (s, reply) = call(
            &client,
            &base,
            &viewer_token,
            reqwest::Method::POST,
            &format!("/posts/{author}/{live}/comments"),
            Some(Uuid::now_v7()),
            json!({"body":format!("depth{depth}"),"root_id":rootid,"parent_id":parent}),
        )
        .await?;
        require(s == 201, "depth<=63 accepted")?;
        parent = reply["comment_id"].as_str().ok_or("commentid")?.parse()?;
    }
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{live}/comments"),
        Some(Uuid::now_v7()),
        json!({"body":"depth64","root_id":rootid,"parent_id":parent}),
    )
    .await?;
    require(s == 400, "A48 depth64 rejected")?;
    checkpoint(&mut cases, "A48")?;
    let other = Uuid::now_v7();
    let (s, intent2) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{live}/comment-intents"),
        None,
        json!({"request_key":other}),
    )
    .await?;
    require(s == 200, "secondintent")?;
    let (s, second) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{live}/comments"),
        Some(other),
        json!({"body":"secondroot","token":intent2["token"]}),
    )
    .await?;
    require(s == 201, "secondroot")?;
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{live}/comments"),
        Some(Uuid::now_v7()),
        json!({"body":"wrongthread","root_id":second["root_id"],"parent_id":rootid}),
    )
    .await?;
    require(s == 400, "A47 cross-thread parent rejected")?;
    checkpoint(&mut cases, "A47")?;
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::DELETE,
        &format!("/comments/{rootid}/{rootid}"),
        Some(Uuid::now_v7()),
        json!({}),
    )
    .await?;
    require(s == 200, "deleteparent")?;
    let (s, tree) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/comments/{rootid}/subtree"),
        None,
        json!({}),
    )
    .await?;
    let items = tree["items"].as_array().ok_or("treeitems")?;
    require(
        s == 200
            && items.len() == 64
            && items[0]["placeholder"] == true
            && items[0].get("body").is_none()
            && items[0].get("author_id").is_none()
            && items[63]["placeholder"] == false,
        "A46 tombstone placeholder preserves visible descendants",
    )?;
    checkpoint(&mut cases, "A46")?;
    Ok(
        json!({"suite":"TLS API focused semantic checks","started_after_seed":true,"must_reseed_before_benchmark":true,"cases":cases,"status":"passed","a03_method":"Verified TLS proxy forwards to actual API, waits for durable201, then terminates downstream connection before any HTTP response. Client send failed without headers; request lookup/retry recovered exact response. One post/result/outbox asserted.","excluded":"Owner process outages, equal-timestamp/cross-week/candidate-cap/expiry and complete live-history fault injection require separate cases; this report does not claim them."}),
    )
}

fn select_actors(
    config: Config,
    credentials: HashMap<String, Uuid>,
) -> Result<((String, Uuid), (String, Uuid)), AnyError> {
    let mut pull = None;
    let mut viewer = None;
    let mut ordered: Vec<_> = credentials.into_iter().collect();
    ordered.sort_by(|a, b| a.0.cmp(&b.0));
    for (token, id) in ordered {
        let mut db = config.shard(user_bucket(id) as usize % 4)?;
        if let Some(row) = db.query_opt("SELECT state,feed_mode FROM users WHERE id=$1", &[&id])? {
            if row.get::<_, String>(0) == "ACTIVE" {
                if row.get::<_, String>(1) == "PULL" && pull.is_none() {
                    pull = Some((token, id))
                } else if viewer.is_none() {
                    viewer = Some((token, id))
                }
            }
        }
        if pull.is_some() && viewer.is_some() {
            break;
        }
    }
    Ok((
        pull.ok_or("seeded PULL author credential required")?,
        viewer.ok_or("active viewer credential required")?,
    ))
}

static HISTORY: OnceLock<Mutex<fs::File>> = OnceLock::new();
static ACTORS: OnceLock<HashMap<String, Uuid>> = OnceLock::new();
fn redact_intent(mut value: Value) -> Value {
    if let Some(map) = value.as_object_mut() {
        if map.remove("token").is_some() {
            map.insert("intent_token_omitted".into(), json!(true));
        }
    }
    value
}
fn record(value: Value) -> Result<(), AnyError> {
    if let Some(file) = HISTORY.get() {
        let mut file = file.lock().unwrap();
        serde_json::to_writer(&mut *file, &value)?;
        file.write_all(b"\n")?;
    }
    Ok(())
}

pub async fn run(config: Config) -> Result<Value, AnyError> {
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/api-acceptance-progress.json",
        serde_json::to_vec_pretty(
            &json!({"status":"in_progress","completed_cases":[],"started_at":chrono::Utc::now()}),
        )?,
    )?;
    let result = run_inner(config).await;
    let mut progress: Value = fs::read("/results/api-acceptance-progress.json")
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_else(|| json!({"completed_cases":[]}));
    progress["status"] = json!(if result.is_ok() { "passed" } else { "failed" });
    if let Err(error) = &result {
        progress["error"] = json!(error.to_string());
    }
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/api-acceptance-progress.json",
        serde_json::to_vec_pretty(&progress)?,
    )?;
    result
}
fn checkpoint(cases: &mut Vec<&'static str>, case: &'static str) -> Result<(), AnyError> {
    cases.push(case);
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/api-acceptance-progress.json",
        serde_json::to_vec_pretty(
            &json!({"status":"in_progress","completed_cases":cases,"checkpoint_at":chrono::Utc::now(),"a03_method":"Verified TLS proxy suppresses all downstream response bytes and closes after upstream durable201; original client sees transport failure, exact outcome recovered by lookup/retry."}),
        )?,
    )?;
    Ok(())
}

async fn overlap_visibility(
    client: &reqwest::Client,
    base: &str,
    viewer_token: &str,
    author_token: &str,
    viewer: Uuid,
    author: Uuid,
    ca: &[u8],
) -> Result<Value, AnyError> {
    use axum::{
        Json, Router,
        http::{StatusCode, header},
        response::IntoResponse,
        routing::put,
    };
    use std::{
        net::{Ipv4Addr, SocketAddr, TcpListener},
        sync::Arc,
        time::Duration,
    };
    let mut observations = Vec::new();
    fn observation(
        actor: Uuid,
        method: &str,
        path: &str,
        payload: Value,
        key: Option<Uuid>,
        start: chrono::DateTime<chrono::Utc>,
        end: chrono::DateTime<chrono::Utc>,
        status: u16,
        mut body: Value,
    ) -> Value {
        // The independent temporal oracle checks the controlled author subset.
        if path == "/feed" {
            body["items"]
                .as_array_mut()
                .unwrap()
                .retain(|i| i["author_id"] == payload["controlled_author"]);
        }
        body["_wire"] = json!({"actor":actor,"method":method,"path":path,"body":payload,"key":key});
        json!({"status":status,"start_utc":start,"end_utc":end,"response":body})
    }
    for (actor, token, target) in [
        (viewer, viewer_token, author),
        (author, author_token, viewer),
    ] {
        let path = format!("/me/blocks/{target}");
        let key = Some(Uuid::now_v7());
        let start = chrono::Utc::now();
        let (s, body) = call(
            client,
            base,
            token,
            reqwest::Method::PUT,
            &path,
            key,
            json!({"active":false}),
        )
        .await?;
        require(s == 200, "A28 pair initially unblocked")?;
        observations.push(observation(
            actor,
            "PUT",
            &path,
            json!({"active":false}),
            key,
            start,
            chrono::Utc::now(),
            s,
            body,
        ));
    }
    let path = format!("/me/follows/{author}");
    let key = Some(Uuid::now_v7());
    let start = chrono::Utc::now();
    let (s, body) = call(
        client,
        base,
        viewer_token,
        reqwest::Method::PUT,
        &path,
        key,
        json!({"active":true}),
    )
    .await?;
    require(s == 200, "A28 authoritative follow")?;
    observations.push(observation(
        viewer,
        "PUT",
        &path,
        json!({"active":true}),
        key,
        start,
        chrono::Utc::now(),
        s,
        body,
    ));
    let (s, post) = call(
        client,
        base,
        author_token,
        reqwest::Method::POST,
        "/posts",
        Some(Uuid::now_v7()),
        json!({"body":"A28 controlled overlapping block"}),
    )
    .await?;
    require(s == 201, "A28 control post committed")?;
    let post_id = post["post_id"].as_str().ok_or("A28 post id")?.to_owned();
    let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(
        "/secrets/api.crt",
        "/secrets/api.key",
    )
    .await?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;
    let (entered_sender, entered_receiver) = tokio::sync::oneshot::channel();
    let entered = Arc::new(Mutex::new(Some(entered_sender)));
    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let upstream = client.clone();
    let upstream_base = base.to_owned();
    let upstream_token = viewer_token.to_owned();
    let block_key = Uuid::now_v7();
    let block_path = format!("/me/blocks/{author}");
    let handler_path = block_path.clone();
    let app = Router::new().route(
        &block_path,
        put(move |Json(payload): Json<Value>| {
            let client = upstream.clone();
            let base = upstream_base.clone();
            let token = upstream_token.clone();
            let entered = entered.clone();
            let release = handler_release.clone();
            let path = handler_path.clone();
            async move {
                if let Some(sender) = entered.lock().unwrap().take() {
                    let _ = sender.send(());
                }
                release.notified().await;
                match client
                    .put(format!("{base}{path}"))
                    .bearer_auth(token)
                    .header("Idempotency-Key", block_key.to_string())
                    .json(&payload)
                    .send()
                    .await
                {
                    Ok(response) => {
                        let status = response.status();
                        let identity = response.headers().get("x-owner-commit-identity").cloned();
                        match response.json::<Value>().await {
                            Ok(body) => {
                                let mut response = (status, Json(body)).into_response();
                                if let Some(identity) = identity {
                                    response.headers_mut().insert(
                                        header::HeaderName::from_static("x-owner-commit-identity"),
                                        identity,
                                    );
                                }
                                response
                            }
                            Err(_) => StatusCode::BAD_GATEWAY.into_response(),
                        }
                    }
                    Err(_) => StatusCode::BAD_GATEWAY.into_response(),
                }
            }
        }),
    );
    let handle = axum_server::Handle::new();
    let server_handle = handle.clone();
    let server = tokio::spawn(async move {
        axum_server::from_tcp_rustls(listener, tls)
            .handle(server_handle)
            .serve(app.into_make_service())
            .await
    });
    require(
        handle.listening().await == Some(addr),
        "A28 TLS gate listening",
    )?;
    let proxy = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(ca)?)
        .resolve("api", SocketAddr::from((Ipv4Addr::LOCALHOST, addr.port())))
        .timeout(Duration::from_secs(8))
        .build()?;
    let proxy_base = format!("https://api:{}", addr.port());
    let token = viewer_token.to_owned();
    let request_path = block_path.clone();
    let block_start = chrono::Utc::now();
    let block = tokio::spawn(async move {
        call(
            &proxy,
            &proxy_base,
            &token,
            reqwest::Method::PUT,
            &request_path,
            Some(block_key),
            json!({"active":true}),
        )
        .await
    });
    let entered_result = tokio::time::timeout(Duration::from_secs(3), entered_receiver).await;
    if entered_result.is_err() {
        release.notify_one();
        handle.shutdown();
        let _ = block.await;
        let _ = server.await;
        return Err("A28 block request did not enter TLS gate".into());
    }
    entered_result??;
    let feed_start = chrono::Utc::now();
    let feed = call(
        client,
        base,
        viewer_token,
        reqwest::Method::GET,
        "/feed?limit=50",
        None,
        json!({}),
    )
    .await;
    let feed_end = chrono::Utc::now();
    release.notify_one();
    let blocked = block.await?;
    let block_end = chrono::Utc::now();
    handle.shutdown();
    let _ = server.await;
    let (s, overlap) = feed?;
    let (block_status, block_body) = blocked?;
    require(
        s == 200
            && overlap["items"]
                .as_array()
                .ok_or("A28 overlap items")?
                .iter()
                .any(|i| i["post_id"] == post_id),
        "A28 controlled overlap permits content before block commits",
    )?;
    require(
        block_status == 200 && block_body["active"] == true,
        "A28 delayed block acknowledged",
    )?;
    require(
        block_start < feed_start && feed_start <= feed_end && feed_end < block_end,
        "A28 proven overlap intervals",
    )?;
    observations.push(observation(
        viewer,
        "GET",
        "/feed",
        json!({"controlled_author":author}),
        None,
        feed_start,
        feed_end,
        s,
        overlap,
    ));
    observations.push(observation(
        viewer,
        "PUT",
        &block_path,
        json!({"active":true}),
        Some(block_key),
        block_start,
        block_end,
        block_status,
        block_body,
    ));
    tokio::time::sleep(Duration::from_millis(1)).await;
    let after_start = chrono::Utc::now();
    let (s, after) = call(
        client,
        base,
        viewer_token,
        reqwest::Method::GET,
        "/feed?limit=50",
        None,
        json!({}),
    )
    .await?;
    require(
        s == 200
            && after["items"]
                .as_array()
                .ok_or("A28 after items")?
                .iter()
                .all(|i| i["author_id"] != author.to_string()),
        "A28 non-overlap acknowledged block hides all target author items",
    )?;
    require(
        block_end < after_start,
        "A28 acknowledged effect precedes next read",
    )?;
    observations.push(observation(
        viewer,
        "GET",
        "/feed",
        json!({"controlled_author":author}),
        None,
        after_start,
        chrono::Utc::now(),
        s,
        after,
    ));
    let (s, _) = call(
        client,
        base,
        viewer_token,
        reqwest::Method::GET,
        &format!("/posts/{author}/{post_id}"),
        None,
        json!({}),
    )
    .await?;
    require(s == 404, "A28 non-overlap direct authority hidden")?;
    let path = "/results/api-acceptance-A28-live-history.jsonl";
    let mut history = fs::File::create(path)?;
    for observation in observations {
        serde_json::to_writer(&mut history, &observation)?;
        history.write_all(b"\n")?;
    }
    history.flush()?;
    let oracle = crate::bench::history::verify_live("/results/fixture.json", path)?;
    let (s, _) = call(
        client,
        base,
        viewer_token,
        reqwest::Method::PUT,
        &block_path,
        Some(Uuid::now_v7()),
        json!({"active":false}),
    )
    .await?;
    require(s == 200, "A28 restore block for following thread tests")?;
    Ok(
        json!({"status":"passed","scope":"controlled viewer/author temporal subset; full raw feed pages remain in API history","overlap":{"block_start":block_start,"feed_start":feed_start,"feed_end":feed_end,"block_end":block_end},"non_overlap_feed_start":after_start,"oracle":oracle,"history":path}),
    )
}

/// Extra section11/12 contract cases omitted by the earlier focused suite.
pub async fn contract(config: Config) -> Result<Value, AnyError> {
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/api-contract-progress.json",
        serde_json::to_vec_pretty(&json!({"status":"in_progress","completed_cases":[]}))?,
    )?;
    let result = contract_inner(config).await;
    let mut progress: Value =
        serde_json::from_slice(&fs::read("/results/api-contract-progress.json")?)?;
    progress["status"] = json!(if result.is_ok() { "passed" } else { "failed" });
    if let Err(error) = &result {
        progress["error"] = json!(error.to_string());
    }
    fs::write(
        "/results/api-contract-progress.json",
        serde_json::to_vec_pretty(&progress)?,
    )?;
    if let Ok(report) = &result {
        fs::write(
            "/results/api-contract.json",
            serde_json::to_vec_pretty(report)?,
        )?;
    }
    result
}
fn contract_owner(
    config: &Config,
    namespace: &str,
    id: Uuid,
) -> Result<postgres::Client, AnyError> {
    let bucket = if namespace == "THREAD" {
        crate::common::thread_bucket(id)
    } else {
        user_bucket(id)
    };
    let row = config.control()?.query_one(
        "SELECT shard_id,state FROM ownership WHERE namespace=$1 AND bucket=$2",
        &[&namespace, &bucket],
    )?;
    require(
        row.get::<_, String>(1) == "ACTIVE",
        "contract fixture requires active owner",
    )?;
    config.shard(row.get::<_, i16>(0) as usize)
}
async fn contract_inner(config: Config) -> Result<Value, AnyError> {
    let ca = fs::read("/secrets/ca.crt")?;
    let client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(&ca)?)
        .timeout(std::time::Duration::from_secs(6))
        .build()?;
    let base = env::var("API_URL").unwrap_or_else(|_| "https://api:8443".into());
    let credentials: HashMap<String, Uuid> =
        serde_json::from_slice(&fs::read("/secrets/auth-tokens.json")?)?;
    let _ = ACTORS.set(credentials.clone());
    let _ = HISTORY.set(Mutex::new(fs::File::create(
        "/results/api-contract-history.jsonl",
    )?));
    let ((author_token, author), (viewer_token, viewer)) = tokio::task::spawn_blocking({
        let selection = config.clone();
        move || select_actors(selection, credentials)
    })
    .await??;
    let mut cases = Vec::new();
    fn checkpoint(cases: &mut Vec<&'static str>, case: &'static str) -> Result<(), AnyError> {
        cases.push(case);
        fs::write(
            "/results/api-contract-progress.json",
            serde_json::to_vec_pretty(
                &json!({"status":"in_progress","completed_cases":cases,"checkpoint_at":chrono::Utc::now()}),
            )?,
        )?;
        Ok(())
    }
    // Valid credentials/payload/key: unknown query data must be rejected before write.
    for path in [
        "/posts?unexpected=1",
        "/posts?limit=1",
        "/posts?unexpected=1&unexpected=2",
    ] {
        let key = Uuid::now_v7();
        let (s, body) = call(
            &client,
            &base,
            &author_token,
            reqwest::Method::POST,
            path,
            Some(key),
            json!({"body":"must not commit invalid query"}),
        )
        .await?;
        require(
            s == 400 && body["error"]["code"] == "INVALID_ARGUMENT",
            "unknown/duplicate mutation query rejected",
        )?;
        let (s, _) = call(
            &client,
            &base,
            &author_token,
            reqwest::Method::GET,
            &format!("/me/requests/create-post/create-post/{key}"),
            None,
            json!({}),
        )
        .await?;
        require(s == 404, "invalid query created no committed result")?;
    }
    for path in [
        "/feed?limit=1&limit=2",
        "/feed?unexpected=1",
        "/feed?limit=1&%6cimit=2",
        "/me/follows?limit=1",
    ] {
        let (s, body) = call(
            &client,
            &base,
            &viewer_token,
            reqwest::Method::GET,
            path,
            None,
            json!({}),
        )
        .await?;
        require(
            s == 400 && body["error"]["code"] == "INVALID_ARGUMENT",
            "unknown/decoded duplicate read query rejected",
        )?;
    }
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/users/{viewer}?limit=1"),
        None,
        json!({}),
    )
    .await?;
    require(s == 400, "profile rejects route-inapplicable query")?;
    checkpoint(&mut cases, "strict-query-before-write")?;
    // Stage 5 fault-tolerance model: a feed page always declares whether it is degraded
    // (an owner was unreachable); with every owner healthy it is complete and says so.
    let (s, page) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        "/feed?limit=50",
        None,
        json!({}),
    )
    .await?;
    let keys: std::collections::BTreeSet<&str> = page
        .as_object()
        .ok_or("feed page object")?
        .keys()
        .map(String::as_str)
        .collect();
    let allowed: std::collections::BTreeSet<&str> = [
        "items",
        "next_cursor",
        "partial",
        "degraded",
        "window_start",
        "upper_id",
        "graph_version",
        "feed_generation",
        "freshness",
        "candidates_examined",
    ]
    .into_iter()
    .collect();
    require(
        s == 200
            && page["degraded"] == json!(false)
            && page["partial"].is_boolean()
            && keys.is_subset(&allowed)
            && [
                "items",
                "next_cursor",
                "partial",
                "degraded",
                "window_start",
                "upper_id",
                "graph_version",
                "feed_generation",
                "freshness",
            ]
            .iter()
            .all(|k| keys.contains(k)),
        "healthy feed page carries degraded=false and only contract fields",
    )?;
    checkpoint(&mut cases, "healthy-feed-not-degraded")?;
    let (s, before) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/users/{viewer}"),
        None,
        json!({}),
    )
    .await?;
    require(s == 200, "current profile")?;
    let key = Uuid::now_v7();
    let body = json!({"display_name":"API contract profile"});
    let (s, updated) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PATCH,
        "/me",
        Some(key),
        body.clone(),
    )
    .await?;
    require(s == 200, "PATCH profile success")?;
    let (s, current) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/users/{viewer}"),
        None,
        json!({}),
    )
    .await?;
    require(
        s == 200 && updated == current,
        "PATCH returns complete same profile shape as GET",
    )?;
    for field in [
        "user_id",
        "handle",
        "display_name",
        "feed_mode",
        "graph_version",
    ] {
        require(
            updated.get(field).is_some(),
            "complete profile field present",
        )?;
    }
    let (s, retry) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PATCH,
        "/me",
        Some(key),
        body,
    )
    .await?;
    require(
        s == 200 && retry == updated,
        "full profile committed retry identical",
    )?;
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PATCH,
        "/me",
        Some(Uuid::now_v7()),
        json!({"display_name":before["display_name"]}),
    )
    .await?;
    require(s == 200, "restore display name")?;
    checkpoint(&mut cases, "full-profile-and-stable-retry")?;
    for (token, target) in [(&viewer_token, author), (&author_token, viewer)] {
        let (s, _) = call(
            &client,
            &base,
            token,
            reqwest::Method::PUT,
            &format!("/me/blocks/{target}"),
            Some(Uuid::now_v7()),
            json!({"active":false}),
        )
        .await?;
        require(s == 200, "root test pair unblocked")?;
    }
    let (s, post) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        "/posts",
        Some(Uuid::now_v7()),
        json!({"body":"root paging contract"}),
    )
    .await?;
    require(s == 201, "root test post durable")?;
    let post = post["post_id"].as_str().ok_or("post id")?.to_owned();
    let mut roots = Vec::new();
    for index in 0..51 {
        let key = Uuid::now_v7();
        let (s, intent) = call(
            &client,
            &base,
            &viewer_token,
            reqwest::Method::POST,
            &format!("/posts/{author}/{post}/comment-intents"),
            None,
            json!({"request_key":key}),
        )
        .await?;
        require(s == 200, "root signed intent")?;
        let (s, root) = call(
            &client,
            &base,
            &viewer_token,
            reqwest::Method::POST,
            &format!("/posts/{author}/{post}/comments"),
            Some(key),
            json!({"body":format!("root{index}"),"token":intent["token"]}),
        )
        .await?;
        require(s == 201, "root durable creation")?;
        roots.push(root["root_id"].as_str().ok_or("root locator")?.to_owned());
    }
    roots.sort_by(|a, b| b.cmp(a));
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let (s, first) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/posts/{author}/{post}/comments?limit=50"),
        None,
        json!({}),
    )
    .await?;
    require(
        s == 200
            && first["items"].as_array().ok_or("roots")?.len() == 50
            && first["partial"] == true,
        "51 roots first50 reports truncated traversal",
    )?;
    let cursor = first["next_cursor"].as_str().ok_or("root continuation")?;
    let (s, duplicate) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/posts/{author}/{post}/comments?cursor={cursor}&cursor={cursor}"),
        None,
        json!({}),
    )
    .await?;
    require(
        s == 400 && duplicate["error"]["code"] == "INVALID_ARGUMENT",
        "duplicate valid cursor rejected",
    )?;
    let (s, last) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/posts/{author}/{post}/comments?limit=50&cursor={cursor}"),
        None,
        json!({}),
    )
    .await?;
    require(
        s == 200
            && last["items"].as_array().ok_or("roots last")?.len() == 1
            && last["partial"] == false
            && last["next_cursor"].is_null(),
        "last root page truthful exhaustion",
    )?;
    let seen: Vec<String> = first["items"]
        .as_array()
        .unwrap()
        .iter()
        .chain(last["items"].as_array().unwrap())
        .map(|r| r["root_id"].as_str().unwrap().to_owned())
        .collect();
    require(
        seen == roots,
        "all51 roots exact descending no repeated or lost locator",
    )?;
    checkpoint(&mut cases, "51-root-partial-and-exact-paging")?;
    // Disclosed offline graph fixture: replace this viewer's graph with 101 live users.
    let fixture_config = config.clone();
    let followees = tokio::task::spawn_blocking(move || -> Result<Vec<Uuid>, AnyError> {
        let mut ids = Vec::new();
        for shard in 0..4 {
            for row in fixture_config.shard(shard)?.query(
                "SELECT id FROM users WHERE state='ACTIVE' AND id<>$1 ORDER BY id LIMIT 101",
                &[&viewer],
            )? {
                ids.push(row.get::<_, Uuid>(0));
            }
        }
        ids.sort();
        ids.dedup();
        ids.truncate(101);
        require(ids.len() == 101, "101 live followee fixture")?;
        let mut db = contract_owner(&fixture_config, "USER", viewer)?;
        let mut tx = db.transaction()?;
        tx.execute("DELETE FROM follows WHERE follower_id=$1", &[&viewer])?;
        for id in &ids {
            tx.execute(
                "INSERT INTO follows VALUES($1,$2,true,1,now())",
                &[&viewer, id],
            )?;
        }
        tx.execute(
            "UPDATE users SET graph_version=graph_version+1,active_followees=101 WHERE id=$1",
            &[&viewer],
        )?;
        tx.commit()?;
        Ok(ids)
    })
    .await??;
    let (s, follows_first) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        "/me/follows",
        None,
        json!({}),
    )
    .await?;
    require(
        s == 200
            && follows_first["items"]
                .as_array()
                .ok_or("follow items")?
                .len()
                == 100,
        "follow page fixed100",
    )?;
    let follow_cursor = follows_first["next_cursor"]
        .as_str()
        .ok_or("follow continuation")?;
    let (s, follows_last) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/me/follows?cursor={follow_cursor}"),
        None,
        json!({}),
    )
    .await?;
    require(
        s == 200
            && follows_last["items"]
                .as_array()
                .ok_or("follow terminal")?
                .len()
                == 1
            && follows_last["next_cursor"].is_null(),
        "follow terminal1",
    )?;
    let seen: Vec<Uuid> = follows_first["items"]
        .as_array()
        .unwrap()
        .iter()
        .chain(follows_last["items"].as_array().unwrap())
        .map(|id| id.as_str().unwrap().parse())
        .collect::<Result<_, _>>()?;
    require(seen == followees, "follow exact ascending traversal")?;
    let (s, _) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::PUT,
        &format!("/me/follows/{}", followees[0]),
        Some(Uuid::now_v7()),
        json!({"active":false}),
    )
    .await?;
    require(s == 200, "acknowledged follow graph transition")?;
    let (s, reset) = call(
        &client,
        &base,
        &viewer_token,
        reqwest::Method::GET,
        &format!("/me/follows?cursor={follow_cursor}"),
        None,
        json!({}),
    )
    .await?;
    require(
        s == 409 && reset["error"]["code"] == "CURSOR_RESET",
        "follow graph resets cursor",
    )?;
    checkpoint(&mut cases, "101-followees-exact-paging-and-reset")?;

    // Explicit nine-day authoritative fixture; timeline has no feed-window restriction.
    let fixture_config = config.clone();
    let old_post=tokio::task::spawn_blocking(move || -> Result<Uuid,AnyError>{
        let mut db=contract_owner(&fixture_config,"USER",author)?;
        Ok(db.query_one("INSERT INTO posts SELECT $1,id,uuid_extract_timestamp(id),post_week(id),'contract nine-day timeline',NULL,'LIVE',1,NULL FROM (SELECT uuidv7(interval '-9 days') id)t RETURNING post_id", &[&author])?.get(0))
    }).await??;
    let mut timeline_cursor = None::<String>;
    let mut found = false;
    let mut previous = None::<Uuid>;
    let mut pages = 0;
    loop {
        let path = timeline_cursor.as_ref().map_or_else(
            || format!("/users/{author}/posts?limit=50"),
            |cursor| format!("/users/{author}/posts?limit=50&cursor={cursor}"),
        );
        let (s, page) = call(
            &client,
            &base,
            &author_token,
            reqwest::Method::GET,
            &path,
            None,
            json!({}),
        )
        .await?;
        require(s == 200, "author history timeline TLS")?;
        pages += 1;
        for item in page["items"].as_array().ok_or("timeline items")? {
            let id: Uuid = item["post_id"].as_str().ok_or("timeline id")?.parse()?;
            require(
                previous.is_none_or(|last| id < last),
                "timeline strict descending no repeats",
            )?;
            previous = Some(id);
            if id == old_post {
                found = true;
                require(
                    item["body"] == "contract nine-day timeline",
                    "old timeline body",
                )?;
            }
        }
        timeline_cursor = page["next_cursor"].as_str().map(str::to_owned);
        if timeline_cursor.is_none() {
            break;
        }
        require(pages < 1000, "bounded fixture timeline pages")?;
    }
    require(found, "timeline retains post older than seven days")?;
    checkpoint(&mut cases, "timeline-older-than-seven-days")?;

    // Test-only trusted historical-token fixture; no production signing change.
    let signer = super::tokens::Signer::new(
        fs::read(
            env::var("API_SIGNING_KEY_FILE").unwrap_or_else(|_| "/secrets/api-signing-key".into()),
        )?,
        None,
    );
    let expired_key = Uuid::now_v7();
    let (s, new_intent) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{post}/comment-intents"),
        None,
        json!({"request_key":expired_key}),
    )
    .await?;
    require(s == 200, "expiry intent issuance")?;
    let mut expired: super::service::Intent = signer
        .verify(new_intent["token"].as_str().ok_or("intent token")?)
        .map_err(|e| format!("intent verification {e:?}"))?;
    expired.expires_at = chrono::Utc::now() - chrono::Duration::seconds(1);
    let expired_token = signer
        .sign(&expired)
        .map_err(|e| format!("intent signing {e:?}"))?;
    let (s, rejected) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{post}/comments"),
        Some(expired_key),
        json!({"body":"expired first root","token":expired_token}),
    )
    .await?;
    require(
        s == 400 && rejected["error"]["code"] == "INVALID_ARGUMENT",
        "expired first creation rejected",
    )?;
    let fixture_config = config.clone();
    let rejected_root = expired.root_id;
    tokio::task::spawn_blocking(move || -> Result<(),AnyError>{ let db=&mut contract_owner(&fixture_config,"THREAD",rejected_root)?; require(db.query_one("SELECT (SELECT count(*) FROM comments WHERE root_id=$1)+(SELECT count(*) FROM request_results WHERE request_key=$2)", &[&rejected_root,&expired_key])?.get::<_,i64>(0)==0,"expired first root no committed row/result") }).await??;
    let cached_key = Uuid::now_v7();
    let (s, cached_intent) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{post}/comment-intents"),
        None,
        json!({"request_key":cached_key}),
    )
    .await?;
    require(s == 200, "cached intent issuance")?;
    let (s, committed) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{post}/comments"),
        Some(cached_key),
        json!({"body":"historical cached root","token":cached_intent["token"]}),
    )
    .await?;
    require(
        s == 201,
        "actual root commit before historical fixture aging",
    )?;
    let mut aged: super::service::Intent = signer
        .verify(cached_intent["token"].as_str().unwrap())
        .map_err(|e| format!("intent verify {e:?}"))?;
    aged.expires_at = chrono::Utc::now() - chrono::Duration::seconds(1);
    let aged_token = signer
        .sign(&aged)
        .map_err(|e| format!("intent sign {e:?}"))?;
    let fixture_config = config.clone();
    let root = aged.root_id;
    let expiry = aged.expires_at;
    let historical_post = post.clone();
    let (historical_hash, historical_saved) = tokio::task::spawn_blocking(move || -> Result<(Vec<u8>,Value),AnyError>{
        let payload=json!({"body":"historical cached root","root_id":root,"author_id":author,"post_id":historical_post,"intent_expires_at":expiry});
        let mut db=contract_owner(&fixture_config,"THREAD",root)?;
        let changed=db.execute("UPDATE request_results SET request_hash=digest(convert_to($1::jsonb::text,'UTF8'),'sha256') WHERE actor_id=$2 AND operation='comment-create' AND request_key=$3", &[&payload,&author,&cached_key])?;
        require(changed==1,&format!("historical fixture requires exactly one committed result on current THREAD owner: root={root}, actor={author}, key={cached_key}, rows={changed}"))?;
        let row=db.query_one("SELECT request_hash,response FROM request_results WHERE actor_id=$1 AND operation='comment-create' AND request_key=$2", &[&author,&cached_key])?;
        Ok((row.get(0),row.get(1)))
    }).await??;
    let (s, replayed) = call(
        &client,
        &base,
        &author_token,
        reqwest::Method::POST,
        &format!("/posts/{author}/{post}/comments"),
        Some(cached_key),
        json!({"body":"historical cached root","token":aged_token}),
    )
    .await?;
    require(
        s == 201 && replayed == committed,
        "historically expired committed root retry immutable",
    )?;
    let fixture_config = config.clone();
    tokio::task::spawn_blocking(move || -> Result<(),AnyError>{
        let row=contract_owner(&fixture_config,"THREAD",root)?.query_one("SELECT request_hash,response FROM request_results WHERE actor_id=$1 AND operation='comment-create' AND request_key=$2", &[&author,&cached_key])?;
        require(row.get::<_,Vec<u8>>(0)==historical_hash && row.get::<_,Value>(1)==historical_saved,"normal TLS replay leaves stored digest and response untouched")
    }).await??;
    checkpoint(
        &mut cases,
        "root-intent-first-expiry-and-historical-cached-retry",
    )?;
    Ok(
        json!({"status":"passed","suite":"additional normative sections11/12 TLS contract","cases":cases,"roots":51,"author":author,"viewer":viewer,"fixture_scope":"offline101-followee graph, nine-day post, signed intent expiry and canonical stored-request expiry aging; committed root response unchanged","must_reseed_before_benchmark":true}),
    )
}
