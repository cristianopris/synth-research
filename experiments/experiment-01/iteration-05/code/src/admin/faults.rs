use crate::common::{AnyError, Config, pair_bucket, user_bucket};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs, thread,
    time::{Duration, Instant},
};
use uuid::Uuid;
fn http(
    method: &str,
    path: &str,
    actor: Uuid,
    body: Value,
    key: Option<Uuid>,
) -> Result<(u16, Value), AnyError> {
    let auth: HashMap<String, Uuid> =
        serde_json::from_slice(&fs::read("/secrets/auth-tokens.json")?)?;
    let token = auth
        .iter()
        .find(|(_, u)| **u == actor)
        .map(|(t, _)| t)
        .ok_or("actor token missing")?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        let client = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(&fs::read(
                "/secrets/ca.crt",
            )?)?)
            .timeout(Duration::from_secs(10))
            .build()?;
        let base = std::env::var("API_BASE_URL").unwrap_or_else(|_| "https://api:8443".into());
        let mut request = client
            .request(method.parse()?, format!("{base}{path}"))
            .bearer_auth(token);
        if method != "GET" {
            request = request.json(&body);
        }
        if let Some(k) = key {
            request = request.header("Idempotency-Key", k.to_string());
        }
        let response = request.send().await?;
        let status = response.status().as_u16();
        Ok((status, response.json().await?))
    })
}
pub fn run(args: &[String]) -> Result<(), AnyError> {
    fs::create_dir_all("/results")?;
    let phase = args.get(1).map(String::as_str).unwrap_or("prepare");
    let c = Config::from_env()?;
    match phase {
        "prepare" => {
            let mut source = c.shard(0)?;
            let eligible: std::collections::HashSet<Uuid> = source
                .query(
                    "SELECT id FROM users WHERE state='ACTIVE' AND feed_mode='PUSH'",
                    &[],
                )?
                .iter()
                .map(|r| r.get(0))
                .collect();
            let mut degree = HashMap::<Uuid, i64>::new();
            for n in 0..4 {
                for r in c.shard(n)?.query(
                    "SELECT followee_id,count(*) FROM follows WHERE active GROUP BY 1",
                    &[],
                )? {
                    let u: Uuid = r.get(0);
                    if eligible.contains(&u) {
                        *degree.entry(u).or_default() += r.get::<_, i64>(1);
                    }
                }
            }
            let author = *degree
                .iter()
                .max_by_key(|(id, n)| (**n, **id))
                .ok_or("fault probe requires nonzero follower PUSH author on shard0")?
                .0;
            let incarnation: Uuid = source
                .query_one("SELECT incarnation FROM source_identity", &[])?
                .get(0);
            let outage=c.shard(2)?.query_one("SELECT author_id,post_id FROM posts WHERE state='LIVE' ORDER BY post_id DESC LIMIT 1",&[])?;
            let viewers: Vec<Uuid> = c
                .shard(1)?
                .query(
                    "SELECT id FROM users WHERE state='ACTIVE' ORDER BY id LIMIT 100",
                    &[],
                )?
                .iter()
                .map(|r| r.get(0))
                .collect();
            let posts = source.query("SELECT author_id,post_id FROM posts WHERE state='LIVE' ORDER BY post_id DESC LIMIT 100", &[])?;
            let pair = posts
                .iter()
                .find_map(|p| {
                    let author: Uuid = p.get(0);
                    viewers
                        .iter()
                        .find(|viewer| **viewer != author && pair_bucket(**viewer, author) % 4 == 2)
                        .map(|viewer| (*viewer, author, p.get::<_, Uuid>(1)))
                })
                .ok_or("no isolated PAIR-owner outage pair")?;
            let result = json!({"author":author,"incarnation":incarnation,"outage_author":outage.get::<_,Uuid>(0),"outage_post":outage.get::<_,Uuid>(1),"block_outage_viewer":pair.0,"block_outage_author":pair.1,"block_outage_post":pair.2});
            fs::write(
                "/results/fault-state.json",
                serde_json::to_vec_pretty(&result)?,
            )?;
        }
        "publish" => {
            for i in 0..4 {
                c.shard(i)?
                    .batch_execute("UPDATE feed_state SET admission_fenced=false")?;
            }
            let mut state: Value = serde_json::from_slice(&fs::read("/results/fault-state.json")?)?;
            let author: Uuid = state["author"].as_str().ok_or("author")?.parse()?;
            let key = Uuid::now_v7();
            let (status, response) = http(
                "POST",
                "/posts",
                author,
                json!({"body":"fault matrix durable post"}),
                Some(key),
            )?;
            if status != 201 {
                return Err(format!("fault publish HTTP {status}: {response}").into());
            }
            state["post"] = response["post_id"].clone();
            state["key"] = json!(key);
            fs::write(
                "/results/fault-state.json",
                serde_json::to_vec_pretty(&state)?,
            )?;
            fs::write(
                format!("/results/fault-post-{key}.json"),
                serde_json::to_vec_pretty(&state)?,
            )?;
        }
        "pending" => {
            let state: Value = serde_json::from_slice(&fs::read("/results/fault-state.json")?)?;
            let post = state["post"].as_str().ok_or("post")?;
            let mut db = c.shard(0)?;
            let event = db.query_one(
                "SELECT event_id FROM outbox WHERE kind='PostCreated' AND payload->>'post_id'=$1",
                &[&post],
            )?;
            let event: Uuid = event.get(0);
            if db
                .query_opt(
                    "SELECT \"offset\" FROM journal_events WHERE event_id=$1",
                    &[&event],
                )?
                .is_some()
            {
                return Err("capture progressed while worker stopped".into());
            }
        }
        "drain" => {
            let state: Value = serde_json::from_slice(&fs::read("/results/fault-state.json")?)?;
            let author: Uuid = state["author"].as_str().ok_or("author")?.parse()?;
            let post: Uuid = state["post"].as_str().ok_or("post")?.parse()?;
            let expected: Uuid = state["incarnation"]
                .as_str()
                .ok_or("incarnation")?
                .parse()?;
            let actual: Uuid = c
                .shard(0)?
                .query_one("SELECT incarnation FROM source_identity", &[])?
                .get(0);
            if expected != actual {
                return Err("normal crash/restart changed source incarnation".into());
            }
            let end = Instant::now() + Duration::from_secs(60);
            loop {
                let mut complete = true;
                for n in 0..4 {
                    let mut db = c.shard(n)?;
                    let generation: i64 = db
                        .query_one("SELECT active_generation FROM feed_state", &[])?
                        .get(0);
                    let expected:std::collections::HashSet<(Uuid,i64)>=db.query("SELECT follower_id,edge_version FROM follows WHERE active AND followee_id=$1",&[&author])?.iter().map(|r|(r.get(0),r.get(1))).collect();
                    let actual:std::collections::HashSet<(Uuid,i64)>=db.query(&format!("SELECT viewer_id,follow_version FROM feed_g_{generation} WHERE author_id=$1 AND post_id=$2"),&[&author,&post])?.iter().map(|r|(r.get(0),r.get(1))).collect();
                    complete &= expected == actual;
                }
                if complete {
                    break;
                }
                if Instant::now() > end {
                    return Err("fault post failed exact recipient drain within60s".into());
                }
                thread::sleep(Duration::from_millis(100));
            }
            let (status, response) = http(
                "GET",
                &format!("/posts/{author}/{post}"),
                author,
                Value::Null,
                None,
            )?;
            if status != 200 || response["body"] != "fault matrix durable post" {
                return Err("durable post lost or body changed".into());
            }
            let (status, retry) = http(
                "POST",
                "/posts",
                author,
                json!({"body":"fault matrix durable post"}),
                Some(state["key"].as_str().ok_or("key")?.parse()?),
            )?;
            if status != 201 || retry["post_id"] != state["post"] {
                return Err("post retry after recovery is not stable".into());
            }
        }
        "outage-block" => {
            let state: Value = serde_json::from_slice(&fs::read("/results/fault-state.json")?)?;
            let viewer: Uuid = state["block_outage_viewer"]
                .as_str()
                .ok_or("block viewer")?
                .parse()?;
            let author: Uuid = state["block_outage_author"]
                .as_str()
                .ok_or("block author")?
                .parse()?;
            let post = state["block_outage_post"].as_str().ok_or("block post")?;
            if viewer == author
                || user_bucket(viewer) % 4 == 2
                || user_bucket(author) % 4 == 2
                || pair_bucket(viewer, author) % 4 != 2
            {
                return Err("block outage probe must isolate PAIR owner shard2".into());
            }
            let began = Instant::now();
            let (status, response) = http(
                "GET",
                &format!("/posts/{author}/{post}"),
                viewer,
                Value::Null,
                None,
            )?;
            let evidence = json!({"status":status,"response":response,"latency_ms":began.elapsed().as_secs_f64()*1000.,"viewer":viewer,"author":author,"post":post,"healthy_user_owners":[user_bucket(viewer)%4,user_bucket(author)%4],"unavailable_pair_owner":2});
            fs::write(
                "/results/fault-block-owner-outage.json",
                serde_json::to_vec_pretty(&evidence)?,
            )?;
            if status != 503 || response["error"]["code"] != "AUTHORITY_UNAVAILABLE" {
                return Err(format!("block owner outage did not fail closed: {evidence}").into());
            }
        }
        "outage" => {
            let state: Value = serde_json::from_slice(&fs::read("/results/fault-state.json")?)?;
            let author: Uuid = state["outage_author"]
                .as_str()
                .ok_or("outage_author")?
                .parse()?;
            let post = state["outage_post"].as_str().ok_or("outage_post")?;
            if user_bucket(author) % 4 != 2 {
                return Err("wrong outage owner".into());
            }
            let (status, response) = http(
                "GET",
                &format!("/posts/{author}/{post}"),
                author,
                Value::Null,
                None,
            )?;
            if status != 503 || response["error"]["code"] != "AUTHORITY_UNAVAILABLE" {
                return Err(
                    format!("owner outage failed closed requirement: {status} {response}").into(),
                );
            }
        }
        // Stage 5 fault-tolerance model phases (src/admin/fault_model.rs).
        "plan" => super::fault_model::prepare(&c)?,
        "under-failure" => super::fault_model::under_failure(
            &c,
            args.get(2).map(String::as_str).ok_or("phase name")?,
            args.get(3).map(String::as_str).unwrap_or("none"),
            args.get(4).map(|s| s.parse()).transpose()?.unwrap_or(12.0),
        )?,
        "recover" => super::fault_model::recover(&c, args.get(2).map(String::as_str).ok_or("phase name")?)?,
        "registration-down" => super::fault_model::registration("registration-down", false)?,
        "registration-up" => super::fault_model::registration("registration-up", true)?,
        "api-burst" => super::fault_model::api_burst(args.get(2).map(|s| s.parse()).transpose()?.unwrap_or(6.0))?,
        "api-retry" => super::fault_model::api_retry(&c)?,
        "route-prepare" => super::fault_model::route_prepare(&c)?,
        "route-move" => super::fault_model::route_move(
            &c,
            args.get(2).map(String::as_str).ok_or("namespace")?,
            args.get(3).is_some_and(|a| a == "back"),
        )?,
        "route-check" => super::fault_model::route_check(&c, args.get(2).map(String::as_str).ok_or("label")?)?,
        _ => return Err("fault-probe prepare|publish|pending|drain|outage|outage-block|plan|under-failure|recover|registration-down|registration-up|api-burst|api-retry|route-prepare|route-move|route-check".into()),
    }
    use std::io::Write;
    writeln!(
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open("/results/fault-probes.jsonl")?,
        "{}",
        json!({"phase":phase,"at":chrono::Utc::now(),"pass":true})
    )?;
    Ok(())
}
