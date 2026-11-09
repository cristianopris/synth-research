//! Polling completion intervals use source pgoutput COMMIT time, never heartbeat age.
use crate::common::{AnyError, Config, user_bucket};
use serde_json::{Value, json};
use std::{collections::HashMap, fs, io::Write, sync::mpsc, thread, time::Duration};
use uuid::Uuid;
#[derive(Clone)]
pub struct Sample {
    pub identity: Value,
    pub operation: String,
    pub cohort: Value,
}
struct Pending {
    sample: Sample,
    last_incomplete: Option<chrono::DateTime<chrono::Utc>>,
}
pub struct Sampler {
    sender: mpsc::Sender<Option<Sample>>,
    join: thread::JoinHandle<Result<Value, AnyError>>,
}
impl Sampler {
    pub fn start(path: String) -> Result<Self, AnyError> {
        let (tx, rx) = mpsc::channel::<Option<Sample>>();
        let join = thread::spawn(move || {
            let c = Config::from_env()?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            let client = reqwest::Client::builder()
                .add_root_certificate(reqwest::Certificate::from_pem(&fs::read(
                    "/secrets/ca.crt",
                )?)?)
                .timeout(Duration::from_millis(500))
                .build()?;
            let auth: HashMap<String, Uuid> =
                serde_json::from_slice(&fs::read("/secrets/auth-tokens.json")?)?;
            let tokens: HashMap<Uuid, String> = auth.into_iter().map(|(t, u)| (u, t)).collect();
            let base = std::env::var("API_BASE_URL").unwrap_or_else(|_| "https://api:8443".into());
            let mut dbs = (0..4).map(|n| c.shard(n)).collect::<Result<Vec<_>, _>>()?;
            for db in &mut dbs {
                db.batch_execute("SET statement_timeout='250ms'")?;
            }
            let mut owners = [0usize; 256];
            for row in c.control()?.query(
                "SELECT bucket,shard_id FROM ownership WHERE namespace='USER'",
                &[],
            )? {
                owners[row.get::<_, i16>(0) as usize] = row.get::<_, i16>(1) as usize;
            }
            let mut pending: Vec<Pending> = vec![];
            let mut stopping = false;
            let mut records = vec![];
            let mut file = fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(path)?;
            loop {
                while let Ok(message) = rx.try_recv() {
                    match message {
                        Some(sample) => pending.push(Pending {
                            sample,
                            last_incomplete: None,
                        }),
                        None => stopping = true,
                    }
                }
                let now = chrono::Utc::now();
                let mut retained = vec![];
                for mut item in pending.drain(..) {
                    let identity = &item.sample.identity;
                    if identity["event_id"].as_str().is_none() {
                        let record = json!({"kind":"missing_commit_identity","operation":item.sample.operation,"cohort":item.sample.cohort,"coverage_failed":true});
                        writeln!(file, "{record}")?;
                        records.push(record);
                        continue;
                    }
                    let source = identity["source_id"]
                        .as_u64()
                        .ok_or("sample source ID missing")?
                        as usize;
                    let incarnation: Uuid = identity["incarnation"]
                        .as_str()
                        .ok_or("sample incarnation missing")?
                        .parse()?;
                    let event: Uuid = identity["event_id"]
                        .as_str()
                        .ok_or("sample event ID missing")?
                        .parse()?;
                    let row=dbs[source].query_opt("SELECT \"offset\",committed_at,payload FROM journal_events WHERE event_id=$1",&[&event])?;
                    let mut complete = false;
                    let mut mode = None;
                    let mut commit = None;
                    let mut offset = None;
                    let mut post_payload = None;
                    if let Some(row) = row {
                        let off: i64 = row.get(0);
                        let committed: chrono::DateTime<chrono::Utc> = row.get(1);
                        let payload: Value = row.get(2);
                        commit = Some(committed);
                        offset = Some(off);
                        if item.sample.operation == "post" {
                            post_payload = Some(payload.clone());
                            mode = payload["mode"].as_str().map(str::to_owned);
                            if mode.as_deref() == Some("PULL") {
                                complete = true;
                            } else {
                                complete = true;
                                for db in &mut dbs {
                                    complete &=db.query_opt("SELECT feed_done FROM inbox_events WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3",&[&(source as i16),&incarnation,&off])?.is_some_and(|r|r.get::<_,bool>(0));
                                }
                            }
                        } else if item.sample.operation == "follow" {
                            complete = true;
                            for db in &mut dbs {
                                complete &=db.query_opt("SELECT feed_done FROM inbox_events WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3",&[&(source as i16),&incarnation,&off])?.is_some_and(|r|r.get::<_,bool>(0));
                            }
                        } else {
                            let a: Uuid = payload["post_author_id"]
                                .as_str()
                                .ok_or("like sample author missing")?
                                .parse()?;
                            let p: Uuid = payload["post_id"]
                                .as_str()
                                .ok_or("like sample post missing")?
                                .parse()?;
                            let b = payload["source_bucket"]
                                .as_i64()
                                .ok_or("like sample bucket missing")?
                                as i16;
                            let version = payload["version"]
                                .as_i64()
                                .ok_or("like sample version missing")?;
                            let value = payload["n"].as_i64().ok_or("like sample n missing")?;
                            let owner = owners[user_bucket(a) as usize];
                            complete=dbs[owner].query_opt("SELECT version,n FROM like_parts WHERE post_author_id=$1 AND post_id=$2 AND source_bucket=$3",&[&a,&p,&b])?.is_some_and(|r|r.get::<_,i64>(0)>version||(r.get::<_,i64>(0)==version&&r.get::<_,i64>(1)==value));
                        }
                    }
                    if complete {
                        let commit = commit.ok_or("completion without commit")?;
                        let completed = chrono::Utc::now();
                        let kind = if mode.as_deref() == Some("PULL") {
                            "pull_capture_only"
                        } else if item.sample.operation == "post" {
                            "push_final_recipient_completion"
                        } else if item.sample.operation == "follow" {
                            "backfill_final_completion"
                        } else {
                            "counter_component_propagation"
                        };
                        let record = json!({"kind":kind,"identity":identity,"cohort":item.sample.cohort,"source_offset":offset,"author_durable_commit_at":commit,"last_observed_incomplete_at":item.last_incomplete,"first_observed_complete_at":completed,"latency_lower_ms":item.last_incomplete.map(|t|(t-commit).num_microseconds().unwrap_or(0).max(0)as f64/1000.),"latency_upper_ms":(completed-commit).num_microseconds().unwrap_or(0).max(0)as f64/1000.,"clock_method":"pgoutput source COMMIT UTC time and same-VM observer UTC; completion bounded by polling interval, never job transaction timestamp","poll_interval_ms":100});
                        writeln!(file, "{record}")?;
                        records.push(record);
                        if let Some(payload) = post_payload {
                            let author: Uuid = payload["author_id"]
                                .as_str()
                                .ok_or("visibility author missing")?
                                .parse()?;
                            let post: Uuid = payload["post_id"]
                                .as_str()
                                .ok_or("visibility post missing")?
                                .parse()?;
                            let mut viewer = None;
                            for db in &mut dbs {
                                if let Some(row)=db.query_opt("SELECT follower_id FROM follows f JOIN users u ON u.id=f.follower_id WHERE followee_id=$1 AND f.active AND u.state='ACTIVE' ORDER BY follower_id LIMIT 1",&[&author])? {viewer=Some(row.get::<_,Uuid>(0));break;}
                            }
                            if let Some(viewer) = viewer {
                                let token = tokens
                                    .get(&viewer)
                                    .ok_or("visibility viewer token missing")?;
                                let visibility =
                                    runtime.block_on(retrieve(&client, &base, token, post));
                                let observed = chrono::Utc::now();
                                let visibility_record = json!({"kind":if mode.as_deref()==Some("PULL"){"pull_read_visibility"}else{"push_sampled_recipient_read_visibility"},"identity":identity,"cohort":item.sample.cohort,"viewer":viewer,"post_id":post,"found":visibility.0,"attempts":visibility.1,"errors":visibility.2,"author_durable_commit_at":commit,"first_observed_visible_at":if visibility.0{Some(observed)}else{None},"latency_upper_ms":if visibility.0{Some((observed-commit).num_microseconds().unwrap_or(0).max(0)as f64/1000.)}else{None},"clock_method":"same-VM pgoutput COMMIT to completed real TLS all-page feed retrieval; conservative serial observer upper bound","selection":"first deterministic active follower; concurrent blocks/unfollows may censor visibility","maximum_observation_seconds":5});
                                writeln!(file, "{visibility_record}")?;
                                records.push(visibility_record);
                            } else {
                                let record = json!({"kind":"post_visibility_no_eligible_follower","identity":identity,"cohort":item.sample.cohort,"mode":mode,"sampled":false});
                                writeln!(file, "{record}")?;
                                records.push(record);
                            }
                        }
                    } else {
                        item.last_incomplete = Some(now);
                        retained.push(item);
                    }
                }
                pending = retained;
                if stopping {
                    for p in &pending {
                        writeln!(
                            file,
                            "{}",
                            json!({"incomplete":true,"identity":p.sample.identity,"cohort":p.sample.cohort,"operation":p.sample.operation})
                        )?;
                    }
                    break;
                }
                thread::sleep(Duration::from_millis(100));
            }
            // Expensive per-post storage observations happen only after the timed
            // workload and its drain have ended. They must not delay freshness
            // timestamps or introduce feed-table scans into the measured interval.
            let post_samples: Vec<_> = records
                .iter()
                .filter(|r| {
                    matches!(
                        r["kind"].as_str(),
                        Some("pull_capture_only" | "push_final_recipient_completion")
                    )
                })
                .cloned()
                .collect();
            for sample in post_samples {
                let observation = match post_amplification(&mut dbs, &sample["identity"]) {
                    Ok(value) => value,
                    Err(error) => json!({"available":false,"error":error.to_string()}),
                };
                let record = json!({"kind":"post_amplification_after_timing","identity":sample["identity"],"cohort":sample["cohort"],"observed_at":chrono::Utc::now(),"observation":observation});
                writeln!(file, "{record}")?;
                records.push(record);
            }
            Ok(
                json!({"completed_samples":records.iter().filter(|r|["pull_capture_only","push_final_recipient_completion","counter_component_propagation","backfill_final_completion"].contains(&r["kind"].as_str().unwrap_or(""))).count(),"visibility_samples":records.iter().filter(|r|r.get("found").is_some()).count(),"pending_samples":pending.len(),"pending_records":pending.iter().map(|p|json!({"identity":p.sample.identity,"operation":p.sample.operation,"cohort":p.sample.cohort})).collect::<Vec<_>>(),"raw":records,"clock_method":"all containers share Docker VM wall clock; pgoutput commit timestamp authoritative; polling upper bounds conservatively gate freshness","limitations":["Visibility chooses one deterministic active follower per sampled post; concurrent graph changes may censor it and are reported explicitly","Serial SQL/TLS observer adds conservative delay; PULL capture-only samples remain excluded from fanout gate"]}),
            )
        });
        Ok(Self { sender: tx, join })
    }
    pub fn sender(&self) -> mpsc::Sender<Option<Sample>> {
        self.sender.clone()
    }
    pub fn finish(self) -> Result<Value, AnyError> {
        self.sender.send(None)?;
        self.join
            .join()
            .map_err(|_| "completion sampler panicked")?
    }
}

fn per_recipient(value: i64, recipients: i64) -> Option<f64> {
    (value >= 0 && recipients > 0).then(|| value as f64 / recipients as f64)
}

fn post_amplification(
    databases: &mut [postgres::Client],
    identity: &Value,
) -> Result<Value, AnyError> {
    let source = identity["source_id"]
        .as_u64()
        .ok_or("post source missing")? as usize;
    if source >= databases.len() {
        return Err("post source out of range".into());
    }
    let incarnation: Uuid = identity["incarnation"]
        .as_str()
        .ok_or("incarnation missing")?
        .parse()?;
    let event: Uuid = identity["event_id"]
        .as_str()
        .ok_or("event missing")?
        .parse()?;
    let row = databases[source]
        .query_opt(
            "SELECT \"offset\",payload,octet_length(convert_to(to_jsonb(e)::text,'UTF8'))::bigint FROM journal_events e WHERE event_id=$1 AND kind='PostCreated'",
            &[&event],
        )?
        .ok_or("post journal event unavailable")?;
    let offset: i64 = row.get(0);
    let payload: Value = row.get(1);
    let journal_json_bytes: i64 = row.get(2);
    let author: Uuid = payload["author_id"]
        .as_str()
        .ok_or("post author missing")?
        .parse()?;
    let post: Uuid = payload["post_id"]
        .as_str()
        .ok_or("post ID missing")?
        .parse()?;
    let post_ts: chrono::DateTime<chrono::Utc> = payload["post_ts"]
        .as_str()
        .ok_or("post time missing")?
        .parse()?;
    use chrono::Datelike;
    let post_week = post_ts.date_naive()
        - chrono::Duration::days(post_ts.weekday().num_days_from_monday() as i64);
    let mut copies = 0i64;
    let mut receipt_json_bytes = 0i64;
    let mut stored_recipients = 0i64;
    let mut destinations = vec![];
    for (shard, database) in databases.iter_mut().enumerate() {
        let generation: i64 = database
            .query_one("SELECT active_generation FROM feed_state", &[])?
            .get(0);
        if generation < 1 {
            return Err("invalid feed generation".into());
        }
        let receipt = database.query_opt(
            "SELECT octet_length(convert_to(envelope::text,'UTF8'))::bigint,feed_done FROM inbox_events WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND event_id=$4",
            &[&(source as i16), &incarnation, &offset, &event],
        )?;
        let bytes = receipt.as_ref().map(|r| r.get::<_, i64>(0));
        copies += i64::from(receipt.is_some());
        receipt_json_bytes += bytes.unwrap_or(0);
        // The reverse follow index supplies candidate viewer IDs. OFFSET 0 keeps
        // each feed lookup parameterized by its viewer PK; no author-first feed
        // index or full-generation scan is introduced. Inactive edges remain
        // included because their old physical candidate rows can still exist.
        let rows: i64 = database.query_one(
            &format!("SELECT count(*)::bigint FROM follows f CROSS JOIN LATERAL (SELECT 1 FROM feed_g_{generation} g WHERE g.viewer_id=f.follower_id AND g.post_id=$2 AND g.post_week=$3 AND g.author_id=$1 OFFSET 0) stored WHERE f.followee_id=$1"),
            &[&author, &post, &post_week],
        )?.get(0);
        stored_recipients += rows;
        destinations.push(json!({"shard":shard,"generation":generation,"receipt_present":receipt.is_some(),"receipt_feed_done":receipt.as_ref().map(|r|r.get::<_,bool>(1)),"receipt_json_bytes":bytes,"stored_recipient_rows":rows}));
    }
    Ok(
        json!({"available":true,"author_id":author,"post_id":post,"mode":payload["mode"],"source_journal_event_copies":1,"source_journal_canonical_json_bytes":journal_json_bytes,"destination_event_copies_observed":copies,"all_four_receipts_observed":copies==4,"destination_canonical_json_bytes_observed":receipt_json_bytes,"stored_recipient_rows":stored_recipients,"destination_events_per_stored_recipient":if copies==4{per_recipient(copies,stored_recipients)}else{None},"destination_json_bytes_per_stored_recipient":if copies==4{per_recipient(receipt_json_bytes,stored_recipients)}else{None},"destinations":destinations,"scope":"After workload/drain: active-generation physical rows reached through retained follow edges, including inactive edges; not a current eligibility count. JSONB UTF-8 envelope bytes exclude transport framing, retries, WAL and indexes. Missing receipts remain incomplete observations; PULL/zero-recipient ratios are null."}),
    )
}

#[cfg(test)]
mod amplification_tests {
    use super::per_recipient;
    #[test]
    fn no_recipients_and_unavailable_values_have_no_ratio() {
        assert_eq!(per_recipient(4, 0), None);
        assert_eq!(per_recipient(-1, 8), None);
        assert_eq!(per_recipient(4, 8), Some(0.5));
    }
}

async fn retrieve(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    post: Uuid,
) -> (bool, usize, Vec<String>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut attempts = 0;
    let mut errors = vec![];
    while tokio::time::Instant::now() < deadline {
        let mut cursor = None::<String>;
        loop {
            attempts += 1;
            let mut request = client
                .get(format!("{base}/feed"))
                .bearer_auth(token)
                .query(&[("limit", "50")]);
            if let Some(cursor) = &cursor {
                request = request.query(&[("cursor", cursor)]);
            }
            let response = tokio::time::timeout_at(deadline, async {
                let response = request.send().await?;
                let status = response.status().as_u16();
                let body = response.json::<Value>().await?;
                Ok::<_, reqwest::Error>((status, body))
            })
            .await;
            match response {
                Ok(Ok((200, page))) => {
                    if page["items"].as_array().is_some_and(|items| {
                        items
                            .iter()
                            .any(|item| item["post_id"].as_str() == Some(post.to_string().as_str()))
                    }) {
                        return (true, attempts, errors);
                    }
                    cursor = page["next_cursor"].as_str().map(str::to_owned);
                    if cursor.is_none() {
                        break;
                    }
                }
                other => {
                    if errors.len() < 100 {
                        errors.push(format!("{other:?}"));
                    }
                    break;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    (false, attempts, errors)
}
