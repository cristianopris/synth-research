pub mod integration;
pub mod pgoutput;
mod replication;
use crate::common::{AnyError, Config};
use postgres::Client;
use serde_json::{Value, json};
use std::{
    sync::atomic::{AtomicBool, AtomicU8, Ordering},
    thread,
    time::Duration,
};
static PAUSED: AtomicBool = AtomicBool::new(true);
static PAUSED_JOBS: AtomicU8 = AtomicU8::new(0);
static STORAGE_NONESSENTIAL_PAUSED: AtomicBool = AtomicBool::new(false);
use uuid::Uuid;
fn lsn(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n & 0xffff_ffff)
}
pub fn run(config: Config, shard: usize) -> Result<(), AnyError> {
    let pause_config = config.clone();
    thread::spawn(move || {
        loop {
            let result = (|| -> Result<(bool, u8, bool), AnyError> {
                let mut c = pause_config.control()?;
                c.batch_execute("SET ROLE social_worker")?;
                let row=c.query_one("SELECT coalesce((configuration->>'workers_paused')::bool,false),coalesce(configuration->'paused_job_kinds','[]'::jsonb),coalesce((configuration->>'storage_nonessential_paused')::bool,false) FROM dataset_config WHERE singleton",&[])?;
                let kinds: Value = row.get(1);
                let mut mask = 0u8;
                for k in kinds.as_array().ok_or("paused_job_kinds must be array")? {
                    if k == "FANOUT" {
                        mask |= 1;
                    } else if k == "BACKFILL" {
                        mask |= 2;
                    }
                }
                Ok((row.get(0), mask, row.get(2)))
            })();
            match result {
                Ok((v, kinds, storage)) => {
                    PAUSED.store(v, Ordering::Release);
                    PAUSED_JOBS.store(kinds, Ordering::Release);
                    STORAGE_NONESSENTIAL_PAUSED.store(storage, Ordering::Release);
                }
                Err(e) => eprintln!("pause control unavailable: {e}"),
            };
            thread::sleep(Duration::from_secs(1));
        }
    });
    {
        // One relay loop per source fans each journal batch out to all four destinations.
        let c = config.clone();
        thread::spawn(move || {
            loop {
                if let Err(e) = relay(&c, shard) {
                    eprintln!("relay {shard} stopped: {e}");
                    thread::sleep(Duration::from_secs(1));
                }
            }
        });
    }
    for kind in ["FANOUT", "BACKFILL"] {
        let c = config.clone();
        thread::spawn(move || {
            loop {
                if let Err(e) = jobs(&c, shard, kind) {
                    eprintln!("{kind} stopped: {e}");
                    thread::sleep(Duration::from_secs(1));
                }
            }
        });
    }
    let c = config.clone();
    thread::spawn(move || {
        loop {
            if let Err(e) = heartbeat(&c, shard) {
                eprintln!("heartbeat: {e}");
            }
            thread::sleep(Duration::from_secs(1));
        }
    });
    let c = config.clone();
    thread::spawn(move || {
        let mut last = std::time::Instant::now() - Duration::from_secs(60);
        loop {
            if PAUSED.load(Ordering::Acquire) {
                if let Ok(mut db) = worker_db(&c, shard) {
                    let _ = paused(&mut db, "maintenance");
                }
            } else if last.elapsed() >= Duration::from_secs(60) {
                if let Err(e) = maintenance(&c, shard) {
                    eprintln!("maintenance: {e}");
                }
                last = std::time::Instant::now();
            }
            thread::sleep(Duration::from_secs(1));
        }
    });
    loop {
        let result = capture(&config, shard);
        if let Err(ref error) = result {
            if let Ok(mut db) = worker_db(&config, shard) {
                let text = error
                    .downcast_ref::<postgres::Error>()
                    .and_then(|e| e.as_db_error())
                    .map(|e| e.message().to_owned())
                    .unwrap_or_else(|| error.to_string());
                let gap = text.contains("invalidated")
                    || text.contains("removed")
                    || text.contains("does not exist")
                    || text.contains("UNKNOWN_SCHEMA")
                    || text.contains("unsupported");
                if gap {
                    let _ = db.execute(
                        "UPDATE feed_state SET admission_fenced=true WHERE singleton",
                        &[],
                    );
                }
                let details = json!({"state":if gap{"REBOOTSTRAP_REQUIRED"}else{"RECONNECTING"}});
                let _=db.execute("INSERT INTO consumer_health VALUES('capture',now(),$1,$2) ON CONFLICT(consumer_name) DO UPDATE SET last_error=excluded.last_error,details=excluded.details",&[&text,&details]);
            }
        }
        // Dropping capture releases both connections and discards an incomplete
        // pgoutput transaction. Reattach exclusively from committed captured_end_lsn.
        if let Err(error) = result {
            eprintln!("capture reconnecting: {error}");
        }
        thread::sleep(Duration::from_secs(1));
    }
}
fn health(c: &mut Client, name: &str, details: Value) -> Result<(), AnyError> {
    c.execute("INSERT INTO consumer_health VALUES($1,now(),NULL,$2::jsonb||jsonb_build_object('incarnation',(SELECT incarnation FROM source_identity WHERE singleton))) ON CONFLICT(consumer_name) DO UPDATE SET last_success_at=now(),last_error=NULL,details=excluded.details",&[&name,&details])?;
    Ok(())
}
fn heartbeat(config: &Config, shard: usize) -> Result<(), AnyError> {
    let mut c = worker_db(config, shard)?;
    if paused(&mut c, "heartbeat")? {
        return Ok(());
    }
    c.execute(
        "INSERT INTO outbox VALUES(uuidv7(),1,'Heartbeat','USER',0,1,'{}',0,'{}',now())",
        &[],
    )?;
    c.query("SELECT reap_jobs()", &[])?;
    health(&mut c, "heartbeat", json!({"shard":shard}))
}
fn capture(config: &Config, shard: usize) -> Result<(), AnyError> {
    let mut db = worker_db(config, shard)?;
    if !db
        .query_one(
            "SELECT pg_try_advisory_lock(170018, $1)",
            &[&(shard as i32)],
        )?
        .get::<_, bool>(0)
    {
        return Err("capture already owned".into());
    }
    let row = db.query_one(
        "SELECT captured_end_lsn::text FROM capture_state c JOIN source_identity s ON c.source_incarnation=s.incarnation WHERE c.singleton AND s.singleton AND s.source_id=$1",
        &[&(shard as i16)],
    )?;
    let _verified_start: String = row.get(0);
    let replication_url = std::env::var("REPLICATION_DATABASE_URL")
        .unwrap_or_else(|_| config.shard_urls[shard].clone());
    loop {
        let available:bool=db.query_one("SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='social_capture' AND invalidation_reason IS NULL)",&[])?.get(0);
        if available {
            break;
        }
        if PAUSED.load(Ordering::Acquire) {
            health(
                &mut db,
                "capture",
                json!({"paused":true,"state":"WAITING_REBOOTSTRAP"}),
            )?;
        } else {
            db.execute(
                "UPDATE feed_state SET admission_fenced=true WHERE singleton",
                &[],
            )?;
            db.execute("INSERT INTO consumer_health VALUES('capture',now(),'missing or invalid logical slot',$1) ON CONFLICT(consumer_name) DO UPDATE SET last_success_at=now(),last_error=excluded.last_error,details=excluded.details",&[&json!({"state":"REBOOTSTRAP_REQUIRED","paused":false})])?;
        }
        thread::sleep(Duration::from_secs(1));
    }
    let start: String = db
        .query_one(
            "SELECT captured_end_lsn::text FROM capture_state WHERE singleton",
            &[],
        )?
        .get(0);
    let mut stream = replication::Replication::open(&replication_url, &start)?;
    let mut incarnation: Uuid = db
        .query_one(
            "SELECT source_incarnation FROM capture_state WHERE singleton",
            &[],
        )?
        .get(0);
    let mut checked = std::time::Instant::now();
    let mut decoder = pgoutput::Decoder::default();
    let mut durable = 0u64;
    loop {
        if checked.elapsed() >= Duration::from_secs(1) {
            checked = std::time::Instant::now();
            let row=db.query_one("SELECT source_incarnation,captured_end_lsn::text,EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='social_capture' AND invalidation_reason IS NULL) FROM capture_state WHERE singleton",&[])?;
            let now_incarnation: Uuid = row.get(0);
            if now_incarnation != incarnation && row.get::<_, bool>(2) {
                if decoder.transaction_open() {
                    return Err("rebootstrap crossed open transaction".into());
                }
                let start: String = row.get(1);
                stream = replication::Replication::open(&replication_url, &start)?;
                decoder = pgoutput::Decoder::default();
                durable = 0;
                incarnation = now_incarnation;
            }
        }
        if !decoder.transaction_open() && paused(&mut db, "capture")? {
            thread::sleep(Duration::from_secs(1));
            continue;
        }
        let Some(data) = stream.read()? else {
            // Wake as soon as the walsender sends more; 20 ms stays the upper bound.
            stream.wait_readable(Duration::from_millis(20));
            continue;
        };
        match data.first() {
            Some(b'w') => {
                if data.len() < 25 {
                    return Err("short XLogData".into());
                }
                if let Some(commit) = decoder.message(&data[25..])? {
                    if !commit.events.is_empty() {
                        let at = chrono::DateTime::from_timestamp_micros(
                            commit.micros + 946684800000000,
                        )
                        .ok_or("commit timestamp overflow")?;
                        let mut journal_tx = db.transaction()?;
                        journal_tx.query_one(
                            "SELECT append_journal($1::text::pg_lsn,$2::text::pg_lsn,$3,$4)",
                            &[
                                &lsn(commit.commit),
                                &lsn(commit.end),
                                &at,
                                &json!(commit.events),
                            ],
                        )?;
                        fault("before-journal-commit");
                        journal_tx.commit()?;
                        fault("after-journal-commit");
                        durable = commit.end;
                        fault("before-feedback");
                        stream.feedback(durable)?;
                        health(&mut db, "capture", json!({"end_lsn":lsn(durable)}))?;
                    }
                }
            }
            Some(b'k') => {
                if data.len() != 18 {
                    return Err("short keepalive".into());
                }
                if data[17] != 0 {
                    stream.feedback(durable)?;
                }
            }
            _ => return Err("invalid replication frame".into()),
        }
    }
}
/// Relays this source's journal to every destination. Destinations whose acknowledged
/// offsets are equal (the normal case) share one journal read and are acknowledged in one
/// commit; a destination that fails is backed off for a second and reconnected without
/// holding back the others, and destinations at different offsets are served from their
/// own reads. Health rows are refreshed at most once a second per destination, after a
/// successful delivery. Ordering, transaction grouping, the counter ownership check and
/// idempotent receipt are unchanged.
fn relay(config: &Config, source: usize) -> Result<(), AnyError> {
    let mut src = worker_db(config, source)?;
    // append_journal's commit notifies; the relay wakes on it instead of a fixed poll.
    src.batch_execute("LISTEN social_journal")?;
    let mut destinations: Vec<Option<Client>> = (0..4).map(|_| None).collect();
    let mut retry_at = [std::time::Instant::now(); 4];
    let mut delivered: [Option<i64>; 4] = [None; 4];
    let mut last_health = [std::time::Instant::now() - Duration::from_secs(2); 4];
    loop {
        let mut any_paused = false;
        for d in 0..4 {
            any_paused |= paused(&mut src, &format!("relay-{d}"))?;
        }
        if any_paused {
            thread::sleep(Duration::from_secs(1));
            continue;
        }
        let now = std::time::Instant::now();
        let mut groups: Vec<(Uuid, i64, Vec<usize>)> = vec![];
        for row in src.query(
            "SELECT destination,source_incarnation,received_through FROM relay_state ORDER BY destination",
            &[],
        )? {
            let d = row.get::<_, i16>(0) as usize;
            if d >= 4 || now < retry_at[d] {
                continue;
            }
            let incarnation: Uuid = row.get(1);
            let ack: i64 = row.get(2);
            match groups.iter_mut().find(|g| g.0 == incarnation && g.1 == ack) {
                Some(g) => g.2.push(d),
                None => groups.push((incarnation, ack, vec![d])),
            }
        }
        let mut progressed = false;
        for (incarnation, ack, members) in groups {
            let batch = journal_batch(&mut src, ack)?;
            if batch.is_empty() {
                continue;
            }
            check_counter_ownership(&mut src, &batch)?;
            let payload = json!(batch);
            let mut acks: Vec<(i16, i64)> = vec![];
            for d in members {
                match deliver(config, &mut destinations[d], d, source, incarnation, &payload) {
                    Ok(received) => {
                        fault("after-receipt-before-ack");
                        acks.push((d as i16, received));
                    }
                    Err(e) => {
                        eprintln!("relay {source}->{d}: {e}");
                        destinations[d] = None;
                        retry_at[d] = std::time::Instant::now() + Duration::from_secs(1);
                    }
                }
            }
            if !acks.is_empty() {
                let (ds, received): (Vec<i16>, Vec<i64>) = acks.iter().copied().unzip();
                src.execute(
                    "UPDATE relay_state r SET received_through=x.received,updated_at=now() FROM unnest($1::smallint[],$2::bigint[]) x(destination,received) WHERE r.destination=x.destination AND r.source_incarnation=$3",
                    &[&ds, &received, &incarnation],
                )?;
                for (d, r) in acks {
                    delivered[d as usize] = Some(r);
                }
                progressed = true;
            }
        }
        for d in 0..4 {
            if let Some(received) = delivered[d] {
                if last_health[d].elapsed() >= Duration::from_secs(1) {
                    health(
                        &mut src,
                        &format!("relay-{d}"),
                        json!({"received_through":received}),
                    )?;
                    last_health[d] = std::time::Instant::now();
                    delivered[d] = None;
                }
            }
        }
        if !progressed && wait_notification(&mut src, Duration::from_millis(100))? {
            // Woken from idle by a commit: gather briefly so a burst becomes one batch.
            thread::sleep(Duration::from_millis(5));
        }
    }
}
/// The next batch after `ack`: at most 128 events and 1 MiB, never splitting a committed
/// source transaction.
fn journal_batch(src: &mut Client, ack: i64) -> Result<Vec<Value>, AnyError> {
    let rows=src.query("SELECT to_jsonb(e) FROM journal_events e WHERE \"offset\">$1 ORDER BY \"offset\" LIMIT 128",&[&ack])?;
    if rows.is_empty() {
        return Ok(vec![]);
    }
    let mut batch: Vec<Value> = rows.into_iter().map(|r| r.get(0)).collect(); // extend last transaction: never split its committed publication.
    let last = &batch[batch.len() - 1];
    let last_offset = last["offset"].as_i64().ok_or("offset")?;
    let commit = last["commit_lsn"].as_str().ok_or("commit_lsn")?.to_owned();
    for r in src.query("SELECT to_jsonb(e) FROM journal_events e WHERE \"offset\">$1 AND commit_lsn=$2::text::pg_lsn ORDER BY \"offset\"",&[&last_offset,&commit])?{batch.push(r.get(0));}
    let mut keep = 0usize;
    let mut bytes = 2usize;
    let mut group_start = 0usize;
    while group_start < batch.len() {
        let commit = batch[group_start]["commit_lsn"].clone();
        let mut group_end = group_start + 1;
        while group_end < batch.len() && batch[group_end]["commit_lsn"] == commit {
            group_end += 1;
        }
        let size = serde_json::to_vec(&batch[group_start..group_end])?.len();
        if keep > 0 && (bytes + size > 1048576 || group_end > 128) {
            break;
        }
        if size > 1048576 {
            return Err("single transaction exceeds relay budget".into());
        }
        bytes += size;
        keep = group_end;
        group_start = group_end;
    }
    batch.truncate(keep);
    Ok(batch)
}
/// Counter events are relayed only while this source still owns their bucket at the
/// event's epoch. The source's own fence row is the authority every mutation's
/// check_fence used when the event was written; the move protocol freezes it before
/// control shows MOVING and retires it before control publishes a new owner, so this check
/// is never weaker than the control lookup it replaced. One query per batch.
fn check_counter_ownership(src: &mut Client, batch: &[Value]) -> Result<(), AnyError> {
    let (buckets, epochs): (Vec<i16>, Vec<i64>) = batch
        .iter()
        .filter(|e| matches!(e["kind"].as_str(), Some("LikeSet" | "CounterSnapshot")))
        .map(|e| -> Result<(i16, i64), AnyError> {
            Ok((
                e["payload"]["source_bucket"]
                    .as_i64()
                    .ok_or("source_bucket")? as i16,
                e["owner_epoch"].as_i64().ok_or("epoch")?,
            ))
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .unzip();
    if !buckets.is_empty() {
        let owned: bool = src
            .query_one(
                "SELECT bool_and(coalesce(f.state='ACTIVE' AND f.epoch=x.e,false)) FROM unnest($1::smallint[],$2::bigint[]) x(b,e) LEFT JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=x.b",
                &[&buckets, &epochs],
            )?
            .get(0);
        if !owned {
            return Err("counter source ownership mismatch".into());
        }
    }
    Ok(())
}
/// Delivers one batch to destination `d`, (re)connecting as needed; returns the
/// destination's new received_through.
fn deliver(
    config: &Config,
    connection: &mut Option<Client>,
    d: usize,
    source: usize,
    incarnation: Uuid,
    payload: &Value,
) -> Result<i64, AnyError> {
    if connection.is_none() {
        *connection = Some(worker_db(config, d)?);
    }
    let dst = connection.as_mut().ok_or("destination connection")?;
    Ok(dst
        .query_one(
            "SELECT receive_batch($1,$2,$3)",
            &[&(source as i16), &incarnation, payload],
        )?
        .get(0))
}
fn jobs(config: &Config, shard: usize, kind: &str) -> Result<(), AnyError> {
    let mut db = worker_db(config, shard)?;
    // receive_batch's job inserts notify at commit; idle loops wake on them.
    db.batch_execute("LISTEN social_jobs")?;
    let mut last_health = std::time::Instant::now() - Duration::from_secs(1);
    loop {
        if last_health.elapsed() >= Duration::from_secs(1) {
            health(&mut db, kind, json!({}))?;
            last_health = std::time::Instant::now();
        }
        if paused(&mut db, kind)? {
            thread::sleep(Duration::from_secs(1));
            continue;
        }
        let job: Option<Value> = db.query_one("SELECT claim_job($1)", &[&kind])?.get(0);
        let Some(mut j) = job else {
            // Inserts notify at commit; the timeout only covers retries and lease expiry.
            wait_notification(&mut db, Duration::from_millis(100))?;
            continue;
        };
        loop {
            if paused(&mut db, kind)? {
                thread::sleep(Duration::from_secs(1));
                continue;
            }
            let source = j["source_id"].as_i64().ok_or("source")? as i16;
            let incarnation: Uuid = j["incarnation"].as_str().ok_or("incarnation")?.parse()?;
            let offset = j["offset"].as_i64().ok_or("offset")?;
            let token: Uuid = j["lease_token"].as_str().ok_or("lease")?.parse()?;
            let result = (|| -> Result<bool, AnyError> {
                let mut posts = json!([]);
                let mut cursor = j["cursor"].clone();
                let mut terminal = false;
                if kind == "BACKFILL" {
                    let author: Uuid = j["payload"]["followee_id"]
                        .as_str()
                        .ok_or("followee")?
                        .parse()?;
                    let bucket = crate::common::user_bucket(author);
                    let mut rows = None;
                    for refresh in [false, true] {
                        // Cached ownership; the remote fence check at that epoch rejects a
                        // stale route (MOVED), and only then is the map reloaded from control.
                        let (owner, epoch) = owner_route(config, bucket, refresh)?;
                        let mut remote = worker_db(config, owner as usize)?;
                        if cursor["upper_id"].is_null() {
                            let upper: Uuid = remote.query_one("SELECT uuidv7()", &[])?.get(0);
                            cursor = json!({"upper_id":upper,"window_start":chrono::Utc::now()-chrono::Duration::days(7)});
                        }
                        let bound: Uuid = cursor["last_examined_id"]
                            .as_str()
                            .or(cursor["upper_id"].as_str())
                            .ok_or("bound")?
                            .parse()?;
                        let window: chrono::DateTime<chrono::Utc> =
                            serde_json::from_value(cursor["window_start"].clone())?;
                        let mut tx = remote.transaction()?;
                        match tx.query("SELECT check_fence('USER',$1,$2)", &[&bucket, &epoch]) {
                            Err(e)
                                if !refresh
                                    && e.as_db_error().is_some_and(|d| d.message() == "MOVED") =>
                            {
                                continue;
                            }
                            r => {
                                r?;
                            }
                        }
                        rows = Some(tx.query("SELECT to_jsonb(p) FROM (SELECT post_id,post_ts,post_week FROM posts WHERE author_id=$1 AND post_id<$2 AND post_ts>=$3 AND state='LIVE' ORDER BY post_id DESC LIMIT 256) p",&[&author,&bound,&window])?);
                        tx.commit()?;
                        break;
                    }
                    let rows = rows.ok_or("backfill route unavailable")?;
                    terminal = rows.len() < 256;
                    let vals: Vec<Value> = rows.into_iter().map(|r| r.get(0)).collect();
                    if let Some(last) = vals.last() {
                        cursor["last_examined_id"] = last["post_id"].clone();
                    }
                    posts = json!(vals);
                }
                let mut apply_tx = db.transaction()?;
                let done: bool = apply_tx
                    .query_one(
                        "SELECT apply_job($1,$2,$3,$4,$5,$6,$7,$8)",
                        &[
                            &source,
                            &incarnation,
                            &offset,
                            &kind,
                            &token,
                            &posts,
                            &terminal,
                            &cursor,
                        ],
                    )?
                    .get(0);
                fault("before-job-apply");
                apply_tx.commit()?;
                fault("after-job-apply");
                j["cursor"] = cursor;
                if !done {
                    j["cursor"]=db.query_one("SELECT cursor FROM jobs WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND kind=$4",&[&source,&incarnation,&offset,&kind])?.get(0);
                }
                Ok(done)
            })();
            match result {
                Ok(true) => break,
                Ok(false) => {}
                Err(e) => {
                    db.query(
                        "SELECT fail_job($1,$2,$3,$4,$5,$6)",
                        &[
                            &source,
                            &incarnation,
                            &offset,
                            &kind,
                            &token,
                            &e.to_string(),
                        ],
                    )?;
                    break;
                }
            }
        }
        health(&mut db, kind, json!({}))?;
    }
}

fn maintenance(config: &Config, shard: usize) -> Result<(), AnyError> {
    let mut control = config.control()?;
    control.batch_execute("SET ROLE social_worker")?;
    if control
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM maintenance_runs WHERE finished_at IS NULL)",
            &[],
        )?
        .get::<_, bool>(0)
    {
        return Ok(());
    }
    let mut db = worker_db(config, shard)?;
    db.query("SELECT maintain_queues()", &[])?;
    db.query("SELECT maintain_feed_partitions()", &[])?;
    health(&mut db, "maintenance", json!({}))
}

/// Waits up to `timeout` for a notification on `db`'s LISTEN channels, then drains any
/// others already buffered so one burst causes one wake-up. Returns whether one arrived.
fn wait_notification(db: &mut Client, timeout: Duration) -> Result<bool, AnyError> {
    use postgres::fallible_iterator::FallibleIterator;
    let mut notifications = db.notifications();
    if notifications.timeout_iter(timeout).next()?.is_some() {
        while notifications.iter().next()?.is_some() {}
        return Ok(true);
    }
    Ok(false)
}
static OWNERSHIP: std::sync::Mutex<Option<std::collections::HashMap<i16, (i16, i64)>>> =
    std::sync::Mutex::new(None);
/// USER bucket → (owning shard, epoch), loaded from control once and reloaded only when a
/// fence check proves the cached route stale.
fn owner_route(config: &Config, bucket: i16, refresh: bool) -> Result<(i16, i64), AnyError> {
    let mut cache = OWNERSHIP.lock().map_err(|_| "ownership cache poisoned")?;
    if refresh || cache.as_ref().is_none_or(|m| !m.contains_key(&bucket)) {
        let mut control = config.control()?;
        control.batch_execute("SET ROLE social_worker")?;
        let map = control
            .query(
                "SELECT bucket,shard_id,epoch FROM ownership WHERE namespace='USER' AND state='ACTIVE'",
                &[],
            )?
            .iter()
            .map(|r| (r.get::<_, i16>(0), (r.get::<_, i16>(1), r.get::<_, i64>(2))))
            .collect();
        *cache = Some(map);
    }
    cache
        .as_ref()
        .and_then(|m| m.get(&bucket).copied())
        .ok_or_else(|| "bucket has no active owner".into())
}
fn worker_db(config: &Config, shard: usize) -> Result<Client, AnyError> {
    let mut db = config.shard(shard)?;
    db.batch_execute("SET ROLE social_worker; SET statement_timeout='1s'; SET idle_in_transaction_session_timeout='5s'")?;
    Ok(db)
}

fn paused(db: &mut Client, name: &str) -> Result<bool, AnyError> {
    let mask = PAUSED_JOBS.load(Ordering::Acquire);
    let paused = PAUSED.load(Ordering::Acquire)
        || (name == "FANOUT" && mask & 1 != 0)
        || (name == "BACKFILL" && mask & 2 != 0)
        || (STORAGE_NONESSENTIAL_PAUSED.load(Ordering::Acquire)
            && matches!(name, "FANOUT" | "BACKFILL" | "heartbeat"));
    if paused {
        health(db, name, json!({"paused":true}))?;
    }
    Ok(paused)
}

fn fault(point: &str) {
    if std::env::var("WORKER_FAULT_POINT").ok().as_deref() == Some(point) {
        eprintln!("deterministic fault {point}");
        std::process::exit(88);
    }
}
