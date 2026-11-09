//! Offline, durable maintenance phase machine. Admission stays fenced on every
//! error; repeating a phase is idempotent, and checkpoints live in control.
use crate::common::{AnyError, Config, user_bucket};
use postgres::Client;
use serde_json::{Value, json};
use std::{
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

pub fn run(config: Config, args: &[String]) -> Result<(), AnyError> {
    let option = |name: &str| {
        args.iter()
            .position(|x| x == name)
            .and_then(|i| args.get(i + 1))
    };
    let id: Uuid = option("--run-id")
        .map(|x| x.parse())
        .transpose()?
        .unwrap_or_else(Uuid::now_v7);
    let mut control = config.control()?;
    if !control
        .query_one("SELECT pg_try_advisory_lock(170024,0)", &[])?
        .get::<_, bool>(0)
    {
        return Err("another maintenance command owns the coordinator".into());
    }
    crate::admin::require_complete_seed(&config)?;
    if args.first().is_some_and(|a| a == "cleanup") {
        return cleanup(&config, &mut control);
    }
    let mut record = control.query_opt(
        "SELECT kind,state,parameters,checkpoints FROM maintenance_runs WHERE run_id=$1",
        &[&id],
    )?;
    if record.is_none() {
        if control
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM maintenance_runs WHERE finished_at IS NULL)",
                &[],
            )?
            .get::<_, bool>(0)
        {
            return Err("another maintenance run is unfinished; resume its --run-id".into());
        }
        let kind = args.first().ok_or("maintenance rebuild|move")?;
        let epoch: Uuid = Uuid::now_v7();
        let params = if kind == "rebuild" {
            let generation = (0..4)
                .map(|s| {
                    config
                        .shard(s)?
                        .query_one("SELECT active_generation FROM feed_state", &[])
                        .map(|r| r.get::<_, i64>(0))
                        .map_err(Into::into)
                })
                .collect::<Result<Vec<_>, AnyError>>()?
                .into_iter()
                .max()
                .unwrap_or(1)
                + 1;
            json!({"generation":generation,"dataset_epoch":epoch,"rebootstrap":args.iter().any(|x|x=="--rebootstrap"),"anchor":chrono::Utc::now()})
        } else if kind == "move" {
            let namespace = option("--namespace").ok_or("--namespace required")?;
            if !["USER", "PAIR", "THREAD"].contains(&namespace.as_str()) {
                return Err("invalid namespace".into());
            }
            let bucket: i16 = option("--bucket").ok_or("--bucket required")?.parse()?;
            let source: i16 = option("--source").ok_or("--source required")?.parse()?;
            let destination: i16 = option("--destination")
                .ok_or("--destination required")?
                .parse()?;
            if !(0..256).contains(&bucket)
                || !(0..4).contains(&source)
                || !(0..4).contains(&destination)
                || source == destination
            {
                return Err("invalid move locator".into());
            }
            let row = control.query_one(
                "SELECT shard_id,epoch,state FROM ownership WHERE namespace=$1 AND bucket=$2",
                &[&namespace, &bucket],
            )?;
            if row.get::<_, i16>(0) != source || row.get::<_, String>(2) != "ACTIVE" {
                return Err("source does not own active bucket".into());
            }
            json!({"namespace":namespace,"bucket":bucket,"source":source,"destination":destination,"epoch":row.get::<_,i64>(1),"dataset_epoch":epoch})
        } else {
            return Err("maintenance rebuild|move".into());
        };
        control.execute(
            "INSERT INTO maintenance_runs VALUES($1,$2,'FENCING',$3,'{}',now(),NULL)",
            &[&id, &kind, &params],
        )?;
        record = control.query_opt(
            "SELECT kind,state,parameters,checkpoints FROM maintenance_runs WHERE run_id=$1",
            &[&id],
        )?;
    }
    let row = record.unwrap();
    let kind: String = row.get(0);
    let mut state: String = row.get(1);
    let params: Value = row.get(2);
    let mut checkpoints: Value = row.get(3);
    println!("maintenance run_id={id} kind={kind} phase={state}");
    loop {
        match state.as_str() {
            "FENCING" => {
                set_control(&mut control, "admission_fenced", true)?;
                for s in 0..4 {
                    config.shard(s)?.execute(
                        "UPDATE feed_state SET admission_fenced=true WHERE singleton",
                        &[],
                    )?;
                }
                set_control(&mut control, "workers_paused", false)?;
                if std::env::var("MAINTENANCE_FAULT_AFTER_PHASE")
                    .ok()
                    .as_deref()
                    == Some("FENCING")
                {
                    return Err(format!(
                        "injected maintenance crash after FENCING; resume --run-id {id}"
                    )
                    .into());
                }
                state = "DRAINING".into();
            }
            "DRAINING" => {
                if params["rebootstrap"] == true {
                    checkpoints["abandoned_stream"] = json!(true);
                } else {
                    drain(&config, &mut checkpoints)?;
                }
                state = "PAUSING".into();
            }
            "PAUSING" => {
                set_control(&mut control, "workers_paused", true)?;
                pause(&config)?;
                state = if kind == "move" {
                    "FREEZING"
                } else {
                    "BUILDING"
                }
                .into();
            }
            "FREEZING" => {
                let ns = params["namespace"].as_str().ok_or("namespace")?;
                let b = params["bucket"].as_i64().ok_or("bucket")? as i16;
                let src = params["source"].as_i64().ok_or("source")? as usize;
                config.shard(src)?.execute("UPDATE bucket_fences SET state='FROZEN' WHERE namespace=$1 AND bucket=$2 AND state<>'RETIRED'",&[&ns,&b])?;
                control.execute("UPDATE ownership SET state='MOVING',target_shard=$3 WHERE namespace=$1 AND bucket=$2",&[&ns,&b,&(params["destination"].as_i64().ok_or("destination")? as i16)])?;
                state = "COPYING".into();
            }
            "COPYING" => {
                copy_bucket(&config, &params, &mut checkpoints, id)?;
                state = "TRANSFERRING".into();
            }
            "TRANSFERRING" => {
                transfer(&config, &mut control, &params)?;
                state = "SNAPSHOTS".into();
            }
            "SNAPSHOTS" => {
                snapshots(&config, &params, &mut checkpoints, id)?;
                state = "VERIFYING".into();
            }
            "BUILDING" => {
                build(&config, &params, &mut checkpoints, id)?;
                state = "VERIFYING_BUILD".into();
            }
            "VERIFYING_BUILD" => {
                crate::bench::oracle::verify_generation(
                    params["generation"].as_i64().ok_or("generation")?,
                )?;
                state = "PUBLISHING".into();
            }
            "PUBLISHING" => {
                let generation = params["generation"].as_i64().ok_or("generation")?;
                let epoch: Uuid = params["dataset_epoch"].as_str().ok_or("epoch")?.parse()?;
                for s in 0..4 {
                    config.shard(s)?.execute("UPDATE feed_state SET active_generation=$1,dataset_epoch=$2,changed_at=now() WHERE singleton AND admission_fenced",&[&generation,&epoch])?;
                }
                control.execute(
                    "UPDATE dataset_config SET dataset_epoch=$1 WHERE singleton",
                    &[&epoch],
                )?;
                state = "VERIFYING".into();
            }
            "VERIFYING" => {
                crate::bench::oracle::verify(false)?;
                if params["rebootstrap"] == true {
                    state = "REBOOTSTRAPPING".into();
                } else {
                    state = "RESUMING".into();
                }
            }
            "REBOOTSTRAPPING" => {
                rebootstrap(&config, &mut checkpoints)?;
                state = "RESUMING".into();
            }
            "RESUMING" => {
                // A crash may have interrupted the per-shard admission release.
                // Reacquire every authoritative fence before revalidating a resumed run.
                set_control(&mut control, "admission_fenced", true)?;
                for shard in 0..4 {
                    config.shard(shard)?.execute(
                        "UPDATE feed_state SET admission_fenced=true WHERE singleton",
                        &[],
                    )?;
                }
                set_control(&mut control, "workers_paused", false)?;
                drain(&config, &mut Value::Object(Default::default()))?;
                validate(&config, &mut control, &params, &kind)?;
                for s in 0..4 {
                    config.shard(s)?.execute(
                        "UPDATE feed_state SET admission_fenced=false WHERE singleton",
                        &[],
                    )?;
                    maintenance_fault(&format!("admission-opened-{s}"))?;
                }
                set_control(&mut control, "admission_fenced", false)?;
                maintenance_fault("control-admission-opened")?;
                state = "DONE".into();
            }
            "DONE" => {
                control.execute("UPDATE maintenance_runs SET finished_at=coalesce(finished_at,now()) WHERE run_id=$1",&[&id])?;
                println!("maintenance {id} DONE");
                return Ok(());
            }
            _ => {
                return Err(
                    format!("unknown maintenance phase {state}; admission remains fenced").into(),
                );
            }
        }
        control.execute(
            "UPDATE maintenance_runs SET state=$2,checkpoints=$3 WHERE run_id=$1",
            &[&id, &state, &checkpoints],
        )?;
        if std::env::var("MAINTENANCE_FAULT_AFTER_PHASE")
            .ok()
            .as_deref()
            == Some(state.as_str())
        {
            return Err(
                format!("injected maintenance crash before {state}; resume --run-id {id}").into(),
            );
        }
        println!("maintenance {id} phase={state}");
    }
}
fn set_control(db: &mut Client, key: &str, value: bool) -> Result<(), AnyError> {
    db.execute("UPDATE dataset_config SET configuration=jsonb_set(configuration,ARRAY[$1],to_jsonb($2::bool),true) WHERE singleton",&[&key,&value])?;
    Ok(())
}
fn drain(config: &Config, checkpoints: &mut Value) -> Result<(), AnyError> {
    if checkpoints["barriers"].is_null() {
        let mut barriers = Vec::new();
        for source in 0..4 {
            let mut db = config.shard(source)?;
            let id: Uuid = db.query_one("SELECT insert_barrier()", &[])?.get(0);
            let incarnation: Uuid = db
                .query_one(
                    "SELECT incarnation FROM source_identity WHERE singleton",
                    &[],
                )?
                .get(0);
            barriers.push(json!({"source":source,"event_id":id,"incarnation":incarnation}));
        }
        checkpoints["barriers"] = json!(barriers);
    }
    let until = Instant::now() + Duration::from_secs(300);
    loop {
        let mut complete = true;
        for b in checkpoints["barriers"].as_array().ok_or("barriers")? {
            let source = b["source"].as_u64().ok_or("source")? as usize;
            let event: Uuid = b["event_id"].as_str().ok_or("event")?.parse()?;
            let incarnation: Uuid = b["incarnation"].as_str().ok_or("incarnation")?.parse()?;
            if let Some(row) = config.shard(source)?.query_opt(
                "SELECT \"offset\" FROM journal_events WHERE event_id=$1",
                &[&event],
            )? {
                let offset: i64 = row.get(0);
                for destination in 0..4 {
                    let row=config.shard(destination)?.query_opt("SELECT received_through>=$3 AND feed_applied_through>=$3 AND counter_applied_through>=$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2",&[&(source as i16),&incarnation,&offset])?;
                    complete &= row.is_some_and(|r| r.get::<_, bool>(0));
                }
            } else {
                complete = false;
            }
        }
        if complete {
            return Ok(());
        }
        if Instant::now() > until {
            return Err("maintenance drain timed out; admission remains fenced, repair DEAD/gap or explicitly rebuild --rebootstrap".into());
        }
        thread::sleep(Duration::from_millis(250));
    }
}
fn pause(config: &Config) -> Result<(), AnyError> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut complete = true;
        for s in 0..4 {
            let n:i64=config.shard(s)?.query_one("SELECT count(*) FROM consumer_health WHERE consumer_name IN ('capture','heartbeat','FANOUT','BACKFILL','relay-0','relay-1','relay-2','relay-3','maintenance') AND details->>'paused'='true' AND last_success_at>now()-interval '3 seconds'",&[])?.get(0);
            complete &= n == 9;
        }
        if complete {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err("worker pause handshake timed out; keep admission fenced".into());
        }
        thread::sleep(Duration::from_millis(250));
    }
}
fn build(
    config: &Config,
    params: &Value,
    checkpoints: &mut Value,
    run_id: Uuid,
) -> Result<(), AnyError> {
    let generation = params["generation"].as_i64().ok_or("generation")?;
    let anchor: chrono::DateTime<chrono::Utc> = serde_json::from_value(params["anchor"].clone())?;
    for shard in 0..4 {
        let mut dst = config.shard(shard)?;
        dst.batch_execute(&format!("CREATE TABLE IF NOT EXISTS feed_g_{generation}(LIKE feed_g_1 INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES) PARTITION BY RANGE(post_week)"))?;
        let monday = anchor.date_naive()
            - chrono::Duration::days(anchor.weekday().num_days_from_monday() as i64);
        for delta in -2..=2 {
            let start = monday + chrono::Duration::weeks(delta);
            let end = start + chrono::Duration::weeks(1);
            dst.batch_execute(&format!("CREATE TABLE IF NOT EXISTS feed_g_{generation}_w{} PARTITION OF feed_g_{generation} FOR VALUES FROM ('{start}') TO ('{end}')",start.format("%Y%m%d")))?;
        }
        dst.batch_execute(&format!("GRANT SELECT ON feed_g_{generation} TO social_api,social_worker,social_evaluator;GRANT INSERT,UPDATE,DELETE ON feed_g_{generation} TO social_worker"))?;
        dst.batch_execute("CREATE TEMP TABLE rebuild_users(id uuid PRIMARY KEY,state text,mode text);CREATE TEMP TABLE rebuild_posts(author uuid,post uuid,ts timestamptz,week date)")?;
        for source in 0..4 {
            let mut db = config.shard(source)?;
            let users:Vec<Value>=db.query("SELECT u.id,u.state,u.feed_mode FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE'",&[])?.into_iter().map(|r|json!({"id":r.get::<_,Uuid>(0),"state":r.get::<_,String>(1),"mode":r.get::<_,String>(2)})).collect();
            for batch in users.chunks(256) {
                dst.execute("INSERT INTO rebuild_users SELECT * FROM jsonb_to_recordset($1) AS q(id uuid,state text,mode text)",&[&json!(batch)])?;
            }
            // Bound each transferred batch; the source post primary key is the seek path.
            let mut last: Option<(Uuid, Uuid)> = None;
            loop {
                let rows = if let Some((a, p)) = last {
                    db.query("SELECT author_id,post_id,post_ts,post_week FROM posts p JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(p.author_id) AND f.state='ACTIVE' WHERE p.state='LIVE' AND post_ts>=$1 AND (author_id,post_id)>($2,$3) ORDER BY author_id,post_id LIMIT 256",&[&(anchor-chrono::Duration::days(7)),&a,&p])?
                } else {
                    db.query("SELECT author_id,post_id,post_ts,post_week FROM posts p JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(p.author_id) AND f.state='ACTIVE' WHERE p.state='LIVE' AND post_ts>=$1 ORDER BY author_id,post_id LIMIT 256",&[&(anchor-chrono::Duration::days(7))])?
                };
                if rows.is_empty() {
                    break;
                }
                let mut batch = Vec::new();
                for row in &rows {
                    let a: Uuid = row.get(0);
                    let p: Uuid = row.get(1);
                    last = Some((a, p));
                    batch.push(json!({"author":a,"post":p,"ts":row.get::<_,chrono::DateTime<chrono::Utc>>(2),"week":row.get::<_,chrono::NaiveDate>(3)}));
                }
                dst.execute("INSERT INTO rebuild_posts SELECT * FROM jsonb_to_recordset($1) AS q(author uuid,post uuid,ts timestamptz,week date)",&[&json!(batch)])?;
            }
        }
        dst.batch_execute(&format!("INSERT INTO feed_g_{generation} SELECT p.week,e.follower_id,p.post,e.followee_id,e.edge_version,p.ts FROM follows e JOIN users v ON v.id=e.follower_id AND v.state='ACTIVE' JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(e.follower_id) AND f.state='ACTIVE' JOIN rebuild_users a ON a.id=e.followee_id AND a.state='ACTIVE' AND a.mode='PUSH' JOIN rebuild_posts p ON p.author=e.followee_id WHERE e.active ORDER BY p.week,e.follower_id,p.post ON CONFLICT(post_week,viewer_id,post_id) DO UPDATE SET follow_version=excluded.follow_version WHERE excluded.follow_version>feed_g_{generation}.follow_version; DROP TABLE rebuild_users;DROP TABLE rebuild_posts; ANALYZE feed_g_{generation};"))?;
        // Preserve zero rows and monotonic component versions across reconstruction.
        dst.batch_execute("UPDATE local_like_parts SET n=0,version=version+1 WHERE source_bucket IN (SELECT bucket FROM bucket_fences WHERE namespace='USER' AND state='ACTIVE');INSERT INTO local_like_parts SELECT user_bucket(l.user_id),l.post_author_id,l.post_id,count(*),1 FROM likes l JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(l.user_id) AND f.state='ACTIVE' WHERE l.active GROUP BY 1,2,3 ON CONFLICT(source_bucket,post_author_id,post_id) DO UPDATE SET n=excluded.n;")?;
        checkpoints[format!("build-shard-{shard}")] = json!({"generation":generation,"feed_rows":dst.query_one(&format!("SELECT count(*) FROM feed_g_{generation}"),&[])?.get::<_,i64>(0),"completed_at":chrono::Utc::now()});
        persist_checkpoints(config, run_id, checkpoints)?;
    }
    let mut owners = [0usize; 256];
    for r in config.control()?.query(
        "SELECT bucket,shard_id FROM ownership WHERE namespace='USER'",
        &[],
    )? {
        owners[r.get::<_, i16>(0) as usize] = r.get::<_, i16>(1) as usize;
    }
    let mut destinations = (0..4)
        .map(|n| config.shard(n))
        .collect::<Result<Vec<_>, _>>()?;
    for source in 0..4 {
        let mut src = config.shard(source)?;
        let mut groups: [Vec<Value>; 4] = std::array::from_fn(|_| Vec::new());
        for r in src.query("SELECT p.source_bucket,p.post_author_id,p.post_id,p.n,p.version,f.epoch FROM local_like_parts p JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=p.source_bucket AND f.state='ACTIVE'",&[])?{let author:Uuid=r.get(1);groups[owners[user_bucket(author) as usize]].push(json!({"post_author_id":author,"post_id":r.get::<_,Uuid>(2),"source_bucket":r.get::<_,i16>(0),"n":r.get::<_,i64>(3),"owner_epoch":r.get::<_,i64>(5),"version":r.get::<_,i64>(4)}));}
        for (owner, rows) in groups.iter().enumerate() {
            for batch in rows.chunks(256) {
                destinations[owner].execute("INSERT INTO like_parts SELECT * FROM jsonb_populate_recordset(NULL::like_parts,$1) ON CONFLICT(post_author_id,post_id,source_bucket) DO UPDATE SET n=excluded.n,owner_epoch=excluded.owner_epoch,version=excluded.version WHERE (excluded.owner_epoch,excluded.version)>(like_parts.owner_epoch,like_parts.version)",&[&json!(batch)])?;
            }
        }
        checkpoints[format!("counters-source-{source}")] = json!({"completed":true});
        persist_checkpoints(config, run_id, checkpoints)?;
    }
    Ok(())
}
use chrono::Datelike;
fn returning_copy(
    tx: &mut postgres::Transaction<'_>,
    ns: &str,
    bucket: i16,
    epoch: i64,
) -> Result<bool, AnyError> {
    match tx.query_opt(
        "SELECT state,epoch FROM bucket_fences WHERE namespace=$1 AND bucket=$2 FOR UPDATE",
        &[&ns, &bucket],
    )? {
        None => Ok(false),
        Some(row) if row.get::<_, String>(0) == "RETIRED" && row.get::<_, i64>(1) < epoch => {
            Ok(true)
        }
        Some(_) => Err(
            "destination has a current or uncertified owner fence; admission remains fenced".into(),
        ),
    }
}
fn copy_bucket(
    config: &Config,
    p: &Value,
    checkpoints: &mut Value,
    run_id: Uuid,
) -> Result<(), AnyError> {
    let ns = p["namespace"].as_str().ok_or("namespace")?;
    let bucket = p["bucket"].as_i64().ok_or("bucket")? as i16;
    let source = p["source"].as_i64().ok_or("source")? as usize;
    let destination = p["destination"].as_i64().ok_or("destination")? as usize;
    let mut src = config.shard(source)?;
    let mut dst = config.shard(destination)?;
    let epoch = p["epoch"].as_i64().ok_or("epoch")?;
    for shard in 0..4 {
        if !config
            .shard(shard)?
            .query_one(
                "SELECT admission_fenced FROM feed_state WHERE singleton",
                &[],
            )?
            .get::<_, bool>(0)
        {
            return Err("bucket copy requires every local admission fence".into());
        }
    }
    let source_fence = src.query_one(
        "SELECT state,epoch FROM bucket_fences WHERE namespace=$1 AND bucket=$2",
        &[&ns, &bucket],
    )?;
    if source_fence.get::<_, String>(0) != "FROZEN" || source_fence.get::<_, i64>(1) != epoch {
        return Err("bucket copy requires the expected frozen source epoch".into());
    }
    let tables: Vec<(&str, String)> = match ns {
        "USER" => vec![
            ("users", "user_bucket(id)=$1".into()),
            ("posts", "user_bucket(author_id)=$1".into()),
            ("follows", "user_bucket(follower_id)=$1".into()),
            ("likes", "user_bucket(user_id)=$1".into()),
            ("local_like_parts", "source_bucket=$1".into()),
            ("like_parts", "user_bucket(post_author_id)=$1".into()),
            (
                "request_results",
                "owner_namespace='USER' AND owner_bucket=$1".into(),
            ),
        ],
        "PAIR" => vec![
            ("blocks", "pair_bucket(lo_id,hi_id)=$1".into()),
            (
                "request_results",
                "owner_namespace='PAIR' AND owner_bucket=$1".into(),
            ),
        ],
        "THREAD" => vec![
            ("comments", "user_bucket(root_id)=$1".into()),
            (
                "request_results",
                "owner_namespace='THREAD' AND owner_bucket=$1".into(),
            ),
        ],
        _ => return Err("namespace".into()),
    };
    let mut bytes = 0u64;
    for (table, predicate) in tables {
        // Copy into an isolated temporary structure, verify a deterministic digest,
        // then merge. A crash before completion never removes the source copy.
        let rows = src.query(
            &format!(
                "SELECT to_jsonb(t) FROM {table} t WHERE {predicate} ORDER BY to_jsonb(t)::text"
            ),
            &[&bucket],
        )?;
        let values: Vec<Value> = rows.into_iter().map(|r| r.get(0)).collect();
        bytes += serde_json::to_vec(&values)?.len() as u64;
        let mut tx = dst.transaction()?;
        let replace_retired = returning_copy(&mut tx, ns, bucket, epoch)?;
        tx.batch_execute(&format!(
            "CREATE TEMP TABLE moved_rows (LIKE {table} INCLUDING DEFAULTS) ON COMMIT DROP"
        ))?;
        for batch in values.chunks(256) {
            tx.execute(&format!("INSERT INTO moved_rows SELECT * FROM jsonb_populate_recordset(NULL::{table},$1)"),&[&json!(batch)])?;
        }
        let expected: Vec<String> = values.iter().map(|v| v.to_string()).collect();
        let actual: Vec<String> = tx
            .query(
                "SELECT to_jsonb(t) FROM moved_rows t ORDER BY to_jsonb(t)::text",
                &[],
            )?
            .into_iter()
            .map(|r| r.get::<_, Value>(0).to_string())
            .collect();
        if expected != actual {
            return Err(format!("copy verification failed table {table}").into());
        }
        if replace_retired {
            // The authoritative source remains intact. Replace only a certified
            // older retained copy, atomically with the verified incoming rows.
            tx.execute(
                &format!("DELETE FROM {table} WHERE {predicate}"),
                &[&bucket],
            )?;
        }
        let count: i64 = tx
            .query_one(
                &format!("SELECT count(*) FROM {table} WHERE {predicate}"),
                &[&bucket],
            )?
            .get(0);
        if count > 0 {
            // A retry may find a completed previous copy. Check identity before skipping;
            // never silently overwrite independently created authority on destination.
            let old:Vec<Value>=tx.query(&format!("SELECT to_jsonb(t) FROM {table} t WHERE {predicate} ORDER BY to_jsonb(t)::text"),&[&bucket])?.into_iter().map(|r|r.get(0)).collect();
            if old != values {
                return Err(format!(
                    "destination conflicts with copied {table}; admission remains fenced"
                )
                .into());
            }
        } else {
            tx.batch_execute(&format!(
                "INSERT INTO {table} SELECT * FROM moved_rows{}",
                if table == "comments" {
                    " ORDER BY depth,root_id,comment_id"
                } else {
                    ""
                }
            ))?;
        }
        let installed: Vec<Value> = tx
            .query(
                &format!(
                    "SELECT to_jsonb(t) FROM {table} t WHERE {predicate} ORDER BY to_jsonb(t)::text"
                ),
                &[&bucket],
            )?
            .into_iter()
            .map(|r| r.get(0))
            .collect();
        if installed != values {
            return Err(format!("installed copy verification failed table {table}").into());
        }
        tx.commit()?;
        checkpoints[format!("copy-{table}")] = json!({"rows":values.len(),"verified":true});
        persist_checkpoints(config, run_id, checkpoints)?;
    }
    if ns == "USER" {
        let generation: i64 = src
            .query_one("SELECT active_generation FROM feed_state", &[])?
            .get(0);
        let dest_gen: i64 = dst
            .query_one("SELECT active_generation FROM feed_state", &[])?
            .get(0);
        if generation != dest_gen {
            return Err("feed generations differ before move".into());
        }
        let values:Vec<Value>=src.query(&format!("SELECT to_jsonb(t) FROM feed_g_{generation} t WHERE user_bucket(viewer_id)=$1 ORDER BY post_week,viewer_id,post_id"),&[&bucket])?.into_iter().map(|r|r.get(0)).collect();
        let mut tx = dst.transaction()?;
        if returning_copy(&mut tx, ns, bucket, epoch)? {
            tx.execute(
                &format!("DELETE FROM feed_g_{generation} WHERE user_bucket(viewer_id)=$1"),
                &[&bucket],
            )?;
        }
        for batch in values.chunks(256) {
            tx.execute(&format!("INSERT INTO feed_g_{generation} SELECT * FROM jsonb_populate_recordset(NULL::feed_g_{generation},$1) ON CONFLICT(post_week,viewer_id,post_id) DO UPDATE SET follow_version=excluded.follow_version WHERE excluded.follow_version>feed_g_{generation}.follow_version"),&[&json!(batch)])?;
        }
        let actual:Vec<Value>=tx.query(&format!("SELECT to_jsonb(t) FROM feed_g_{generation} t WHERE user_bucket(viewer_id)=$1 ORDER BY post_week,viewer_id,post_id"),&[&bucket])?.into_iter().map(|r|r.get(0)).collect();
        if actual != values {
            return Err("feed move verification failed".into());
        }
        tx.commit()?;
        bytes += serde_json::to_vec(&values)?.len() as u64;
        checkpoints["copy-feed"] = json!({"rows":values.len(),"verified":true});
    }
    checkpoints["copied_bytes"] = json!(bytes);
    Ok(())
}
fn transfer(config: &Config, control: &mut Client, p: &Value) -> Result<(), AnyError> {
    let ns = p["namespace"].as_str().ok_or("namespace")?;
    let bucket = p["bucket"].as_i64().ok_or("bucket")? as i16;
    let source = p["source"].as_i64().ok_or("source")? as usize;
    let destination = p["destination"].as_i64().ok_or("destination")? as usize;
    let epoch = p["epoch"].as_i64().ok_or("epoch")? + 1;
    config.shard(destination)?.execute("INSERT INTO bucket_fences VALUES($1,$2,$3,'ACTIVE') ON CONFLICT(namespace,bucket) DO UPDATE SET epoch=excluded.epoch,state='ACTIVE'",&[&ns,&bucket,&epoch])?;
    maintenance_fault("destination-installed")?;
    config.shard(source)?.execute(
        "UPDATE bucket_fences SET state='RETIRED' WHERE namespace=$1 AND bucket=$2",
        &[&ns, &bucket],
    )?;
    maintenance_fault("source-retired")?;
    control.execute("UPDATE ownership SET shard_id=$3,epoch=$4,state='ACTIVE',target_shard=NULL WHERE namespace=$1 AND bucket=$2",&[&ns,&bucket,&(destination as i16),&epoch])?;
    maintenance_fault("control-published")?;
    Ok(())
}
fn snapshots(
    config: &Config,
    p: &Value,
    checkpoints: &mut Value,
    run_id: Uuid,
) -> Result<(), AnyError> {
    if p["namespace"] != "USER" {
        return Ok(());
    }
    let bucket = p["bucket"].as_i64().ok_or("bucket")? as i16;
    let dest = p["destination"].as_i64().ok_or("destination")? as usize;
    let ep = p["epoch"].as_i64().ok_or("epoch")? + 1;
    let mut db = config.shard(dest)?;
    // Transaction replay can add duplicate snapshot envelopes; absolute component
    // ordering absorbs them, and no like mutation is admitted before their drain.
    let rows:Vec<Value>=db.query("SELECT to_jsonb(p) FROM local_like_parts p WHERE source_bucket=$1 ORDER BY post_author_id,post_id",&[&bucket])?.into_iter().map(|r|r.get(0)).collect();
    let rows = rows
        .into_iter()
        .filter(|r| {
            if let (Some(a), Some(p)) = (
                checkpoints["snapshot-last-component"]["post_author_id"].as_str(),
                checkpoints["snapshot-last-component"]["post_id"].as_str(),
            ) {
                (
                    r["post_author_id"].as_str().unwrap_or(""),
                    r["post_id"].as_str().unwrap_or(""),
                ) > (a, p)
            } else {
                true
            }
        })
        .collect::<Vec<_>>();
    for batch in rows.chunks(64) {
        db.execute("INSERT INTO outbox SELECT uuidv7(),1,'CounterSnapshot','USER',q.source_bucket,$2,jsonb_build_object('source_bucket',q.source_bucket,'post_author_id',q.post_author_id,'post_id',q.post_id),q.version,to_jsonb(q),now() FROM jsonb_populate_recordset(NULL::local_like_parts,$1) q",&[&json!(batch),&ep])?;
        if let Some(last) = batch.last() {
            checkpoints["snapshot-last-component"] =
                json!({"post_author_id":last["post_author_id"],"post_id":last["post_id"]});
            persist_checkpoints(config, run_id, checkpoints)?;
        }
    }
    Ok(())
}
fn validate(config: &Config, control: &mut Client, p: &Value, kind: &str) -> Result<(), AnyError> {
    for source in 0..4 {
        let mut db = config.shard(source)?;
        if !db
            .query_one(
                "SELECT admission_fenced FROM feed_state WHERE singleton",
                &[],
            )?
            .get::<_, bool>(0)
        {
            return Err("admission fence disappeared during maintenance".into());
        }
    }
    let identities=(0..4).map(|s|config.shard(s)?.query_one("SELECT i.incarnation,c.source_incarnation,EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='social_capture' AND active_pid IS NOT NULL AND invalidation_reason IS NULL) FROM source_identity i CROSS JOIN capture_state c WHERE i.singleton AND c.singleton",&[]).map_err(Into::into)).collect::<Result<Vec<_>,AnyError>>()?;
    for (source, row) in identities.iter().enumerate() {
        let incarnation: Uuid = row.get(0);
        if row.get::<_, Uuid>(1) != incarnation || !row.get::<_, bool>(2) {
            return Err("capture identity or slot not ready; admission remains fenced".into());
        }
        for destination in 0..4 {
            if config
                .shard(destination)?
                .query_opt(
                    "SELECT 1 FROM receive_state WHERE source_id=$1 AND incarnation=$2",
                    &[&(source as i16), &incarnation],
                )?
                .is_none()
            {
                return Err("lane incarnation mismatch; admission remains fenced".into());
            }
        }
    }
    if kind == "rebuild" {
        let generation = p["generation"].as_i64().ok_or("generation")?;
        let epoch: Uuid = p["dataset_epoch"].as_str().ok_or("epoch")?.parse()?;
        for source in 0..4 {
            let row = config.shard(source)?.query_one(
                "SELECT active_generation,dataset_epoch FROM feed_state WHERE singleton",
                &[],
            )?;
            if row.get::<_, i64>(0) != generation || row.get::<_, Uuid>(1) != epoch {
                return Err("generation/epoch mismatch; remain fenced".into());
            }
        }
        if control
            .query_one(
                "SELECT dataset_epoch FROM dataset_config WHERE singleton",
                &[],
            )?
            .get::<_, Uuid>(0)
            != epoch
        {
            return Err("control epoch mismatch".into());
        }
    } else {
        let ns = p["namespace"].as_str().ok_or("namespace")?;
        let bucket = p["bucket"].as_i64().ok_or("bucket")? as i16;
        let destination = p["destination"].as_i64().ok_or("destination")? as usize;
        let expected = p["epoch"].as_i64().ok_or("epoch")? + 1;
        let mut active = 0;
        for source in 0..4 {
            if let Some(row) = config.shard(source)?.query_opt(
                "SELECT epoch,state FROM bucket_fences WHERE namespace=$1 AND bucket=$2",
                &[&ns, &bucket],
            )? {
                if row.get::<_, String>(1) == "ACTIVE" {
                    active += 1;
                    if source != destination || row.get::<_, i64>(0) != expected {
                        return Err("wrong active move owner".into());
                    }
                }
            }
        }
        if active != 1 {
            return Err("move has multiple or no active owners".into());
        }
    }
    Ok(())
}
pub fn rebootstrap(config: &Config, checkpoints: &mut Value) -> Result<(), AnyError> {
    // Replication sessions must close before slot recreation. Workers remain paused
    // and admission remains fenced. Capture reconnects at the new incarnation.
    let paused:bool=config.control()?.query_one("SELECT coalesce((configuration->>'workers_paused')::bool,false) FROM dataset_config WHERE singleton",&[])?.get(0);
    if !paused {
        return Err("rebootstrap requires durable worker pause".into());
    }
    for shard in 0..4 {
        if !config
            .shard(shard)?
            .query_one(
                "SELECT admission_fenced FROM feed_state WHERE singleton",
                &[],
            )?
            .get::<_, bool>(0)
        {
            return Err("rebootstrap requires all local admission fences".into());
        }
    }
    let run_id:Option<Uuid>=config.control()?.query_opt("SELECT run_id FROM maintenance_runs WHERE finished_at IS NULL AND state='REBOOTSTRAPPING'",&[])?.map(|r|r.get(0));
    for source in 0..4 {
        let mut db = config.shard(source)?;
        if let Some(existing) = checkpoints[format!("stream-{source}")]["incarnation"].as_str() {
            let expected: Uuid = existing.parse()?;
            let row=db.query_one("SELECT incarnation,EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='social_capture' AND invalidation_reason IS NULL) FROM source_identity WHERE singleton",&[])?;
            if row.get::<_, Uuid>(0) == expected && row.get::<_, bool>(1) {
                continue;
            }
        }
        db.execute("SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name='social_capture' AND active_pid IS NOT NULL",&[])?;
        thread::sleep(Duration::from_millis(100));
        db.query("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='social_capture'",&[])?;
        let incarnation: Uuid = Uuid::now_v7();
        let mut tx = db.transaction()?;
        tx.batch_execute(
            "TRUNCATE outbox,journal_tx,journal_events,inbox_events,jobs,relay_state,receive_state",
        )?;
        tx.execute(
            "UPDATE source_identity SET incarnation=$1,created_at=now() WHERE singleton",
            &[&incarnation],
        )?;
        tx.execute("UPDATE capture_state SET source_incarnation=$1,next_offset=1,captured_end_lsn='0/0',updated_at=now() WHERE singleton",&[&incarnation])?;
        tx.execute(
            "INSERT INTO relay_state SELECT d,$1,0,now() FROM generate_series(0,3)d",
            &[&incarnation],
        )?;
        tx.commit()?;
        db.query(
            "SELECT * FROM pg_create_logical_replication_slot('social_capture','pgoutput')",
            &[],
        )?;
        checkpoints[format!("stream-{source}")] =
            json!({"incarnation":incarnation,"recreated":true});
        if let Some(id) = run_id {
            persist_checkpoints(config, id, checkpoints)?;
        }
        if std::env::var("MAINTENANCE_FAULT_AFTER_STREAM")
            .ok()
            .as_deref()
            == Some(&source.to_string())
        {
            return Err(format!(
                "injected stream rebootstrap crash after {source}; admission remains fenced"
            )
            .into());
        }
    }
    let identities = (0..4)
        .map(|source| {
            config
                .shard(source)?
                .query_one("SELECT incarnation FROM source_identity", &[])
                .map(|r| (source as i16, r.get::<_, Uuid>(0)))
                .map_err(Into::into)
        })
        .collect::<Result<Vec<_>, AnyError>>()?;
    for destination in 0..4 {
        let mut db = config.shard(destination)?;
        for (source, incarnation) in &identities {
            db.execute(
                "INSERT INTO receive_state VALUES($1,$2,0,0,0,now(),now()) ON CONFLICT DO NOTHING",
                &[source, incarnation],
            )?;
        }
    }
    Ok(())
}

fn persist_checkpoints(config: &Config, id: Uuid, checkpoints: &Value) -> Result<(), AnyError> {
    config.control()?.execute(
        "UPDATE maintenance_runs SET checkpoints=$2 WHERE run_id=$1",
        &[&id, checkpoints],
    )?;
    Ok(())
}

fn maintenance_fault(point: &str) -> Result<(), AnyError> {
    if std::env::var("MAINTENANCE_FAULT_POINT").ok().as_deref() == Some(point) {
        return Err(
            format!("injected maintenance failure at {point}; resume the durable run").into(),
        );
    }
    Ok(())
}

/// Explicit post-horizon cleanup. Redirect fences survive; authoritative rows do
/// not disappear until the completed destination has passed an independent oracle.
fn cleanup(config: &Config, control: &mut Client) -> Result<(), AnyError> {
    for shard in 0..4 {
        if !config
            .shard(shard)?
            .query_one("SELECT admission_fenced FROM feed_state", &[])?
            .get::<_, bool>(0)
        {
            return Err(
                "cleanup requires existing global admission fence for its independent oracle"
                    .into(),
            );
        }
    }
    if control
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM maintenance_runs WHERE finished_at IS NULL)",
            &[],
        )?
        .get::<_, bool>(0)
    {
        return Err("cleanup requires all maintenance runs complete".into());
    }
    crate::bench::oracle::verify(false)?;
    let runs = control.query("SELECT run_id,kind,parameters,checkpoints FROM maintenance_runs WHERE state='DONE' AND finished_at<now()-interval '24 hours' AND NOT coalesce((checkpoints->>'cleanup_done')::bool,false) ORDER BY finished_at", &[])?;
    for row in runs {
        let id: Uuid = row.get(0);
        let kind: String = row.get(1);
        let p: Value = row.get(2);
        let mut cp: Value = row.get(3);
        if kind == "move" {
            let ns = p["namespace"].as_str().ok_or("namespace")?;
            let bucket = p["bucket"].as_i64().ok_or("bucket")? as i16;
            let source = p["source"].as_i64().ok_or("source")? as usize;
            let mut db = config.shard(source)?;
            let mut tx = db.transaction()?;
            let fence = tx.query_opt(
                "SELECT state,epoch FROM bucket_fences WHERE namespace=$1 AND bucket=$2 FOR UPDATE",
                &[&ns, &bucket],
            )?;
            // A later cycle may have created a newer retained copy here. Its own
            // completed move must age through the replay horizon before cleanup.
            let expected_epoch = p["epoch"].as_i64().ok_or("epoch")?;
            if !fence.is_some_and(|r| {
                r.get::<_, String>(0) == "RETIRED" && r.get::<_, i64>(1) == expected_epoch
            }) {
                continue;
            }
            let predicates: Vec<(&str, &str)> = match ns {
                "USER" => vec![
                    (
                        "request_results",
                        "owner_namespace='USER' AND owner_bucket=$1",
                    ),
                    ("like_parts", "user_bucket(post_author_id)=$1"),
                    ("local_like_parts", "source_bucket=$1"),
                    ("likes", "user_bucket(user_id)=$1"),
                    ("follows", "user_bucket(follower_id)=$1"),
                    ("posts", "user_bucket(author_id)=$1"),
                    ("users", "user_bucket(id)=$1"),
                ],
                "PAIR" => vec![
                    (
                        "request_results",
                        "owner_namespace='PAIR' AND owner_bucket=$1",
                    ),
                    ("blocks", "pair_bucket(lo_id,hi_id)=$1"),
                ],
                "THREAD" => vec![
                    (
                        "request_results",
                        "owner_namespace='THREAD' AND owner_bucket=$1",
                    ),
                    ("comments", "user_bucket(root_id)=$1"),
                ],
                _ => return Err("unknown namespace".into()),
            };
            for (table, predicate) in predicates {
                tx.execute(
                    &format!("DELETE FROM public.{table} WHERE {predicate}"),
                    &[&bucket],
                )?;
            }
            if ns == "USER" {
                let tables=tx.query("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='p' AND c.relname~'^feed_g_[0-9]+$'", &[])?;
                for t in tables {
                    let table: String = t.get(0);
                    tx.execute(
                        &format!("DELETE FROM public.{table} WHERE user_bucket(viewer_id)=$1"),
                        &[&bucket],
                    )?;
                }
            }
            tx.commit()?;
        } else if kind == "rebuild" {
            let published = p["generation"].as_i64().ok_or("generation")?;
            for shard in 0..4 {
                let mut db = config.shard(shard)?;
                let mut tx = db.transaction()?;
                let active: i64 = tx
                    .query_one("SELECT active_generation FROM feed_state FOR SHARE", &[])?
                    .get(0);
                let tables=tx.query("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind='p' AND c.relname~'^feed_g_[0-9]+$'", &[])?;
                for t in tables {
                    let table: String = t.get(0);
                    let g: i64 = table.trim_start_matches("feed_g_").parse()?;
                    if g < published && g != active {
                        if g == 1 {
                            // The empty baseline structure is the canonical build template.
                            tx.batch_execute(&format!("TRUNCATE public.{table}"))?;
                        } else {
                            tx.batch_execute(&format!("DROP TABLE public.{table}"))?;
                        }
                    }
                }
                tx.commit()?;
            }
        }
        cp["cleanup_done"] = json!(true);
        cp["cleanup_at"] = json!(chrono::Utc::now());
        control.execute(
            "UPDATE maintenance_runs SET checkpoints=$2 WHERE run_id=$1",
            &[&id, &cp],
        )?;
    }
    println!("maintenance cleanup complete");
    Ok(())
}
