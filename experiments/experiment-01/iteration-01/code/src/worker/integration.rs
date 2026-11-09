//! Fault contracts on committed mutations transported through the running
//! four-source pgoutput stack. Lease faults are explicit durable SQL injection.
use crate::common::{AnyError, Config, user_bucket};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;
fn wait(mut condition: impl FnMut() -> Result<bool, AnyError>) -> Result<(), AnyError> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if condition()? {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err("worker contract timed out".into());
        }
        thread::sleep(Duration::from_millis(100));
    }
}
fn pause_jobs(c: &Config, value: Value) -> Result<(), AnyError> {
    c.control()?.execute("UPDATE dataset_config SET configuration=jsonb_set(configuration,'{paused_job_kinds}',$1,true)",&[&value])?;
    Ok(())
}
fn barrier(c: &Config) -> Result<(), AnyError> {
    let mut refs = Vec::new();
    for source in 0..4 {
        let mut db = c.shard(source)?;
        let event: Uuid = db.query_one("SELECT insert_barrier()", &[])?.get(0);
        let incarnation: Uuid = db
            .query_one("SELECT incarnation FROM source_identity", &[])?
            .get(0);
        refs.push((source, event, incarnation));
    }
    wait(|| {
        for (source, event, incarnation) in &refs {
            let Some(row) = c.shard(*source)?.query_opt(
                "SELECT \"offset\" FROM journal_events WHERE event_id=$1",
                &[event],
            )?
            else {
                return Ok(false);
            };
            let offset: i64 = row.get(0);
            for destination in 0..4 {
                if !c.shard(destination)?.query_opt("SELECT feed_applied_through>=$3 AND counter_applied_through>=$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2",&[&(*source as i16),incarnation,&offset])?.is_some_and(|r|r.get::<_,bool>(0)){return Ok(false);}
            }
        }
        Ok(true)
    })
}
fn post(c: &Config, author: Uuid) -> Result<(usize, Uuid, Uuid, i64), AnyError> {
    let r = c.control()?.query_one(
        "SELECT shard_id,epoch FROM ownership WHERE namespace='USER' AND bucket=$1",
        &[&user_bucket(author)],
    )?;
    let source = r.get::<_, i16>(0) as usize;
    let epoch: i64 = r.get(1);
    let mut db = c.shard(source)?;
    let response: Value = db
        .query_one(
            "SELECT api_mutate($1,$2,'create-post',$3,$4)",
            &[
                &author,
                &epoch,
                &Uuid::now_v7(),
                &json!({"body":"worker fault contract"}),
            ],
        )?
        .get(0);
    if response["status"] != 201 {
        return Err(format!("post creation failed {response}").into());
    }
    let id: Uuid = response["body"]["post_id"]
        .as_str()
        .ok_or("post_id")?
        .parse()?;
    let event: Uuid = response["owner_commit_identity"]["event_id"]
        .as_str()
        .ok_or("008 owner identity required")?
        .parse()?;
    let incarnation: Uuid = db
        .query_one("SELECT incarnation FROM source_identity", &[])?
        .get(0);
    let mut offset = 0;
    wait(|| {
        let Some(row) = db.query_opt(
            "SELECT \"offset\" FROM journal_events WHERE event_id=$1",
            &[&event],
        )?
        else {
            return Ok(false);
        };
        offset = row.get(0);
        for destination in 0..4 {
            if !c.shard(destination)?.query_opt("SELECT received_through>=$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2",&[&(source as i16),&incarnation,&offset])?.is_some_and(|r|r.get::<_,bool>(0)){return Ok(false)}
        }
        Ok(true)
    })?;
    Ok((source, incarnation, id, offset))
}
fn claim_target(
    c: &Config,
    destination: usize,
    source: usize,
    incarnation: Uuid,
    offset: i64,
) -> Result<Value, AnyError> {
    let j: Option<Value> = c
        .shard(destination)?
        .query_one("SELECT claim_job('FANOUT')", &[])?
        .get(0);
    let j = j.ok_or("expected pending FANOUT job")?;
    if j["source_id"] != source as i64
        || j["incarnation"] != incarnation.to_string()
        || j["offset"] != offset
    {
        return Err(format!("unexpected job claimed {j}").into());
    }
    Ok(j)
}
fn apply(
    c: &Config,
    destination: usize,
    source: usize,
    incarnation: Uuid,
    offset: i64,
    token: Uuid,
) -> Result<(), AnyError> {
    loop {
        let done: bool = c
            .shard(destination)?
            .query_one(
                "SELECT apply_job($1,$2,$3,'FANOUT',$4)",
                &[&(source as i16), &incarnation, &offset, &token],
            )?
            .get(0);
        if done {
            return Ok(());
        }
    }
}
pub fn run(c: Config) -> Result<(), AnyError> {
    if c.control()?
        .query_one(
            "SELECT coalesce((configuration->>'workers_paused')::bool,false) FROM dataset_config",
            &[],
        )?
        .get::<_, bool>(0)
    {
        return Err("contracts require live workers".into());
    }
    for s in 0..4 {
        if c.shard(s)?
            .query_one("SELECT admission_fenced FROM feed_state", &[])?
            .get::<_, bool>(0)
        {
            return Err("contracts require admission open".into());
        }
    }
    barrier(&c)?;
    pause_jobs(&c, json!(["FANOUT", "BACKFILL"]))?;
    wait(|| {
        for s in 0..4 {
            if c.shard(s)?.query_one("SELECT count(*) FROM consumer_health WHERE consumer_name IN ('FANOUT','BACKFILL') AND details->>'paused'='true' AND last_success_at>now()-interval '3 seconds'",&[])?.get::<_,i64>(0)!=2{return Ok(false);}
        }
        Ok(true)
    })?;
    let result = (|| -> Result<Value, AnyError> {
        let mut modes = HashMap::new();
        let mut degrees = HashMap::new();
        for s in 0..4 {
            let mut db = c.shard(s)?;
            for r in db.query("SELECT id FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE' WHERE u.state='ACTIVE' AND feed_mode='PUSH'",&[])?{modes.insert(r.get::<_,Uuid>(0),());}
            for r in db.query("SELECT followee_id,count(*) FROM follows f JOIN bucket_fences b ON b.namespace='USER' AND b.bucket=user_bucket(f.follower_id) AND b.state='ACTIVE' WHERE f.active GROUP BY followee_id",&[])?{*degrees.entry(r.get::<_,Uuid>(0)).or_insert(0i64)+=r.get::<_,i64>(1);}
        }
        let author = degrees
            .into_iter()
            .filter(|(id, _)| modes.contains_key(id))
            .max_by_key(|x| x.1)
            .ok_or("PUSH author with followers required")?
            .0;
        let destination = (0..4)
            .map(|s| {
                Ok((
                    s,
                    c.shard(s)?
                        .query_one(
                            "SELECT count(*) FROM follows WHERE followee_id=$1 AND active",
                            &[&author],
                        )?
                        .get::<_, i64>(0),
                ))
            })
            .collect::<Result<Vec<_>, AnyError>>()?
            .into_iter()
            .max_by_key(|x| x.1)
            .unwrap()
            .0;
        let (source, incarnation, post_id, offset) = post(&c, author)?;
        let j = claim_target(&c, destination, source, incarnation, offset)?;
        let old_token: Uuid = j["lease_token"].as_str().ok_or("token")?.parse()?;
        let mut db = c.shard(destination)?;
        db.execute("UPDATE jobs SET lease_until=now()-interval '1 second' WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND kind='FANOUT'",&[&(source as i16),&incarnation,&offset])?;
        db.query("SELECT reap_jobs()", &[])?;
        let j = claim_target(&c, destination, source, incarnation, offset)?;
        let new_token: Uuid = j["lease_token"].as_str().ok_or("token")?.parse()?;
        if old_token == new_token {
            return Err("reaper reused lease token".into());
        }
        let old = c.shard(destination)?.query_one(
            "SELECT apply_job($1,$2,$3,'FANOUT',$4)",
            &[&(source as i16), &incarnation, &offset, &old_token],
        );
        if !old
            .err()
            .is_some_and(|e| e.as_db_error().is_some_and(|d| d.message() == "LEASE_LOST"))
        {
            return Err("stale worker was accepted".into());
        }
        let mut token = new_token;
        for attempt in 1..=10 {
            db.query(
                "SELECT fail_job($1,$2,$3,'FANOUT',$4,'injected real-stream failure')",
                &[&(source as i16), &incarnation, &offset, &token],
            )?;
            if attempt < 10 {
                db.execute("UPDATE jobs SET available_at=now() WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND kind='FANOUT'",&[&(source as i16),&incarnation,&offset])?;
                token = claim_target(&c, destination, source, incarnation, offset)?["lease_token"]
                    .as_str()
                    .ok_or("token")?
                    .parse()?;
            }
        }
        let r=db.query_one("SELECT status,attempts FROM jobs WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND kind='FANOUT'",&[&(source as i16),&incarnation,&offset])?;
        if r.get::<_, String>(0) != "DEAD" || r.get::<_, i32>(1) != 10 {
            return Err("DEAD attempt threshold wrong".into());
        }
        if db.query_one("SELECT feed_applied_through<$3 AND counter_applied_through>=$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2",&[&(source as i16),&incarnation,&offset])?.get::<_,bool>(0)!=true{return Err("DEAD did not hold applied frontier".into());}
        db.execute("UPDATE jobs SET status='READY',attempts=0,available_at=now() WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND kind='FANOUT'",&[&(source as i16),&incarnation,&offset])?;
        let first = claim_target(&c, destination, source, incarnation, offset)?;
        let token1: Uuid = first["lease_token"].as_str().ok_or("token")?.parse()?;
        let (_, _, _, second_offset) = post(&c, author)?;
        let second = claim_target(&c, destination, source, incarnation, second_offset)?;
        let token2: Uuid = second["lease_token"].as_str().ok_or("token")?.parse()?;
        // Complete the later event while the earlier event remains leased and unfinished.
        apply(&c, destination, source, incarnation, second_offset, token2)?;
        if !db.query_one("SELECT feed_applied_through<$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2", &[&(source as i16), &incarnation, &offset])?.get::<_, bool>(0) {
            return Err("later completion skipped the unfinished earlier event".into());
        }
        let (_, _, _, concurrent_offset) = post(&c, author)?;
        let concurrent = claim_target(&c, destination, source, incarnation, concurrent_offset)?;
        let concurrent_token: Uuid = concurrent["lease_token"].as_str().ok_or("token")?.parse()?;
        let clone = c.clone();
        let one =
            thread::spawn(move || apply(&clone, destination, source, incarnation, offset, token1));
        let clone = c.clone();
        let two = thread::spawn(move || {
            apply(
                &clone,
                destination,
                source,
                incarnation,
                concurrent_offset,
                concurrent_token,
            )
        });
        one.join().map_err(|_| "first apply thread panic")??;
        two.join().map_err(|_| "second apply thread panic")??;
        if !db.query_one("SELECT feed_applied_through>=$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2", &[&(source as i16), &incarnation, &concurrent_offset])?.get::<_, bool>(0) {
            return Err("concurrent completion failed contiguous frontier advancement".into());
        }
        let generation: i64 = db
            .query_one("SELECT active_generation FROM feed_state", &[])?
            .get(0);
        let written: i64 = db
            .query_one(
                &format!("SELECT count(*) FROM feed_g_{generation} WHERE post_id=$1"),
                &[&post_id],
            )?
            .get(0);
        let expected:i64=db.query_one("SELECT count(*) FROM follows f JOIN bucket_fences b ON b.namespace='USER' AND b.bucket=user_bucket(f.follower_id) AND b.state='ACTIVE' WHERE followee_id=$1 AND active",&[&author])?.get(0);
        if written != expected {
            return Err(format!("recovered fanout skipped recipients {written}/{expected}").into());
        }
        // Contend on one physical counter row using distinct actors of one stable bucket.
        let liker_owner = 0usize;
        let rows=c.shard(liker_owner)?.query("SELECT id,user_bucket(id),f.epoch FROM users u JOIN bucket_fences f ON f.namespace='USER' AND f.bucket=user_bucket(u.id) AND f.state='ACTIVE' WHERE u.state='ACTIVE' ORDER BY user_bucket(id),id",&[])?;
        let bucket = rows.first().ok_or("likers required")?.get::<_, i16>(1);
        let actors: Vec<(Uuid, i64)> = rows
            .into_iter()
            .filter(|r| r.get::<_, i16>(1) == bucket)
            .take(8)
            .map(|r| (r.get(0), r.get(2)))
            .collect();
        let mut handles = Vec::new();
        for (actor, epoch) in &actors {
            let clone = c.clone();
            let actor = *actor;
            let epoch = *epoch;
            handles.push(thread::spawn(move || -> Result<(), AnyError> {
                let key = Uuid::now_v7();
                let payload = json!({"author_id":author,"post_id":post_id,"active":true});
                let mut db = clone.shard(liker_owner)?;
                let r: Value = db
                    .query_one(
                        "SELECT api_mutate($1,$2,'like',$3,$4)",
                        &[&actor, &epoch, &key, &payload],
                    )?
                    .get(0);
                let retry: Value = db
                    .query_one(
                        "SELECT api_mutate($1,$2,'like',$3,$4)",
                        &[&actor, &epoch, &key, &payload],
                    )?
                    .get(0);
                if r["status"] != 200 || retry != r {
                    return Err("hot like duplicate/result mismatch".into());
                }
                Ok(())
            }));
        }
        for h in handles {
            h.join().map_err(|_| "hot-like thread panic")??;
        }
        let n:i64=c.shard(liker_owner)?.query_one("SELECT n FROM local_like_parts WHERE source_bucket=$1 AND post_author_id=$2 AND post_id=$3",&[&bucket,&author,&post_id])?.get(0);
        if n != actors.len() as i64 {
            return Err("hot contribution lost updates".into());
        }
        Ok(
            json!({"lease_expiry":true,"stale_token_rejected":true,"dead_blocks_frontier":true,"concurrent_frontiers":true,"recovered_recipients":written,"hot_like_writers":actors.len(),"hot_like_exact_n":n,"source":source,"destination":destination,"incarnation":incarnation,"offset":offset}),
        )
    })();
    pause_jobs(&c, json!([]))?;
    let proof = match result {
        Ok(proof) => proof,
        Err(error) => {
            for shard in 0..4 {
                let _ = c.shard(shard)?.execute(
                    "UPDATE feed_state SET admission_fenced=true WHERE singleton",
                    &[],
                );
            }
            return Err(error);
        }
    };
    barrier(&c)?;
    crate::bench::oracle::verify(false)?;
    for shard in 0..4 {
        c.shard(shard)?.execute(
            "UPDATE feed_state SET admission_fenced=false WHERE singleton",
            &[],
        )?;
    }
    c.control()?.execute("UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":false}'::jsonb",&[])?;
    std::fs::create_dir_all("/results")?;
    std::fs::write(
        "/results/worker-contracts.json",
        serde_json::to_vec_pretty(
            &json!({"pass":true,"proof":proof,"scope":"real pgoutput/journal/receipt path plus SQL lease injection and concurrent counter clients","limitations":["stale OS process termination is covered separately by worker exit88 matrix"]}),
        )?,
    )?;
    println!("{proof}");
    Ok(())
}
