//! Explicit scheduling tests. Run on a fresh fixture with no benchmark clients.
//! Graph/post authority changes use TLS; only documented worker job transactions
//! and selective job-pause control are driven directly by this evaluator.
use crate::common::{AnyError, Config, user_bucket};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    env, fs, thread,
    time::{Duration, Instant},
};
use uuid::Uuid;
fn require(ok: bool, why: &str) -> Result<(), AnyError> {
    if ok {
        Ok(())
    } else {
        Err(format!("graph acceptance: {why}").into())
    }
}
struct Driver {
    config: Config,
    runtime: tokio::runtime::Runtime,
    client: reqwest::Client,
    base: String,
    auth: HashMap<Uuid, String>,
    owners: HashMap<i16, usize>,
    epochs: HashMap<i16, i64>,
}
impl Driver {
    fn new(config: Config) -> Result<Self, AnyError> {
        let auth: HashMap<String, Uuid> =
            serde_json::from_slice(&fs::read("/secrets/auth-tokens.json")?)?;
        let ca = reqwest::Certificate::from_pem(&fs::read("/secrets/ca.crt")?)?;
        let client = reqwest::Client::builder()
            .add_root_certificate(ca)
            .timeout(Duration::from_secs(6))
            .build()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let mut owners = HashMap::new();
        let mut epochs = HashMap::new();
        for r in config.control()?.query(
            "SELECT bucket,shard_id,epoch FROM ownership WHERE namespace='USER' AND state='ACTIVE'",
            &[],
        )? {
            owners.insert(r.get(0), r.get::<_, i16>(1) as usize);
            epochs.insert(r.get(0), r.get(2));
        }
        require(owners.len() == 256, "complete USER ownership")?;
        Ok(Self {
            config,
            runtime,
            client,
            base: env::var("API_BASE_URL")
                .or_else(|_| env::var("API_URL"))
                .unwrap_or_else(|_| "https://api:8443".into()),
            auth: auth.into_iter().map(|(t, u)| (u, t)).collect(),
            owners,
            epochs,
        })
    }
    fn shard(&self, user: Uuid) -> usize {
        self.owners[&user_bucket(user)]
    }
    fn http(
        &self,
        actor: Uuid,
        method: &str,
        path: &str,
        payload: Value,
        key: Option<Uuid>,
    ) -> Result<(u16, Value), AnyError> {
        let token = self.auth.get(&actor).ok_or("missing actor token")?;
        let method: reqwest::Method = method.parse()?;
        self.runtime.block_on(async {
            let mut q = self
                .client
                .request(method, format!("{}{path}", self.base))
                .bearer_auth(token)
                .json(&payload);
            if let Some(k) = key {
                q = q.header("Idempotency-Key", k.to_string())
            }
            let r = q.send().await?;
            let status = r.status().as_u16();
            let body = r.json::<Value>().await?;
            Ok((status, body))
        })
    }
    fn follow(&self, viewer: Uuid, author: Uuid, active: bool) -> Result<Value, AnyError> {
        let (status, body) = self.http(
            viewer,
            "PUT",
            &format!("/me/follows/{author}"),
            json!({"active":active}),
            Some(Uuid::now_v7()),
        )?;
        require(
            status == 200 && body["active"] == active,
            "follow transition acknowledged",
        )?;
        Ok(body)
    }
    fn unblock(&self, a: Uuid, b: Uuid) -> Result<(), AnyError> {
        for (actor, target) in [(a, b), (b, a)] {
            let (s, body) = self.http(
                actor,
                "PUT",
                &format!("/me/blocks/{target}"),
                json!({"active":false}),
                Some(Uuid::now_v7()),
            )?;
            require(s == 200 && body["active"] == false, "test pair unblocked")?;
        }
        Ok(())
    }
    fn post(&self, author: Uuid, label: &str) -> Result<Uuid, AnyError> {
        let (s, p) = self.http(
            author,
            "POST",
            "/posts",
            json!({"body":label}),
            Some(Uuid::now_v7()),
        )?;
        require(s == 201, "durable post acknowledged")?;
        Ok(p["post_id"].as_str().ok_or("post locator")?.parse()?)
    }
    fn pause_jobs(&self, paused: bool) -> Result<(), AnyError> {
        let kinds = if paused {
            json!(["FANOUT", "BACKFILL"])
        } else {
            json!([])
        };
        let at:DateTime<Utc>=self.config.control()?.query_one("UPDATE dataset_config SET configuration=jsonb_set(configuration,'{paused_job_kinds}',$1) WHERE singleton RETURNING clock_timestamp()",&[&kinds])?.get(0);
        if paused {
            let start = Instant::now();
            loop {
                let mut ready = true;
                for shard in 0..4 {
                    let n:i64=self.config.shard(shard)?.query_one("SELECT count(*) FROM consumer_health WHERE consumer_name IN ('FANOUT','BACKFILL') AND last_success_at >= $1 AND details->>'paused'='true'",&[&at])?.get(0);
                    ready &= n == 2;
                }
                if ready {
                    break;
                }
                require(
                    start.elapsed() < Duration::from_secs(15),
                    "selective pause acknowledged on all job loops",
                )?;
                thread::sleep(Duration::from_millis(50));
            }
        }
        Ok(())
    }
    fn drain(&self) -> Result<(), AnyError> {
        let runs: Vec<_> = (0..4)
            .map(|s| {
                let id: Uuid = self
                    .config
                    .shard(s)?
                    .query_one("SELECT insert_barrier()", &[])?
                    .get(0);
                Ok((s, id))
            })
            .collect::<Result<_, AnyError>>()?;
        let start = Instant::now();
        loop {
            let mut complete = true;
            for (source, event) in &runs {
                let source_db = self.config.shard(*source)?;
                let mut db = source_db;
                let row=db.query_opt("SELECT j.\"offset\",c.source_incarnation FROM journal_events j CROSS JOIN capture_state c WHERE event_id=$1 AND c.singleton",&[event])?;
                let Some(row) = row else {
                    complete = false;
                    continue;
                };
                let offset: i64 = row.get(0);
                let incarnation: Uuid = row.get(1);
                for dest in 0..4 {
                    let row=self.config.shard(dest)?.query_opt("SELECT received_through,feed_applied_through,counter_applied_through FROM receive_state WHERE source_id=$1 AND incarnation=$2",&[&(*source as i16),&incarnation])?;
                    complete &= row.is_some_and(|r| {
                        r.get::<_, i64>(0) >= offset
                            && r.get::<_, i64>(1) >= offset
                            && r.get::<_, i64>(2) >= offset
                    });
                }
            }
            if complete {
                break;
            }
            require(
                start.elapsed() < Duration::from_secs(90),
                "barriers drain capture receipt feed counter work",
            )?;
            thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    }
    fn wait_job(
        &self,
        shard: usize,
        kind: &str,
        author: Uuid,
        post: Option<Uuid>,
        viewer: Option<Uuid>,
        version: Option<i64>,
    ) -> Result<Value, AnyError> {
        let start = Instant::now();
        loop {
            let rows=self.config.shard(shard)?.query("SELECT to_jsonb(j) FROM jobs j WHERE kind=$1 AND status='READY' ORDER BY \"offset\"",&[&kind])?;
            for row in rows {
                let j: Value = row.get(0);
                let p = &j["payload"];
                if p[if kind == "FANOUT" {
                    "author_id"
                } else {
                    "followee_id"
                }] == author.to_string()
                    && post.is_none_or(|id| p["post_id"] == id.to_string())
                    && viewer.is_none_or(|id| p["follower_id"] == id.to_string())
                    && version.is_none_or(|v| p["edge_version"] == v)
                {
                    return Ok(j);
                }
            }
            require(
                start.elapsed() < Duration::from_secs(15),
                "expected real event job receipt",
            )?;
            thread::sleep(Duration::from_millis(20));
        }
    }
    fn claim(&self, shard: usize, job: &Value) -> Result<Value, AnyError> {
        let (source, incarnation, offset, kind) = job_key(job)?;
        let mut db = self.config.shard(shard)?;
        let row=db.query_opt("UPDATE jobs SET status='LEASED',lease_token=uuidv7(),lease_until=clock_timestamp()+interval '30s',updated_at=now() WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND kind=$4 AND status='READY' RETURNING to_jsonb(jobs)",&[&source,&incarnation,&offset,&kind])?.ok_or("job claim race")?;
        Ok(row.get(0))
    }
    fn apply(
        &self,
        shard: usize,
        job: &Value,
        posts: Value,
        done: bool,
        cursor: Value,
    ) -> Result<(bool, Value), AnyError> {
        let (source, incarnation, offset, kind) = job_key(job)?;
        let token: Uuid = job["lease_token"].as_str().ok_or("lease token")?.parse()?;
        let mut db = self.config.shard(shard)?;
        let done: bool = db
            .query_one(
                "SELECT apply_job($1,$2,$3,$4,$5,$6,$7,$8)",
                &[
                    &source,
                    &incarnation,
                    &offset,
                    &kind,
                    &token,
                    &posts,
                    &done,
                    &cursor,
                ],
            )?
            .get(0);
        let state:Value=db.query_one("SELECT to_jsonb(j) FROM jobs j WHERE source_id=$1 AND incarnation=$2 AND \"offset\"=$3 AND kind=$4",&[&source,&incarnation,&offset,&kind])?.get(0);
        Ok((done, state))
    }
    fn fanout_all(&self, author: Uuid, post: Uuid) -> Result<(), AnyError> {
        for shard in 0..4 {
            let ready = self.wait_job(shard, "FANOUT", author, Some(post), None, None)?;
            let mut job = self.claim(shard, &ready)?;
            loop {
                let (done, next) = self.apply(shard, &job, json!([]), false, json!({}))?;
                job = next;
                if done {
                    break;
                }
            }
        }
        Ok(())
    }
    fn row_version(&self, viewer: Uuid, post: Uuid) -> Result<Option<i64>, AnyError> {
        let mut db = self.config.shard(self.shard(viewer))?;
        let generation: i64 = db
            .query_one(
                "SELECT active_generation FROM feed_state WHERE singleton",
                &[],
            )?
            .get(0);
        Ok(db.query_opt(&format!("SELECT follow_version FROM feed_g_{generation} WHERE viewer_id=$1 AND post_id=$2"),&[&viewer,&post])?.map(|r|r.get(0)))
    }
    fn remote_posts(&self, author: Uuid, upper: Uuid) -> Result<Value, AnyError> {
        let mut db = self.config.shard(self.shard(author))?;
        let mut tx = db.transaction()?;
        tx.query_one(
            "SELECT check_fence('USER',$1,$2)",
            &[&user_bucket(author), &self.epochs[&user_bucket(author)]],
        )?;
        let rows=tx.query("SELECT post_id,post_ts,post_week FROM posts WHERE author_id=$1 AND state='LIVE' AND post_ts >= $2 AND post_id <= $3 ORDER BY post_id DESC LIMIT 256",&[&author,&(Utc::now()-ChronoDuration::days(7)),&upper])?;
        let posts=json!(rows.iter().map(|r|json!({"post_id":r.get::<_,Uuid>(0),"post_ts":r.get::<_,DateTime<Utc>>(1),"post_week":r.get::<_,chrono::NaiveDate>(2)})).collect::<Vec<_>>());
        tx.commit()?;
        Ok(posts)
    }
    fn exact_author_feed(&self, viewer: Uuid, author: Uuid) -> Result<(), AnyError> {
        let mut own = self.config.shard(self.shard(viewer))?;
        let active = own
            .query_opt(
                "SELECT active FROM follows WHERE follower_id=$1 AND followee_id=$2",
                &[&viewer, &author],
            )?
            .is_some_and(|r| r.get::<_, bool>(0));
        let mut expected = HashSet::new();
        let mut seen = HashSet::new();
        let mut cursor = None;
        for _ in 0..6000 {
            let path = cursor
                .as_ref()
                .map(|c| format!("/feed?limit=50&cursor={c}"))
                .unwrap_or_else(|| "/feed?limit=50".into());
            let (s, page) = self.http(viewer, "GET", &path, json!({}), None)?;
            require(s == 200, "full authoritative feed read")?;
            if cursor.is_none() && active {
                let window: DateTime<Utc> = page["window_start"]
                    .as_str()
                    .ok_or("feed window")?
                    .parse()?;
                let upper: Uuid = page["upper_id"].as_str().ok_or("feed upper")?.parse()?;
                for row in self.config.shard(self.shard(author))?.query("SELECT post_id FROM posts WHERE author_id=$1 AND state='LIVE' AND post_ts >= $2 AND post_id <= $3", &[&author,&window,&upper])? {expected.insert(row.get::<_,Uuid>(0));}
            }
            for p in page["items"].as_array().ok_or("items")? {
                if p["author_id"] == author.to_string() {
                    let id = p["post_id"].as_str().ok_or("postid")?.parse()?;
                    require(seen.insert(id), "no repeated author candidate")?;
                }
            }
            cursor = page["next_cursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                require(
                    seen == expected,
                    "exact drained author subset in all feed pages",
                )?;
                return Ok(());
            }
        }
        Err("feed traversal did not terminate".into())
    }
}
fn job_key(j: &Value) -> Result<(i16, Uuid, i64, String), AnyError> {
    Ok((
        j["source_id"].as_i64().ok_or("source")? as i16,
        j["incarnation"].as_str().ok_or("incarnation")?.parse()?,
        j["offset"].as_i64().ok_or("offset")?,
        j["kind"].as_str().ok_or("kind")?.into(),
    ))
}
pub fn run(config: Config) -> Result<Value, AnyError> {
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/graph-acceptance-progress.json",
        serde_json::to_vec_pretty(
            &json!({"status":"in_progress","completed_cases":[],"started_at":Utc::now()}),
        )?,
    )?;
    let driver = Driver::new(config)?;
    driver.drain()?;
    let result = schedules(&driver);
    let resume = driver.pause_jobs(false);
    match result {
        Ok(report) => {
            resume?;
            fs::create_dir_all("/results")?;
            fs::write(
                "/results/graph-acceptance.json",
                serde_json::to_vec_pretty(&report)?,
            )?;
            graph_progress(None, "passed", None)?;
            Ok(report)
        }
        Err(error) => {
            let _ = resume;
            graph_progress(None, "failed", Some(error.to_string()))?;
            Err(error)
        }
    }
}
fn graph_progress(case: Option<&str>, status: &str, error: Option<String>) -> Result<(), AnyError> {
    let path = "/results/graph-acceptance-progress.json";
    let mut progress: Value = serde_json::from_slice(&fs::read(path)?)?;
    if let Some(case) = case {
        progress["completed_cases"]
            .as_array_mut()
            .ok_or("progress cases")?
            .push(json!(case));
    }
    progress["status"] = json!(status);
    progress["checkpoint_at"] = json!(Utc::now());
    if let Some(error) = error {
        progress["error"] = json!(error);
    }
    fs::write(path, serde_json::to_vec_pretty(&progress)?)?;
    Ok(())
}
fn schedules(d: &Driver) -> Result<Value, AnyError> {
    let mut counts: HashMap<Uuid, i64> = HashMap::new();
    let mut totals: HashMap<Uuid, i64> = HashMap::new();
    let mut modes = HashMap::new();
    let mut candidates: HashMap<usize, Vec<Uuid>> = HashMap::new();
    for shard in 0..4 {
        let mut db = d.config.shard(shard)?;
        for row in db.query("SELECT followee_id,count(*),count(*) FILTER(WHERE active) FROM follows GROUP BY followee_id",&[])?{let author=row.get(0);*totals.entry(author).or_default()+=row.get::<_,i64>(1);*counts.entry(author).or_default()+=row.get::<_,i64>(2);}
        for row in db.query(
            "SELECT id,feed_mode,active_followees FROM users WHERE state='ACTIVE'",
            &[],
        )? {
            let id: Uuid = row.get(0);
            modes.insert(id, row.get::<_, String>(1));
            if row.get::<_, i32>(2) < 100 && d.auth.contains_key(&id) {
                candidates.entry(shard).or_default().push(id);
            }
        }
    }
    let mut zero: Vec<_> = modes
        .iter()
        .filter(|(id, mode)| {
            mode.as_str() == "PUSH"
                && totals.get(id).copied().unwrap_or(0) == 0
                && d.auth.contains_key(id)
        })
        .map(|(id, _)| *id)
        .collect();
    zero.sort();
    let mut chosen = None;
    for candidate in zero {
        let count: i64 = d.config.shard(d.shard(candidate))?.query_one("SELECT count(*) FROM posts WHERE author_id=$1 AND state='LIVE' AND post_ts >= now()-interval '7days'", &[&candidate])?.get(0);
        if count < 200 {
            chosen = Some(candidate);
            break;
        }
    }
    let author = chosen.ok_or(
        "fixture needs a PUSH author with no follow tombstones and fewer than200 recent posts",
    )?;
    let (&local, pool) = candidates
        .iter()
        .filter(|(_, ids)| ids.len() >= 652)
        .max_by_key(|(s, ids)| (ids.len(), std::cmp::Reverse(**s)))
        .ok_or("at least652 eligible synthetic viewers on one USER owner required")?;
    let mut pool = pool.clone();
    pool.retain(|u| *u != author);
    pool.sort();
    require(pool.len() >= 651, "local graph fixture")?;
    let inactive = pool[..350].to_vec();
    let active = pool[350..650].to_vec();
    let behind = inactive[0];
    let ahead = pool[650];
    let p0 = d.post(author, "A10 zero followers")?;
    d.drain()?;
    let total: i64 = (0..4)
        .map(|s| -> Result<i64, AnyError> {
            let mut db = d.config.shard(s)?;
            let generation: i64 = db
                .query_one(
                    "SELECT active_generation FROM feed_state WHERE singleton",
                    &[],
                )?
                .get(0);
            Ok(db
                .query_one(
                    &format!("SELECT count(*) FROM feed_g_{generation} WHERE post_id=$1"),
                    &[&p0],
                )?
                .get(0))
        })
        .collect::<Result<Vec<_>, _>>()?
        .iter()
        .sum();
    require(total == 0, "A10 no materialisation for zero followers")?;
    let (s, self_feed) = d.http(author, "GET", "/feed?limit=1", json!({}), None)?;
    require(
        s == 200 && self_feed["items"][0]["post_id"] == p0.to_string(),
        "A10 self stream does not wait for fanout",
    )?;
    graph_progress(Some("A10"), "in_progress", None)?;
    let mut blocked = HashSet::new();
    for shard in 0..4 {
        for row in d.config.shard(shard)?.query("SELECT lo_id,hi_id FROM blocks WHERE (lo_id=$1 OR hi_id=$1) AND (lo_blocks_hi OR hi_blocks_lo)",&[&author])?{let lo:Uuid=row.get(0);let hi:Uuid=row.get(1);blocked.insert(if lo==author{hi}else{lo});}
    }
    d.pause_jobs(true)?;
    for viewer in inactive
        .iter()
        .chain(active.iter())
        .chain(std::iter::once(&ahead))
    {
        if blocked.contains(viewer) {
            d.unblock(*viewer, author)?
        }
    }
    for viewer in &inactive {
        let on = d.follow(*viewer, author, true)?;
        let off = d.follow(*viewer, author, false)?;
        require(
            off["edge_version"].as_i64().ok_or("offversion")?
                == on["edge_version"].as_i64().ok_or("onversion")? + 1,
            "inactive tombstone edge version",
        )?;
    }
    for viewer in &active {
        d.follow(*viewer, author, true)?;
    }
    let p1 = d.post(author, "A05 A06 A09 controlled fanout")?;
    let ready = d.wait_job(local, "FANOUT", author, Some(p1), None, None)?;
    let leased = d.claim(local, &ready)?;
    let (done, mut fanout) = d.apply(local, &leased, json!([]), false, json!({}))?;
    require(!done, "A09 full inactive batch cannot mark job done")?;
    let cursor: Uuid = fanout["cursor"]["last_examined_id"]
        .as_str()
        .ok_or("examined cursor")?
        .parse()?;
    require(
        cursor == inactive[255] && behind < cursor && ahead > cursor,
        "A09 cursor advances to last examined inactive follower",
    )?;
    for viewer in &active {
        require(
            d.row_version(*viewer, p1)?.is_none(),
            "A09 inactive-only batch inserted no active recipients",
        )?;
    }
    graph_progress(Some("A09"), "in_progress", None)?;
    let before = d.follow(ahead, author, true)?;
    let after = d.follow(behind, author, true)?;
    require(
        after["edge_version"] == 3,
        "behind-cursor refollow version3",
    )?;
    loop {
        let (done, next) = d.apply(local, &fanout, json!([]), false, json!({}))?;
        fanout = next;
        if done {
            break;
        }
    }
    require(
        d.row_version(ahead, p1)? == before["edge_version"].as_i64(),
        "A05 follow ahead of cursor gets local fanout before backfill",
    )?;
    require(
        d.row_version(behind, p1)?.is_none(),
        "A06 follow behind cursor is absent before backfill",
    )?;
    for shard in 0..4 {
        if shard != local {
            let ready = d.wait_job(shard, "FANOUT", author, Some(p1), None, None)?;
            let leased = d.claim(shard, &ready)?;
            let (done, _) = d.apply(shard, &leased, json!([]), false, json!({}))?;
            require(done, "other owner has no target followers")?;
        }
    }
    let ready = d.wait_job(local, "BACKFILL", author, None, Some(behind), Some(3))?;
    let backfill = d.claim(local, &ready)?;
    // Pause the late post after its UUID/body are inserted but before its outbox
    // INSERT/COMMIT. The SHARE lock is a fault injector, not serving code.
    let mut blocker = d.config.shard(d.shard(author))?;
    let mut lock = blocker.transaction()?;
    lock.batch_execute("LOCK TABLE outbox IN SHARE MODE")?;
    let client = d.client.clone();
    let base = d.base.clone();
    let token = d.auth[&author].clone();
    let late_key = Uuid::now_v7();
    let pending = d.runtime.spawn(async move {
        let response = client
            .post(format!("{base}/posts"))
            .bearer_auth(token)
            .header("Idempotency-Key", late_key.to_string())
            .json(&json!({"body":"A07 delayed commit after backfill passed ID"}))
            .send()
            .await?;
        let status = response.status().as_u16();
        let body = response.json::<Value>().await?;
        Ok::<_, AnyError>((status, body))
    });
    let mut probe = d.config.shard(d.shard(author))?;
    let start = Instant::now();
    loop {
        let waiting:bool=probe.query_one("SELECT EXISTS(SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING(pid) WHERE l.relation='outbox'::regclass AND NOT l.granted AND a.usename='social_api' AND a.query LIKE '%api_mutate%')",&[])?.get(0);
        if waiting {
            break;
        }
        require(
            start.elapsed() < Duration::from_millis(600),
            "A07 API writer reached uncommitted outbox lock",
        )?;
        thread::sleep(Duration::from_millis(2));
    }
    thread::sleep(Duration::from_millis(2));
    let upper = super::service::upper_id(Utc::now());
    let posts = d.remote_posts(author, upper)?;
    require(
        posts.as_array().ok_or("remote posts")?.len() < 256,
        "selected target timeline fully fits one backfill batch",
    )?;
    let late_upper = upper;
    let last: Uuid = posts
        .as_array()
        .ok_or("remote posts")?
        .last()
        .ok_or("nonempty timeline")?["post_id"]
        .as_str()
        .ok_or("last examined")?
        .parse()?;
    let (done, _) = d.apply(
        local,
        &backfill,
        posts.clone(),
        true,
        json!({"upper_id":upper,"last_examined_id":last}),
    )?;
    require(done, "A07 backfill passed all currently committed IDs")?;
    require(
        d.row_version(behind, p1)? == Some(3),
        "A06 backfill restores post omitted behind fanout cursor",
    )?;
    lock.commit()?;
    let (status, late) = d.runtime.block_on(pending)??;
    require(status == 201, "late post durable commit")?;
    let p2: Uuid = late["post_id"].as_str().ok_or("late post id")?.parse()?;
    require(
        last < p2
            && p2 <= upper
            && !posts
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["post_id"] == p2.to_string()),
        "A07 late committed ID lay inside the already passed backfill interval",
    )?;
    d.fanout_all(author, p2)?;
    require(
        d.row_version(behind, p2)? == Some(3),
        "A07 later committed fanout covers missed backfill ID",
    )?;
    graph_progress(Some("A07"), "in_progress", None)?;
    let p3 = d.post(author, "A08 unfollow refollow overlap")?;
    let off = d.follow(behind, author, false)?;
    require(off["edge_version"] == 4, "unfollowversion4")?;
    d.exact_author_feed(behind, author)?;
    let on = d.follow(behind, author, true)?;
    require(on["edge_version"] == 5, "refollowversion5")?;
    let ready = d.wait_job(local, "BACKFILL", author, None, Some(behind), Some(5))?;
    let new = d.claim(local, &ready)?;
    let upper = super::service::upper_id(Utc::now());
    let rows = d.remote_posts(author, upper)?;
    let (done, _) = d.apply(local, &new, rows, true, json!({"upper_id":upper}))?;
    require(done, "new refollow backfill completes")?;
    let old = d.wait_job(local, "BACKFILL", author, None, Some(behind), Some(1))?;
    let old = d.claim(local, &old)?;
    let (done, _) = d.apply(
        local,
        &old,
        d.remote_posts(author, upper)?,
        true,
        json!({"upper_id":upper}),
    )?;
    require(done, "obsolete old backfill completes as guarded no-op")?;
    for post in [p0, p1, p2, p3] {
        require(
            d.row_version(behind, post)? == Some(5),
            "A08 old work cannot regress follow_version",
        )?;
    }
    d.fanout_all(author, p3)?;
    d.pause_jobs(false)?;
    d.drain()?;
    for viewer in [behind, ahead, active[0], active[299]] {
        d.exact_author_feed(viewer, author)?;
    }
    for case in ["A05", "A06", "A08"] {
        graph_progress(Some(case), "in_progress", None)?;
    }
    let mut cases = vec!["A05", "A06", "A07", "A08", "A09", "A10"];
    let threshold: i32 = d
        .config
        .control()?
        .query_one(
            "SELECT policy_threshold FROM dataset_config WHERE singleton",
            &[],
        )?
        .get(0);
    let mut large = json!({"status":"requires laptop fixture","smoke_policy_threshold":threshold});
    if threshold == 10000 {
        large = large_degree(d, &modes, &counts)?;
        for case in ["A11", "A12"] {
            graph_progress(Some(case), "in_progress", None)?;
        }
        cases.extend(["A11", "A12"]);
    }
    Ok(
        json!({"suite":"TLS graph scheduling with actual captured and received jobs","status":"passed","cases":cases,"target_author":author,"local_shard":local,"inactive_prefix":350,"active_suffix":301,"controlled_posts":[p0,p1,p2,p3],"late_commit":{"upper_id":late_upper,"post_id":p2,"passed_last_id":last},"large_degree":large,"must_reseed_before_benchmark":true,"note":"Manual job transactions use the same guarded apply_job SQL as workers. Selective job pauses leave capture/relay running. Full independent oracle remains required."}),
    )
}
pub fn large_only(config: Config) -> Result<Value, AnyError> {
    let d = Driver::new(config)?;
    let fixture: String = d
        .config
        .control()?
        .query_one(
            "SELECT configuration->>'fixture' FROM dataset_config WHERE singleton",
            &[],
        )?
        .get(0);
    require(
        fixture == "acceptance-large",
        "large-only driver requires disclosed acceptance-large fixture",
    )?;
    d.drain()?;
    let mut counts: HashMap<Uuid, i64> = HashMap::new();
    let mut modes = HashMap::new();
    for shard in 0..4 {
        let mut db = d.config.shard(shard)?;
        for row in db.query(
            "SELECT followee_id,count(*) FROM follows WHERE active GROUP BY followee_id",
            &[],
        )? {
            *counts.entry(row.get(0)).or_default() += row.get::<_, i64>(1);
        }
        for row in db.query("SELECT id,feed_mode FROM users WHERE state='ACTIVE'", &[])? {
            modes.insert(row.get(0), row.get(1));
        }
    }
    let proof = large_degree(&d, &modes, &counts)?;
    let report = json!({"status":"passed","scope":"A11/A12 dedicated acceptance-only28k graph; not standard laptop fixture or performance evidence","fixture":fixture,"proof":proof,"must_reseed_before_benchmark":true});
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/large-graph-acceptance.json",
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(report)
}
fn large_degree(
    d: &Driver,
    modes: &HashMap<Uuid, String>,
    counts: &HashMap<Uuid, i64>,
) -> Result<Value, AnyError> {
    let mut resources = vec![];
    for (mode, n, case) in [("PULL", 20000, "A11"), ("PUSH", 8000, "A12")] {
        println!("{case} start: mode={mode}, exact_followers={n}");
        let mut authors: Vec<_> = modes
            .iter()
            .filter(|(id, m)| {
                m.as_str() == mode && counts.get(id) == Some(&n) && d.auth.contains_key(id)
            })
            .map(|(id, _)| *id)
            .collect();
        authors.sort();
        let author = *authors
            .first()
            .ok_or("required exact forced degree author not present")?;
        let mut followers = vec![];
        for shard in 0..4 {
            for row in d.config.shard(shard)?.query("SELECT follower_id FROM follows WHERE followee_id=$1 AND active ORDER BY follower_id",&[&author])?{followers.push(row.get::<_,Uuid>(0));}
        }
        followers.sort();
        require(
            followers.len() == n as usize,
            "exact20k/8k active seeded graph",
        )?;
        let post = d.post(author, case)?;
        d.drain()?;
        let materialised: i64 = (0..4)
            .map(|shard| -> Result<i64, AnyError> {
                let mut db = d.config.shard(shard)?;
                let generation: i64 = db
                    .query_one(
                        "SELECT active_generation FROM feed_state WHERE singleton",
                        &[],
                    )?
                    .get(0);
                Ok(db
                    .query_one(
                        &format!("SELECT count(*) FROM feed_g_{generation} WHERE post_id=$1"),
                        &[&post],
                    )?
                    .get(0))
            })
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .sum();
        require(
            materialised == if mode == "PULL" { 0 } else { n },
            "fixed hybrid policy exact materialisation count",
        )?;
        let mut blocked = HashSet::new();
        for shard in 0..4 {
            for row in d.config.shard(shard)?.query("SELECT lo_id,hi_id FROM blocks WHERE (lo_id=$1 OR hi_id=$1) AND (lo_blocks_hi OR hi_blocks_lo)",&[&author])?{let a:Uuid=row.get(0);let b:Uuid=row.get(1);blocked.insert(if a==author{b}else{a});}
        }
        let expected_rows: Vec<(Uuid,DateTime<Utc>)>=d.config.shard(d.shard(author))?.query("SELECT post_id,post_ts FROM posts WHERE author_id=$1 AND state='LIVE' ORDER BY post_id DESC", &[&author])?.iter().map(|r|(r.get(0),r.get(1))).collect();
        let expected_rows = std::sync::Arc::new(expected_rows);
        let blocked = std::sync::Arc::new(blocked);
        let mut attempts = 0;
        let mut checked = 0usize;
        for chunk in followers.chunks(8) {
            let results = d.runtime.block_on(async {
                let mut tasks = tokio::task::JoinSet::new();
                for viewer in chunk {
                    let client = d.client.clone();
                    let token = d.auth.get(viewer).ok_or("missing follower token")?.clone();
                    let base = d.base.clone();
                    let viewer = *viewer;
                    let expected_rows=expected_rows.clone();
                    let blocked=blocked.clone();
                    tasks.spawn(async move {
                        let start = Instant::now();
                        let mut attempts = 0;
                        let mut pages=Vec::<Value>::new();
                        let mut cursor=None::<String>;
                        let mut seen=Vec::<Uuid>::new();
                        let mut expected=None::<Vec<Uuid>>;
                        let result:Result<(),AnyError>=async {
                            loop {
                                attempts += 1;
                                require(start.elapsed()<Duration::from_secs(30),"large cohort full traversal deadline")?;
                                let path=cursor.as_ref().map_or_else(||"/feed?limit=50".to_owned(),|c|format!("/feed?limit=50&cursor={c}"));
                                let response=client.get(format!("{base}{path}")).bearer_auth(&token).send().await?;
                                let status=response.status().as_u16();
                                let page=response.json::<Value>().await?;
                                pages.push(json!({"status":status,"page":page}));
                                if status==429 || status==503 || status==504 {
                                    tokio::time::sleep(Duration::from_millis(50)).await;
                                    continue;
                                }
                                require(status==200,"large follower feed HTTP200")?;
                                if expected.is_none() {
                                    let window:DateTime<Utc>=page["window_start"].as_str().ok_or("feed window")?.parse()?;
                                    let upper:Uuid=page["upper_id"].as_str().ok_or("feed upper")?.parse()?;
                                    expected=Some(if blocked.contains(&viewer){vec![]}else{expected_rows.iter().filter(|(id,ts)|*id<=upper && *ts>=window).map(|(id,_)|*id).collect()});
                                }
                                for item in page["items"].as_array().ok_or("feed items")? {
                                    if item["author_id"]==author.to_string() {seen.push(item["post_id"].as_str().ok_or("feed post")?.parse()?);}
                                }
                                let next=page["next_cursor"].as_str().map(str::to_owned);
                                if next.is_none() {
                                    require(page["partial"]==false,"terminal feed is not partial")?;
                                    break;
                                }
                                // Empty partial200 is valid: consume its continuation instead of claiming absence.
                                require(next!=cursor || (page["partial"]==true && page["items"].as_array().is_some_and(Vec::is_empty)),"unchanged cursor only for empty truthful partial")?;
                                cursor=next;
                                require(pages.len()<1000,"bounded large cohort traversal")?;
                            }
                            require(seen==*expected.as_ref().ok_or("expected traversal")?,"exact all-pages author feed matches fixed-window authority")?;
                            require(seen.contains(&post)==!blocked.contains(&viewer),"all forced-degree followers exact new-post visibility")?;
                            Ok(())
                        }.await;
                        if let Err(error)=result {
                            let proof=json!({"status":"failed","case":case,"viewer":viewer,"author":author,"post":post,"blocked":blocked.contains(&viewer),"attempts":attempts,"pages":pages,"expected_author_ids":expected,"seen_author_ids":seen,"error":error.to_string(),"checked_at":Utc::now()});
                            fs::create_dir_all("/results")?;
                            // Distinct files retain simultaneous cohort failures; aggregate is first inspected record.
                            fs::write(format!("/results/large-graph-failure-{viewer}.json"),serde_json::to_vec_pretty(&proof)?)?;
                            fs::write("/results/large-graph-progress.json",serde_json::to_vec_pretty(&proof)?)?;
                            return Err::<(Uuid,usize),AnyError>(error);
                        }
                        Ok((viewer,attempts))
                    });
                }
                let mut result = vec![];
                let mut first_error=None;
                while let Some(task) = tasks.join_next().await {
                    match task {Ok(Ok(value))=>result.push(value),Ok(Err(error))=>{if first_error.is_none(){first_error=Some(error);}},Err(error)=>{if first_error.is_none(){first_error=Some(error.into());}}}
                }
                if let Some(error)=first_error{return Err(error);}
                Ok::<_, AnyError>(result)
            })?;
            for (_viewer, nattempts) in results {
                attempts += nattempts;
                checked += 1;
                if checked % 1000 == 0 {
                    println!("{case} checked={checked}/{n}, http_attempts={attempts}");
                    fs::write(
                        "/results/large-graph-progress.json",
                        serde_json::to_vec_pretty(
                            &json!({"status":"in_progress","case":case,"checked":checked,"total":n,"http_attempts":attempts,"materialised_rows":materialised,"checked_at":Utc::now()}),
                        )?,
                    )?;
                }
            }
        }
        println!(
            "{case} passed: checked={checked}, http_attempts={attempts}, materialised_rows={materialised}"
        );
        fs::write(
            "/results/large-graph-progress.json",
            serde_json::to_vec_pretty(
                &json!({"status":"case_passed","case":case,"checked":checked,"total":n,"http_attempts":attempts,"materialised_rows":materialised,"checked_at":Utc::now()}),
            )?,
        )?;
        resources.push(json!({"case":case,"author_id":author,"mode":mode,"active_followers":n,"materialised_rows":materialised,"tls_viewers_checked":followers.len(),"http_attempts_including_explicit_availability_retries":attempts,"new_post":post}));
    }
    Ok(
        json!({"status":"passed","resources":resources,"read_concurrency":8,"note":"Correctness cohort reads are closed-loop and are not the performance protocol. All20k/8k followers checked; live aggregate benchmark still runs separately."}),
    )
}

/// Offline fixture edge cases are consumed through the actual TLS feed endpoint.
/// These injected rows deliberately do not claim mutation/outbox acceptance.
fn paging_inner(config: Config) -> Result<Value, AnyError> {
    let mut cases = Vec::new();
    let d = Driver::new(config)?;
    let mut authors = Vec::new();
    let mut viewers = Vec::new();
    for shard in 0..4 {
        let mut db = d.config.shard(shard)?;
        for row in db.query("SELECT u.id,u.feed_mode,u.active_followees,EXISTS(SELECT 1 FROM posts p WHERE p.author_id=u.id AND p.state='LIVE') FROM users u WHERE u.state='ACTIVE'",&[])? {
            let id:Uuid=row.get(0);
            if !d.auth.contains_key(&id) {continue;}
            if row.get::<_,String>(1)=="PULL" {authors.push(id);}
            if row.get::<_,i32>(2)<100 && !row.get::<_,bool>(3) {viewers.push(id);}
        }
    }
    authors.sort();
    viewers.sort();
    let author = *authors.first().ok_or("active PULL fixture author")?;
    let viewer = *viewers
        .iter()
        .find(|v| **v != author)
        .ok_or("low-degree fixture viewer without LIVE self posts")?;
    let mut viewer_db = d.config.shard(d.shard(viewer))?;
    let old: Vec<Uuid> = viewer_db
        .query(
            "SELECT followee_id FROM follows WHERE follower_id=$1 AND active",
            &[&viewer],
        )?
        .iter()
        .map(|r| r.get(0))
        .collect();
    for followee in old {
        d.follow(viewer, followee, false)?;
    }
    d.unblock(viewer, author)?;
    let edge = d.follow(viewer, author, true)?["edge_version"]
        .as_i64()
        .ok_or("edge version")?;
    let mut author_db = d.config.shard(d.shard(author))?;
    author_db.execute("INSERT INTO posts SELECT $1,id,uuid_extract_timestamp(id),post_week(id),'offline TLS paging fixture',NULL,'LIVE',1,NULL FROM (SELECT uuidv7() id FROM generate_series(1,70)) t",&[&author])?;
    let now: DateTime<Utc> = author_db.query_one("SELECT now()", &[])?.get(0);
    let previous: DateTime<Utc> = author_db
        .query_one(
            "SELECT date_trunc('week',now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'-interval '1ms'",
            &[],
        )?
        .get(0);
    let mut specials = Vec::new();
    for (time, tail) in [(now, 1u8), (now, 2u8), (previous, 3u8)] {
        let mut bytes = [0u8; 16];
        bytes[..6].copy_from_slice(&(time.timestamp_millis() as u64).to_be_bytes()[2..]);
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        bytes[15] = tail;
        let id = Uuid::from_bytes(bytes);
        author_db.execute("INSERT INTO posts VALUES($1,$2,uuid_extract_timestamp($2),post_week($2),'offline same-time/cross-week TLS fixture',NULL,'LIVE',1,NULL)",&[&author,&id])?;
        specials.push(id);
    }
    let generation: i64 = viewer_db
        .query_one(
            "SELECT active_generation FROM feed_state WHERE singleton",
            &[],
        )?
        .get(0);
    let dup = author_db.query_one(
        "SELECT post_week,post_ts FROM posts WHERE author_id=$1 AND post_id=$2",
        &[&author, &specials[0]],
    )?;
    let week: chrono::NaiveDate = dup.get(0);
    let ts: DateTime<Utc> = dup.get(1);
    viewer_db.execute(
        &format!(
            "INSERT INTO feed_g_{generation} VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING"
        ),
        &[&week, &viewer, &specials[0], &author, &edge, &ts],
    )?;
    thread::sleep(Duration::from_millis(2));
    let (status, first) = d.http(viewer, "GET", "/feed?limit=13", json!({}), None)?;
    require(status == 200, "TLS first paging response")?;
    let window: DateTime<Utc> = first["window_start"].as_str().ok_or("window")?.parse()?;
    let upper: Uuid = first["upper_id"].as_str().ok_or("upper")?.parse()?;
    let expected:Vec<Uuid>=author_db.query("SELECT post_id FROM posts WHERE author_id=$1 AND state='LIVE' AND post_ts >=$2 AND post_id <=$3 ORDER BY post_id DESC",&[&author,&window,&upper])?.iter().map(|r|r.get(0)).collect();
    let saved = first["next_cursor"]
        .as_str()
        .ok_or("multi-page cursor")?
        .to_owned();
    // Expire an unrelated old weekly partition while a current signed cursor is active.
    let next_path = format!("/feed?limit=13&cursor={saved}");
    let (s, before_expiry) = d.http(viewer, "GET", &next_path, json!({}), None)?;
    require(s == 200, "A49 valid cursor before partition expiry")?;
    let old_week: chrono::NaiveDate = viewer_db
        .query_one(
            "SELECT date_trunc('week',now() AT TIME ZONE 'UTC')::date-28",
            &[],
        )?
        .get(0);
    let old_table = format!("feed_g_{generation}_w{}", old_week.format("%Y%m%d"));
    viewer_db.batch_execute(&format!("CREATE TABLE IF NOT EXISTS {old_table} PARTITION OF feed_g_{generation} FOR VALUES FROM ('{old_week}') TO ('{}')",old_week+ChronoDuration::days(7)))?;
    require(
        viewer_db
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&old_table])?
            .get(0),
        "A49 old partition exists",
    )?;
    let old_id: Uuid = author_db
        .query_one(
            "SELECT uuidv7(($1::date::timestamptz+interval '12hours')-clock_timestamp())",
            &[&old_week],
        )?
        .get(0);
    author_db.execute("INSERT INTO posts VALUES($1,$2,uuid_extract_timestamp($2),post_week($2),'offline expired-partition TLS cursor fixture',NULL,'LIVE',1,NULL)",&[&author,&old_id])?;
    let old_ts: DateTime<Utc> = author_db
        .query_one("SELECT uuid_extract_timestamp($1)", &[&old_id])?
        .get(0);
    viewer_db.execute(
        &format!("INSERT INTO {old_table} VALUES($1,$2,$3,$4,$5,$6)"),
        &[&old_week, &viewer, &old_id, &author, &edge, &old_ts],
    )?;
    require(
        viewer_db
            .query_one(&format!("SELECT count(*) FROM {old_table}"), &[])?
            .get::<_, i64>(0)
            == 1,
        "A49 old materialized fixture row exists",
    )?;
    viewer_db.query_one("SELECT maintain_feed_partitions()", &[])?;
    require(
        viewer_db
            .query_one("SELECT to_regclass($1) IS NULL", &[&old_table])?
            .get(0),
        "A49 old partition expired",
    )?;
    let (s, after_expiry) = d.http(viewer, "GET", &next_path, json!({}), None)?;
    let projection = |page: &Value| -> Result<Vec<Value>, AnyError> {
        Ok(page["items"]
            .as_array()
            .ok_or("expiry items")?
            .iter()
            .map(|item| {
                json!([
                    item["post_id"],
                    item["author_id"],
                    item["body"],
                    item["viewer_liked"],
                    item["like_count"]
                ])
            })
            .collect())
    };
    require(
        s == 200
            && projection(&before_expiry)? == projection(&after_expiry)?
            && before_expiry["next_cursor"] == after_expiry["next_cursor"],
        "A49 same active cursor survives unrelated partition expiry without repeat/loss/reset",
    )?;
    paging_checkpoint(&mut cases, "A49")?;
    let mut page = first;
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        pages += 1;
        for item in page["items"].as_array().ok_or("items")? {
            require(
                item["author_id"] == author.to_string(),
                "isolated viewer author",
            )?;
            seen.push(item["post_id"].as_str().ok_or("post id")?.parse::<Uuid>()?);
        }
        let Some(cursor) = page["next_cursor"].as_str() else {
            break;
        };
        require(pages < 10000, "paging termination")?;
        let (s, next) = d.http(
            viewer,
            "GET",
            &format!("/feed?limit=13&cursor={cursor}"),
            json!({}),
            None,
        )?;
        require(s == 200, "TLS continuation")?;
        page = next;
    }
    require(
        seen == expected,
        "equal-time cross-week duplicate and refill exact ordered pages",
    )?;
    require(
        specials.iter().all(|p| seen.contains(p)),
        "all injected timestamp fixtures visible",
    )?;
    for case in ["A13", "A14", "A15", "A17", "A21"] {
        paging_checkpoint(&mut cases, case)?;
    }
    let signer = super::tokens::Signer::new(fs::read("/secrets/api-signing-key")?, None);
    let mut expired: super::service::Cursor = signer.verify(&saved).map_err(|e| e.code)?;
    expired.expires_at = Utc::now() - ChronoDuration::seconds(1);
    let expired = signer.sign(&expired).map_err(|e| e.code)?;
    require(
        d.http(
            viewer,
            "GET",
            &format!("/feed?cursor={expired}"),
            json!({}),
            None,
        )?
        .0 == 409,
        "TLS expired cursor reset",
    )?;
    paging_checkpoint(&mut cases, "A19")?;
    let epoch: Uuid = viewer_db
        .query_one("SELECT dataset_epoch FROM feed_state WHERE singleton", &[])?
        .get(0);
    viewer_db.execute(
        "UPDATE feed_state SET dataset_epoch=uuidv7() WHERE singleton",
        &[],
    )?;
    let reset = d.http(
        viewer,
        "GET",
        &format!("/feed?cursor={saved}"),
        json!({}),
        None,
    );
    viewer_db.execute(
        "UPDATE feed_state SET dataset_epoch=$1 WHERE singleton",
        &[&epoch],
    )?;
    require(reset?.0 == 409, "TLS dataset cursor reset")?;
    viewer_db.execute(
        "UPDATE feed_state SET active_generation=active_generation+1 WHERE singleton",
        &[],
    )?;
    let reset = d.http(
        viewer,
        "GET",
        &format!("/feed?cursor={saved}"),
        json!({}),
        None,
    );
    viewer_db.execute(
        "UPDATE feed_state SET active_generation=$1 WHERE singleton",
        &[&generation],
    )?;
    require(reset?.0 == 409, "TLS generation cursor reset")?;
    d.follow(viewer, author, false)?;
    require(
        d.http(
            viewer,
            "GET",
            &format!("/feed?cursor={saved}"),
            json!({}),
            None,
        )?
        .0 == 409,
        "TLS graph cursor reset",
    )?;
    d.follow(viewer, author, true)?;
    paging_checkpoint(&mut cases, "A20")?;
    author_db.execute("INSERT INTO posts SELECT $1,id,uuid_extract_timestamp(id),post_week(id),'offline TLS candidate cap fixture',NULL,'LIVE',1,NULL FROM (SELECT uuidv7() id FROM generate_series(1,2100)) t",&[&author])?;
    let (s, _) = d.http(
        viewer,
        "PUT",
        &format!("/me/blocks/{author}"),
        json!({"active":true}),
        Some(Uuid::now_v7()),
    )?;
    require(s == 200, "acknowledged filtering block")?;
    thread::sleep(Duration::from_millis(2));
    let (s, capped) = d.http(viewer, "GET", "/feed?limit=50", json!({}), None)?;
    require(
        s == 200
            && capped["items"].as_array().ok_or("items")?.is_empty()
            && capped["candidates_examined"] == 2000
            && capped["partial"] == true,
        "TLS2000 filtered candidates honest partial",
    )?;
    paging_checkpoint(&mut cases, "A18")?;
    let cursor = capped["next_cursor"].as_str().ok_or("cap continuation")?;
    let (s, terminal) = d.http(
        viewer,
        "GET",
        &format!("/feed?limit=50&cursor={cursor}"),
        json!({}),
        None,
    )?;
    require(
        s == 200
            && terminal["items"].as_array().ok_or("items")?.is_empty()
            && terminal["next_cursor"].is_null()
            && terminal["partial"] == false,
        "TLS all-filtered terminal exhaustion",
    )?;
    paging_checkpoint(&mut cases, "A16")?;
    let report = json!({"status":"passed","cases":["A13","A14","A15","A16","A17","A18","A19","A20","A21","A49"],"viewer":viewer,"author":author,"ordered_items":seen.len(),"pages":pages,"cap_candidates":capped["candidates_examined"],"fixture_method":"Offline injected authority/post and duplicate materialisation fixtures; all assertions read actual TLS endpoint. Graph mutations and block use TLS. Dataset/generation reset fields restored. No mutation/outbox identity assertion from fixture injection.","must_reseed_before_benchmark":true});
    fs::create_dir_all("/results")?;
    fs::write(
        "/results/paging-acceptance.json",
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(report)
}

fn paging_checkpoint(cases: &mut Vec<&'static str>, case: &'static str) -> Result<(), AnyError> {
    cases.push(case);
    fs::write(
        "/results/paging-acceptance-progress.json",
        serde_json::to_vec_pretty(
            &json!({"status":"in_progress","completed_cases":cases,"checkpoint_at":Utc::now()}),
        )?,
    )?;
    Ok(())
}
pub fn paging(config: Config) -> Result<Value, AnyError> {
    let path = "/results/paging-acceptance-progress.json";
    fs::create_dir_all("/results")?;
    fs::write(
        path,
        serde_json::to_vec_pretty(
            &json!({"status":"in_progress","completed_cases":[],"started_at":Utc::now()}),
        )?,
    )?;
    let result = paging_inner(config);
    let mut progress: Value = serde_json::from_slice(&fs::read(path)?)?;
    progress["status"] = json!(if result.is_ok() { "passed" } else { "failed" });
    if let Err(error) = &result {
        progress["error"] = json!(error.to_string());
    }
    fs::write(path, serde_json::to_vec_pretty(&progress)?)?;
    result
}
