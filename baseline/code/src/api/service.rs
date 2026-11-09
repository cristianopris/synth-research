use super::{router::Router, tokens::Signer};
use crate::common::{pair_bucket, thread_bucket, user_bucket};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BinaryHeap, HashMap, HashSet},
    time::Instant,
};
use uuid::Uuid;
pub type Result<T> = std::result::Result<T, ApiError>;
#[derive(Debug)]
pub struct ApiError {
    pub status: u16,
    pub code: &'static str,
}
impl ApiError {
    pub fn invalid() -> Self {
        Self {
            status: 400,
            code: "INVALID_ARGUMENT",
        }
    }
    pub fn unavailable() -> Self {
        Self {
            status: 503,
            code: "AUTHORITY_UNAVAILABLE",
        }
    }
    pub fn authority<E>(_e: E) -> Self {
        Self::unavailable()
    }
    pub fn hidden() -> Self {
        Self {
            status: 404,
            code: "NOT_VISIBLE",
        }
    }
    pub fn reset() -> Self {
        Self {
            status: 409,
            code: "CURSOR_RESET",
        }
    }
    pub fn forbidden() -> Self {
        Self {
            status: 403,
            code: "FORBIDDEN",
        }
    }
}
pub struct Service {
    pub router: Router,
    pub signer: Signer,
    /// Synthetic fixture tokens; replaced in place when a reseed rewrites the token file.
    pub credentials: std::sync::RwLock<HashMap<String, Uuid>>,
}
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub version: u8,
    pub kind: String,
    pub viewer_id: Uuid,
    pub dataset_epoch: Uuid,
    pub graph_version: i64,
    pub feed_generation: i64,
    pub window_start: DateTime<Utc>,
    pub upper_id: Uuid,
    pub last_consumed_id: Option<Uuid>,
    pub expires_at: DateTime<Utc>,
    pub locator: Option<String>,
    pub last_path: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intent {
    pub version: u8,
    pub actor: Uuid,
    pub author_id: Uuid,
    pub post_id: Uuid,
    pub request_key: Uuid,
    pub root_id: Uuid,
    pub expires_at: DateTime<Utc>,
}
#[derive(Clone)]
struct Candidate {
    author: Uuid,
    id: Uuid,
    follow_version: Option<i64>,
}
#[derive(Clone)]
struct Stream {
    author: Option<Uuid>,
    rows: Vec<Candidate>,
    position: usize,
    bound: Option<Uuid>,
    exhausted: bool,
}
impl Service {
    pub fn actor(&self, authorization: &str) -> Result<Uuid> {
        authorization
            .strip_prefix("Bearer ")
            .and_then(|t| self.credentials.read().unwrap().get(t).copied())
            .ok_or(ApiError {
                status: 401,
                code: "UNAUTHENTICATED",
            })
    }
    pub fn user(&self, id: Uuid) -> Result<Value> {
        let (mut c, _) = self.router.authority("USER", user_bucket(id))?;
        let r = c
            .query_opt(
                "SELECT handle,display_name,state,feed_mode,graph_version FROM users WHERE id=$1",
                &[&id],
            )
            .map_err(ApiError::authority)?
            .ok_or_else(ApiError::hidden)?;
        if r.get::<_, String>(2) != "ACTIVE" {
            return Err(ApiError::hidden());
        }
        Ok(
            json!({"user_id":id,"handle":r.get::<_,String>(0),"display_name":r.get::<_,String>(1),"feed_mode":r.get::<_,String>(3),"graph_version":r.get::<_,i64>(4)}),
        )
    }
    pub fn blocked(&self, a: Uuid, b: Uuid) -> Result<bool> {
        if a == b {
            return Ok(false);
        }
        let (lo, hi) = if a < b { (a, b) } else { (b, a) };
        let (mut c, _) = self.router.authority("PAIR", pair_bucket(a, b))?;
        Ok(c.query_opt(
            "SELECT lo_blocks_hi OR hi_blocks_lo FROM blocks WHERE lo_id=$1 AND hi_id=$2",
            &[&lo, &hi],
        )
        .map_err(ApiError::authority)?
        .is_some_and(|r| r.get(0)))
    }
    pub fn visible_post(&self, viewer: Uuid, author: Uuid, post: Uuid) -> Result<Value> {
        self.user(viewer)?;
        let profile = self.user(author)?;
        if self.blocked(viewer, author)? {
            return Err(ApiError::hidden());
        }
        let (mut c, _) = self.router.authority("USER", user_bucket(author))?;
        let r=c.query_opt("SELECT post_ts,body,media_key,(SELECT coalesce(sum(n),0)::bigint FROM like_parts WHERE post_author_id=$1 AND post_id=$2) FROM posts WHERE author_id=$1 AND post_id=$2 AND state='LIVE'",&[&author,&post]).map_err(ApiError::authority)?.ok_or_else(ApiError::hidden)?;
        let freshness = self.freshness(&mut c)?;
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(c);
        let (mut vc, _) = self.router.authority("USER", user_bucket(viewer))?;
        let liked = vc
            .query_opt(
                "SELECT active FROM likes WHERE user_id=$1 AND post_author_id=$2 AND post_id=$3",
                &[&viewer, &author, &post],
            )
            .map_err(ApiError::authority)?
            .is_some_and(|r| r.get::<_, bool>(0));
        Ok(
            json!({"author_id":author,"post_id":post,"post_ts":r.get::<_,DateTime<Utc>>(0),"handle":profile["handle"],"display_name":profile["display_name"],"body":r.get::<_,String>(1),"media_key":r.get::<_,Option<String>>(2),"viewer_liked":liked,"like_count":r.get::<_,i64>(3),"counter_freshness":freshness}),
        )
    }
    fn freshness(&self, c: &mut postgres::Client) -> Result<Value> {
        let rows=c.query("SELECT source_id,incarnation,received_through,feed_applied_through,counter_applied_through,extract(epoch FROM clock_timestamp()-last_commit_at)::float8 FROM receive_state ORDER BY source_id",&[]).map_err(ApiError::authority)?;
        Ok(Value::Array(rows.iter().map(|r|json!({"source_id":r.get::<_,i16>(0),"incarnation":r.get::<_,Uuid>(1),"received_through":r.get::<_,i64>(2),"feed_applied_through":r.get::<_,i64>(3),"counter_applied_through":r.get::<_,i64>(4),"age_seconds":r.get::<_,f64>(5)})).collect()))
    }
    pub fn mutation(&self, actor: Uuid, op: &str, key: Uuid, mut payload: Value) -> Result<Value> {
        let (ns, bucket) = match op {
            "block" => ("PAIR", pair_bucket(actor, id(&payload, "target_id")?)),
            "comment-create" | "comment" => ("THREAD", thread_bucket(id(&payload, "root_id")?)),
            "post" => ("USER", user_bucket(id(&payload, "author_id")?)),
            _ => ("USER", user_bucket(actor)),
        };
        let (mut c, r) = self.router.authority(ns, bucket)?;
        let old: Option<Value> = c
            .query_one(
                "SELECT api_retry($1,$2,$3,$4,$5)",
                &[&actor, &r.epoch, &op, &key, &payload],
            )
            .map_err(db_error)?
            .get(0);
        if let Some(old) = old {
            return Ok(old);
        }
        c.batch_execute("ROLLBACK").map_err(ApiError::authority)?;
        drop(c);
        self.user(actor)?;
        match op {
            "follow" => {
                let target = id(&payload, "target_id")?;
                if target == actor {
                    return Err(ApiError::invalid());
                }
                if payload["active"] == true {
                    let target_profile = self.user(target)?;
                    payload["mode"] = target_profile["feed_mode"].clone();
                    if self.blocked(actor, target)? {
                        return Err(ApiError::hidden());
                    }
                }
            }
            "block" => {
                let t = id(&payload, "target_id")?;
                if t == actor {
                    return Err(ApiError::invalid());
                }
                self.user(t)?;
            }
            "like" | "comment-create" => {
                if op != "like" || payload["active"] == true {
                    self.visible_post(actor, id(&payload, "author_id")?, id(&payload, "post_id")?)?;
                }
            }
            "post" => {
                if id(&payload, "author_id")? != actor {
                    return Err(ApiError::forbidden());
                }
            }
            _ => {}
        }
        for n in 0..3 {
            let (mut c, r) = self.router.authority(ns, bucket)?;
            c.batch_execute("SET LOCAL statement_timeout='1s'")
                .map_err(ApiError::authority)?;
            match c.query_one(
                "SELECT api_mutate($1,$2,$3,$4,$5)",
                &[&actor, &r.epoch, &op, &key, &payload],
            ) {
                Ok(row) => {
                    let value = row.get(0);
                    if c.batch_execute("COMMIT").is_err() {
                        drop(c);
                        let (mut retry, route) = self.router.authority(ns, bucket)?;
                        let saved: Option<Value> = retry
                            .query_one(
                                "SELECT api_retry($1,$2,$3,$4,$5)",
                                &[&actor, &route.epoch, &op, &key, &payload],
                            )
                            .map_err(ApiError::authority)?
                            .get(0);
                        return saved.ok_or_else(ApiError::unavailable);
                    }
                    return Ok(value);
                }
                Err(e) => {
                    if n < 2
                        && e.code()
                            .is_some_and(|s| s.code() == "40001" || s.code() == "40P01")
                    {
                        drop(c);
                        std::thread::sleep(std::time::Duration::from_millis(
                            5 + (Uuid::now_v7().as_bytes()[15] as u64) % 15,
                        ));
                        continue;
                    }
                    return Err(db_error(e));
                }
            }
        }
        Err(ApiError::unavailable())
    }
    pub fn intent(&self, actor: Uuid, author: Uuid, post: Uuid, key: Uuid) -> Result<Value> {
        self.visible_post(actor, author, post)?;
        let i = Intent {
            version: 1,
            actor,
            author_id: author,
            post_id: post,
            request_key: key,
            root_id: {
                let (mut c, _) = self.router.authority("USER", user_bucket(actor))?;
                c.query_one("SELECT uuidv7()", &[])
                    .map_err(ApiError::authority)?
                    .get(0)
            },
            expires_at: Utc::now() + Duration::hours(24),
        };
        Ok(json!({"root_id":i.root_id,"token":self.signer.sign(&i)?,"expires_at":i.expires_at}))
    }
    fn snapshot(&self, viewer: Uuid) -> Result<(i64, i64, Uuid, HashMap<Uuid, i64>, Value)> {
        let (mut c, _) = self
            .router
            .authority_snapshot("USER", user_bucket(viewer))?;
        let tx = &mut *c;
        let row = tx
            .query_opt(
                "SELECT graph_version,state FROM users WHERE id=$1",
                &[&viewer],
            )
            .map_err(ApiError::authority)?
            .ok_or_else(ApiError::hidden)?;
        if row.get::<_, String>(1) != "ACTIVE" {
            return Err(ApiError::hidden());
        }
        let graph = row.get(0);
        let state = tx
            .query_one(
                "SELECT active_generation,dataset_epoch FROM feed_state WHERE singleton",
                &[],
            )
            .map_err(ApiError::authority)?;
        let follows = tx
            .query(
                "SELECT followee_id,edge_version FROM follows WHERE follower_id=$1 AND active",
                &[&viewer],
            )
            .map_err(ApiError::authority)?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        let freshness = self.freshness(&mut c)?;
        Ok((graph, state.get(0), state.get(1), follows, freshness))
    }
    fn cursor(
        &self,
        viewer: Uuid,
        kind: &str,
        token: Option<&str>,
        graph: i64,
        generation: i64,
        epoch: Uuid,
        locator: Option<String>,
    ) -> Result<Cursor> {
        if let Some(t) = token {
            let c: Cursor = self.signer.verify(t)?;
            if c.version != 1
                || c.kind != kind
                || c.viewer_id != viewer
                || c.expires_at <= Utc::now()
                || c.graph_version != graph
                || c.feed_generation != generation
                || c.dataset_epoch != epoch
                || c.locator != locator
            {
                return Err(ApiError::reset());
            }
            return Ok(c);
        }
        let now = Utc::now();
        Ok(Cursor {
            version: 1,
            kind: kind.into(),
            viewer_id: viewer,
            dataset_epoch: epoch,
            graph_version: graph,
            feed_generation: generation,
            window_start: now - Duration::days(7),
            upper_id: upper_id(now),
            last_consumed_id: None,
            expires_at: now + Duration::minutes(5),
            locator,
            last_path: None,
        })
    }
    fn refill(&self, viewer: Uuid, s: &mut Stream, cursor: &Cursor) -> Result<()> {
        let (mut db, _) = self
            .router
            .authority("USER", user_bucket(s.author.unwrap_or(viewer)))?;
        let bound = s.bound.or(cursor.last_consumed_id);
        let rows=if let Some(author)=s.author{db.query("SELECT author_id,post_id,NULL::bigint FROM posts WHERE author_id=$1 AND state='LIVE' AND post_ts >= $2 AND post_id <= $3 AND ($4::uuid IS NULL OR post_id < $4) ORDER BY post_id DESC LIMIT 32",&[&author,&cursor.window_start,&cursor.upper_id,&bound])}else{let sql=format!("SELECT author_id,post_id,follow_version FROM feed_g_{} WHERE viewer_id=$1 AND post_week >= date_trunc('week',$2::timestamptz AT TIME ZONE 'UTC')::date AND post_ts >= $2 AND post_id <= $3 AND ($4::uuid IS NULL OR post_id < $4) ORDER BY post_id DESC LIMIT 32",cursor.feed_generation);db.query(&sql,&[&viewer,&cursor.window_start,&cursor.upper_id,&bound])}.map_err(ApiError::authority)?;
        s.exhausted = rows.len() < 32;
        s.rows = rows
            .iter()
            .map(|r| Candidate {
                author: r.get(0),
                id: r.get(1),
                follow_version: r.get(2),
            })
            .collect();
        s.position = 0;
        s.bound = s.rows.last().map(|x| x.id).or(bound);
        Ok(())
    }
    pub fn feed(&self, viewer: Uuid, limit: usize, token: Option<&str>) -> Result<Value> {
        let mut telemetry = super::telemetry::begin();
        if !(1..=50).contains(&limit) {
            return Err(ApiError::invalid());
        }
        let _budget = super::router::Budget::new(std::time::Duration::from_millis(500));
        let start = Instant::now();
        let (graph, generation, epoch, follows, freshness) = self.snapshot(viewer)?;
        let mut cursor = self.cursor(viewer, "feed", token, graph, generation, epoch, None)?;
        let mut streams = vec![
            Stream {
                author: None,
                rows: vec![],
                position: 0,
                bound: None,
                exhausted: false,
            },
            Stream {
                author: Some(viewer),
                rows: vec![],
                position: 0,
                bound: None,
                exhausted: false,
            },
        ];
        let modes = self.modes(&follows.keys().copied().collect::<Vec<_>>())?;
        for (author, mode) in modes {
            if mode == "PULL" {
                streams.push(Stream {
                    author: Some(author),
                    rows: vec![],
                    position: 0,
                    bound: None,
                    exhausted: false,
                })
            }
        }
        let mut heap: BinaryHeap<(Uuid, usize)> = BinaryHeap::new();
        let mut pending: Vec<usize> = (0..streams.len()).collect();
        let mut items = vec![];
        let mut consumed = HashSet::new();
        let mut examined = 0;
        let mut exhausted = false;
        let mut partial = false;
        loop {
            if examined >= 2000 || start.elapsed().as_millis() >= 400 {
                partial = true;
                break;
            }
            let mut batch: Vec<(Uuid, Option<Candidate>)> = vec![];
            let mut discovery_exhausted = false;
            while batch.len() < 64
                && examined + batch.len() < 2000
                && start.elapsed().as_millis() < 400
            {
                if !pending.is_empty() {
                    self.refill_batch(viewer, &mut streams, &cursor, &pending)?;
                    for index in pending.drain(..) {
                        let stream = &streams[index];
                        if let Some(head) = stream.rows.get(stream.position) {
                            heap.push((head.id, index));
                        }
                    }
                }
                let Some((post, index)) = heap.pop() else {
                    discovery_exhausted = true;
                    break;
                };
                let mut indices = vec![index];
                while heap.peek().is_some_and(|head| head.0 == post) {
                    indices.push(heap.pop().unwrap().1);
                }
                let mut candidates = vec![];
                for index in indices {
                    let stream = &mut streams[index];
                    candidates.push(stream.rows[stream.position].clone());
                    stream.position += 1;
                    if let Some(head) = stream.rows.get(stream.position) {
                        heap.push((head.id, index));
                    } else if !stream.exhausted {
                        pending.push(index);
                    }
                }
                if !consumed.insert(post) {
                    continue;
                }
                let candidate = candidates.into_iter().find(|c| {
                    c.author == viewer
                        || follows.get(&c.author).is_some_and(|v| {
                            c.follow_version.is_none() || c.follow_version == Some(*v)
                        })
                });
                batch.push((post, candidate));
            }
            if batch.is_empty() {
                exhausted = discovery_exhausted;
                partial = !exhausted;
                break;
            }
            let valid: Vec<_> = batch.iter().filter_map(|(_, c)| c.clone()).collect();
            let hydrated = self.hydrate_batch(viewer, &valid)?;
            for (post, _) in &batch {
                cursor.last_consumed_id = Some(*post);
                examined += 1;
                if let Some(item) = hydrated.get(post) {
                    items.push(item.clone())
                }
                if items.len() == limit {
                    break;
                }
            }
            if items.len() == limit {
                break;
            }
            if discovery_exhausted {
                exhausted = true;
                break;
            }
        }
        if start.elapsed().as_millis() >= 500 {
            return Err(ApiError {
                status: 504,
                code: "DEADLINE",
            });
        }
        let response = json!({"items":items,"next_cursor":if exhausted{None}else{Some(self.signer.sign(&cursor)?)},"partial":partial,"window_start":cursor.window_start,"upper_id":cursor.upper_id,"graph_version":graph,"feed_generation":generation,"freshness":freshness,"candidates_examined":examined});
        telemetry.success();
        Ok(response)
    }
}
pub fn id(v: &Value, name: &str) -> Result<Uuid> {
    v.get(name)
        .and_then(Value::as_str)
        .ok_or_else(ApiError::invalid)?
        .parse()
        .map_err(|_| ApiError::invalid())
}
pub fn upper_id(now: DateTime<Utc>) -> Uuid {
    let ms = now.timestamp_millis() as u64;
    let mut b = [255; 16];
    b[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    b[6] = 0x7f;
    b[8] = 0xbf;
    Uuid::from_bytes(b)
}
fn db_error(e: postgres::Error) -> ApiError {
    let msg = e.as_db_error().map(|x| x.message()).unwrap_or("");
    if msg.contains("IDEMPOTENCY_CONFLICT") {
        ApiError {
            status: 409,
            code: "IDEMPOTENCY_CONFLICT",
        }
    } else if msg.contains("FORBIDDEN") {
        ApiError::forbidden()
    } else if msg.contains("INVALID_ARGUMENT") {
        ApiError::invalid()
    } else if msg.contains("NOT_VISIBLE") || msg.contains("NOT_FOUND") {
        ApiError::hidden()
    } else if msg.contains("OVERLOADED") {
        ApiError {
            status: 429,
            code: "OVERLOADED",
        }
    } else {
        ApiError::unavailable()
    }
}
impl Service {
    pub fn handle(&self, handle: &str) -> Result<Value> {
        let mut c = self.router.control()?;
        let row = c
            .query_opt(
                "SELECT user_id FROM handles WHERE handle=$1 AND state='ACTIVE'",
                &[&handle],
            )
            .map_err(ApiError::authority)?
            .ok_or_else(ApiError::hidden)?;
        let user = row.get(0);
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(c);
        self.user(user)
    }
    pub fn register(&self, key: Uuid, payload: Value) -> Result<Value> {
        let handle = payload["handle"].as_str().ok_or_else(ApiError::invalid)?;
        let display = payload["display_name"]
            .as_str()
            .ok_or_else(ApiError::invalid)?;
        if !(3..=32).contains(&handle.len())
            || !handle
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            || display.chars().count() > 80
        {
            return Err(ApiError::invalid());
        }
        let hash = crate::common::canonical_hash(&payload);
        let mut c = self.router.control()?;
        // An already completed key is read-only and remains resolvable while fenced.
        let existing=c.query_opt("SELECT user_id,handle,request_hash,state,response FROM handles WHERE registration_key=$1 FOR UPDATE",&[&key]).map_err(ApiError::authority)?;
        if let Some(row) = &existing {
            if row.get::<_, Vec<u8>>(2) != hash {
                return Err(ApiError {
                    status: 409,
                    code: "IDEMPOTENCY_CONFLICT",
                });
            }
            if row.get::<_, String>(3) == "ACTIVE" {
                return Ok(row.get::<_, Value>(4));
            }
        }
        c.query_one("SELECT check_registration_admission()", &[])
            .map_err(db_error)?;
        let row = if let Some(row) = existing {
            row
        } else {
            c.execute("INSERT INTO handles(handle,user_id,registration_key,request_hash,state,response,created_at) VALUES($1,uuidv7(),$2,$3,'RESERVED',$4,now()) ON CONFLICT DO NOTHING",&[&handle,&key,&hash,&payload]).map_err(db_error)?;
            let row=c.query_opt("SELECT user_id,handle,request_hash,state,response FROM handles WHERE registration_key=$1 FOR UPDATE",&[&key]).map_err(ApiError::authority)?.ok_or(ApiError{status:409,code:"HANDLE_TAKEN"})?;
            if row.get::<_, Vec<u8>>(2) != hash {
                return Err(ApiError {
                    status: 409,
                    code: "IDEMPOTENCY_CONFLICT",
                });
            }
            if row.get::<_, String>(3) == "ACTIVE" {
                return Ok(row.get::<_, Value>(4));
            }
            row
        };
        let user: Uuid = row.get(0);
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(c);
        let (mut owner, route) = self.router.authority("USER", user_bucket(user))?;
        let result: Value = owner
            .query_one(
                "SELECT api_register_user($1,$2,$3,$4,$5,$6)",
                &[&user, &handle, &display, &route.epoch, &key, &hash],
            )
            .map_err(db_error)?
            .get(0);
        owner.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(owner);
        let mut c = self.router.control()?;
        c.query_one("SELECT check_registration_admission()", &[])
            .map_err(db_error)?;
        c.execute("UPDATE handles SET state='ACTIVE',response=$2 WHERE registration_key=$1 AND request_hash=$3",&[&key,&result,&hash]).map_err(ApiError::authority)?;
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        Ok(result)
    }
    pub fn request_result(
        &self,
        actor: Uuid,
        op: &str,
        scope: &str,
        key: Uuid,
        root_locator: Option<Uuid>,
    ) -> Result<Value> {
        let (ns, bucket) = if let Some(target) = scope.strip_prefix("block:") {
            (
                "PAIR",
                pair_bucket(actor, target.parse().map_err(|_| ApiError::invalid())?),
            )
        } else if op == "comment" || op == "comment-create" {
            let root = if op == "comment" {
                root_locator.ok_or_else(ApiError::invalid)?
            } else {
                scope
                    .split(':')
                    .last()
                    .ok_or_else(ApiError::invalid)?
                    .parse()
                    .map_err(|_| ApiError::invalid())?
            };
            ("THREAD", thread_bucket(root))
        } else {
            ("USER", user_bucket(actor))
        };
        let (mut c, _) = self.router.authority(ns, bucket)?;
        c.query_opt("SELECT response FROM request_results WHERE actor_id=$1 AND operation=$2 AND scope_key=$3 AND request_key=$4",&[&actor,&op,&scope,&key]).map_err(ApiError::authority)?.map(|r|r.get(0)).ok_or(ApiError{status:404,code:"NOT_FOUND"})
    }
    pub fn follows(&self, viewer: Uuid, token: Option<&str>) -> Result<Value> {
        let (graph, generation, epoch, follows, _) = self.snapshot(viewer)?;
        let mut cur = self.cursor(viewer, "follows", token, graph, generation, epoch, None)?;
        let mut ids: Vec<_> = follows
            .keys()
            .copied()
            .filter(|id| cur.last_consumed_id.is_none_or(|last| *id > last))
            .collect();
        ids.sort();
        let more = ids.len() > 100;
        ids.truncate(100);
        cur.last_consumed_id = ids.last().copied();
        Ok(
            json!({"items":ids,"graph_version":graph,"next_cursor":if more{Some(self.signer.sign(&cur)?)}else{None}}),
        )
    }
    pub fn timeline(
        &self,
        viewer: Uuid,
        author: Uuid,
        limit: usize,
        token: Option<&str>,
    ) -> Result<Value> {
        if !(1..=50).contains(&limit) {
            return Err(ApiError::invalid());
        }
        self.user(viewer)?;
        self.user(author)?;
        if self.blocked(viewer, author)? {
            return Err(ApiError::hidden());
        }
        let (g, generation, epoch, _, _) = self.snapshot(viewer)?;
        let mut cur = self.cursor(
            viewer,
            "timeline",
            token,
            g,
            generation,
            epoch,
            Some(author.to_string()),
        )?;
        let (mut c, _) = self.router.authority("USER", user_bucket(author))?;
        let rows=c.query("SELECT post_id FROM posts WHERE author_id=$1 AND state='LIVE' AND post_id <= $2 AND ($3::uuid IS NULL OR post_id<$3) ORDER BY post_id DESC LIMIT $4",&[&author,&cur.upper_id,&cur.last_consumed_id,&((limit+1)as i64)]).map_err(ApiError::authority)?;
        let more = rows.len() > limit;
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(c);
        let candidates: Vec<_> = rows
            .iter()
            .take(limit)
            .map(|r| Candidate {
                author,
                id: r.get(0),
                follow_version: None,
            })
            .collect();
        let hydrated = self.hydrate_batch(viewer, &candidates)?;
        let mut items = vec![];
        for candidate in candidates {
            cur.last_consumed_id = Some(candidate.id);
            if let Some(post) = hydrated.get(&candidate.id) {
                items.push(post.clone());
            }
        }
        Ok(
            json!({"items":items,"next_cursor":if more{Some(self.signer.sign(&cur)?)}else{None},"partial":false}),
        )
    }
    fn comment_value(&self, viewer: Uuid, row: &postgres::Row) -> Result<Value> {
        let root: Uuid = row.get("root_id");
        let comment: Uuid = row.get("comment_id");
        let author: Uuid = row.get("author_id");
        let state: String = row.get("state");
        let visible = if state != "LIVE" {
            false
        } else {
            match self.user(author) {
                Ok(_) => !self.blocked(viewer, author)?,
                Err(e) if e.status == 404 => false,
                Err(e) => return Err(e),
            }
        };
        if !visible {
            return Ok(
                json!({"root_id":root,"comment_id":comment,"parent_id":row.get::<_,Option<Uuid>>("parent_id"),"path":row.get::<_,String>("path_text"),"placeholder":true}),
            );
        }
        Ok(
            json!({"root_id":root,"comment_id":comment,"author_id":author,"parent_id":row.get::<_,Option<Uuid>>("parent_id"),"path":row.get::<_,String>("path_text"),"body":row.get::<_,String>("body"),"placeholder":false}),
        )
    }
    pub fn roots(
        &self,
        viewer: Uuid,
        author: Uuid,
        post: Uuid,
        limit: usize,
        token: Option<&str>,
    ) -> Result<Value> {
        if !(1..=50).contains(&limit) {
            return Err(ApiError::invalid());
        }
        self.visible_post(viewer, author, post)?;
        let (g, generation, epoch, _, _) = self.snapshot(viewer)?;
        let mut cur = self.cursor(
            viewer,
            "roots",
            token,
            g,
            generation,
            epoch,
            Some(format!("{author}:{post}")),
        )?;
        let mut rows = vec![];
        for buckets in self
            .router
            .batch_groups("THREAD", &(0..256).collect::<Vec<i16>>())?
        {
            let mut c = self.router.batch_connection("THREAD", &buckets)?;
            rows.extend(c.query("SELECT c.*,c.path::text AS path_text FROM comments c WHERE post_author_id=$1 AND post_id=$2 AND parent_id IS NULL AND comment_id <= $3 AND ($4::uuid IS NULL OR comment_id < $4) AND user_bucket(root_id)=ANY($5) ORDER BY comment_id DESC LIMIT $6",&[&author,&post,&cur.upper_id,&cur.last_consumed_id,&buckets,&((limit+1)as i64)]).map_err(ApiError::authority)?);
        }
        rows.sort_by_key(|r| std::cmp::Reverse(r.get::<_, Uuid>("comment_id")));
        let more = rows.len() > limit;
        let mut items = vec![];
        for row in rows.iter().take(limit) {
            cur.last_consumed_id = Some(row.get("comment_id"));
            items.push(self.comment_value(viewer, row)?)
        }
        Ok(
            json!({"items":items,"partial":more,"next_cursor":if more{Some(self.signer.sign(&cur)?)}else{None}}),
        )
    }
    pub fn subtree(
        &self,
        viewer: Uuid,
        root: Uuid,
        parent: Option<Uuid>,
        token: Option<&str>,
    ) -> Result<Value> {
        let parent = parent.unwrap_or(root);
        let (mut c, _) = self.router.authority("THREAD", thread_bucket(root))?;
        let row=c.query_opt("SELECT post_author_id,post_id,path::text FROM comments WHERE root_id=$1 AND comment_id=$2",&[&root,&parent]).map_err(ApiError::authority)?.ok_or_else(ApiError::hidden)?;
        let author: Uuid = row.get(0);
        let post: Uuid = row.get(1);
        let path: String = row.get(2);
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(c);
        self.visible_post(viewer, author, post)?;
        let (g, generation, epoch, _, _) = self.snapshot(viewer)?;
        let mut cur = self.cursor(
            viewer,
            "subtree",
            token,
            g,
            generation,
            epoch,
            Some(format!("{root}:{parent}")),
        )?;
        let (mut c, _) = self.router.authority("THREAD", thread_bucket(root))?;
        let rows=c.query("SELECT *,path::text AS path_text FROM comments WHERE root_id=$1 AND path <@ $2::text::ltree AND ($3::text IS NULL OR path > $3::text::ltree) ORDER BY path LIMIT 101",&[&root,&path,&cur.last_path]).map_err(ApiError::authority)?;
        let more = rows.len() > 100;
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(c);
        let mut items = vec![];
        for row in rows.iter().take(100) {
            cur.last_path = Some(row.get("path_text"));
            items.push(self.comment_value(viewer, row)?)
        }
        Ok(
            json!({"items":items,"partial":more,"next_cursor":if more{Some(self.signer.sign(&cur)?)}else{None}}),
        )
    }
}
impl Service {
    fn modes(&self, authors: &[Uuid]) -> Result<HashMap<Uuid, String>> {
        let mut result = HashMap::new();
        for buckets in self.router.batch_groups(
            "USER",
            &authors.iter().map(|a| user_bucket(*a)).collect::<Vec<_>>(),
        )? {
            let mut c = self.router.batch_connection("USER", &buckets)?;
            let ids: Vec<_> = authors
                .iter()
                .copied()
                .filter(|a| buckets.contains(&user_bucket(*a)))
                .collect();
            for row in c
                .query(
                    "SELECT id,feed_mode FROM users WHERE id=ANY($1) AND state='ACTIVE'",
                    &[&ids],
                )
                .map_err(ApiError::authority)?
            {
                result.insert(row.get(0), row.get(1));
            }
        }
        Ok(result)
    }
    fn hydrate_batch(
        &self,
        viewer: Uuid,
        candidates: &[Candidate],
    ) -> Result<HashMap<Uuid, Value>> {
        let authors: Vec<_> = candidates.iter().map(|c| c.author).collect();
        let mut profiles = HashMap::new();
        let mut posts = HashMap::new();
        for buckets in self.router.batch_groups(
            "USER",
            &authors.iter().map(|a| user_bucket(*a)).collect::<Vec<_>>(),
        )? {
            let mut c = self.router.batch_connection("USER", &buckets)?;
            let selected: Vec<_> = candidates
                .iter()
                .filter(|p| buckets.contains(&user_bucket(p.author)))
                .collect();
            let ids: Vec<_> = selected.iter().map(|p| p.author).collect();
            let pids: Vec<_> = selected.iter().map(|p| p.id).collect();
            for row in c
                .query(
                    "SELECT id,handle,display_name FROM users WHERE id=ANY($1) AND state='ACTIVE'",
                    &[&ids],
                )
                .map_err(ApiError::authority)?
            {
                profiles.insert(
                    row.get::<_, Uuid>(0),
                    (row.get::<_, String>(1), row.get::<_, String>(2)),
                );
            }
            let fresh = self.freshness(&mut c)?;
            for r in c.query("SELECT p.author_id,p.post_id,p.post_ts,p.body,p.media_key,(SELECT coalesce(sum(n),0)::bigint FROM like_parts l WHERE l.post_author_id=p.author_id AND l.post_id=p.post_id) AS n FROM unnest($1::uuid[],$2::uuid[]) x(author_id,post_id) JOIN posts p USING(author_id,post_id) WHERE p.state='LIVE'",&[&ids,&pids]).map_err(ApiError::authority)?{posts.insert(r.get::<_,Uuid>(1),json!({"author_id":r.get::<_,Uuid>(0),"post_id":r.get::<_,Uuid>(1),"post_ts":r.get::<_,DateTime<Utc>>(2),"body":r.get::<_,String>(3),"media_key":r.get::<_,Option<String>>(4),"like_count":r.get::<_,i64>(5),"counter_freshness":fresh}));}
        }
        let mut blocked = HashSet::new();
        let pair_buckets: Vec<_> = authors
            .iter()
            .filter(|a| **a != viewer)
            .map(|a| pair_bucket(viewer, *a))
            .collect();
        for buckets in self.router.batch_groups("PAIR", &pair_buckets)? {
            let mut c = self.router.batch_connection("PAIR", &buckets)?;
            let selected: Vec<_> = authors
                .iter()
                .copied()
                .filter(|a| *a != viewer && buckets.contains(&pair_bucket(viewer, *a)))
                .collect();
            let lo: Vec<_> = selected.iter().map(|a| viewer.min(*a)).collect();
            let hi: Vec<_> = selected.iter().map(|a| viewer.max(*a)).collect();
            super::telemetry::block_batch();
            for row in c.query("SELECT lo_id,hi_id FROM unnest($1::uuid[],$2::uuid[]) x(lo_id,hi_id) JOIN blocks USING(lo_id,hi_id) WHERE lo_blocks_hi OR hi_blocks_lo",&[&lo,&hi]).map_err(ApiError::authority)?{let a:Uuid=row.get(0);let b:Uuid=row.get(1);blocked.insert(if a==viewer{b}else{a});}
        }
        let (mut c, _) = self.router.authority("USER", user_bucket(viewer))?;
        let viewer_active = c
            .query_opt("SELECT state FROM users WHERE id=$1", &[&viewer])
            .map_err(ApiError::authority)?
            .is_some_and(|r| r.get::<_, String>(0) == "ACTIVE");
        if !viewer_active {
            return Err(ApiError::hidden());
        }
        let ids: Vec<_> = candidates.iter().map(|p| p.author).collect();
        let pids: Vec<_> = candidates.iter().map(|p| p.id).collect();
        let liked:HashSet<Uuid>=c.query("SELECT post_id FROM unnest($2::uuid[],$3::uuid[]) x(post_author_id,post_id) JOIN likes USING(post_author_id,post_id) WHERE user_id=$1 AND active",&[&viewer,&ids,&pids]).map_err(ApiError::authority)?.iter().map(|r|r.get(0)).collect();
        posts.retain(|_, p| {
            let author = p["author_id"].as_str().unwrap().parse::<Uuid>().unwrap();
            if blocked.contains(&author) {
                return false;
            }
            if let Some((handle, display)) = profiles.get(&author) {
                p["handle"] = json!(handle);
                p["display_name"] = json!(display);
                let post = p["post_id"].as_str().unwrap().parse().unwrap();
                p["viewer_liked"] = json!(liked.contains(&post));
                true
            } else {
                false
            }
        });
        Ok(posts)
    }
    fn refill_batch(
        &self,
        viewer: Uuid,
        streams: &mut [Stream],
        cursor: &Cursor,
        pending: &[usize],
    ) -> Result<()> {
        super::telemetry::refill_round();
        let indices: Vec<_> = pending
            .iter()
            .copied()
            .filter(|i| streams[*i].author.is_some())
            .collect();
        let authors: Vec<_> = indices
            .iter()
            .map(|i| streams[*i].author.unwrap())
            .collect();
        for buckets in self.router.batch_groups(
            "USER",
            &authors.iter().map(|a| user_bucket(*a)).collect::<Vec<_>>(),
        )? {
            let mut db = self.router.batch_connection("USER", &buckets)?;
            let selected: Vec<_> = indices
                .iter()
                .copied()
                .filter(|i| buckets.contains(&user_bucket(streams[*i].author.unwrap())))
                .collect();
            let ids: Vec<_> = selected
                .iter()
                .map(|i| streams[*i].author.unwrap())
                .collect();
            let bounds: Vec<_> = selected
                .iter()
                .map(|i| streams[*i].bound.or(cursor.last_consumed_id))
                .collect();
            if ids.iter().any(|author| *author != viewer) {
                super::telemetry::remote_seek();
            }
            let rows=db.query("SELECT a.author_id,p.post_id FROM unnest($1::uuid[],$2::uuid[]) a(author_id,bound) CROSS JOIN LATERAL (SELECT post_id FROM posts WHERE author_id=a.author_id AND state='LIVE' AND post_ts >= $3 AND post_id <= $4 AND (a.bound IS NULL OR post_id<a.bound) ORDER BY post_id DESC LIMIT 32) p",&[&ids,&bounds,&cursor.window_start,&cursor.upper_id]).map_err(ApiError::authority)?;
            let mut by_author: HashMap<Uuid, Vec<Candidate>> = HashMap::new();
            for row in rows {
                let author: Uuid = row.get(0);
                by_author.entry(author).or_default().push(Candidate {
                    author,
                    id: row.get(1),
                    follow_version: None,
                });
            }
            for i in selected {
                let s = &mut streams[i];
                s.rows = by_author.remove(&s.author.unwrap()).unwrap_or_default();
                s.rows.sort_by_key(|r| std::cmp::Reverse(r.id));
                s.position = 0;
                s.exhausted = s.rows.len() < 32;
                s.bound = s.rows.last().map(|r| r.id).or(s.bound);
            }
        }
        for index in pending
            .iter()
            .copied()
            .filter(|i| streams[*i].author.is_none())
            .collect::<Vec<_>>()
        {
            self.refill(viewer, &mut streams[index], cursor)?;
        }
        Ok(())
    }
}
impl Service {
    pub fn ready(&self) -> Result<Value> {
        let mut control = self.router.control()?;
        let configuration: Value = control
            .query_one(
                "SELECT configuration FROM dataset_config WHERE singleton",
                &[],
            )
            .map_err(ApiError::authority)?
            .get(0);
        let checked = configuration["storage_last_checked_at"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc));
        let host = configuration["storage_observation"]["host_measurement_at"]
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc));
        if checked.is_none() || host.is_none() {
            return Err(ApiError {
                status: 503,
                code: "HOST_MEASUREMENT_MISSING",
            });
        }
        if Utc::now() - checked.unwrap() > Duration::seconds(10) {
            return Err(ApiError {
                status: 503,
                code: "STORAGE_MONITOR_STALE",
            });
        }
        if Utc::now() - host.unwrap() > Duration::seconds(10) {
            return Err(ApiError {
                status: 503,
                code: "HOST_MEASUREMENT_STALE",
            });
        }
        if configuration["storage_admission_rejected"] == true {
            let code = match configuration["storage_reason"].as_str() {
                Some("HOST_MEASUREMENT_MISSING") => "HOST_MEASUREMENT_MISSING",
                Some("HOST_MEASUREMENT_STALE") => "HOST_MEASUREMENT_STALE",
                Some("HOST_FREE_BELOW_10_GIB") => "HOST_FREE_BELOW_10_GIB",
                Some("GUEST_FREE_BELOW_15_PERCENT") => "GUEST_FREE_BELOW_15_PERCENT",
                Some("GUEST_RECOVERY_REQUIRED") => "GUEST_RECOVERY_REQUIRED",
                Some("STORAGE_MONITOR_UNAVAILABLE") => "STORAGE_MONITOR_UNAVAILABLE",
                Some("STORAGE_MONITOR_STALE") => "STORAGE_MONITOR_STALE",
                _ => "STORAGE_ADMISSION_REJECTED",
            };
            return Err(ApiError { status: 503, code });
        }
        let rows=control.query("SELECT namespace,bucket,shard_id,epoch FROM ownership WHERE state='ACTIVE' ORDER BY namespace,bucket",&[]).map_err(ApiError::authority)?;
        if rows.len() != 768 {
            return Err(ApiError::unavailable());
        }
        control
            .batch_execute("COMMIT")
            .map_err(ApiError::authority)?;
        let mut identities = vec![];
        for shard in 0..4 {
            let mut c = self
                .router
                .config
                .shard(shard)
                .map_err(ApiError::authority)?;
            let row = c
                .query_opt(
                    "SELECT source_id,incarnation FROM source_identity WHERE singleton",
                    &[],
                )
                .map_err(ApiError::authority)?
                .ok_or_else(ApiError::unavailable)?;
            if row.get::<_, i16>(0) as usize != shard {
                return Err(ApiError::unavailable());
            }
            identities.push(row.get::<_, Uuid>(1));
            let functions = c
                .query_one(
                    "SELECT to_regprocedure('api_mutate(uuid,bigint,text,uuid,jsonb)') IS NOT NULL",
                    &[],
                )
                .map_err(ApiError::authority)?;
            if !functions.get::<_, bool>(0) {
                return Err(ApiError::unavailable());
            }
            for route in rows.iter().filter(|r| r.get::<_, i16>(2) as usize == shard) {
                let ns: String = route.get(0);
                let bucket: i16 = route.get(1);
                let epoch: i64 = route.get(3);
                let fence = c
                    .query_opt(
                        "SELECT epoch,state FROM bucket_fences WHERE namespace=$1 AND bucket=$2",
                        &[&ns, &bucket],
                    )
                    .map_err(ApiError::authority)?
                    .ok_or_else(ApiError::unavailable)?;
                if fence.get::<_, i64>(0) != epoch || fence.get::<_, String>(1) != "ACTIVE" {
                    return Err(ApiError::unavailable());
                }
            }
        }
        for shard in 0..4 {
            let mut c = self
                .router
                .config
                .shard(shard)
                .map_err(ApiError::authority)?;
            for (source, incarnation) in identities.iter().enumerate() {
                if c.query_opt(
                    "SELECT 1 FROM receive_state WHERE source_id=$1 AND incarnation=$2",
                    &[&(source as i16), incarnation],
                )
                .map_err(ApiError::authority)?
                .is_none()
                {
                    return Err(ApiError::unavailable());
                }
            }
        }
        Ok(json!({"ready":true,"shards":4,"routes":768,"lanes":16}))
    }
}
impl Service {
    pub fn reconcile_registrations(&self) -> Result<usize> {
        let mut c = self.router.control()?;
        c.query_one("SELECT check_registration_admission()", &[])
            .map_err(db_error)?;
        let rows=c.query("SELECT user_id,handle,registration_key,request_hash,response FROM handles WHERE state='RESERVED' ORDER BY created_at LIMIT 16",&[]).map_err(ApiError::authority)?;
        c.batch_execute("COMMIT").map_err(ApiError::authority)?;
        drop(c);
        let mut count = 0;
        for row in rows {
            let user: Uuid = row.get(0);
            let handle: String = row.get(1);
            let key: Uuid = row.get(2);
            let hash: Vec<u8> = row.get(3);
            let pending: Option<Value> = row.get(4);
            let Some(display) = pending.as_ref().and_then(|p| p["display_name"].as_str()) else {
                continue;
            };
            let (mut owner, route) = self.router.authority("USER", user_bucket(user))?;
            let result: Value = owner
                .query_one(
                    "SELECT api_register_user($1,$2,$3,$4,$5,$6)",
                    &[&user, &handle, &display, &route.epoch, &key, &hash],
                )
                .map_err(db_error)?
                .get(0);
            owner.batch_execute("COMMIT").map_err(ApiError::authority)?;
            drop(owner);
            let mut c = self.router.control()?;
            c.query_one("SELECT check_registration_admission()", &[])
                .map_err(db_error)?;
            let changed=c.execute("UPDATE handles SET state='ACTIVE',response=$2 WHERE registration_key=$1 AND state='RESERVED' AND request_hash=$3",&[&key,&result,&hash]).map_err(ApiError::authority)?;
            c.batch_execute("COMMIT").map_err(ApiError::authority)?;
            count += changed as usize;
        }
        Ok(count)
    }
}
impl Service {
    pub fn visible_profile(&self, viewer: Uuid, subject: Uuid) -> Result<Value> {
        self.user(viewer)?;
        if self.blocked(viewer, subject)? {
            return Err(ApiError::hidden());
        }
        self.user(subject)
    }
    pub fn visible_handle(&self, viewer: Uuid, handle: &str) -> Result<Value> {
        self.user(viewer)?;
        let profile = self.handle(handle)?;
        if self.blocked(viewer, id(&profile, "user_id")?)? {
            return Err(ApiError::hidden());
        }
        Ok(profile)
    }
}
#[cfg(test)]
mod cursor_tests {
    use super::*;
    use crate::common::Config;
    #[test]
    fn signed_cursor_binding_and_resets() {
        let service = Service {
            router: Router::new(Config {
                control_url: "unused".into(),
                shard_urls: std::array::from_fn(|_| "unused".into()),
            }),
            signer: Signer::new(vec![3; 32], None),
            credentials: std::sync::RwLock::new(HashMap::new()),
        };
        let viewer = Uuid::now_v7();
        let epoch = Uuid::now_v7();
        let c = service
            .cursor(viewer, "feed", None, 7, 1, epoch, None)
            .unwrap();
        let token = service.signer.sign(&c).unwrap();
        assert!(
            service
                .cursor(viewer, "feed", Some(&token), 7, 1, epoch, None)
                .is_ok()
        );
        for (generation, graph, dataset, other) in [
            (2, 7, epoch, viewer),
            (1, 8, epoch, viewer),
            (1, 7, Uuid::now_v7(), viewer),
            (1, 7, epoch, Uuid::now_v7()),
        ] {
            assert_eq!(
                service
                    .cursor(
                        other,
                        "feed",
                        Some(&token),
                        graph,
                        generation,
                        dataset,
                        None
                    )
                    .unwrap_err()
                    .code,
                "CURSOR_RESET"
            );
        }
        let mut expired = c;
        expired.expires_at = Utc::now() - Duration::seconds(1);
        let token = service.signer.sign(&expired).unwrap();
        assert_eq!(
            service
                .cursor(viewer, "feed", Some(&token), 7, 1, epoch, None)
                .unwrap_err()
                .code,
            "CURSOR_RESET"
        );
    }
}
