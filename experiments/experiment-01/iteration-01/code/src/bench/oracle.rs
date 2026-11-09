//! Reference query uses authority snapshots and ordinary sets, never serving SQL or worker functions.
use crate::common::{AnyError, Config};
use serde_json::json;
use std::{
    collections::{HashMap, HashSet},
    fs,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;
#[derive(Clone)]
struct SampleCandidate {
    id: Uuid,
    categories: Vec<String>,
}
fn select_sample(
    candidates: &[SampleCandidate],
    requested: usize,
    seed: u64,
) -> Result<(HashSet<Uuid>, serde_json::Value), AnyError> {
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, BTreeSet};
    if candidates.is_empty() {
        return Err("TLS sample requires a nonempty active population".into());
    }
    if requested == 0 {
        return Err("ORACLE_SAMPLE_VIEWERS must be positive".into());
    }
    let mut ranked: Vec<_> = candidates.iter().collect();
    ranked.sort_by_key(|c| {
        let mut h = Sha256::new();
        h.update(seed.to_le_bytes());
        h.update(c.id.as_bytes());
        (<[u8; 32]>::from(h.finalize()), c.id)
    });
    let mut population = BTreeMap::<String, usize>::new();
    for c in candidates {
        for category in &c.categories {
            *population.entry(category.clone()).or_default() += 1;
        }
    }
    let mut selected = HashSet::new();
    let mut covered = BTreeSet::new();
    for category in population.keys() {
        if covered.contains(category) {
            continue;
        }
        let candidate = ranked
            .iter()
            .find(|c| c.categories.contains(category))
            .ok_or("sample category missing")?;
        selected.insert(candidate.id);
        covered.extend(candidate.categories.iter().cloned());
    }
    let target = requested.min(candidates.len());
    if selected.len() > target {
        return Err("requested sample too small to cover all present strata".into());
    }
    for c in &ranked {
        if selected.len() == target {
            break;
        }
        selected.insert(c.id);
    }
    let mut selected_counts = BTreeMap::<String, usize>::new();
    let viewers: Vec<_> = ranked
        .iter()
        .filter(|c| selected.contains(&c.id))
        .map(|c| {
            for category in &c.categories {
                *selected_counts.entry(category.clone()).or_default() += 1;
            }
            json!({"viewer_id":c.id,"categories":c.categories})
        })
        .collect();
    let expected_categories = [
        "owner0",
        "owner1",
        "owner2",
        "owner3",
        "degree0",
        "degree1-50",
        "degree51-500",
        "degree501-5000",
        "follows-PUSH-recent",
        "follows-PULL-recent",
        "blocked-followed-author-recent",
        "liked-eligible-feed-post",
        "forced-PULL-author",
        "forced-PUSH-author",
    ];
    let absent: Vec<_> = expected_categories
        .iter()
        .filter(|category| !population.contains_key(**category))
        .copied()
        .collect();
    Ok((
        selected,
        json!({"method":"SHA256(seed little-endian u64 || binary UUID), greedy present-cohort coverage then seeded rank fill","seed":seed,"requested":requested,"selected":target,"active_population":candidates.len(),"population_by_category":population,"selected_by_category":selected_counts,"absent_categories":absent,"viewers":viewers,"scope":"reproducible stratified TLS sample; every page per selected viewer; not exhaustive TLS"}),
    ))
}
pub fn verify(drain: bool) -> Result<(), AnyError> {
    verify_with_generation(drain, drain, None)
}
pub fn verify_generation(generation: i64) -> Result<(), AnyError> {
    verify_with_generation(false, false, Some(generation))
}
/// Inserts a barrier on every source and waits until every destination has received and
/// applied it, so no captured work remains in flight. Callers fence admission first.
fn drain_barriers(c: &Config) -> Result<(), AnyError> {
    let mut barriers = vec![];
    for n in 0..4 {
        let mut db = c.shard(n)?;
        let event: Uuid = db.query_one("SELECT insert_barrier()", &[])?.get(0);
        let incarnation: Uuid = db
            .query_one("SELECT incarnation FROM source_identity", &[])?
            .get(0);
        barriers.push((n, event, incarnation));
    }
    let end = Instant::now() + Duration::from_secs(300);
    loop {
        let mut complete = true;
        for (source, event, incarnation) in &barriers {
            let mut db = c.shard(*source)?;
            if let Some(row) = db.query_opt(
                "SELECT \"offset\" FROM journal_events WHERE event_id=$1",
                &[event],
            )? {
                let offset: i64 = row.get(0);
                for dest in 0..4 {
                    let ok=c.shard(dest)?.query_opt("SELECT received_through>=$3 AND feed_applied_through>=$3 AND counter_applied_through>=$3 FROM receive_state WHERE source_id=$1 AND incarnation=$2",&[&(*source as i16),incarnation,&offset])?.is_some_and(|r|r.get::<_,bool>(0));
                    complete &= ok;
                }
            } else {
                complete = false;
            }
        }
        if complete {
            break;
        }
        if Instant::now() > end {
            return Err("oracle barrier drain timeout; admission remains fenced".into());
        }
        thread::sleep(Duration::from_millis(250));
    }
    Ok(())
}
/// Fence admission and drain all in-flight work without scanning candidates.
pub fn drain_only() -> Result<(), AnyError> {
    let c = Config::from_env()?;
    c.control()?.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":true}'::jsonb")?;
    for i in 0..4 {
        c.shard(i)?
            .batch_execute("UPDATE feed_state SET admission_fenced=true")?;
    }
    drain_barriers(&c)
}
pub fn verify_candidates_drained() -> Result<(), AnyError> {
    verify_with_generation(true, false, None)
}
fn verify_with_generation(
    drain: bool,
    check_api: bool,
    selected_generation: Option<i64>,
) -> Result<(), AnyError> {
    fs::create_dir_all("/results")?;
    let initial = json!({"status":"in_progress","pass":false,"offline_checked_viewers":0,"tls_checked_viewers":0,"api_pages":0,"at":chrono::Utc::now()});
    fs::write(
        "/results/oracle-progress.json",
        serde_json::to_vec_pretty(&initial)?,
    )?;
    fs::write("/results/oracle.json", serde_json::to_vec_pretty(&initial)?)?;
    let result = verify_inner(drain, check_api, selected_generation);
    if let Err(error) = &result {
        let mut failure: serde_json::Value = fs::read("/results/oracle-progress.json")
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or(initial);
        failure["status"] = json!("failed");
        failure["pass"] = json!(false);
        failure["pass_so_far"] = json!(false);
        failure["error"] = json!(error.to_string());
        failure["at"] = json!(chrono::Utc::now());
        fs::write(
            "/results/oracle-progress.json",
            serde_json::to_vec_pretty(&failure)?,
        )?;
        fs::write("/results/oracle.json", serde_json::to_vec_pretty(&failure)?)?;
    }
    result
}
fn verify_inner(
    drain: bool,
    check_api: bool,
    selected_generation: Option<i64>,
) -> Result<(), AnyError> {
    let sample_requested = if check_api {
        std::env::var("ORACLE_SAMPLE_VIEWERS")
            .ok()
            .map(|n| n.parse::<usize>())
            .transpose()?
    } else {
        None
    };
    let sample_seed = std::env::var("ORACLE_SAMPLE_SEED")
        .ok()
        .map(|n| n.parse::<u64>())
        .transpose()?
        .unwrap_or(42);
    fs::create_dir_all("/results")?;
    let initial = json!({"status":"in_progress","pass":false,"offline_checked_viewers":0,"tls_checked_viewers":0,"tls_sample_requested":sample_requested,"api_pages":0,"at":chrono::Utc::now()});
    fs::write(
        "/results/oracle-progress.json",
        serde_json::to_vec_pretty(&initial)?,
    )?;
    fs::write("/results/oracle.json", serde_json::to_vec_pretty(&initial)?)?;
    let c = Config::from_env()?;
    let mut ctl = c.control()?;
    ctl.batch_execute("UPDATE dataset_config SET configuration=configuration||'{\"admission_fenced\":true}'::jsonb")?;
    for i in 0..4 {
        c.shard(i)?
            .batch_execute("UPDATE feed_state SET admission_fenced=true")?;
    }
    if drain {
        drain_barriers(&c)?;
    }
    let anchor: chrono::DateTime<chrono::Utc> = ctl.query_one("SELECT now()", &[])?.get(0);
    let cutoff = anchor - chrono::Duration::days(7);
    let ca_pem = if check_api {
        Some(fs::read("/secrets/ca.crt")?)
    } else {
        None
    };
    let auth: HashMap<String, Uuid> = if check_api {
        serde_json::from_slice(&fs::read("/secrets/auth-tokens.json")?)?
    } else {
        HashMap::new()
    };
    let credentials: HashMap<Uuid, String> = auth.into_iter().map(|(t, u)| (u, t)).collect();
    let base = std::env::var("API_BASE_URL").unwrap_or_else(|_| "https://api:8443".into());
    let mut users = HashMap::new();
    let mut viewer_owners = HashMap::<Uuid, usize>::new();
    let mut all_follows = HashMap::<Uuid, HashSet<Uuid>>::new();
    let mut bodies = HashMap::new();
    let mut metadata = HashMap::new();
    let mut profiles = HashMap::new();
    let mut membership = HashSet::new();
    let mut posts: HashMap<Uuid, Vec<(Uuid, chrono::DateTime<chrono::Utc>)>> = HashMap::new();
    let mut blocks = HashSet::new();
    let mut counts: HashMap<(Uuid, Uuid), i64> = HashMap::new();
    let mut components: HashMap<(Uuid, Uuid), i64> = HashMap::new();
    for n in 0..4 {
        let mut db = c.shard(n)?;
        for r in db.query("SELECT id,state,feed_mode,handle,display_name FROM users u WHERE EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(u.id) AND b.state<>'RETIRED')", &[])? {
            viewer_owners.insert(r.get::<_,Uuid>(0),n);
            profiles.insert(r.get::<_,Uuid>(0),(r.get::<_,String>(3),r.get::<_,String>(4)));
            users.insert(
                r.get::<_, Uuid>(0),
                (
                    r.get::<_, String>(1) == "ACTIVE",
                    r.get::<_, String>(2) == "PUSH",
                ),
            );
        }
        if sample_requested.is_some() {
            for row in db.query("SELECT follower_id,followee_id FROM follows f WHERE active AND EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(f.follower_id) AND b.state<>'RETIRED')", &[])? {all_follows.entry(row.get(0)).or_default().insert(row.get(1));}
        }
        for r in db.query(
            "SELECT author_id,post_id,post_ts,body,media_key FROM posts p WHERE state='LIVE' AND EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(p.author_id) AND b.state<>'RETIRED')",
            &[],
        )? {
            bodies.insert(r.get::<_,Uuid>(1),r.get::<_,String>(3));
            metadata.insert(r.get::<_,Uuid>(1),(r.get::<_,Uuid>(0),r.get::<_,chrono::DateTime<chrono::Utc>>(2),r.get::<_,Option<String>>(4)));
            posts
                .entry(r.get(0))
                .or_default()
                .push((r.get(1), r.get(2)));
        }
        for r in db.query("SELECT user_id,post_id FROM likes l WHERE active AND EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(l.user_id) AND b.state<>'RETIRED')",&[])?{membership.insert((r.get::<_,Uuid>(0),r.get::<_,Uuid>(1)));}
        for r in db.query(
            "SELECT lo_id,hi_id FROM blocks p WHERE (lo_blocks_hi OR hi_blocks_lo) AND EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='PAIR' AND b.bucket=pair_bucket(p.lo_id,p.hi_id) AND b.state<>'RETIRED')",
            &[],
        )? {
            blocks.insert((r.get::<_, Uuid>(0), r.get::<_, Uuid>(1)));
        }
        for r in db.query(
            "SELECT post_author_id,post_id,count(*) FROM likes l WHERE active AND EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(l.user_id) AND b.state<>'RETIRED') GROUP BY 1,2",
            &[],
        )? {
            *counts.entry((r.get(0), r.get(1))).or_default() += r.get::<_, i64>(2);
        }
        for r in db.query(
            "SELECT post_author_id,post_id,sum(n)::bigint FROM like_parts l WHERE EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(l.post_author_id) AND b.state<>'RETIRED') GROUP BY 1,2",
            &[],
        )? {
            components.insert((r.get(0), r.get(1)), r.get(2));
        }
    }
    for (p, n) in &counts {
        if components.get(p).copied().unwrap_or(0) != *n {
            return Err(format!("oracle counter mismatch {p:?}").into());
        }
    }
    for (p, n) in &components {
        if counts.get(p).copied().unwrap_or(0) != *n {
            return Err(format!("oracle stale counter {p:?}").into());
        }
    }
    let (tls_selected, sample_manifest) = if let Some(requested) = sample_requested {
        let mut liked_eligible = HashSet::new();
        for (viewer, post) in &membership {
            if let Some((author, timestamp, _)) = metadata.get(post) {
                let pair = if viewer < author {
                    (*viewer, *author)
                } else {
                    (*author, *viewer)
                };
                if *timestamp >= cutoff
                    && users.get(author).is_some_and(|u| u.0)
                    && !blocks.contains(&pair)
                    && (*viewer == *author
                        || all_follows.get(viewer).is_some_and(|f| f.contains(author)))
                {
                    liked_eligible.insert(*viewer);
                }
            }
        }
        let mut candidates = Vec::new();
        for (viewer, (active, push)) in &users {
            if !*active {
                continue;
            }
            let follows = all_follows.get(viewer);
            let degree = follows.map_or(0, HashSet::len);
            let mut categories = vec![
                format!("owner{}", viewer_owners[viewer]),
                if degree == 0 {
                    "degree0"
                } else if degree <= 50 {
                    "degree1-50"
                } else if degree <= 500 {
                    "degree51-500"
                } else {
                    "degree501-5000"
                }
                .to_owned(),
            ];
            for author in follows.into_iter().flatten() {
                if users.get(author).is_some_and(|u| u.0)
                    && posts
                        .get(author)
                        .is_some_and(|ps| ps.iter().any(|(_, time)| *time >= cutoff))
                {
                    let pair = if viewer < author {
                        (*viewer, *author)
                    } else {
                        (*author, *viewer)
                    };
                    if blocks.contains(&pair) {
                        categories.push("blocked-followed-author-recent".into());
                    } else {
                        categories.push(
                            if users[author].1 {
                                "follows-PUSH-recent"
                            } else {
                                "follows-PULL-recent"
                            }
                            .into(),
                        );
                    }
                }
            }
            if liked_eligible.contains(viewer) {
                categories.push("liked-eligible-feed-post".into());
            }
            if profiles[viewer].0 == "user_0" && !push {
                categories.push("forced-PULL-author".into());
            }
            if profiles[viewer].0 == "user_1" && *push {
                categories.push("forced-PUSH-author".into());
            }
            categories.sort();
            categories.dedup();
            candidates.push(SampleCandidate {
                id: *viewer,
                categories,
            });
        }
        let (selected, mut manifest) = select_sample(&candidates, requested, sample_seed)?;
        manifest["dataset_epoch"] = json!(
            ctl.query_one("SELECT dataset_epoch FROM dataset_config", &[])?
                .get::<_, Uuid>(0)
        );
        manifest["selected_at"] = json!(anchor);
        fs::write(
            "/results/oracle-sample-manifest.json",
            serde_json::to_vec_pretty(&manifest)?,
        )?;
        (selected, Some(manifest))
    } else {
        fs::write(
            "/results/oracle-sample-manifest.json",
            serde_json::to_vec_pretty(
                &json!({"mode":if check_api{"exhaustive TLS"}else{"offline only"},"sample_requested":false,"selected_at":anchor}),
            )?,
        )?;
        (
            users
                .iter()
                .filter(|(_, u)| u.0)
                .map(|(id, _)| *id)
                .collect::<HashSet<_>>(),
            None,
        )
    };
    let tls_selected_count = if check_api { tls_selected.len() } else { 0 };
    let tls_checked = AtomicUsize::new(0);
    fs::write(
        "/results/oracle-progress.json",
        serde_json::to_vec_pretty(
            &json!({"status":"in_progress","offline_checked_viewers":0,"tls_checked_viewers":0,"tls_selected_viewers":tls_selected_count,"tls_sample":sample_manifest,"api_pages":0,"at":chrono::Utc::now()}),
        )?,
    )?;
    let cancelled = AtomicBool::new(false);
    let first_error = Mutex::new(None::<AnyError>);
    let checked = AtomicUsize::new(0);
    let checked_items = AtomicUsize::new(0);
    let api_pages = AtomicUsize::new(0);
    let retry_count = AtomicUsize::new(0);
    let retry_records = Mutex::new(Vec::<serde_json::Value>::new());
    let progress_lock = Mutex::new(());
    let dataset_epoch: Uuid = ctl
        .query_one("SELECT dataset_epoch FROM dataset_config", &[])?
        .get(0);
    // Four scoped workers borrow the same immutable authority model; no model copies.
    // Each worker processes one shard's viewers and only one page request at a time.
    thread::scope(|scope| -> Result<(), AnyError> {
        let mut workers = Vec::new();
        for shard in 0..4 {
            let c = &c;
            let users = &users;
            let posts = &posts;
            let blocks = &blocks;
            let bodies = &bodies;
            let metadata = &metadata;
            let profiles = &profiles;
            let counts = &counts;
            let membership = &membership;
            let credentials = &credentials;
            let ca_pem = &ca_pem;
            let cancelled = &cancelled;
            let first_error = &first_error;
            let base = &base;
            let checked = &checked;
            let checked_items = &checked_items;
            let api_pages = &api_pages;
            let retry_count = &retry_count;
            let retry_records = &retry_records;
            let progress_lock = &progress_lock;
            let tls_selected = &tls_selected;
            let tls_checked = &tls_checked;
            workers.push(scope.spawn(move || -> Result<(), AnyError> {
        let outcome=std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> Result<(), AnyError> {
        let api_runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        let api_client=ca_pem.as_ref().map(|pem| -> Result<reqwest::Client,AnyError> {Ok(reqwest::Client::builder().add_root_certificate(reqwest::Certificate::from_pem(pem)?).timeout(Duration::from_secs(15)).build()?)}).transpose()?;
        let mut db = c.shard(shard)?;
        let mut follows: HashMap<Uuid, HashMap<Uuid, i64>> = HashMap::new();
        for r in db.query(
            "SELECT follower_id,followee_id,edge_version FROM follows f WHERE active AND EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(f.follower_id) AND b.state<>'RETIRED')",
            &[],
        )? {
            follows
                .entry(r.get(0))
                .or_default()
                .insert(r.get(1), r.get(2));
        }
        let active_generation: i64 = db
            .query_one("SELECT active_generation FROM feed_state", &[])?
            .get(0);
        let generation = selected_generation.unwrap_or(active_generation);
        let feed_sql = format!(
            "SELECT post_id,author_id,follow_version FROM feed_g_{generation} WHERE viewer_id=$1 AND post_ts >= $2"
        );
        let viewer_ids = db.query("SELECT id FROM users u WHERE EXISTS(SELECT 1 FROM bucket_fences b WHERE b.namespace='USER' AND b.bucket=user_bucket(u.id) AND b.state<>'RETIRED') ORDER BY id", &[])?;
        for r in viewer_ids {
            if cancelled.load(Ordering::Acquire) { return Ok(()); }
            let viewer: Uuid = r.get(0);
            let mut expected = HashSet::new();
            if users[&viewer].0 {
                for (a, version) in follows.get(&viewer).into_iter().flat_map(|x| x.iter()) {
                    let pair = if viewer < *a {
                        (viewer, *a)
                    } else {
                        (*a, viewer)
                    };
                    if users.get(a).map(|x| x.0 && x.1).unwrap_or(false) && !blocks.contains(&pair)
                    {
                        for (p, t) in posts.get(a).into_iter().flatten() {
                            if *t >= cutoff {
                                expected.insert((*p, *a, *version));
                            }
                        }
                    }
                }
            }
            let mut actual = HashSet::new();
            for r in db.query(&feed_sql, &[&viewer, &cutoff])? {
                let p: Uuid = r.get(0);
                let a: Uuid = r.get(1);
                let version: i64 = r.get(2);
                let pair = if viewer < a { (viewer, a) } else { (a, viewer) };
                if users[&viewer].0
                    && users.get(&a).map(|x| x.0).unwrap_or(false)
                    && !blocks.contains(&pair)
                    && follows.get(&viewer).and_then(|x| x.get(&a)).copied() == Some(version)
                    && posts
                        .get(&a)
                        .map(|ps| ps.iter().any(|x| x.0 == p))
                        .unwrap_or(false)
                {
                    actual.insert((p, a, version));
                }
            }
            if expected != actual {
                return Err(format!("oracle feed mismatch viewer={viewer} expected={} actual={} missing={:?} extra={:?}",expected.len(),actual.len(),expected.difference(&actual).next(),actual.difference(&expected).next()).into());
            }
            if let Some(client) = &api_client {
                if users[&viewer].0 && tls_selected.contains(&viewer) {
                    let token = credentials
                        .get(&viewer)
                        .ok_or("oracle viewer credential missing")?;
                    api_runtime.block_on(async {
                        let mut cursor: Option<String> = None;
                        let mut seen = Vec::new();
                        let mut expected_api: Option<Vec<Uuid>> = None;
                        let mut pages = 0;
                        loop {
                            if cancelled.load(Ordering::Acquire) { return Ok(()); }
                            let mut request = client
                                .get(format!("{base}/feed"))
                                .bearer_auth(token)
                                .query(&[("limit", "50")]);
                            if let Some(c) = &cursor {
                                request = request.query(&[("cursor", c)]);
                            }
                            // Retry only transient HTTP status codes. Each response, including
                            // body decoding, has a 15-second deadline; the page retry budget is
                            // also 15 seconds. Transport/decode errors fail explicitly.
                            let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
                            let page: serde_json::Value = loop {
                                if cancelled.load(Ordering::Acquire) { return Ok(()); }
                                let attempt = request.try_clone().ok_or("oracle request cannot clone")?;
                                let response = tokio::time::timeout_at(deadline, attempt.send()).await??;
                                let status = response.status().as_u16();
                                if status == 200 {
                                    break tokio::time::timeout_at(deadline, response.json()).await??;
                                }
                                if ![429,503,504].contains(&status) {
                                    return Err(format!("oracle API status={status} viewer={viewer} page={pages}").into());
                                }
                                retry_count.fetch_add(1, Ordering::Relaxed);
                                let record=json!({"viewer":viewer,"page":pages,"status":status,"at":chrono::Utc::now()});
                                println!("oracle transient retry {record}");
                                let mut records=retry_records.lock().map_err(|_| "oracle retry lock poisoned")?;
                                if records.len()<1000 {records.push(record);}
                                fs::write("/results/oracle-retries.json",serde_json::to_vec_pretty(&json!({"total":retry_count.load(Ordering::Relaxed),"records_first_1000":&*records}))?)?;
                                drop(records);
                                if tokio::time::Instant::now()+Duration::from_millis(250)>=deadline {
                                    return Err(format!("oracle transient retry budget exhausted viewer={viewer} page={pages} status={status}").into());
                                }
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            };
                            if expected_api.is_none() {
                                let window: chrono::DateTime<chrono::Utc> = page["window_start"]
                                    .as_str()
                                    .ok_or("window_start missing")?
                                    .parse()?;
                                let upper: Uuid = page["upper_id"]
                                    .as_str()
                                    .ok_or("upper_id missing")?
                                    .parse()?;
                                let mut ids = HashSet::new();
                                let authors = std::iter::once(viewer).chain(
                                    follows
                                        .get(&viewer)
                                        .into_iter()
                                        .flat_map(|m| m.keys().copied()),
                                );
                                for a in authors {
                                    let pair = if viewer < a { (viewer, a) } else { (a, viewer) };
                                    if users.get(&a).is_some_and(|s| s.0)
                                        && (a == viewer || !blocks.contains(&pair))
                                    {
                                        for (p, t) in posts.get(&a).into_iter().flatten() {
                                            if *t >= window && *p <= upper {
                                                ids.insert(*p);
                                            }
                                        }
                                    }
                                }
                                let mut ordered: Vec<_> = ids.into_iter().collect();
                                ordered.sort_by_key(|p| std::cmp::Reverse(*p));
                                expected_api = Some(ordered);
                            }
                            for item in page["items"].as_array().ok_or("feed items missing")? {
                                let p: Uuid =
                                    item["post_id"].as_str().ok_or("post_id missing")?.parse()?;
                                let a: Uuid = item["author_id"]
                                    .as_str()
                                    .ok_or("author_id missing")?
                                    .parse()?;
                                let(author,timestamp,media)=metadata.get(&p).ok_or("oracle unexpected post identity")?;
                                if a!=*author{return Err(format!("oracle author locator mismatch {p}").into())}
                                let returned_ts:chrono::DateTime<chrono::Utc>=item["post_ts"].as_str().ok_or("post_ts missing")?.parse()?;
                                if returned_ts!=*timestamp||item["media_key"].as_str()!=media.as_deref(){return Err(format!("oracle post timestamp/media mismatch {p}").into())}
                                let(handle,display)=profiles.get(&a).ok_or("author profile missing")?;
                                if item["handle"].as_str()!=Some(handle.as_str())||item["display_name"].as_str()!=Some(display.as_str()){return Err(format!("oracle profile mismatch author={a}").into())}
                                if item["body"].as_str() != bodies.get(&p).map(String::as_str) {
                                    return Err(format!("oracle body mismatch {p}").into());
                                }
                                if item["like_count"].as_i64()
                                    != Some(counts.get(&(a, p)).copied().unwrap_or(0))
                                {
                                    return Err(format!("oracle count mismatch {p}").into());
                                }
                                if item["viewer_liked"].as_bool()
                                    != Some(membership.contains(&(viewer, p)))
                                {
                                    return Err(format!("oracle membership mismatch {p}").into());
                                }
                                seen.push(p);
                            }
                            cursor = page["next_cursor"].as_str().map(str::to_owned);
                            pages += 1;
                            let completed_pages=api_pages.fetch_add(1, Ordering::Relaxed)+1;
                            if completed_pages % 1000 == 0 {
                                let _guard=progress_lock.lock().map_err(|_| "oracle progress lock poisoned")?;
                                if cancelled.load(Ordering::Acquire) { return Ok(()); }
                                let checkpoint=json!({"candidate_generation":generation,"dataset_epoch":dataset_epoch,"api_pages_checked":true,"checked_viewers":checked.load(Ordering::Relaxed),"offline_checked_viewers":checked.load(Ordering::Relaxed),"tls_checked_viewers":tls_checked.load(Ordering::Relaxed),"tls_selected_viewers":tls_selected_count,"api_pages":api_pages.load(Ordering::Relaxed),"transient_retries":retry_count.load(Ordering::Relaxed),"concurrency":4,"current_viewer":viewer,"at":chrono::Utc::now(),"pass_so_far":true});
                                fs::write("/results/oracle-progress.json",serde_json::to_vec_pretty(&checkpoint)?)?;
                                println!("oracle progress {checkpoint}");
                            }
                            if cursor.is_none() {
                                break;
                            }
                            if pages > 10000 {
                                return Err("oracle paging fails to exhaust".into());
                            }
                        }
                        if seen != expected_api.unwrap() {
                            return Err(format!(
                                "oracle API all-pages mismatch viewer={viewer} returned={}",
                                seen.len()
                            )
                            .into());
                        }
                        Ok::<(), AnyError>(())
                    })?;
                    tls_checked.fetch_add(1,Ordering::Relaxed);
                }
            }
            if cancelled.load(Ordering::Acquire) { return Ok(()); }
            checked_items.fetch_add(expected.len(), Ordering::Relaxed);
            let completed=checked.fetch_add(1, Ordering::Relaxed)+1;
            if completed % 100 == 0 {
                let _guard=progress_lock.lock().map_err(|_| "oracle progress lock poisoned")?;
                if cancelled.load(Ordering::Acquire) { return Ok(()); }
                let checkpoint = json!({"candidate_generation":generation,"dataset_epoch":dataset_epoch,"api_pages_checked":check_api,"checked_viewers":checked.load(Ordering::Relaxed),"offline_checked_viewers":checked.load(Ordering::Relaxed),"tls_checked_viewers":tls_checked.load(Ordering::Relaxed),"tls_selected_viewers":tls_selected_count,"eligible_push_items":checked_items.load(Ordering::Relaxed),"api_pages":api_pages.load(Ordering::Relaxed),"transient_retries":retry_count.load(Ordering::Relaxed),"concurrency":4,"at":chrono::Utc::now(),"shard":shard,"pass_so_far":true});
                fs::write("/results/oracle-progress.json",serde_json::to_vec_pretty(&checkpoint)?)?;
                println!("oracle progress {checkpoint}");
            }
        }
        Ok(())
        })).unwrap_or_else(|_| Err("oracle worker panicked".into()));
        if let Err(error)=outcome {
            let mut first=first_error.lock().map_err(|_| "oracle error lock poisoned")?;
            if first.is_none() {
                let message=error.to_string();
                *first=Some(error);
                cancelled.store(true,Ordering::Release);
                let _guard=progress_lock.lock().map_err(|_| "oracle progress lock poisoned")?;
                let failure=json!({"pass":false,"pass_so_far":false,"error":message,"dataset_epoch":dataset_epoch,"checked_viewers":checked.load(Ordering::Relaxed),"offline_checked_viewers":checked.load(Ordering::Relaxed),"tls_checked_viewers":tls_checked.load(Ordering::Relaxed),"tls_selected_viewers":tls_selected_count,"api_pages":api_pages.load(Ordering::Relaxed),"at":chrono::Utc::now()});
                fs::write("/results/oracle-progress.json",serde_json::to_vec_pretty(&failure)?)?;
                fs::write("/results/oracle.json",serde_json::to_vec_pretty(&failure)?)?;
                eprintln!("oracle cancelled {failure}");
            }
        }
        Ok(())
            }));
        }
        // Join cancelled workers, then propagate the original first failure.
        let mut error = None;
        for worker in workers {
            let result = worker
                .join()
                .map_err(|_| -> AnyError { "oracle worker panicked".into() })
                .and_then(|r| r);
            if let Err(e) = result {
                if error.is_none() {
                    error = Some(e);
                }
            }
        }
        if let Some(e) = first_error
            .lock()
            .map_err(|_| "oracle error lock poisoned")?
            .take()
        {
            return Err(e);
        }
        if let Some(e) = error {
            return Err(e);
        }
        Ok(())
    })?;
    if check_api && tls_checked.load(Ordering::Relaxed) != tls_selected_count {
        return Err("oracle TLS selected cohort was not fully checked".into());
    }
    let checked = checked.load(Ordering::Relaxed);
    let checked_items = checked_items.load(Ordering::Relaxed);
    fs::create_dir_all("/results")?;
    let result = json!({"pass":true,"scope":if check_api{if sample_requested.is_some(){"sampled all-page TLS API feeds/bodies/membership/counts plus exhaustive global offline PUSH candidates/counts"}else{"exhaustive all-page TLS API feeds/bodies/membership/counts plus PUSH candidates"}}else{"exhaustive authority-derived PUSH candidates and counts"},"viewers":checked,"offline_checked_viewers":checked,"tls_checked_viewers":tls_checked.load(Ordering::Relaxed),"tls_selected_viewers":tls_selected_count,"sample_manifest":sample_manifest,"global_offline_count_scope":"all authority-derived active-like components and all owned viewer PUSH candidates","api_pages":api_pages.load(Ordering::Relaxed),"concurrency":4,"transient_retries":retry_count.load(Ordering::Relaxed),"retry_records_first_1000":retry_records.into_inner().map_err(|_| "oracle retry lock poisoned")?,"eligible_push_items":checked_items,"checked_at":anchor,"independent_model":"hash-set-reference-v1","limitations":if check_api{vec!["Temporal live histories and comment-thread semantics use separate acceptance suites"]}else{vec!["Offline candidate/count check; API paging and temporal histories are separate suites"]}});
    fs::write("/results/oracle.json", serde_json::to_vec_pretty(&result)?)?;
    println!("{result}");
    Ok(())
}

#[cfg(test)]
mod sample_tests {
    use super::*;
    #[test]
    fn deterministic_strata_and_absent_coverage() {
        let mut candidates: Vec<_> = (1..=64)
            .map(|i| SampleCandidate {
                id: Uuid::from_u128(i),
                categories: vec![
                    format!("owner{}", i % 4),
                    if i % 2 == 0 { "degree0" } else { "degree1-50" }.into(),
                ],
            })
            .collect();
        for (i, category) in [
            "follows-PUSH-recent",
            "follows-PULL-recent",
            "blocked-followed-author-recent",
            "liked-eligible-feed-post",
            "forced-PULL-author",
            "forced-PUSH-author",
        ]
        .iter()
        .enumerate()
        {
            candidates[i].categories.push((*category).into());
        }
        let (selected, manifest) = select_sample(&candidates, 16, 42).unwrap();
        let mut reverse = candidates.clone();
        reverse.reverse();
        let (again, same) = select_sample(&reverse, 16, 42).unwrap();
        assert_eq!(selected, again);
        assert_eq!(manifest, same);
        assert_eq!(selected.len(), 16);
        for category in [
            "owner0",
            "owner1",
            "owner2",
            "owner3",
            "degree0",
            "degree1-50",
        ] {
            assert!(manifest["selected_by_category"][category].as_u64().unwrap() > 0);
        }
        for category in [
            "follows-PUSH-recent",
            "follows-PULL-recent",
            "blocked-followed-author-recent",
            "liked-eligible-feed-post",
            "forced-PULL-author",
            "forced-PUSH-author",
        ] {
            assert!(manifest["selected_by_category"][category].as_u64().unwrap() > 0);
        }
        assert!(
            manifest["absent_categories"]
                .as_array()
                .unwrap()
                .contains(&json!("degree501-5000"))
        );
        assert_ne!(selected, select_sample(&candidates, 16, 43).unwrap().0);
        assert!(select_sample(&[], 128, 42).is_err());
        assert!(select_sample(&candidates, 0, 42).is_err());
        assert!(select_sample(&candidates, 1, 42).is_err());
    }
}
