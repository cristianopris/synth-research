//! Fault-scenario helper: a steady stream of keyed writes while the host injects a fault, then
//! recovery wait and verification of every key (spec 9.6).
use crate::common::*;
use parking_lot::Mutex;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

struct Entry {
    key: Uuid,
    user: Uuid,
    text: String,
    outcome: String,
    post_id: Option<Uuid>,
}

async fn engine_json(api: &Api, method: &str, path: &str) -> Option<serde_json::Value> {
    let r = api.http.request(method, &format!("{}{}", api.engine, path), None, Duration::from_secs(240)).await.ok()?;
    if r.0 != 200 {
        return None;
    }
    serde_json::from_slice(&r.1).ok()
}

pub async fn run(api: Api, seconds: f64, rate: f64, wait_s: u64) -> i32 {
    let api = Arc::new(api);
    let sample = match sample(&api, 8, 1).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("faultwrite: {e}");
            return 1;
        }
    };
    let authors: Vec<Uuid> = sample.users.iter().take(5).cloned().collect();
    let run_id = format!("fw{:x}", synth::now_ms());
    let entries: Arc<Mutex<Vec<Entry>>> = Arc::new(Mutex::new(Vec::new()));
    let start = Instant::now() + Duration::from_millis(300);
    let end = start + Duration::from_secs_f64(seconds);
    let interval = Duration::from_secs_f64(1.0 / rate);
    let timeline: Arc<Mutex<BTreeMap<u64, BTreeMap<String, u64>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let mut tasks = tokio::task::JoinSet::new();
    let mut i: u32 = 0;
    println!("faultwrite: {rate}/s keyed create_post for {seconds}s as {} authors; run id {run_id}", authors.len());
    loop {
        let t = start + interval * i;
        if t >= end {
            break;
        }
        tokio::time::sleep_until(t).await;
        let (api, entries, timeline) = (api.clone(), entries.clone(), timeline.clone());
        let user = authors[i as usize % authors.len()];
        let text = format!("{run_id}-{i}");
        let n = i;
        tasks.spawn(async move {
            let key = Api::new_key();
            let a = api.act_key(Some(user), "create_post", json!({"text": text, "media": null}), Some(key)).await;
            let sec = (Instant::now().saturating_duration_since(start)).as_secs();
            *timeline.lock().entry(sec).or_default().entry(a.outcome.clone()).or_default() += 1;
            let post_id = if a.ok() { Some(a.id("post_id")) } else { None };
            let _ = n;
            entries.lock().push(Entry { key, user, text, outcome: a.outcome, post_id });
        });
        i += 1;
        while tasks.try_join_next().is_some() {}
    }
    while tasks.join_next().await.is_some() {}

    println!("timeline (seconds from start of writes): outcomes of create_post");
    for (sec, m) in timeline.lock().iter() {
        let s: Vec<String> = m.iter().map(|(k, v)| format!("{k}={v}")).collect();
        println!("  t+{sec:>3}s  {}", s.join(" "));
    }

    // wait for recovery
    println!("waiting up to {wait_s}s for the driver to be ready, the database up and nothing unresolved");
    let deadline = Instant::now() + Duration::from_secs(wait_s);
    let mut rebuilt = false;
    loop {
        let ready = matches!(api.http.request("GET", &format!("{}/ready", api.driver), None, Duration::from_secs(3)).await, Ok((200, _)));
        let stats = engine_json(&api, "GET", "/admin/stats").await;
        let db_up = stats.as_ref().map(|s| s["db_up"] == json!(true)).unwrap_or(false);
        let unresolved = stats.as_ref().and_then(|s| s["unresolved"].as_u64());
        if ready && db_up {
            match unresolved {
                Some(0) => break,
                Some(n) if !rebuilt => {
                    println!("  {n} unresolved after recovery: POST /admin/rebuild");
                    rebuilt = true;
                    let _ = engine_json(&api, "POST", "/admin/rebuild").await;
                }
                _ => {}
            }
        }
        if Instant::now() > deadline {
            println!("FAIL recovery: ready={ready} db_up={db_up} unresolved={unresolved:?}");
            return 1;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    println!("recovered; verifying {} keys", entries.lock().len());

    // verify: same-key retries
    let list: Vec<(Uuid, Uuid, String, String, Option<Uuid>)> =
        entries.lock().iter().map(|e| (e.key, e.user, e.text.clone(), e.outcome.clone(), e.post_id)).collect();
    let mut fail = 0usize;
    let mut by_text: BTreeMap<String, Uuid> = BTreeMap::new();
    let (mut orig_ok, mut orig_other) = (0, 0);
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    for (key, user, text, outcome, post_id) in &list {
        let a = api.act_key(Some(*user), "create_post", json!({"text": text, "media": null}), Some(*key)).await;
        *counts.entry(format!("{outcome} -> retry {}", a.outcome)).or_default() += 1;
        if outcome == "ok" {
            orig_ok += 1;
            if !(a.ok() && Some(a.id("post_id")) == *post_id) {
                fail += 1;
                if fail <= 10 {
                    println!("FAIL acknowledged key {key}: retry gave {} {} (original post {post_id:?})", a.outcome, a.result);
                }
            }
        } else {
            orig_other += 1;
            if !a.ok() {
                fail += 1;
                if fail <= 10 {
                    println!("FAIL key {key} (first outcome {outcome}): retry gave {}", a.outcome);
                }
            }
        }
        if a.ok() {
            by_text.insert(text.clone(), a.id("post_id"));
        }
    }
    for (k, v) in &counts {
        println!("  {k}: {v}");
    }
    println!("{orig_ok} acknowledged, {orig_other} not acknowledged on first attempt");

    // verify: each text present exactly once on the authors' pages
    let mut seen: BTreeMap<String, u32> = BTreeMap::new();
    for &au in &authors {
        let mut cursor: Option<String> = None;
        for _ in 0..200 {
            let a = match &cursor {
                Some(c) => api.act(Some(au), "read_author_posts", json!({"author_id": au, "cursor": c})).await,
                None => api.act(Some(au), "read_author_posts", json!({"author_id": au})).await,
            };
            if !a.ok() {
                println!("FAIL read_author_posts: {}", a.outcome);
                fail += 1;
                break;
            }
            let posts = a.list("posts");
            let mut older = false;
            for p in &posts {
                if let Some(t) = p["text"].as_str() {
                    if t.starts_with(&run_id) {
                        *seen.entry(t.to_string()).or_default() += 1;
                    } else {
                        older = true;
                    }
                }
            }
            cursor = a.cursor();
            if cursor.is_none() || older {
                break;
            }
        }
    }
    let (mut missing, mut dup) = (0, 0);
    for (_, _, text, _, _) in &list {
        match seen.get(text).copied().unwrap_or(0) {
            0 => missing += 1,
            1 => {}
            _ => dup += 1,
        }
    }
    println!("posts present: {} of {}; missing {missing}, duplicated {dup}", seen.len(), list.len());
    if missing + dup > 0 {
        fail += missing + dup;
    }

    // rebuild equivalence
    match engine_json(&api, "POST", "/admin/rebuild?verify=1").await {
        Some(v) if v["equal"] == json!(true) => println!("rebuild-equivalence: equal"),
        other => {
            println!("FAIL rebuild-equivalence: {other:?}");
            fail += 1;
        }
    }
    println!("faultwrite: {}", if fail == 0 { "PASS" } else { "FAIL" });
    if fail == 0 { 0 } else { 1 }
}
