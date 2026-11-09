//! Successful histories replay into a plain reference model using returned versions.
//! This module never calls serving mutation/fanout functions.
use super::fixture::{comment_rows, generate};
use crate::common::{AnyError, Config};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs,
    io::{BufRead, BufReader},
};
use uuid::Uuid;
fn uuid(v: &Value, k: &str) -> Result<Uuid, AnyError> {
    Ok(v[k]
        .as_str()
        .ok_or_else(|| format!("history {k} missing"))?
        .parse()?)
}
fn apply<K: std::hash::Hash + Eq>(
    m: &mut HashMap<K, (bool, i64)>,
    k: K,
    state: bool,
    version: i64,
) {
    if m.get(&k).is_none_or(|(_, old)| version > *old) {
        m.insert(k, (state, version));
    }
}
pub fn verify(fixture_path: &str, history_path: &str) -> Result<Value, AnyError> {
    let manifest: Value = serde_json::from_slice(&fs::read(fixture_path)?)?;
    let name = manifest["fixture"].as_str().ok_or("fixture name")?;
    let anchor = manifest["anchor"]
        .as_str()
        .ok_or("fixture anchor")?
        .parse()?;
    let f = generate(name, anchor)?;
    let mut follows = HashMap::new();
    for (i, edges) in f.graph.iter().enumerate() {
        for a in edges {
            follows.insert((f.users[i], f.users[*a]), (true, 1));
        }
    }
    let mut likes = HashMap::new();
    for (v, p) in &f.likes {
        let post = &f.posts[*p];
        likes.insert((f.users[*v], f.users[post.author], post.id), (true, 1));
    }
    let mut blocks = HashMap::new();
    for (a, b) in &f.blocks {
        let (lo, hi) = if f.users[*a] < f.users[*b] {
            (f.users[*a], f.users[*b])
        } else {
            (f.users[*b], f.users[*a])
        };
        blocks.insert((lo, hi), (true, 1));
        blocks.insert((hi, lo), (false, 1));
    }
    let mut posts: HashMap<(Uuid, Uuid), (String, bool, i64)> = f
        .posts
        .iter()
        .map(|p| ((f.users[p.author], p.id), (p.body.clone(), true, 1)))
        .collect();
    let mut comments = HashMap::new();
    for rows in comment_rows(&f).0 {
        for row in rows {
            let fields: Vec<_> = row.trim_end().split('\t').collect();
            let root: Uuid = fields[0].parse()?;
            let id: Uuid = fields[1].parse()?;
            comments.insert(
                (root, id),
                (fields[4].parse::<Uuid>()?, fields[8].to_owned(), true),
            );
        }
    }
    let mut retries = HashMap::<(Uuid, String, String, Uuid), (Value, Value)>::new();
    let mut applied = 0usize;
    let mut failed = 0usize;
    for line in BufReader::new(fs::File::open(history_path)?).lines() {
        let observation: Value = serde_json::from_str(&line?)?;
        let status = observation["status"].as_u64().ok_or("history status")?;
        if !(200..300).contains(&status) {
            failed += 1;
            continue;
        }
        let response = &observation["response"];
        let wire = &response["_wire"];
        if wire.is_null() {
            if observation["request"]["op"].as_str().is_some_and(|op| {
                matches!(
                    op,
                    "post" | "like" | "follow" | "block" | "comment" | "delete"
                )
            }) {
                return Err("successful mutation history missing wire payload".into());
            }
            continue;
        }
        let actor = uuid(wire, "actor")?;
        let method = wire["method"].as_str().ok_or("history method")?;
        let path = wire["path"].as_str().ok_or("history path")?;
        if method == "GET" {
            continue;
        }
        let key = uuid(wire, "key")?;
        let body = &wire["body"];
        let mut result = response.clone();
        result
            .as_object_mut()
            .ok_or("response object")?
            .remove("_wire");
        result.as_object_mut().unwrap().remove("_intent_latency_ms");
        let request = (actor, method.into(), path.into(), key);
        if let Some((old_body, old_result)) = retries.get(&request) {
            if old_body != body || old_result != &result {
                return Err("same-key successful history changed payload or result".into());
            }
            continue;
        }
        retries.insert(request, (body.clone(), result));
        let p: Vec<_> = path.trim_matches('/').split('/').collect();
        match (method, p.as_slice()) {
            ("POST", ["posts"]) => {
                let a = uuid(response, "author_id")?;
                let id = uuid(response, "post_id")?;
                if a != actor {
                    return Err("post response actor mismatch".into());
                }
                if posts
                    .insert(
                        (a, id),
                        (body["body"].as_str().ok_or("post body")?.into(), true, 1),
                    )
                    .is_some()
                {
                    return Err("history repeated generated post ID".into());
                }
            }
            ("DELETE", ["posts", a, id]) => {
                let a: Uuid = a.parse()?;
                let id: Uuid = id.parse()?;
                let version = response["entity_version"]
                    .as_i64()
                    .ok_or("post delete version")?;
                let state = posts
                    .get_mut(&(a, id))
                    .ok_or("history deletes unknown post")?;
                if version > state.2 {
                    *state = (String::new(), false, version);
                }
            }
            ("PUT", ["posts", a, id, "like"]) => {
                apply(
                    &mut likes,
                    (actor, a.parse()?, id.parse()?),
                    response["active"].as_bool().ok_or("like active")?,
                    response["edge_version"].as_i64().ok_or("like version")?,
                );
            }
            ("PUT", ["me", "follows", target]) => {
                apply(
                    &mut follows,
                    (actor, target.parse()?),
                    response["active"].as_bool().ok_or("follow active")?,
                    response["edge_version"].as_i64().ok_or("follow version")?,
                );
            }
            ("PUT", ["me", "blocks", target]) => {
                apply(
                    &mut blocks,
                    (actor, target.parse()?),
                    response["active"].as_bool().ok_or("block active")?,
                    response["version"].as_i64().ok_or("block version")?,
                );
            }
            ("POST", ["posts", _, _, "comments"]) => {
                let root = uuid(response, "root_id")?;
                let id = uuid(response, "comment_id")?;
                comments.insert(
                    (root, id),
                    (
                        actor,
                        body["body"].as_str().ok_or("comment body")?.into(),
                        true,
                    ),
                );
            }
            ("DELETE", ["comments", root, id]) => {
                if let Some(c) = comments.get_mut(&(root.parse()?, id.parse()?)) {
                    c.1.clear();
                    c.2 = false;
                }
            }
            _ => {
                return Err(format!(
                    "history replay unsupported successful mutation {method} {path}"
                )
                .into());
            }
        }
        applied += 1;
    }
    let config = Config::from_env()?;
    let mut actual_follows = HashMap::new();
    let mut actual_likes = HashMap::new();
    let mut actual_blocks = HashMap::new();
    let mut actual_posts = HashMap::new();
    let mut actual_comments = HashMap::new();
    for n in 0..4 {
        let mut db = config.shard(n)?;
        for row in db.query(
            "SELECT follower_id,followee_id,active,edge_version FROM follows",
            &[],
        )? {
            actual_follows.insert(
                (row.get::<_, Uuid>(0), row.get::<_, Uuid>(1)),
                (row.get::<_, bool>(2), row.get::<_, i64>(3)),
            );
        }
        for row in db.query(
            "SELECT user_id,post_author_id,post_id,active,edge_version FROM likes",
            &[],
        )? {
            actual_likes.insert(
                (
                    row.get::<_, Uuid>(0),
                    row.get::<_, Uuid>(1),
                    row.get::<_, Uuid>(2),
                ),
                (row.get::<_, bool>(3), row.get::<_, i64>(4)),
            );
        }
        for row in db.query(
            "SELECT lo_id,hi_id,lo_blocks_hi,hi_blocks_lo,version FROM blocks",
            &[],
        )? {
            let lo: Uuid = row.get(0);
            let hi: Uuid = row.get(1);
            actual_blocks.insert((lo, hi), (row.get::<_, bool>(2), row.get::<_, i64>(4)));
            actual_blocks.insert((hi, lo), (row.get::<_, bool>(3), row.get::<_, i64>(4)));
        }
        for row in db.query(
            "SELECT author_id,post_id,body,state,entity_version FROM posts",
            &[],
        )? {
            actual_posts.insert(
                (row.get::<_, Uuid>(0), row.get::<_, Uuid>(1)),
                (
                    row.get::<_, String>(2),
                    row.get::<_, String>(3) == "LIVE",
                    row.get::<_, i64>(4),
                ),
            );
        }
        for row in db.query(
            "SELECT root_id,comment_id,author_id,body,state FROM comments",
            &[],
        )? {
            actual_comments.insert(
                (row.get::<_, Uuid>(0), row.get::<_, Uuid>(1)),
                (
                    row.get::<_, Uuid>(2),
                    row.get::<_, String>(3),
                    row.get::<_, String>(4) == "LIVE",
                ),
            );
        }
    }
    follows.retain(|key, (active, version)| {
        *active || *version != 1 || actual_follows.contains_key(key)
    });
    likes.retain(|key, (active, version)| {
        *active || *version != 1 || actual_likes.contains_key(key)
    });
    if follows != actual_follows {
        return Err("successful-history follow membership/version mismatch".into());
    }
    if likes != actual_likes {
        return Err("successful-history like membership/version mismatch".into());
    }
    if posts != actual_posts {
        return Err("successful-history post ID/body/state/version mismatch".into());
    }
    if comments != actual_comments {
        return Err("successful-history comment identity/body/state mismatch".into());
    }
    let mut pair_versions = HashMap::<(Uuid, Uuid), i64>::new();
    for ((a, b), (_, v)) in &blocks {
        let pair = ((*a).min(*b), (*a).max(*b));
        let old = pair_versions.entry(pair).or_default();
        *old = (*old).max(*v);
    }
    for ((a, b), (_, version)) in &actual_blocks {
        let pair = ((*a).min(*b), (*a).max(*b));
        if pair_versions.get(&pair).copied().unwrap_or(1) != *version {
            return Err("successful-history block pair version mismatch".into());
        }
    }
    for (k, (state, _)) in &blocks {
        if actual_blocks.get(k).map(|s| s.0) != Some(*state) {
            return Err("successful-history block direction mismatch".into());
        }
    }
    for (k, (state, _)) in &actual_blocks {
        if blocks.get(k).map(|s| s.0).unwrap_or(false) != *state {
            return Err("successful-history unexpected block".into());
        }
    }
    Ok(
        json!({"pass":true,"applied_unique_mutations":applied,"failed_attempts":failed,"fixture":fixture_path,"history":history_path,"model":"independent-version-replay-v1","limitations":["non-overlap live visibility assertions are a separate temporal history check"]}),
    )
}
#[derive(Clone)]
struct Transition {
    start: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
    active: bool,
    version: i64,
}
fn state_before(
    initial: bool,
    events: Option<&Vec<Transition>>,
    start: chrono::DateTime<chrono::Utc>,
) -> bool {
    events
        .into_iter()
        .flatten()
        .filter(|e| e.end < start)
        .max_by_key(|e| e.version)
        .map(|e| e.active)
        .unwrap_or(initial)
}
fn overlapping_activation(
    events: Option<&Vec<Transition>>,
    start: chrono::DateTime<chrono::Utc>,
    end: chrono::DateTime<chrono::Utc>,
    desired: bool,
) -> bool {
    events
        .into_iter()
        .flatten()
        .any(|e| e.active == desired && e.start < end && e.end >= start)
}
/// Only constrains completed-before-start effects; overlapping writes remain unordered.
pub fn verify_live(fixture_path: &str, history_path: &str) -> Result<Value, AnyError> {
    let manifest: Value = serde_json::from_slice(&fs::read(fixture_path)?)?;
    let f = generate(
        manifest["fixture"].as_str().ok_or("fixture")?,
        manifest["anchor"].as_str().ok_or("anchor")?.parse()?,
    )?;
    let initial_follows: std::collections::HashSet<(Uuid, Uuid)> = f
        .graph
        .iter()
        .enumerate()
        .flat_map(|(i, g)| {
            let users = &f.users;
            g.iter().map(move |a| (users[i], users[*a]))
        })
        .collect();
    let initial_blocks: std::collections::HashSet<(Uuid, Uuid)> = f
        .blocks
        .iter()
        .map(|(a, b)| {
            let a = f.users[*a];
            let b = f.users[*b];
            if a < b { (a, b) } else { (b, a) }
        })
        .collect();
    let mut follows = HashMap::<(Uuid, Uuid), Vec<Transition>>::new();
    let mut blocks = HashMap::<(Uuid, Uuid), Vec<Transition>>::new();
    let mut deletes = HashMap::<(Uuid, Uuid), Vec<Transition>>::new();
    let mut accounts = HashMap::<Uuid, Vec<Transition>>::new();
    for line in BufReader::new(fs::File::open(history_path)?).lines() {
        let o: Value = serde_json::from_str(&line?)?;
        if !o["status"]
            .as_u64()
            .is_some_and(|s| (200..300).contains(&s))
        {
            continue;
        }
        let wire = &o["response"]["_wire"];
        if wire.is_null() {
            continue;
        }
        let actor = uuid(wire, "actor")?;
        let method = wire["method"].as_str().unwrap_or("");
        let path = wire["path"].as_str().unwrap_or("");
        let p: Vec<_> = path.trim_matches('/').split('/').collect();
        let t = Transition {
            start: o["start_utc"].as_str().ok_or("start")?.parse()?,
            end: o["end_utc"].as_str().ok_or("end")?.parse()?,
            active: o["response"]["active"].as_bool().unwrap_or(false),
            version: o["response"]["edge_version"]
                .as_i64()
                .or_else(|| o["response"]["version"].as_i64())
                .or_else(|| o["response"]["entity_version"].as_i64())
                .unwrap_or(1),
        };
        match (method, p.as_slice()) {
            ("PUT", ["me", "follows", target]) => {
                follows.entry((actor, target.parse()?)).or_default().push(t)
            }
            ("PUT", ["me", "blocks", target]) => {
                blocks.entry((actor, target.parse()?)).or_default().push(t)
            }
            ("DELETE", ["posts", a, id]) => deletes
                .entry((a.parse()?, id.parse()?))
                .or_default()
                .push(t),
            ("DELETE", ["me"]) => accounts.entry(actor).or_default().push(t),
            _ => {}
        }
    }
    let mut pages = 0usize;
    let mut items = 0usize;
    for line in BufReader::new(fs::File::open(history_path)?).lines() {
        let o: Value = serde_json::from_str(&line?)?;
        if o["status"] != 200 {
            continue;
        }
        let wire = &o["response"]["_wire"];
        if wire["method"] != "GET"
            || !wire["path"]
                .as_str()
                .is_some_and(|p| p.starts_with("/feed"))
        {
            continue;
        }
        let actor = uuid(wire, "actor")?;
        let start: o_placeholder::Time = o["start_utc"].as_str().ok_or("start")?.parse()?;
        let end: o_placeholder::Time = o["end_utc"].as_str().ok_or("end")?.parse()?;
        for item in o["response"]["items"].as_array().ok_or("items")? {
            let a = uuid(item, "author_id")?;
            let p = uuid(item, "post_id")?;
            if deletes
                .get(&(a, p))
                .is_some_and(|v| v.iter().any(|t| t.end < start))
                || accounts
                    .get(&a)
                    .is_some_and(|v| v.iter().any(|t| t.end < start))
            {
                return Err(format!(
                    "live-history deleted content shown after non-overlap response {p}"
                )
                .into());
            }
            if a != actor {
                let edge = (actor, a);
                if !state_before(initial_follows.contains(&edge), follows.get(&edge), start)
                    && !overlapping_activation(follows.get(&edge), start, end, true)
                {
                    return Err(format!(
                        "live-history unfollowed author shown after non-overlap response {a}"
                    )
                    .into());
                }
                let lo = actor.min(a);
                let hi = actor.max(a);
                for direction in [(lo, hi), (hi, lo)] {
                    let seeded = direction.0 == lo && initial_blocks.contains(&(lo, hi));
                    if state_before(seeded, blocks.get(&direction), start)
                        && !overlapping_activation(blocks.get(&direction), start, end, false)
                    {
                        return Err(format!("live-history block violation pair={lo}/{hi}").into());
                    }
                }
            }
            items += 1;
        }
        pages += 1;
    }
    Ok(
        json!({"pass":true,"feed_pages":pages,"returned_items_checked":items,"ordering":"completed response before request start; overlapping calls not totally ordered"}),
    )
}
mod o_placeholder {
    pub type Time = chrono::DateTime<chrono::Utc>;
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn delayed_response_cannot_regress_membership() {
        let mut m = HashMap::new();
        apply(&mut m, "edge", true, 2);
        apply(&mut m, "edge", false, 4);
        apply(&mut m, "edge", true, 3);
        assert_eq!(m["edge"], (false, 4));
    }
    #[test]
    fn temporal_boundaries_do_not_total_order_overlaps() {
        let t: chrono::DateTime<chrono::Utc> = "1977-01-31T05:47:00Z".parse().unwrap();
        let e = vec![
            Transition {
                start: t,
                end: t + chrono::Duration::seconds(1),
                active: false,
                version: 2,
            },
            Transition {
                start: t + chrono::Duration::seconds(2),
                end: t + chrono::Duration::seconds(4),
                active: true,
                version: 3,
            },
        ];
        assert!(!state_before(
            true,
            Some(&e),
            t + chrono::Duration::seconds(3)
        ));
        assert!(overlapping_activation(
            Some(&e),
            t + chrono::Duration::seconds(3),
            t + chrono::Duration::seconds(5),
            true
        ));
        assert!(state_before(
            true,
            Some(&e),
            t + chrono::Duration::seconds(5)
        ));
    }
}
