//! Checker validation by fault injection: copies a history, plants known violations in
//! recorded reads (deleted or blocked content shown, wrong counts, reordering, gaps, ...),
//! and lists them, so a check run on the copy shows which planted faults it caught.
use crate::data::Dataset;
use crate::util::{Pcg64, Res, arg, author_hash};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, Write};
use uuid::Uuid;

fn uid(v: &Value) -> Option<Uuid> {
    v.as_str()?.parse().ok()
}
fn item(d: &Dataset, p: u32, likes: i64) -> Value {
    let pm = &d.posts[p as usize];
    let a = &d.users[pm.author as usize];
    json!([pm.id.to_string(), likes, 0, pm.hash, author_hash(&a.handle, &a.display_name)])
}

pub fn run(args: &[String]) -> Res<()> {
    let export = arg(args, "--export").unwrap_or("/export");
    let input = arg(args, "--history").ok_or("--history")?;
    let output = arg(args, "--out").ok_or("--out")?;
    let manifest = arg(args, "--manifest").ok_or("--manifest")?;
    let per_kind: usize = arg(args, "--per-kind").unwrap_or("25").parse()?;
    let d = crate::data::load(export)?;
    let mut entries: Vec<Value> = vec![];
    for line in std::io::BufReader::new(std::fs::File::open(input)?).lines() {
        let line = line?;
        if let Ok(v) = serde_json::from_str::<Value>(&line) {
            entries.push(v);
        }
    }
    let mut rng = Pcg64::new(7);
    // What the run changed, so planted faults are unambiguous.
    let mut like_touched: HashSet<Uuid> = HashSet::new();
    let mut liker_touched: HashSet<(Uuid, Uuid)> = HashSet::new();
    let mut follow_touched: HashSet<Uuid> = HashSet::new();
    let mut author_touched: HashSet<Uuid> = HashSet::new();
    let mut block_users: HashSet<Uuid> = HashSet::new();
    let mut deletes: Vec<(f64, Uuid, Uuid)> = vec![];
    let mut blocks: Vec<(f64, Uuid, Uuid)> = vec![];
    let mut unblocks: HashMap<(Uuid, Uuid), Vec<f64>> = HashMap::new();
    for h in &entries {
        let op = h["op"].as_str().unwrap_or("");
        let u = uid(&h["u"]);
        match op {
            "like" | "unlike" => {
                if let Some(p) = uid(&h["a"]["post"]["post_id"]) {
                    like_touched.insert(p);
                    if let Some(u) = u {
                        liker_touched.insert((u, p));
                    }
                }
            }
            "follow" | "unfollow" => {
                if let Some(u) = u {
                    follow_touched.insert(u);
                }
            }
            "delete_post" | "create_post" | "delete_account" | "change_display_name" => {
                if let Some(u) = u {
                    author_touched.insert(u);
                }
                if op == "delete_post" && h["o"] == "ok" {
                    if let (Some(a), Some(p)) = (uid(&h["a"]["post"]["author_id"]), uid(&h["a"]["post"]["post_id"])) {
                        deletes.push((h["e"].as_f64().unwrap_or(0.), a, p));
                    }
                }
            }
            "block" | "unblock" => {
                if let (Some(u), Some(t)) = (u, uid(&h["a"]["target"])) {
                    block_users.insert(u);
                    block_users.insert(t);
                    if op == "block" && h["o"] == "ok" {
                        blocks.push((h["e"].as_f64().unwrap_or(0.), u, t));
                    } else {
                        unblocks.entry((u, t)).or_default().push(h["s"].as_f64().unwrap_or(0.));
                    }
                }
            }
            _ => {}
        }
    }
    for &(lo, hi, lb, hb) in &d.blocks {
        if lb || hb {
            block_users.insert(d.users[lo as usize].id);
            block_users.insert(d.users[hi as usize].id);
        }
    }
    let mut like_count: HashMap<u32, i64> = HashMap::new();
    for &(_, p, a) in &d.likes {
        if a {
            *like_count.entry(p).or_default() += 1;
        }
    }
    let mut followees: HashMap<u32, HashSet<u32>> = HashMap::new();
    for &(a, b, active) in &d.follows {
        if active {
            followees.entry(a).or_default().insert(b);
        }
    }
    let mut by_author: HashMap<u32, Vec<u32>> = HashMap::new();
    for (i, p) in d.posts.iter().enumerate() {
        if p.live && d.users[p.author as usize].active {
            by_author.entry(p.author).or_default().push(i as u32);
        }
    }
    let mut by_ts: Vec<u32> = (0..d.posts.len() as u32).filter(|p| d.posts[*p as usize].live && d.users[d.posts[*p as usize].author as usize].active).collect();
    by_ts.sort_by_key(|p| d.posts[*p as usize].ts_ms);
    let clean_post = |p: u32| -> bool {
        let pm = &d.posts[p as usize];
        let a = d.users[pm.author as usize].id;
        pm.live && d.users[pm.author as usize].active && !like_touched.contains(&pm.id) && !author_touched.contains(&a) && !block_users.contains(&a)
    };
    let reads = |op: &str, kind: &str| -> Vec<usize> {
        entries.iter().enumerate().filter(|(_, h)| h["op"] == op && h["k"] == kind && h["o"] == "ok").map(|(i, _)| i).collect()
    };
    let mut planted: Vec<Value> = vec![];
    let mut used: HashSet<usize> = HashSet::new();
    let mut plant = |entries: &mut Vec<Value>, i: usize, kind: &str, expect: &[&str], h: Value, used: &mut HashSet<usize>| {
        used.insert(i);
        planted.push(json!({"i": entries[i]["i"], "kind": kind, "expect": expect}));
        entries[i] = h;
    };
    let mut posts_reads = reads("read_post", "trace");
    rng.shuffle(&mut posts_reads);
    let mut feed_reads: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(_, h)| h["op"] == "read_feed" && h["k"] == "trace" && h["o"] == "ok" && h["a"]["cursor"].is_null() && h["r"]["partial"] == false && h["r"]["incomplete"] == false && h["r"]["posts"].as_array().is_some_and(|v| v.len() == 50) && h["r"]["next_cursor"].is_string())
        .map(|(i, _)| i)
        .collect();
    rng.shuffle(&mut feed_reads);

    // 1. A deleted post shown after its deletion was acknowledged.
    let mut n = 0;
    for &(t, a, p) in &deletes {
        if n >= per_kind {
            break;
        }
        let Some(&pi) = d.post_ix.get(&p) else { continue };
        if let Some(&i) = posts_reads.iter().find(|&&i| !used.contains(&i) && entries[i]["s"].as_f64().unwrap_or(0.) > t + 50. && uid(&entries[i]["u"]).is_some_and(|v| v != a && !block_users.contains(&v))) {
            let mut h = entries[i].clone();
            h["a"]["post"] = json!({"author_id": a, "post_id": p});
            h["r"]["post"] = item(&d, pi, like_count.get(&pi).copied().unwrap_or(0));
            plant(&mut entries, i, "deleted_post_shown", &["deleted_post_shown"], h, &mut used);
            n += 1;
        }
    }
    // 2. A blocked author's post shown to the blocker after the block.
    let mut n = 0;
    for &(t, x, y) in &blocks {
        if n >= per_kind {
            break;
        }
        let Some(&yi) = d.user_ix.get(&y) else { continue };
        let Some(&p) = by_author.get(&yi).and_then(|v| v.iter().find(|p| !like_touched.contains(&d.posts[**p as usize].id))) else { continue };
        let lifted = unblocks.get(&(x, y)).cloned().unwrap_or_default();
        let found = entries.iter().enumerate().position(|(i, h)| {
            let s = h["s"].as_f64().unwrap_or(0.);
            !used.contains(&i) && h["op"] == "read_post" && h["o"] == "ok" && uid(&h["u"]) == Some(x) && s > t + 50. && !lifted.iter().any(|u| *u < h["e"].as_f64().unwrap_or(0.) && *u > t)
        });
        let i = match found {
            Some(i) => i,
            None => {
                // No read by the blocker afterwards: borrow any later read and make it theirs.
                match posts_reads.iter().find(|&&i| !used.contains(&i) && entries[i]["s"].as_f64().unwrap_or(0.) > t + 50. && !lifted.iter().any(|u| *u > t && *u < entries[i]["e"].as_f64().unwrap_or(0.))) {
                    Some(&i) => i,
                    None => continue,
                }
            }
        };
        let mut h = entries[i].clone();
        h["u"] = json!(x);
        h["a"]["post"] = json!({"author_id": y, "post_id": d.posts[p as usize].id});
        h["r"]["post"] = item(&d, p, like_count.get(&p).copied().unwrap_or(0));
        plant(&mut entries, i, "blocked_author_shown", &["blocked_author_shown"], h, &mut used);
        n += 1;
    }
    // 3-4. Like count off by one; viewer_liked flipped; 11. a visible post answered not found.
    let mut counts = (0, 0, 0);
    for &i in &posts_reads.clone() {
        if used.contains(&i) {
            continue;
        }
        let h = &entries[i];
        let Some(p) = uid(&h["a"]["post"]["post_id"]) else { continue };
        let Some(&pi) = d.post_ix.get(&p) else { continue };
        let Some(v) = uid(&h["u"]) else { continue };
        if !clean_post(pi) || liker_touched.contains(&(v, p)) || block_users.contains(&v) {
            continue;
        }
        let mut h = h.clone();
        if counts.0 < per_kind {
            let n = h["r"]["post"][1].as_i64().unwrap_or(0);
            h["r"]["post"][1] = json!(n + 1);
            plant(&mut entries, i, "like_count_off_by_one", &["like_count_out_of_range"], h, &mut used);
            counts.0 += 1;
        } else if counts.1 < per_kind {
            let l = h["r"]["post"][2].as_u64().unwrap_or(0);
            h["r"]["post"][2] = json!(1 - l);
            plant(&mut entries, i, "viewer_liked_flipped", &["viewer_liked_wrong"], h, &mut used);
            counts.1 += 1;
        } else if counts.2 < per_kind {
            h["o"] = json!("not_found");
            h["r"] = Value::Null;
            plant(&mut entries, i, "visible_post_answered_not_found", &["visible_post_not_found"], h, &mut used);
            counts.2 += 1;
        } else {
            break;
        }
    }
    // 5-10. Feed pages: swapped order, changed content, changed author name, a gap, an
    // unfollowed author's post inserted, a duplicate.
    let kinds = ["order_swapped", "content_changed", "author_name_changed", "post_removed", "unfollowed_author_inserted", "duplicate_in_page"];
    let mut done: HashMap<&str, usize> = HashMap::new();
    for &i in &feed_reads.clone() {
        if used.contains(&i) {
            continue;
        }
        let Some(kind) = kinds.iter().find(|k| done.get(**k).copied().unwrap_or(0) < per_kind) else { break };
        let h = &entries[i];
        let Some(v) = uid(&h["u"]).and_then(|u| d.user_ix.get(&u).copied()) else { continue };
        if follow_touched.contains(&d.users[v as usize].id) || block_users.contains(&d.users[v as usize].id) {
            continue;
        }
        let list = h["r"]["posts"].as_array().cloned().unwrap_or_default();
        let ids: Vec<Option<u32>> = list.iter().map(|x| uid(&x[0]).and_then(|p| d.post_ix.get(&p).copied())).collect();
        let exported = |k: usize| ids[k].is_some_and(|p| clean_post(p) && followees.get(&v).is_some_and(|f| f.contains(&d.posts[p as usize].author)));
        let mut h = h.clone();
        let mut list = list;
        let expect: &[&str] = match *kind {
            "order_swapped" => {
                if !(exported(10) && exported(11)) || d.posts[ids[10].unwrap() as usize].ts_ms == d.posts[ids[11].unwrap() as usize].ts_ms {
                    continue;
                }
                list.swap(10, 11);
                &["order_violation"]
            }
            "content_changed" => {
                if !exported(10) {
                    continue;
                }
                list[10][3] = json!(list[10][3].as_u64().unwrap_or(0) ^ 1);
                &["content_mismatch"]
            }
            "author_name_changed" => {
                if !exported(10) {
                    continue;
                }
                list[10][4] = json!(list[10][4].as_u64().unwrap_or(0) ^ 1);
                &["author_name_wrong"]
            }
            "post_removed" => {
                if !exported(10) {
                    continue;
                }
                list.remove(10);
                &["post_missing_from_feed"]
            }
            "unfollowed_author_inserted" => {
                let (Some(a), Some(b)) = (ids[10], ids[11]) else { continue };
                let (hi, lo) = (d.posts[a as usize].ts_ms, d.posts[b as usize].ts_ms);
                let start = by_ts.partition_point(|p| d.posts[*p as usize].ts_ms <= lo);
                let end = by_ts.partition_point(|p| d.posts[*p as usize].ts_ms < hi);
                let f = followees.get(&v);
                let Some(&p) = by_ts[start..end].iter().find(|p| {
                    let pm = &d.posts[**p as usize];
                    pm.author != v && !f.is_some_and(|f| f.contains(&pm.author)) && clean_post(**p)
                }) else {
                    continue;
                };
                list.insert(11, item(&d, p, like_count.get(&p).copied().unwrap_or(0)));
                list.pop();
                &["unfollowed_author_in_feed"]
            }
            "duplicate_in_page" => {
                if !exported(10) {
                    continue;
                }
                let x = list[10].clone();
                list.insert(11, x);
                list.pop();
                &["duplicate_in_session", "order_violation"]
            }
            _ => continue,
        };
        h["r"]["posts"] = Value::Array(list);
        plant(&mut entries, i, kind, expect, h, &mut used);
        *done.entry(kind).or_default() += 1;
    }
    let mut w = std::io::BufWriter::new(std::fs::File::create(output)?);
    for h in &entries {
        writeln!(w, "{h}")?;
    }
    w.flush()?;
    std::fs::write(manifest, serde_json::to_vec_pretty(&planted)?)?;
    println!("mutate: planted {} faults", planted.len());
    Ok(())
}
