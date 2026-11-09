//! The export: stage 5's authoritative tables as the coordinator writes them for each run,
//! loaded into memory. Users and posts are interned to dense indexes in sorted-ID order.
use crate::util::{Res, copy_fields, parse_ts_ms, post_hash};
use serde_json::Value;
use std::{collections::HashMap, io::BufRead};
use uuid::Uuid;

pub struct User {
    pub id: Uuid,
    pub handle: String,
    pub display_name: String,
    pub active: bool,
    pub active_followees: usize,
}
pub struct Post {
    pub id: Uuid,
    pub author: u32,
    pub ts_ms: i64,
    pub live: bool,
    pub media: Option<String>,
    pub text: String,
    pub hash: u32,
}
#[allow(dead_code)] // the full row, as exported
pub struct Comment {
    pub root: Uuid,
    pub id: Uuid,
    pub post: u32,
    pub author: u32,
    pub parent: Option<Uuid>,
    pub depth: i16,
    pub text: String,
    pub live: bool,
    pub created_ms: i64,
}
#[allow(dead_code)] // the full row, as exported
pub struct RequestRow {
    pub actor: Uuid,
    pub operation: String,
    pub scope: String,
    pub key: Uuid,
    pub response: Value,
}
#[allow(dead_code)] // the full row, as exported
pub struct HandleRow {
    pub handle: String,
    pub user: Uuid,
    pub registration_key: Uuid,
    pub active: bool,
    pub response: Value,
}

#[allow(dead_code)]
pub struct Dataset {
    pub anchor_ms: i64,
    pub manifest: Value,
    pub users: Vec<User>,
    pub user_ix: HashMap<Uuid, u32>,
    pub handles: Vec<HandleRow>,
    /// (follower, followee, active)
    pub follows: Vec<(u32, u32, bool)>,
    pub posts: Vec<Post>,
    pub post_ix: HashMap<Uuid, u32>,
    /// (user, post, active)
    pub likes: Vec<(u32, u32, bool)>,
    /// (lo, hi, lo_blocks_hi, hi_blocks_lo), by user index with lo < hi by ID
    pub blocks: Vec<(u32, u32, bool, bool)>,
    pub comments: Vec<Comment>,
    pub requests: Vec<RequestRow>,
}

struct Table {
    cols: HashMap<String, usize>,
    rows: Vec<Vec<Option<String>>>,
}
impl Table {
    fn get<'a>(&self, row: &'a [Option<String>], col: &str) -> Option<&'a str> {
        row.get(*self.cols.get(col)?)?.as_deref()
    }
    fn req<'a>(&self, row: &'a [Option<String>], col: &str) -> Res<&'a str> {
        self.get(row, col).ok_or_else(|| format!("export column {col} missing or null").into())
    }
}

fn read_table(dir: &str, manifest: &Value, name: &str) -> Res<Table> {
    let cols: HashMap<String, usize> = manifest["tables"][name]["columns"]
        .as_array()
        .ok_or_else(|| format!("manifest lacks columns for {name}"))?
        .iter()
        .enumerate()
        .map(|(i, c)| (c["name"].as_str().unwrap_or_default().to_owned(), i))
        .collect();
    let file = std::fs::File::open(format!("{dir}/{name}.tsv"))?;
    let mut rows = vec![];
    for line in std::io::BufReader::with_capacity(1 << 20, file).lines() {
        let line = line?;
        if !line.is_empty() {
            rows.push(copy_fields(&line));
        }
    }
    Ok(Table { cols, rows })
}

fn b(s: &str) -> bool {
    s == "t" || s == "true"
}

pub fn load(dir: &str) -> Res<Dataset> {
    let manifest: Value = serde_json::from_slice(&std::fs::read(format!("{dir}/manifest.json"))?)?;
    let anchor_ms = manifest["anchor"].as_str().and_then(parse_ts_ms).ok_or("manifest anchor")?;
    let t = read_table(dir, &manifest, "users")?;
    let mut users = vec![];
    for r in &t.rows {
        users.push(User {
            id: t.req(r, "id")?.parse()?,
            handle: t.req(r, "handle")?.to_owned(),
            display_name: t.req(r, "display_name")?.to_owned(),
            active: t.req(r, "state")? == "ACTIVE",
            active_followees: t.req(r, "active_followees")?.parse()?,
        });
    }
    users.sort_by_key(|u| u.id);
    let user_ix: HashMap<Uuid, u32> = users.iter().enumerate().map(|(i, u)| (u.id, i as u32)).collect();
    let ux = |s: &str| -> Res<u32> {
        let id: Uuid = s.parse()?;
        user_ix.get(&id).copied().ok_or_else(|| format!("export references unknown user {id}").into())
    };

    let t = read_table(dir, &manifest, "posts")?;
    let mut posts = vec![];
    for r in &t.rows {
        let id: Uuid = t.req(r, "post_id")?.parse()?;
        let author_s = t.req(r, "author_id")?;
        let ts_ms = parse_ts_ms(t.req(r, "post_ts")?).ok_or("post_ts")?;
        let text = t.req(r, "body")?.to_owned();
        let media = t.get(r, "media_key").map(str::to_owned);
        let hash = post_hash(&id.to_string(), author_s, &text, media.as_deref(), ts_ms);
        posts.push(Post { id, author: ux(author_s)?, ts_ms, live: t.req(r, "state")? == "LIVE", media, text, hash });
    }
    posts.sort_by_key(|p| p.id);
    let post_ix: HashMap<Uuid, u32> = posts.iter().enumerate().map(|(i, p)| (p.id, i as u32)).collect();
    let px = |s: &str| -> Res<u32> {
        let id: Uuid = s.parse()?;
        post_ix.get(&id).copied().ok_or_else(|| format!("export references unknown post {id}").into())
    };

    let t = read_table(dir, &manifest, "follows")?;
    let mut follows = Vec::with_capacity(t.rows.len());
    for r in &t.rows {
        follows.push((ux(t.req(r, "follower_id")?)?, ux(t.req(r, "followee_id")?)?, b(t.req(r, "active")?)));
    }
    let t = read_table(dir, &manifest, "likes")?;
    let mut likes = Vec::with_capacity(t.rows.len());
    for r in &t.rows {
        likes.push((ux(t.req(r, "user_id")?)?, px(t.req(r, "post_id")?)?, b(t.req(r, "active")?)));
    }
    let t = read_table(dir, &manifest, "blocks")?;
    let mut blocks = vec![];
    for r in &t.rows {
        blocks.push((ux(t.req(r, "lo_id")?)?, ux(t.req(r, "hi_id")?)?, b(t.req(r, "lo_blocks_hi")?), b(t.req(r, "hi_blocks_lo")?)));
    }
    let t = read_table(dir, &manifest, "comments")?;
    let mut comments = vec![];
    for r in &t.rows {
        comments.push(Comment {
            root: t.req(r, "root_id")?.parse()?,
            id: t.req(r, "comment_id")?.parse()?,
            post: px(t.req(r, "post_id")?)?,
            author: ux(t.req(r, "author_id")?)?,
            parent: t.get(r, "parent_id").map(|s| s.parse()).transpose()?,
            depth: t.req(r, "depth")?.parse()?,
            text: t.req(r, "body")?.to_owned(),
            live: t.req(r, "state")? == "LIVE",
            created_ms: parse_ts_ms(t.req(r, "created_at")?).ok_or("comment created_at")?,
        });
    }
    let t = read_table(dir, &manifest, "request_results")?;
    let mut requests = vec![];
    for r in &t.rows {
        requests.push(RequestRow {
            actor: t.req(r, "actor_id")?.parse()?,
            operation: t.req(r, "operation")?.to_owned(),
            scope: t.req(r, "scope_key")?.to_owned(),
            key: t.req(r, "request_key")?.parse()?,
            response: serde_json::from_str(t.req(r, "response")?)?,
        });
    }
    let t = read_table(dir, &manifest, "handles")?;
    let mut handles = vec![];
    for r in &t.rows {
        handles.push(HandleRow {
            handle: t.req(r, "handle")?.to_owned(),
            user: t.req(r, "user_id")?.parse()?,
            registration_key: t.req(r, "registration_key")?.parse()?,
            active: t.req(r, "state")? == "ACTIVE",
            response: t.get(r, "response").map(serde_json::from_str).transpose()?.unwrap_or(Value::Null),
        });
    }
    Ok(Dataset { anchor_ms, manifest, users, user_ix, handles, follows, posts, post_ix, likes, blocks, comments, requests })
}

impl Dataset {
    /// Active followees per user, from the export.
    pub fn followees(&self) -> Vec<Vec<u32>> {
        let mut g = vec![vec![]; self.users.len()];
        for &(a, b, active) in &self.follows {
            if active {
                g[a as usize].push(b);
            }
        }
        g
    }
    pub fn follower_counts(&self) -> Vec<usize> {
        let mut c = vec![0; self.users.len()];
        for &(_, b, active) in &self.follows {
            if active {
                c[b as usize] += 1;
            }
        }
        c
    }
}
