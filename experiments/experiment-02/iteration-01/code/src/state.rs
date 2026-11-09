//! The complete in-memory state: a pure function of the PostgreSQL tables
//! (IMPLEMENTATION-SPEC.md section 5.2). Owner: Coder 1.
//!
//! Dense indices are assigned in load order and never reused. UUIDs compare as 128-bit
//! big-endian integers (`Uuid`'s derived `Ord`), the same order as PostgreSQL's.
//! Every `apply_*` is idempotent and version-ordered: a row whose version is not newer than
//! the stored one is ignored; an unknown row is inserted.
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use uuid::Uuid;

pub type Uid = u32;
pub type Pid = u32;
pub type Cid = u32;

#[derive(Debug, Clone)]
pub struct User {
    pub id: Uuid,
    pub handle: Box<str>,
    pub display_name: Box<str>,
    pub active: bool,
    pub version: u64,
    pub created_at: i64,
    pub deleted_at: Option<i64>,
}
#[derive(Debug, Clone, Copy)]
pub struct Edge {
    pub active: bool,
    pub version: u64,
    pub updated_at: i64,
}
#[derive(Debug, Clone)]
pub struct Post {
    pub id: Uuid,
    pub author: Uid,
    pub ts_ms: i64,
    pub body: Box<str>,
    pub media: Option<Box<str>>,
    pub live: bool,
    pub version: u64,
    pub deleted_at: Option<i64>,
    pub like_count: u32,
}
#[derive(Debug, Clone, Copy)]
pub struct Like {
    pub active: bool,
    pub version: u64,
    pub updated_at: i64,
}
#[derive(Debug, Clone, Copy)]
pub struct Block {
    pub lo_blocks_hi: bool,
    pub hi_blocks_lo: bool,
    pub version: u64,
    pub updated_at: i64,
}
#[derive(Debug, Clone)]
pub struct Comment {
    pub id: Uuid,
    pub root: Cid,
    pub post: Pid,
    pub author: Uid,
    pub parent: Option<Cid>,
    pub depth: u8,
    pub body: Box<str>,
    pub live: bool,
    pub version: u64,
    pub created_at: i64,
    /// Direct replies, sorted ascending by comment uuid (oldest first).
    pub children: Vec<Cid>,
}
/// A recorded request outcome (only `ok` outcomes are ever recorded).
#[derive(Debug, Clone)]
pub struct Stored {
    pub action: Box<str>,
    /// SHA-256 of the canonical `{"action","args"}`; `None` for migrated rows (not checked).
    pub hash: Option<[u8; 32]>,
    pub outcome: Box<str>,
    /// The `result` object as JSON text.
    pub result: Box<str>,
    pub created_at: i64,
}
#[derive(Debug, Default, Clone, Copy)]
pub struct Counts {
    pub users: u64,
    pub handles: u64,
    pub follows: u64,
    pub posts: u64,
    pub likes: u64,
    pub blocks: u64,
    pub comments: u64,
    pub requests: u64,
}

#[derive(Default)]
pub struct State {
    pub users: Vec<User>,
    pub user_by_id: HashMap<Uuid, Uid>,
    /// Every handle row, including deleted users' and reserved handles.
    pub user_by_handle: HashMap<Box<str>, Uid>,
    /// Every follow row (active or not).
    pub edges: HashMap<(Uid, Uid), Edge>,
    /// Per user: active followees, sorted by the followee's uuid.
    pub following: Vec<Vec<Uid>>,
    pub posts: Vec<Post>,
    pub post_by_id: HashMap<Uuid, Pid>,
    /// Per user: all posts (live or not), sorted ascending by post uuid.
    pub posts_by_author: Vec<Vec<Pid>>,
    /// Every like row (active or not).
    pub likes: HashMap<(Uid, Pid), Like>,
    /// Per user: active likes, sorted by post uuid.
    pub liked: Vec<Vec<Pid>>,
    /// Key (lo, hi) by uuid order.
    pub blocks: HashMap<(Uid, Uid), Block>,
    /// Per user: users blocked in either direction, sorted by uuid.
    pub blocked_peers: Vec<Vec<Uid>>,
    pub comments: Vec<Comment>,
    pub comment_by_id: HashMap<Uuid, Cid>,
    /// Per post: top-level comments sorted ascending by uuid.
    pub top_comments: HashMap<Pid, Vec<Cid>>,
    pub requests: HashMap<(Uuid, Uuid), Stored>,
    pub counts: Counts,
    /// Every taken handle (users' and reserved ones) with the user id its handle row names.
    pub taken_handles: HashMap<Box<str>, Uuid>,
    /// Rows ignored because they referenced something unknown.
    pub skipped: u64,
    /// True while a bulk load is in progress: derived vectors are built unsorted and
    /// sorted once by `finish_load`.
    pub loading: bool,
}

/// Insert `item` (whose sort key is `key`) into a vector sorted by `keyf`; no-op if present.
fn sorted_insert(v: &mut Vec<u32>, item: u32, key: Uuid, keyf: impl Fn(u32) -> Uuid) {
    if let Err(p) = v.binary_search_by(|&x| keyf(x).cmp(&key)) {
        v.insert(p, item);
    }
}
fn sorted_remove(v: &mut Vec<u32>, key: Uuid, keyf: impl Fn(u32) -> Uuid) {
    if let Ok(p) = v.binary_search_by(|&x| keyf(x).cmp(&key)) {
        v.remove(p);
    }
}

struct H(Sha256);
impl H {
    fn u8(&mut self, v: u8) {
        self.0.update([v]);
    }
    fn bool(&mut self, v: bool) {
        self.u8(v as u8);
    }
    fn i64(&mut self, v: i64) {
        self.0.update(v.to_be_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.update(v.to_be_bytes());
    }
    fn uuid(&mut self, v: Uuid) {
        self.0.update(v.as_bytes());
    }
    fn str(&mut self, v: &str) {
        self.u64(v.len() as u64);
        self.0.update(v.as_bytes());
    }
    fn opt_i64(&mut self, v: Option<i64>) {
        match v {
            Some(x) => {
                self.u8(1);
                self.i64(x)
            }
            None => self.u8(0),
        }
    }
    fn opt_str(&mut self, v: Option<&str>) {
        match v {
            Some(x) => {
                self.u8(1);
                self.str(x)
            }
            None => self.u8(0),
        }
    }
    fn opt_uuid(&mut self, v: Option<Uuid>) {
        match v {
            Some(x) => {
                self.u8(1);
                self.uuid(x)
            }
            None => self.u8(0),
        }
    }
    fn coll(&mut self, name: &str, count: usize) {
        self.str(name);
        self.u64(count as u64);
    }
}

impl State {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn uid(&self, id: Uuid) -> Option<Uid> {
        self.user_by_id.get(&id).copied()
    }
    pub fn pid(&self, id: Uuid) -> Option<Pid> {
        self.post_by_id.get(&id).copied()
    }
    pub fn cid(&self, id: Uuid) -> Option<Cid> {
        self.comment_by_id.get(&id).copied()
    }
    /// Whether a handle is taken (by a user, a deleted user, or a reserved handle row).
    pub fn handle_taken(&self, handle: &str) -> bool {
        self.taken_handles.contains_key(handle)
    }
    /// Whether `a` and `b` block each other in either direction.
    pub fn blocked_either(&self, a: Uid, b: Uid) -> bool {
        let key = self.users[b as usize].id;
        self.blocked_peers[a as usize].binary_search_by(|&x| self.users[x as usize].id.cmp(&key)).is_ok()
    }
    /// A post is visible to `viewer`: viewer active, author active, post live, no block.
    pub fn visible(&self, viewer: Uid, post: Pid) -> bool {
        let p = &self.posts[post as usize];
        if !self.users[viewer as usize].active || !p.live || !self.users[p.author as usize].active {
            return false;
        }
        p.author == viewer || !self.blocked_either(viewer, p.author)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn apply_user(
        &mut self,
        id: Uuid,
        handle: &str,
        display_name: &str,
        active: bool,
        version: u64,
        created_at: i64,
        deleted_at: Option<i64>,
    ) -> Uid {
        if let Some(&uid) = self.user_by_id.get(&id) {
            let u = &mut self.users[uid as usize];
            if version > u.version {
                u.display_name = display_name.into();
                u.active = active;
                u.version = version;
                u.deleted_at = deleted_at;
            }
            return uid;
        }
        let uid = self.users.len() as Uid;
        self.users.push(User {
            id,
            handle: handle.into(),
            display_name: display_name.into(),
            active,
            version,
            created_at,
            deleted_at,
        });
        self.following.push(Vec::new());
        self.liked.push(Vec::new());
        self.blocked_peers.push(Vec::new());
        self.posts_by_author.push(Vec::new());
        self.user_by_id.insert(id, uid);
        self.user_by_handle.insert(handle.into(), uid);
        if self.taken_handles.insert(handle.into(), id).is_none() {
            self.counts.handles += 1;
        }
        self.counts.users += 1;
        uid
    }
    /// A handle row (taken handle); the user may be unknown (reserved handle).
    pub fn apply_handle(&mut self, handle: &str, user_id: Uuid) {
        if self.taken_handles.insert(handle.into(), user_id).is_none() {
            self.counts.handles += 1;
        }
        if let Some(&uid) = self.user_by_id.get(&user_id) {
            self.user_by_handle.entry(handle.into()).or_insert(uid);
        }
    }
    pub fn apply_edge(&mut self, follower: Uuid, followee: Uuid, active: bool, version: u64, updated_at: i64) {
        let (Some(f), Some(t)) = (self.uid(follower), self.uid(followee)) else {
            self.skipped += 1;
            return;
        };
        let was = match self.edges.get_mut(&(f, t)) {
            Some(e) => {
                if version <= e.version {
                    return;
                }
                let was = e.active;
                *e = Edge { active, version, updated_at };
                was
            }
            None => {
                self.edges.insert((f, t), Edge { active, version, updated_at });
                self.counts.follows += 1;
                false
            }
        };
        let users = &self.users;
        let v = &mut self.following[f as usize];
        if self.loading {
            if active {
                v.push(t);
            }
        } else if active && !was {
            sorted_insert(v, t, followee, |x| users[x as usize].id);
        } else if !active && was {
            sorted_remove(v, followee, |x| users[x as usize].id);
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn apply_post(
        &mut self,
        author: Uuid,
        id: Uuid,
        ts_ms: i64,
        body: &str,
        media: Option<&str>,
        live: bool,
        version: u64,
        deleted_at: Option<i64>,
    ) {
        if let Some(&pid) = self.post_by_id.get(&id) {
            let p = &mut self.posts[pid as usize];
            if version > p.version {
                p.live = live;
                p.body = body.into();
                p.media = media.map(Into::into);
                p.version = version;
                p.deleted_at = deleted_at;
            }
            return;
        }
        let Some(a) = self.uid(author) else {
            self.skipped += 1;
            return;
        };
        let pid = self.posts.len() as Pid;
        self.posts.push(Post {
            id,
            author: a,
            ts_ms,
            body: body.into(),
            media: media.map(Into::into),
            live,
            version,
            deleted_at,
            like_count: 0,
        });
        self.post_by_id.insert(id, pid);
        self.counts.posts += 1;
        let posts = &self.posts;
        let v = &mut self.posts_by_author[a as usize];
        if self.loading || v.last().is_none_or(|&l| posts[l as usize].id < id) {
            v.push(pid);
        } else {
            sorted_insert(v, pid, id, |x| posts[x as usize].id);
        }
    }
    pub fn apply_like(&mut self, user: Uuid, author: Uuid, post: Uuid, active: bool, version: u64, updated_at: i64) {
        let _ = author;
        let (Some(u), Some(p)) = (self.uid(user), self.pid(post)) else {
            self.skipped += 1;
            return;
        };
        let was = match self.likes.get_mut(&(u, p)) {
            Some(l) => {
                if version <= l.version {
                    return;
                }
                let was = l.active;
                *l = Like { active, version, updated_at };
                was
            }
            None => {
                self.likes.insert((u, p), Like { active, version, updated_at });
                self.counts.likes += 1;
                false
            }
        };
        if active == was {
            return;
        }
        let posts = &mut self.posts;
        if active {
            posts[p as usize].like_count += 1;
        } else {
            posts[p as usize].like_count = posts[p as usize].like_count.saturating_sub(1);
        }
        let v = &mut self.liked[u as usize];
        if self.loading {
            // finish_load drops entries whose like is inactive and sorts/dedups.
            if active {
                v.push(p);
            }
        } else if active {
            sorted_insert(v, p, post, |x| posts[x as usize].id);
        } else {
            sorted_remove(v, post, |x| posts[x as usize].id);
        }
    }
    pub fn apply_block(&mut self, lo: Uuid, hi: Uuid, lo_blocks_hi: bool, hi_blocks_lo: bool, version: u64, updated_at: i64) {
        let (lo, hi, lo_blocks_hi, hi_blocks_lo) =
            if lo <= hi { (lo, hi, lo_blocks_hi, hi_blocks_lo) } else { (hi, lo, hi_blocks_lo, lo_blocks_hi) };
        let (Some(a), Some(b)) = (self.uid(lo), self.uid(hi)) else {
            self.skipped += 1;
            return;
        };
        match self.blocks.get_mut(&(a, b)) {
            Some(x) => {
                if version <= x.version {
                    return;
                }
                *x = Block { lo_blocks_hi, hi_blocks_lo, version, updated_at };
            }
            None => {
                self.blocks.insert((a, b), Block { lo_blocks_hi, hi_blocks_lo, version, updated_at });
                self.counts.blocks += 1;
            }
        }
        let blocked = lo_blocks_hi || hi_blocks_lo;
        let users = &self.users;
        for (x, y, yid) in [(a, b, hi), (b, a, lo)] {
            let v = &mut self.blocked_peers[x as usize];
            if self.loading {
                if blocked {
                    v.push(y);
                }
            } else if blocked {
                sorted_insert(v, y, yid, |i| users[i as usize].id);
            } else {
                sorted_remove(v, yid, |i| users[i as usize].id);
            }
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn apply_comment(
        &mut self,
        root: Uuid,
        id: Uuid,
        post_author: Uuid,
        post: Uuid,
        author: Uuid,
        parent: Option<Uuid>,
        depth: u8,
        body: &str,
        live: bool,
        version: u64,
        created_at: i64,
    ) {
        let _ = post_author;
        if let Some(&cid) = self.comment_by_id.get(&id) {
            let c = &mut self.comments[cid as usize];
            if version > c.version {
                c.live = live;
                c.body = body.into();
                c.version = version;
            }
            return;
        }
        let (Some(p), Some(a)) = (self.pid(post), self.uid(author)) else {
            self.skipped += 1;
            return;
        };
        let cid = self.comments.len() as Cid;
        let (root_cid, parent_cid) = match parent {
            None => (cid, None),
            Some(pu) => match (self.cid(pu), if root == id { Some(cid) } else { self.cid(root) }) {
                (Some(pc), Some(rc)) => (rc, Some(pc)),
                _ => {
                    self.skipped += 1;
                    return;
                }
            },
        };
        self.comments.push(Comment {
            id,
            root: root_cid,
            post: p,
            author: a,
            parent: parent_cid,
            depth,
            body: body.into(),
            live,
            version,
            created_at,
            children: Vec::new(),
        });
        self.comment_by_id.insert(id, cid);
        self.counts.comments += 1;
        let loading = self.loading;
        match parent_cid {
            Some(pc) => {
                let mut ch = std::mem::take(&mut self.comments[pc as usize].children);
                if loading {
                    ch.push(cid);
                } else {
                    sorted_insert(&mut ch, cid, id, |x| self.comments[x as usize].id);
                }
                self.comments[pc as usize].children = ch;
            }
            None => {
                let mut v = self.top_comments.remove(&p).unwrap_or_default();
                if loading {
                    v.push(cid);
                } else {
                    sorted_insert(&mut v, cid, id, |x| self.comments[x as usize].id);
                }
                self.top_comments.insert(p, v);
            }
        }
    }
    pub fn apply_request(&mut self, actor: Uuid, key: Uuid, stored: Stored) {
        if let std::collections::hash_map::Entry::Vacant(e) = self.requests.entry((actor, key)) {
            e.insert(stored);
            self.counts.requests += 1;
        }
    }
    /// Sort every derived vector after a bulk load and clear `loading`.
    pub fn finish_load(&mut self) {
        let users = &self.users;
        let posts = &self.posts;
        let edges = &self.edges;
        let likes = &self.likes;
        let blocks = &self.blocks;
        for (u, v) in self.following.iter_mut().enumerate() {
            v.retain(|&t| edges.get(&(u as Uid, t)).is_some_and(|e| e.active));
            v.sort_unstable_by_key(|&x| users[x as usize].id);
            v.dedup();
        }
        for (u, v) in self.liked.iter_mut().enumerate() {
            v.retain(|&p| likes.get(&(u as Uid, p)).is_some_and(|l| l.active));
            v.sort_unstable_by_key(|&x| posts[x as usize].id);
            v.dedup();
        }
        for (u, v) in self.blocked_peers.iter_mut().enumerate() {
            let u = u as Uid;
            v.retain(|&o| {
                let (lo, hi) = if users[u as usize].id <= users[o as usize].id { (u, o) } else { (o, u) };
                blocks.get(&(lo, hi)).is_some_and(|b| b.lo_blocks_hi || b.hi_blocks_lo)
            });
            v.sort_unstable_by_key(|&x| users[x as usize].id);
            v.dedup();
        }
        for v in self.posts_by_author.iter_mut() {
            v.sort_unstable_by_key(|&x| posts[x as usize].id);
            v.dedup();
        }
        for v in self.top_comments.values_mut() {
            v.sort_unstable_by_key(|&x| self.comments[x as usize].id);
            v.dedup();
        }
        for i in 0..self.comments.len() {
            if self.comments[i].children.is_empty() {
                continue;
            }
            let mut ch = std::mem::take(&mut self.comments[i].children);
            ch.sort_unstable_by_key(|&x| self.comments[x as usize].id);
            ch.dedup();
            self.comments[i].children = ch;
        }
        self.loading = false;
    }
    /// SHA-256 over every loaded field in canonical order (spec 5.2). Independent of dense
    /// index assignment and of apply order.
    pub fn canonical_hash(&self) -> [u8; 32] {
        let mut h = H(Sha256::new());
        let id_sorted = |n: usize, key: &dyn Fn(usize) -> Uuid| -> Vec<usize> {
            let mut v: Vec<usize> = (0..n).collect();
            v.sort_unstable_by_key(|&i| key(i));
            v
        };
        let uids = |v: &[u32]| v.iter().map(|&x| self.users[x as usize].id).collect::<Vec<_>>();

        // users, with their derived per-user vectors
        let order = id_sorted(self.users.len(), &|i| self.users[i].id);
        h.coll("users", order.len());
        for &i in &order {
            let u = &self.users[i];
            h.uuid(u.id);
            h.str(&u.handle);
            h.str(&u.display_name);
            h.bool(u.active);
            h.u64(u.version);
            h.i64(u.created_at);
            h.opt_i64(u.deleted_at);
            for (name, v) in [("following", uids(&self.following[i])), ("blocked_peers", uids(&self.blocked_peers[i]))] {
                h.coll(name, v.len());
                v.into_iter().for_each(|x| h.uuid(x));
            }
            h.coll("liked", self.liked[i].len());
            for &p in &self.liked[i] {
                h.uuid(self.posts[p as usize].id);
            }
            h.coll("posts_by_author", self.posts_by_author[i].len());
            for &p in &self.posts_by_author[i] {
                h.uuid(self.posts[p as usize].id);
            }
        }
        // handles
        let mut hs: Vec<(&Box<str>, &Uuid)> = self.taken_handles.iter().collect();
        hs.sort_unstable();
        h.coll("handles", hs.len());
        for (k, v) in hs {
            h.str(k);
            h.uuid(*v);
            h.opt_uuid(self.user_by_handle.get(k).map(|&u| self.users[u as usize].id));
        }
        // follows
        let mut es: Vec<(Uuid, Uuid, Edge)> =
            self.edges.iter().map(|(&(a, b), &e)| (self.users[a as usize].id, self.users[b as usize].id, e)).collect();
        es.sort_unstable_by_key(|x| (x.0, x.1));
        h.coll("follows", es.len());
        for (a, b, e) in es {
            h.uuid(a);
            h.uuid(b);
            h.bool(e.active);
            h.u64(e.version);
            h.i64(e.updated_at);
        }
        // posts
        let order = id_sorted(self.posts.len(), &|i| self.posts[i].id);
        h.coll("posts", order.len());
        for i in order {
            let p = &self.posts[i];
            h.uuid(self.users[p.author as usize].id);
            h.uuid(p.id);
            h.i64(p.ts_ms);
            h.str(&p.body);
            h.opt_str(p.media.as_deref());
            h.bool(p.live);
            h.u64(p.version);
            h.opt_i64(p.deleted_at);
            h.u64(p.like_count as u64);
        }
        // likes
        let mut ls: Vec<(Uuid, Uuid, Like)> =
            self.likes.iter().map(|(&(u, p), &l)| (self.users[u as usize].id, self.posts[p as usize].id, l)).collect();
        ls.sort_unstable_by_key(|x| (x.0, x.1));
        h.coll("likes", ls.len());
        for (u, p, l) in ls {
            h.uuid(u);
            h.uuid(p);
            h.bool(l.active);
            h.u64(l.version);
            h.i64(l.updated_at);
        }
        // blocks
        let mut bs: Vec<(Uuid, Uuid, Block)> =
            self.blocks.iter().map(|(&(a, b), &x)| (self.users[a as usize].id, self.users[b as usize].id, x)).collect();
        bs.sort_unstable_by_key(|x| (x.0, x.1));
        h.coll("blocks", bs.len());
        for (a, b, x) in bs {
            h.uuid(a);
            h.uuid(b);
            h.bool(x.lo_blocks_hi);
            h.bool(x.hi_blocks_lo);
            h.u64(x.version);
            h.i64(x.updated_at);
        }
        // comments (with children), then top-level lists per post
        let order = id_sorted(self.comments.len(), &|i| self.comments[i].id);
        h.coll("comments", order.len());
        for i in order {
            let c = &self.comments[i];
            h.uuid(self.comments[c.root as usize].id);
            h.uuid(c.id);
            h.uuid(self.posts[c.post as usize].id);
            h.uuid(self.users[c.author as usize].id);
            h.opt_uuid(c.parent.map(|p| self.comments[p as usize].id));
            h.u8(c.depth);
            h.str(&c.body);
            h.bool(c.live);
            h.u64(c.version);
            h.i64(c.created_at);
            h.coll("children", c.children.len());
            for &ch in &c.children {
                h.uuid(self.comments[ch as usize].id);
            }
        }
        let mut tops: Vec<(Uuid, &Vec<Cid>)> = self
            .top_comments
            .iter()
            .filter(|(_, v)| !v.is_empty())
            .map(|(&p, v)| (self.posts[p as usize].id, v))
            .collect();
        tops.sort_unstable_by_key(|x| x.0);
        h.coll("top_comments", tops.len());
        for (p, v) in tops {
            h.uuid(p);
            h.coll("list", v.len());
            for &c in v {
                h.uuid(self.comments[c as usize].id);
            }
        }
        // requests
        let mut rs: Vec<(&(Uuid, Uuid), &Stored)> = self.requests.iter().collect();
        rs.sort_unstable_by_key(|x| *x.0);
        h.coll("requests", rs.len());
        for (k, s) in rs {
            h.uuid(k.0);
            h.uuid(k.1);
            h.str(&s.action);
            match &s.hash {
                Some(x) => {
                    h.u8(1);
                    h.0.update(x);
                }
                None => h.u8(0),
            }
            h.str(&s.outcome);
            h.str(&s.result);
            h.i64(s.created_at);
        }
        h.0.finalize().into()
    }
}

/// Random-graph generator and loaders shared by the unit tests of `state` and `read`.
#[cfg(test)]
pub mod testutil {
    use super::*;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;
    use rand::{Rng, SeedableRng};

    pub fn mkid(ms: i64, rnd: u64) -> Uuid {
        let v = ((ms as u128) << 80) | (0x7u128 << 76) | (0b10u128 << 62) | (rnd as u128 & ((1u128 << 62) - 1));
        Uuid::from_u128(v)
    }

    #[derive(Clone)]
    pub struct URow(pub Uuid, pub String, pub String, pub bool, pub u64, pub i64, pub Option<i64>);
    #[derive(Clone)]
    pub struct ERow(pub Uuid, pub Uuid, pub bool, pub u64, pub i64);
    #[derive(Clone)]
    pub struct PRow(pub Uuid, pub Uuid, pub i64, pub String, pub Option<String>, pub bool, pub u64, pub Option<i64>);
    #[derive(Clone)]
    pub struct LRow(pub Uuid, pub Uuid, pub Uuid, pub bool, pub u64, pub i64);
    #[derive(Clone)]
    pub struct BRow(pub Uuid, pub Uuid, pub bool, pub bool, pub u64, pub i64);
    #[derive(Clone)]
    pub struct CRow {
        pub root: Uuid,
        pub id: Uuid,
        pub post_author: Uuid,
        pub post: Uuid,
        pub author: Uuid,
        pub parent: Option<Uuid>,
        pub depth: u8,
        pub body: String,
        pub live: bool,
        pub version: u64,
        pub created: i64,
    }
    #[derive(Clone, Default)]
    pub struct Rows {
        pub users: Vec<URow>,
        pub edges: Vec<ERow>,
        pub posts: Vec<PRow>,
        pub likes: Vec<LRow>,
        pub blocks: Vec<BRow>,
        pub comments: Vec<CRow>,
        pub handles: Vec<(String, Uuid)>,
        pub requests: Vec<(Uuid, Uuid, Stored)>,
    }

    pub const NOW: i64 = 110000040000;
    pub const DAY: i64 = 86_400_000;

    /// A random graph, including superseded older versions of some rows.
    pub fn random_graph(seed: u64, nusers: usize, nposts: usize) -> Rows {
        let mut r = StdRng::seed_from_u64(seed);
        let mut rows = Rows::default();
        let uids: Vec<Uuid> = (0..nusers).map(|_| Uuid::from_u128(r.r#gen::<u128>())).collect();
        for (i, &u) in uids.iter().enumerate() {
            let active = r.gen_bool(0.85);
            let ver = if active { 1 } else { 2 };
            if !active {
                rows.users.push(URow(u, format!("h{i}"), format!("old{i}"), true, 1, NOW - 10 * DAY, None));
            }
            rows.users.push(URow(u, format!("h{i}"), format!("name {i}"), active, ver, NOW - 10 * DAY, (!active).then_some(NOW - DAY)));
            rows.handles.push((format!("h{i}"), u));
        }
        rows.handles.push(("reserved".into(), Uuid::from_u128(r.r#gen::<u128>())));
        for &a in &uids {
            for &b in &uids {
                if a != b && r.gen_bool(0.3) {
                    let toggles = r.gen_range(1..4u64);
                    for v in 1..=toggles {
                        rows.edges.push(ERow(a, b, r.gen_bool(0.6) || v == 1, v, NOW));
                    }
                }
            }
        }
        let mut pids = Vec::new();
        for _ in 0..nposts {
            let author = uids[r.gen_range(0..nusers)];
            let ts = NOW - r.gen_range(0..10 * DAY);
            let id = mkid(ts, r.r#gen());
            let live = r.gen_bool(0.85);
            if !live {
                rows.posts.push(PRow(author, id, ts, "x".into(), None, true, 1, None));
            }
            let media = r.gen_bool(0.3).then(|| format!("m/{}", r.r#gen::<u16>()));
            rows.posts.push(PRow(author, id, ts, format!("post \"{id}\"\n"), media, live, if live { 1 } else { 2 }, (!live).then_some(ts + 1000)));
            pids.push((author, id));
        }
        for &u in &uids {
            for &(pa, p) in &pids {
                if r.gen_bool(0.1) {
                    let n = r.gen_range(1..4u64);
                    for v in 1..=n {
                        rows.likes.push(LRow(u, pa, p, r.gen_bool(0.6), v, NOW));
                    }
                }
            }
        }
        for i in 0..nusers {
            for j in i + 1..nusers {
                if r.gen_bool(0.08) {
                    let (lo, hi) = if uids[i] < uids[j] { (uids[i], uids[j]) } else { (uids[j], uids[i]) };
                    let n = r.gen_range(1..3u64);
                    for v in 1..=n {
                        rows.blocks.push(BRow(lo, hi, r.gen_bool(0.5), r.gen_bool(0.4), v, NOW));
                    }
                }
            }
        }
        // comments: a few threads on random posts
        let mut ctr = 0u64;
        let mut made: Vec<(Uuid, CRow)> = Vec::new();
        for &(pa, p) in pids.clone().iter() {
            if !r.gen_bool(0.4) {
                continue;
            }
            let n = r.gen_range(1..14);
            let mut local: Vec<CRow> = Vec::new();
            for _ in 0..n {
                ctr += 1;
                let created = NOW - r.gen_range(0..DAY);
                let id = mkid(created, r.r#gen::<u64>() ^ ctr);
                let author = uids[r.gen_range(0..nusers)];
                let live = r.gen_bool(0.85);
                let parent = if local.is_empty() || r.gen_bool(0.4) { None } else { Some(local[r.gen_range(0..local.len())].clone()) };
                let (root, depth, par) = match &parent {
                    None => (id, 0, None),
                    Some(pc) => (pc.root, pc.depth + 1, Some(pc.id)),
                };
                let mut row = CRow { root, id, post_author: pa, post: p, author, parent: par, depth, body: format!("c {id}"), live, version: if live { 1 } else { 2 }, created };
                if !live {
                    let mut old = row.clone();
                    old.live = true;
                    old.version = 1;
                    made.push((p, old));
                }
                row.body = format!("c {id}");
                local.push(row.clone());
                made.push((p, row));
            }
        }
        rows.comments = made.into_iter().map(|x| x.1).collect();
        for i in 0..5u128 {
            rows.requests.push((Uuid::from_u128(i), Uuid::from_u128(100 + i), Stored { action: "like".into(), hash: (i % 2 == 0).then_some([i as u8; 32]), outcome: "ok".into(), result: "{}".into(), created_at: NOW }));
        }
        rows
    }

    impl Rows {
        /// Apply every row; order within each table is shuffled by `shuffle` (None = as generated).
        pub fn apply(&self, st: &mut State, shuffle: Option<u64>) {
            let mut rng = shuffle.map(StdRng::seed_from_u64);
            macro_rules! sh {
                ($v:expr) => {{
                    let mut v: Vec<_> = $v.iter().collect();
                    if let Some(r) = rng.as_mut() {
                        v.shuffle(r);
                    }
                    v
                }};
            }
            for u in sh!(self.users) {
                st.apply_user(u.0, &u.1, &u.2, u.3, u.4, u.5, u.6);
            }
            for (h, u) in sh!(self.handles) {
                st.apply_handle(h, *u);
            }
            for e in sh!(self.edges) {
                st.apply_edge(e.0, e.1, e.2, e.3, e.4);
            }
            for p in sh!(self.posts) {
                st.apply_post(p.0, p.1, p.2, &p.3, p.4.as_deref(), p.5, p.6, p.7);
            }
            for l in sh!(self.likes) {
                st.apply_like(l.0, l.1, l.2, l.3, l.4, l.5);
            }
            for b in sh!(self.blocks) {
                st.apply_block(b.0, b.1, b.2, b.3, b.4, b.5);
            }
            let mut cs = sh!(self.comments);
            cs.sort_by_key(|c| c.depth); // parents first (stable keeps the shuffle within a depth)
            for c in cs {
                st.apply_comment(c.root, c.id, c.post_author, c.post, c.author, c.parent, c.depth, &c.body, c.live, c.version, c.created);
            }
            for (a, k, s) in sh!(self.requests).into_iter().map(|x| (x.0, x.1, x.2.clone())) {
                st.apply_request(a, k, s);
            }
        }
        pub fn load(&self, loading: bool, shuffle: Option<u64>) -> State {
            let mut st = State::new();
            st.loading = loading;
            self.apply(&mut st, shuffle);
            if loading {
                st.finish_load();
            }
            st
        }
    }

    /// Check every derived vector against the base tables.
    pub fn check_invariants(st: &State) {
        let sorted_by = |v: &[u32], key: &dyn Fn(u32) -> Uuid| v.windows(2).all(|w| key(w[0]) < key(w[1]));
        let uid = |x: u32| st.users[x as usize].id;
        let pid = |x: u32| st.posts[x as usize].id;
        for u in 0..st.users.len() as u32 {
            assert!(sorted_by(&st.following[u as usize], &uid));
            assert!(sorted_by(&st.blocked_peers[u as usize], &uid));
            assert!(sorted_by(&st.liked[u as usize], &pid));
            assert!(sorted_by(&st.posts_by_author[u as usize], &pid));
            let mut want: Vec<u32> = st.edges.iter().filter(|(k, e)| k.0 == u && e.active).map(|(k, _)| k.1).collect();
            want.sort_by_key(|&x| uid(x));
            assert_eq!(want, st.following[u as usize]);
            let mut want: Vec<u32> = st.likes.iter().filter(|(k, l)| k.0 == u && l.active).map(|(k, _)| k.1).collect();
            want.sort_by_key(|&x| pid(x));
            assert_eq!(want, st.liked[u as usize]);
            let mut want: Vec<u32> = st
                .blocks
                .iter()
                .filter(|(_, b)| b.lo_blocks_hi || b.hi_blocks_lo)
                .filter_map(|(k, _)| if k.0 == u { Some(k.1) } else if k.1 == u { Some(k.0) } else { None })
                .collect();
            want.sort_by_key(|&x| uid(x));
            assert_eq!(want, st.blocked_peers[u as usize]);
            let mut want: Vec<u32> = (0..st.posts.len() as u32).filter(|&p| st.posts[p as usize].author == u).collect();
            want.sort_by_key(|&x| pid(x));
            assert_eq!(want, st.posts_by_author[u as usize]);
        }
        for (p, post) in st.posts.iter().enumerate() {
            let n = st.likes.iter().filter(|(k, l)| k.1 == p as u32 && l.active).count();
            assert_eq!(post.like_count as usize, n);
        }
        for c in &st.comments {
            assert!(c.children.windows(2).all(|w| st.comments[w[0] as usize].id < st.comments[w[1] as usize].id));
        }
        for v in st.top_comments.values() {
            assert!(v.windows(2).all(|w| st.comments[w[0] as usize].id < st.comments[w[1] as usize].id));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::*;
    use super::*;

    #[test]
    fn shuffled_apply_order_same_hash() {
        for seed in 0..6u64 {
            let rows = random_graph(seed, 14, 60);
            let base = rows.load(false, None);
            check_invariants(&base);
            let h = base.canonical_hash();
            assert_eq!(h, base.canonical_hash());
            for sh in 0..4u64 {
                let a = rows.load(false, Some(sh * 31 + seed));
                check_invariants(&a);
                assert_eq!(a.canonical_hash(), h, "live apply, seed {seed} shuffle {sh}");
                let b = rows.load(true, Some(sh * 17 + seed));
                check_invariants(&b);
                assert_eq!(b.canonical_hash(), h, "bulk load, seed {seed} shuffle {sh}");
            }
            assert_eq!(base.counts.users, 14);
            assert!(base.handle_taken("reserved") && !base.handle_taken("nope"));
            assert_eq!(base.canonical_hash(), rows.load(true, None).canonical_hash());
        }
    }

    #[test]
    fn hash_detects_changes() {
        let rows = random_graph(1, 8, 20);
        let st = rows.load(false, None);
        let h = st.canonical_hash();
        let mut st2 = rows.load(false, None);
        st2.posts[0].like_count += 1;
        assert_ne!(h, st2.canonical_hash());
        let mut st3 = rows.load(false, None);
        st3.users[0].display_name = "zzz".into();
        assert_ne!(h, st3.canonical_hash());
        let mut st4 = rows.load(false, None);
        st4.apply_handle("another", Uuid::from_u128(5));
        assert_ne!(h, st4.canonical_hash());
    }

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    #[test]
    fn like_count_transitions() {
        let mut st = State::new();
        st.apply_user(id(1), "u1", "U1", true, 1, 0, None);
        st.apply_user(id(2), "u2", "U2", true, 1, 0, None);
        st.apply_post(id(1), id(0x100), 5, "t", None, true, 1, None);
        let p = st.pid(id(0x100)).unwrap();
        let u2 = st.uid(id(2)).unwrap();
        st.apply_like(id(2), id(1), id(0x100), true, 1, 0);
        assert_eq!(st.posts[p as usize].like_count, 1);
        assert_eq!(st.liked[u2 as usize], vec![p]);
        // stale or repeated: no change
        st.apply_like(id(2), id(1), id(0x100), false, 1, 0);
        st.apply_like(id(2), id(1), id(0x100), true, 1, 0);
        assert_eq!(st.posts[p as usize].like_count, 1);
        // same state, newer version: still 1
        st.apply_like(id(2), id(1), id(0x100), true, 2, 0);
        assert_eq!(st.posts[p as usize].like_count, 1);
        st.apply_like(id(2), id(1), id(0x100), false, 3, 0);
        assert_eq!(st.posts[p as usize].like_count, 0);
        assert!(st.liked[u2 as usize].is_empty());
        st.apply_like(id(1), id(1), id(0x100), true, 1, 0);
        st.apply_like(id(2), id(1), id(0x100), true, 4, 0);
        assert_eq!(st.posts[p as usize].like_count, 2);
        // unknown post / user: skipped
        st.apply_like(id(2), id(1), id(0x999), true, 1, 0);
        st.apply_like(id(77), id(1), id(0x100), true, 1, 0);
        assert_eq!(st.skipped, 2);
        assert_eq!(st.posts[p as usize].like_count, 2);
        assert_eq!(st.counts.likes, 2);
    }

    #[test]
    fn user_rules() {
        let mut st = State::new();
        st.apply_handle("ghost", id(9)); // reserved: no user row yet
        assert!(st.handle_taken("ghost"));
        assert!(!st.user_by_handle.contains_key("ghost"));
        let u = st.apply_user(id(1), "alice", "Alice", true, 1, 10, None);
        // older or equal version ignored, handle immutable
        st.apply_user(id(1), "other", "Zed", true, 1, 10, None);
        assert_eq!(&*st.users[u as usize].display_name, "Alice");
        st.apply_user(id(1), "other", "Bob", false, 2, 10, Some(99));
        let us = &st.users[u as usize];
        assert_eq!((&*us.display_name, us.active, us.version, us.deleted_at, &*us.handle), ("Bob", false, 2, Some(99), "alice"));
        assert_eq!(st.user_by_handle.get("alice"), Some(&u));
        assert_eq!(st.following.len(), 1);
        // the reserved handle's user arrives later
        let g = st.apply_user(id(9), "ghost", "G", true, 1, 0, None);
        assert_eq!(st.user_by_handle.get("ghost"), Some(&g));
        assert_eq!(st.counts.users, 2);
        assert_eq!(st.counts.handles, 2);
        st.apply_handle("ghost", id(9));
        assert_eq!(st.counts.handles, 2);
        // unknown references are skipped
        st.apply_edge(id(1), id(55), true, 1, 0);
        st.apply_post(id(55), id(0x500), 1, "t", None, true, 1, None);
        st.apply_block(id(1), id(55), true, false, 1, 0);
        st.apply_comment(id(0x600), id(0x600), id(1), id(0x500), id(1), None, 0, "c", true, 1, 0);
        assert_eq!(st.skipped, 4);
    }

    #[test]
    fn block_membership_and_visibility_table() {
        for viewer_active in [true, false] {
            for author_active in [true, false] {
                for post_live in [true, false] {
                    for (lo_hi, hi_lo) in [(false, false), (true, false), (false, true), (true, true)] {
                        for viewer_is_lo in [true, false] {
                            for self_post in [true, false] {
                                let mut st = State::new();
                                let (a, b) = if viewer_is_lo { (id(1), id(2)) } else { (id(2), id(1)) };
                                st.apply_user(a, "va", "V", viewer_active, 1, 0, None);
                                st.apply_user(b, "vb", "A", author_active, 1, 0, None);
                                let (lo, hi) = if a < b { (a, b) } else { (b, a) };
                                st.apply_block(lo, hi, lo_hi, hi_lo, 1, 0);
                                let viewer = st.uid(a).unwrap();
                                let author_uuid = if self_post { a } else { b };
                                st.apply_post(author_uuid, id(0x100), 1, "t", None, post_live, 1, None);
                                let p = st.pid(id(0x100)).unwrap();
                                let author = st.uid(author_uuid).unwrap();
                                let blocked = lo_hi || hi_lo;
                                assert_eq!(st.blocked_either(viewer, st.uid(b).unwrap()), blocked);
                                assert_eq!(st.blocked_either(st.uid(b).unwrap(), viewer), blocked);
                                let want = viewer_active
                                    && st.users[author as usize].active
                                    && post_live
                                    && (self_post || !blocked);
                                assert_eq!(st.visible(viewer, p), want, "va={viewer_active} aa={author_active} live={post_live} blocks={lo_hi}/{hi_lo} lo={viewer_is_lo} self={self_post}");
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn block_unblock_updates_peers() {
        let mut st = State::new();
        for i in 1..=3u128 {
            st.apply_user(id(i), &format!("u{i}"), "n", true, 1, 0, None);
        }
        st.apply_block(id(1), id(2), true, false, 1, 0);
        st.apply_block(id(1), id(3), false, true, 1, 0);
        let (u1, u2, u3) = (st.uid(id(1)).unwrap(), st.uid(id(2)).unwrap(), st.uid(id(3)).unwrap());
        assert_eq!(st.blocked_peers[u1 as usize], vec![u2, u3]);
        assert_eq!(st.blocked_peers[u2 as usize], vec![u1]);
        st.apply_block(id(1), id(2), false, false, 2, 0);
        assert_eq!(st.blocked_peers[u1 as usize], vec![u3]);
        assert!(st.blocked_peers[u2 as usize].is_empty());
        st.apply_block(id(1), id(2), true, true, 1, 0); // stale
        assert!(st.blocked_peers[u2 as usize].is_empty());
        check_invariants(&st);
    }
}
