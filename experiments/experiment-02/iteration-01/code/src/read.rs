//! Every read action over `State`, rendered straight to JSON (spec 5.6). Owner: Coder 1.
use crate::cursor::{Cursor, CursorError, Signer};
use crate::json::{write_bool, write_i64, write_key, write_null, write_opt_str, write_str, write_uuid};
use crate::state::{Cid, Pid, State, Uid};
use crate::uuid_ms;
use crate::wire::{Answer, Outcome};
use serde_json::Value;
use std::collections::BinaryHeap;
use uuid::Uuid;

const DAY_MS: i64 = 86_400_000;
const FEED_PAGE: usize = 50;
const AUTHOR_PAGE: usize = 50;
const COMMENTS_PAGE: usize = 50;
const REPLIES_PAGE: usize = 100;
const FOLLOWING_PAGE: usize = 100;
const CURSOR_TTL_S: i64 = 300;
const FEED_GUARD: usize = 100_000;

type R = Result<(), Outcome>;

/// Dispatch a read action (`read_feed`, `read_author_posts`, `read_post`, `read_comments`,
/// `read_replies`, `list_following`, `lookup_user`, `lookup_handle`) for an authenticated
/// `viewer`. Returns the complete answer; never touches the database.
pub fn read(state: &State, viewer: Uuid, action: &str, args: &Value, now_ms: i64, signer: &Signer) -> Answer {
    let Some(v) = state.uid(viewer).filter(|&u| state.users[u as usize].active) else {
        return Answer::outcome(Outcome::NotFound);
    };
    let ctx = Ctx { st: state, v, viewer, args, now_ms, signer };
    let mut out = Vec::with_capacity(8192);
    out.extend_from_slice(b"{\"outcome\":\"ok\",\"result\":");
    let r = match action {
        "read_feed" => ctx.read_feed(&mut out),
        "read_author_posts" => ctx.read_author_posts(&mut out),
        "read_post" => ctx.read_post(&mut out),
        "read_comments" => ctx.read_comments(&mut out),
        "read_replies" => ctx.read_replies(&mut out),
        "list_following" => ctx.list_following(&mut out),
        "lookup_user" => ctx.lookup_user(&mut out),
        "lookup_handle" => ctx.lookup_handle(&mut out),
        _ => Err(Outcome::Invalid),
    };
    match r {
        Ok(()) => {
            out.push(b'}');
            Answer { outcome: Outcome::Ok, body: out, credential: None }
        }
        Err(o) => Answer::outcome(o),
    }
}

/// Render one post view (USER-ACTIONS.md "Post view") into `out`.
pub fn write_post_view(out: &mut Vec<u8>, state: &State, viewer: Uid, post: Pid) {
    let p = &state.posts[post as usize];
    let a = &state.users[p.author as usize];
    out.push(b'{');
    write_key(out, "post_id");
    write_uuid(out, p.id);
    out.push(b',');
    write_key(out, "author_id");
    write_uuid(out, a.id);
    out.push(b',');
    write_key(out, "author_handle");
    write_str(out, &a.handle);
    out.push(b',');
    write_key(out, "author_display_name");
    write_str(out, &a.display_name);
    out.push(b',');
    write_key(out, "text");
    write_str(out, &p.body);
    out.push(b',');
    write_key(out, "media");
    write_opt_str(out, p.media.as_deref());
    out.push(b',');
    write_key(out, "created_at");
    write_str(out, &crate::rfc3339_ms(p.ts_ms));
    out.push(b',');
    write_key(out, "like_count");
    write_i64(out, p.like_count as i64);
    out.push(b',');
    write_key(out, "viewer_liked");
    let liked = state.liked[viewer as usize].binary_search_by(|&x| state.posts[x as usize].id.cmp(&p.id)).is_ok();
    write_bool(out, liked);
    out.push(b'}');
}

/// Whether the comment is shown as a placeholder to `viewer`.
fn is_placeholder(state: &State, viewer: Uid, c: Cid) -> bool {
    let c = &state.comments[c as usize];
    !c.live || !state.users[c.author as usize].active || state.blocked_either(viewer, c.author)
}

fn write_comment_view(out: &mut Vec<u8>, state: &State, viewer: Uid, cid: Cid) {
    let c = &state.comments[cid as usize];
    let ph = is_placeholder(state, viewer, cid);
    out.push(b'{');
    write_key(out, "comment_id");
    write_uuid(out, c.id);
    out.push(b',');
    write_key(out, "parent_id");
    match c.parent {
        Some(p) => write_uuid(out, state.comments[p as usize].id),
        None => write_null(out),
    }
    out.push(b',');
    write_key(out, "top_comment_id");
    write_uuid(out, state.comments[c.root as usize].id);
    out.push(b',');
    write_key(out, "placeholder");
    write_bool(out, ph);
    if !ph {
        out.push(b',');
        write_key(out, "author_id");
        write_uuid(out, state.users[c.author as usize].id);
        out.push(b',');
        write_key(out, "text");
        write_str(out, &c.body);
    }
    out.push(b'}');
}

struct Ctx<'a> {
    st: &'a State,
    v: Uid,
    viewer: Uuid,
    args: &'a Value,
    now_ms: i64,
    signer: &'a Signer,
}

fn parse_uuid(v: Option<&Value>) -> Result<Uuid, Outcome> {
    match v {
        Some(Value::String(s)) => Uuid::parse_str(s).map_err(|_| Outcome::Invalid),
        _ => Err(Outcome::Invalid),
    }
}

impl Ctx<'_> {
    fn arg_uuid(&self, key: &str) -> Result<Uuid, Outcome> {
        parse_uuid(self.args.get(key))
    }

    /// The cursor argument: `None` when absent or null; errors per spec 5.7.
    fn cursor(&self) -> Result<Option<Cursor>, Outcome> {
        match self.args.get("cursor") {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => match self.signer.verify(s, self.now_ms.div_euclid(1000)) {
                Ok(c) if c.viewer() == self.viewer => Ok(Some(c)),
                Ok(_) => Err(Outcome::RestartPaging),
                Err(CursorError::Invalid) => Err(Outcome::Invalid),
                Err(CursorError::Restart) => Err(Outcome::RestartPaging),
            },
            Some(_) => Err(Outcome::Invalid),
        }
    }
    fn expires(&self) -> i64 {
        self.now_ms.div_euclid(1000) + CURSOR_TTL_S
    }
    fn write_cursor(&self, out: &mut Vec<u8>, c: Option<Cursor>) {
        write_key(out, "next_cursor");
        match c {
            Some(c) => write_str(out, &self.signer.sign(&c)),
            None => write_null(out),
        }
    }

    /// `{"author_id","post_id"}` reference under `key`, resolved to a post visible to the viewer.
    fn visible_post_ref(&self, key: &str) -> Result<Pid, Outcome> {
        let r = self.args.get(key).ok_or(Outcome::Invalid)?;
        let author = parse_uuid(r.get("author_id"))?;
        let post = parse_uuid(r.get("post_id"))?;
        let st = self.st;
        let pid = st.pid(post).ok_or(Outcome::NotFound)?;
        if st.users[st.posts[pid as usize].author as usize].id != author || !st.visible(self.v, pid) {
            return Err(Outcome::NotFound);
        }
        Ok(pid)
    }

    /// A user the viewer may see: exists, active, not blocked either way.
    fn visible_user(&self, u: Option<Uid>) -> Result<Uid, Outcome> {
        let st = self.st;
        match u {
            Some(u) if st.users[u as usize].active && (u == self.v || !st.blocked_either(self.v, u)) => Ok(u),
            _ => Err(Outcome::NotFound),
        }
    }

    fn read_feed(&self, out: &mut Vec<u8>) -> R {
        let st = self.st;
        let (window, below) = match self.cursor()? {
            None => (self.now_ms - 7 * DAY_MS, None),
            Some(Cursor::Feed { window_start_ms, below, .. }) => (window_start_ms, Some(below)),
            Some(_) => return Err(Outcome::RestartPaging),
        };
        let mut guard = 0usize;
        let mut partial = false;
        // The newest live in-window post of author `a` strictly before position `end`.
        let candidate = |a: Uid, end: usize, guard: &mut usize| -> Option<(Uuid, usize)> {
            let v = &st.posts_by_author[a as usize];
            let mut j = end;
            while j > 0 {
                j -= 1;
                *guard += 1;
                let p = &st.posts[v[j] as usize];
                if uuid_ms(p.id) < window {
                    return None;
                }
                if p.live {
                    return Some((p.id, j));
                }
            }
            None
        };
        let mut heap: BinaryHeap<(Uuid, Uid, usize)> = BinaryHeap::new();
        let mut seed = |a: Uid, guard: &mut usize| {
            let v = &st.posts_by_author[a as usize];
            let end = match below {
                Some(b) => v.partition_point(|&p| st.posts[p as usize].id < b),
                None => v.len(),
            };
            if let Some((id, i)) = candidate(a, end, guard) {
                heap.push((id, a, i));
            }
        };
        seed(self.v, &mut guard);
        for &f in &st.following[self.v as usize] {
            if st.users[f as usize].active && !st.blocked_either(self.v, f) {
                seed(f, &mut guard);
            }
        }
        let mut items: Vec<Pid> = Vec::with_capacity(FEED_PAGE);
        let mut last = None;
        while items.len() < FEED_PAGE {
            if guard > FEED_GUARD {
                partial = true;
                break;
            }
            let Some((id, a, i)) = heap.pop() else { break };
            items.push(st.posts_by_author[a as usize][i]);
            last = Some(id);
            if let Some((nid, ni)) = candidate(a, i, &mut guard) {
                heap.push((nid, a, ni));
            }
        }
        out.extend_from_slice(b"{\"posts\":[");
        for (n, &p) in items.iter().enumerate() {
            if n > 0 {
                out.push(b',');
            }
            write_post_view(out, st, self.v, p);
        }
        out.extend_from_slice(b"],");
        let next = match (items.len() == FEED_PAGE && !heap.is_empty(), last) {
            (true, Some(l)) => {
                Some(Cursor::Feed { viewer: self.viewer, expires_s: self.expires(), window_start_ms: window, below: l })
            }
            _ => None,
        };
        self.write_cursor(out, next);
        out.extend_from_slice(b",\"partial\":");
        write_bool(out, partial);
        out.extend_from_slice(b",\"incomplete\":false}");
        Ok(())
    }

    fn read_author_posts(&self, out: &mut Vec<u8>) -> R {
        let st = self.st;
        let author_id = self.arg_uuid("author_id")?;
        let below = match self.cursor()? {
            None => None,
            Some(Cursor::Author { author, below, .. }) if author == author_id => Some(below),
            Some(_) => return Err(Outcome::RestartPaging),
        };
        let a = self.visible_user(st.uid(author_id))?;
        let v = &st.posts_by_author[a as usize];
        let mut j = match below {
            Some(b) => v.partition_point(|&p| st.posts[p as usize].id < b),
            None => v.len(),
        };
        let mut items: Vec<Pid> = Vec::with_capacity(AUTHOR_PAGE);
        while j > 0 && items.len() < AUTHOR_PAGE {
            j -= 1;
            if st.posts[v[j] as usize].live {
                items.push(v[j]);
            }
        }
        let more = items.len() == AUTHOR_PAGE && v[..j].iter().any(|&p| st.posts[p as usize].live);
        out.extend_from_slice(b"{\"posts\":[");
        for (n, &p) in items.iter().enumerate() {
            if n > 0 {
                out.push(b',');
            }
            write_post_view(out, st, self.v, p);
        }
        out.extend_from_slice(b"],");
        let next = if more {
            items.last().map(|&l| Cursor::Author {
                viewer: self.viewer,
                expires_s: self.expires(),
                author: author_id,
                below: st.posts[l as usize].id,
            })
        } else {
            None
        };
        self.write_cursor(out, next);
        out.push(b'}');
        Ok(())
    }

    fn read_post(&self, out: &mut Vec<u8>) -> R {
        let p = self.visible_post_ref("post")?;
        out.extend_from_slice(b"{\"post\":");
        write_post_view(out, self.st, self.v, p);
        out.push(b'}');
        Ok(())
    }

    fn read_comments(&self, out: &mut Vec<u8>) -> R {
        let st = self.st;
        let post_uuid = parse_uuid(self.args.get("post").and_then(|r| r.get("post_id")))?;
        let below = match self.cursor()? {
            None => None,
            Some(Cursor::Comments { post, below, .. }) if post == post_uuid => Some(below),
            Some(_) => return Err(Outcome::RestartPaging),
        };
        let pid = self.visible_post_ref("post")?;
        let empty = Vec::new();
        let v = st.top_comments.get(&pid).unwrap_or(&empty);
        let end = match below {
            Some(b) => v.partition_point(|&c| st.comments[c as usize].id < b),
            None => v.len(),
        };
        let start = end.saturating_sub(COMMENTS_PAGE);
        out.extend_from_slice(b"{\"comments\":[");
        for (n, &c) in v[start..end].iter().rev().enumerate() {
            if n > 0 {
                out.push(b',');
            }
            write_comment_view(out, st, self.v, c);
        }
        out.extend_from_slice(b"],");
        let next = if start > 0 {
            Some(Cursor::Comments {
                viewer: self.viewer,
                expires_s: self.expires(),
                post: post_uuid,
                below: st.comments[v[start] as usize].id,
            })
        } else {
            None
        };
        self.write_cursor(out, next);
        out.push(b'}');
        Ok(())
    }

    fn read_replies(&self, out: &mut Vec<u8>) -> R {
        let st = self.st;
        let post_uuid = parse_uuid(self.args.get("post").and_then(|r| r.get("post_id")))?;
        let cref = self.args.get("comment").ok_or(Outcome::Invalid)?;
        let comment_uuid = parse_uuid(cref.get("comment_id"))?;
        let top_uuid = parse_uuid(cref.get("top_comment_id"))?;
        let _ = post_uuid;
        let last = match self.cursor()? {
            None => None,
            Some(Cursor::Replies { comment, last, .. }) if comment == comment_uuid => Some(last),
            Some(_) => return Err(Outcome::RestartPaging),
        };
        let pid = self.visible_post_ref("post")?;
        let start = st.cid(comment_uuid).ok_or(Outcome::NotFound)?;
        let c = &st.comments[start as usize];
        if c.post != pid || st.comments[c.root as usize].id != top_uuid {
            return Err(Outcome::NotFound);
        }
        // Depth-first, children oldest first.
        let mut order: Vec<Cid> = Vec::new();
        let mut stack = vec![start];
        while let Some(x) = stack.pop() {
            order.push(x);
            stack.extend(st.comments[x as usize].children.iter().rev());
        }
        let from = match last {
            None => 0,
            Some(l) => order.iter().position(|&x| st.comments[x as usize].id == l).ok_or(Outcome::RestartPaging)? + 1,
        };
        let to = (from + REPLIES_PAGE).min(order.len());
        out.extend_from_slice(b"{\"comments\":[");
        for (n, &x) in order[from..to].iter().enumerate() {
            if n > 0 {
                out.push(b',');
            }
            write_comment_view(out, st, self.v, x);
        }
        out.extend_from_slice(b"],");
        let next = if to < order.len() && to > from {
            Some(Cursor::Replies {
                viewer: self.viewer,
                expires_s: self.expires(),
                comment: comment_uuid,
                last: st.comments[order[to - 1] as usize].id,
            })
        } else {
            None
        };
        self.write_cursor(out, next);
        out.push(b'}');
        Ok(())
    }

    fn list_following(&self, out: &mut Vec<u8>) -> R {
        let st = self.st;
        let after = match self.cursor()? {
            None => None,
            Some(Cursor::Following { last, .. }) => Some(last),
            Some(_) => return Err(Outcome::RestartPaging),
        };
        let v = &st.following[self.v as usize];
        let from = match after {
            Some(l) => v.partition_point(|&u| st.users[u as usize].id <= l),
            None => 0,
        };
        let to = (from + FOLLOWING_PAGE).min(v.len());
        out.extend_from_slice(b"{\"users\":[");
        for (n, &u) in v[from..to].iter().enumerate() {
            if n > 0 {
                out.push(b',');
            }
            write_uuid(out, st.users[u as usize].id);
        }
        out.extend_from_slice(b"],");
        let next = if to < v.len() {
            Some(Cursor::Following { viewer: self.viewer, expires_s: self.expires(), last: st.users[v[to - 1] as usize].id })
        } else {
            None
        };
        self.write_cursor(out, next);
        out.push(b'}');
        Ok(())
    }

    fn write_profile(&self, out: &mut Vec<u8>, u: Uid) {
        let u = &self.st.users[u as usize];
        out.push(b'{');
        write_key(out, "user_id");
        write_uuid(out, u.id);
        out.push(b',');
        write_key(out, "handle");
        write_str(out, &u.handle);
        out.push(b',');
        write_key(out, "display_name");
        write_str(out, &u.display_name);
        out.push(b'}');
    }

    fn lookup_user(&self, out: &mut Vec<u8>) -> R {
        let id = self.arg_uuid("user_id")?;
        let u = self.visible_user(self.st.uid(id))?;
        self.write_profile(out, u);
        Ok(())
    }

    fn lookup_handle(&self, out: &mut Vec<u8>) -> R {
        let h = match self.args.get("handle") {
            Some(Value::String(s)) => s,
            _ => return Err(Outcome::Invalid),
        };
        let u = self.visible_user(self.st.user_by_handle.get(h.as_str()).copied())?;
        self.write_profile(out, u);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::testutil::*;
    use serde_json::json;

    fn signer() -> Signer {
        Signer::new(vec![3; 32])
    }
    fn call(st: &State, viewer: Uuid, action: &str, args: Value, now: i64) -> (String, Value) {
        let a = read(st, viewer, action, &args, now, &signer());
        let v: Value = serde_json::from_slice(&a.body).expect("valid json");
        let o = v["outcome"].as_str().unwrap().to_string();
        assert_eq!(o, a.outcome.as_str());
        (o, v.get("result").cloned().unwrap_or(Value::Null))
    }
    fn ids(items: &Value, key: &str) -> Vec<String> {
        items.as_array().unwrap().iter().map(|p| p[key].as_str().unwrap().to_string()).collect()
    }
    /// Walk every page; returns the concatenated items and the page sizes.
    fn all_pages(st: &State, viewer: Uuid, action: &str, base: Value, list: &str, now: i64) -> (Vec<Value>, Vec<usize>) {
        let mut cursor = Value::Null;
        let mut items = Vec::new();
        let mut sizes = Vec::new();
        for _ in 0..1000 {
            let mut args = base.clone();
            args["cursor"] = cursor.clone();
            let (o, r) = call(st, viewer, action, args, now);
            assert_eq!(o, "ok", "{action} {r}");
            let page = r[list].as_array().unwrap().clone();
            sizes.push(page.len());
            items.extend(page);
            if r["next_cursor"].is_null() {
                return (items, sizes);
            }
            cursor = r["next_cursor"].clone();
        }
        panic!("paging did not terminate");
    }

    // ---- naive reference over the base tables only (no derived vectors) ----
    fn blocked_naive(st: &State, a: Uid, b: Uid) -> bool {
        st.blocks.iter().any(|(k, x)| ((k.0 == a && k.1 == b) || (k.0 == b && k.1 == a)) && (x.lo_blocks_hi || x.hi_blocks_lo))
    }
    fn user_ok(st: &State, viewer: Uid, u: Uid) -> bool {
        st.users[u as usize].active && (u == viewer || !blocked_naive(st, viewer, u))
    }
    fn feed_naive(st: &State, viewer: Uid, now: i64) -> Vec<Uuid> {
        let mut src = vec![viewer];
        for (k, e) in &st.edges {
            if k.0 == viewer && e.active && user_ok(st, viewer, k.1) {
                src.push(k.1);
            }
        }
        let mut v: Vec<Uuid> = st
            .posts
            .iter()
            .filter(|p| p.live && src.contains(&p.author) && uuid_ms(p.id) >= now - 7 * DAY_MS)
            .map(|p| p.id)
            .collect();
        v.sort_by(|a, b| b.cmp(a));
        v
    }
    fn author_naive(st: &State, viewer: Uid, author: Uid) -> Option<Vec<Uuid>> {
        if !user_ok(st, viewer, author) {
            return None;
        }
        let mut v: Vec<Uuid> = st.posts.iter().filter(|p| p.live && p.author == author).map(|p| p.id).collect();
        v.sort_by(|a, b| b.cmp(a));
        Some(v)
    }
    fn post_ref(st: &State, p: Pid) -> Value {
        let post = &st.posts[p as usize];
        json!({"author_id": st.users[post.author as usize].id.to_string(), "post_id": post.id.to_string()})
    }
    fn naive_dfs(st: &State, c: Cid, out: &mut Vec<Cid>) {
        out.push(c);
        let mut kids: Vec<Cid> = (0..st.comments.len() as Cid).filter(|&k| st.comments[k as usize].parent == Some(c)).collect();
        kids.sort_by_key(|&k| st.comments[k as usize].id);
        for k in kids {
            naive_dfs(st, k, out);
        }
    }

    #[test]
    fn feed_random_graphs() {
        let mut multi = 0;
        for seed in 0..8u64 {
            let rows = random_graph(seed, 16, 700);
            let st = rows.load(true, Some(seed));
            for u in 0..st.users.len() as Uid {
                let id = st.users[u as usize].id;
                if !st.users[u as usize].active {
                    assert_eq!(call(&st, id, "read_feed", json!({}), NOW).0, "not_found");
                    continue;
                }
                let want: Vec<String> = feed_naive(&st, u, NOW).iter().map(|x| x.to_string()).collect();
                let (items, sizes) = all_pages(&st, id, "read_feed", json!({}), "posts", NOW);
                let got: Vec<String> = items.iter().map(|p| p["post_id"].as_str().unwrap().to_string()).collect();
                assert_eq!(got, want, "seed {seed} user {u}");
                for sz in &sizes[..sizes.len() - 1] {
                    assert_eq!(*sz, 50);
                }
                if sizes.len() > 1 {
                    multi += 1;
                }
                assert!(got.windows(2).all(|w| w[0] > w[1]));
                for it in &items {
                    let au = st.uid(Uuid::parse_str(it["author_id"].as_str().unwrap()).unwrap()).unwrap();
                    assert!(user_ok(&st, u, au));
                }
            }
        }
        assert!(multi > 5, "need multi-page feeds in the random data (got {multi})");
    }

    #[test]
    fn feed_page_boundary_and_fields() {
        for n in [50usize, 51, 100, 101] {
            let mut st = State::new();
            st.apply_user(Uuid::from_u128(1), "me", "Me", true, 1, 0, None);
            for i in 0..n {
                st.apply_post(Uuid::from_u128(1), mkid(NOW - 1000 - i as i64, i as u64), NOW - 1000, "t\n", None, true, 1, None);
            }
            let (items, sizes) = all_pages(&st, Uuid::from_u128(1), "read_feed", json!({}), "posts", NOW);
            assert_eq!(items.len(), n);
            let expect: Vec<usize> = match n {
                50 => vec![50],
                51 => vec![50, 1],
                100 => vec![50, 50],
                _ => vec![50, 50, 1],
            };
            assert_eq!(sizes, expect);
        }
        let mut st = State::new();
        st.apply_user(Uuid::from_u128(1), "me", "Me \"q\"", true, 1, 0, None);
        let pid = mkid(NOW - 5, 1);
        st.apply_post(Uuid::from_u128(1), pid, NOW - 5, "a\"b", Some("media/x"), true, 1, None);
        st.apply_like(Uuid::from_u128(1), Uuid::from_u128(1), pid, true, 1, 0);
        let (_, r) = call(&st, Uuid::from_u128(1), "read_feed", json!({}), NOW);
        assert_eq!(r["partial"], json!(false));
        assert_eq!(r["incomplete"], json!(false));
        assert!(r["next_cursor"].is_null());
        assert_eq!(
            &r["posts"][0],
            &json!({"post_id": pid.to_string(), "author_id": Uuid::from_u128(1).to_string(), "author_handle": "me",
                    "author_display_name": "Me \"q\"", "text": "a\"b", "media": "media/x",
                    "created_at": crate::rfc3339_ms(NOW - 5), "like_count": 1, "viewer_liked": true})
        );
    }

    #[test]
    fn window_and_deleted_runs() {
        let mut st = State::new();
        let me = Uuid::from_u128(1);
        st.apply_user(me, "me", "Me", true, 1, 0, None);
        for i in 0..70u64 {
            st.apply_post(me, mkid(NOW - 10 - i as i64, i), NOW, "d", None, false, 2, Some(NOW));
        }
        for i in 0..60u64 {
            st.apply_post(me, mkid(NOW - DAY_MS - i as i64, 100 + i), NOW, "l", None, true, 1, None);
        }
        for i in 0..5u64 {
            st.apply_post(me, mkid(NOW - 8 * DAY_MS - i as i64, 200 + i), NOW, "old", None, true, 1, None);
        }
        let (items, sizes) = all_pages(&st, me, "read_feed", json!({}), "posts", NOW);
        assert_eq!(items.len(), 60);
        assert_eq!(sizes, vec![50, 10]);
        // A continuation keeps the first page's window even when read later.
        let (_, r) = call(&st, me, "read_feed", json!({}), NOW);
        let (o, r2) = call(&st, me, "read_feed", json!({"cursor": r["next_cursor"].clone()}), NOW + 60_000);
        assert_eq!(o, "ok");
        assert_eq!(r2["posts"].as_array().unwrap().len(), 10);
    }

    #[test]
    fn author_pages_random() {
        for seed in 0..6u64 {
            let rows = random_graph(seed + 50, 12, 500);
            let st = rows.load(false, None);
            for viewer in 0..st.users.len() as Uid {
                if !st.users[viewer as usize].active {
                    continue;
                }
                let vid = st.users[viewer as usize].id;
                for author in 0..st.users.len() as Uid {
                    let args = json!({"author_id": st.users[author as usize].id.to_string()});
                    match author_naive(&st, viewer, author) {
                        None => assert_eq!(call(&st, vid, "read_author_posts", args, NOW).0, "not_found"),
                        Some(want) => {
                            let (items, sizes) = all_pages(&st, vid, "read_author_posts", args, "posts", NOW);
                            let got: Vec<String> = items.iter().map(|p| p["post_id"].as_str().unwrap().to_string()).collect();
                            assert_eq!(got, want.iter().map(|x| x.to_string()).collect::<Vec<_>>());
                            for s in &sizes[..sizes.len() - 1] {
                                assert_eq!(*s, 50);
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn read_post_visibility_random() {
        let rows = random_graph(77, 12, 200);
        let st = rows.load(true, None);
        for viewer in 0..st.users.len() as Uid {
            let vid = st.users[viewer as usize].id;
            for p in 0..st.posts.len() as Pid {
                let (o, r) = call(&st, vid, "read_post", json!({"post": post_ref(&st, p)}), NOW);
                let post = &st.posts[p as usize];
                let want = st.users[viewer as usize].active && post.live && user_ok(&st, viewer, post.author);
                assert_eq!(o == "ok", want, "viewer {viewer} post {p}");
                if want {
                    assert_eq!(r["post"]["post_id"], json!(post.id.to_string()));
                    let liked = st.likes.get(&(viewer, p)).is_some_and(|l| l.active);
                    assert_eq!(r["post"]["viewer_liked"], json!(liked));
                    let n = st.likes.iter().filter(|(k, l)| k.1 == p && l.active).count();
                    assert_eq!(r["post"]["like_count"], json!(n));
                } else {
                    assert_eq!(o, if st.users[viewer as usize].active { "not_found" } else { "not_found" });
                }
            }
        }
        let vid = st.users.iter().find(|u| u.active).unwrap().id;
        let bad = json!({"post": {"author_id": Uuid::from_u128(5).to_string(), "post_id": st.posts[0].id.to_string()}});
        assert_eq!(call(&st, vid, "read_post", bad, NOW).0, "not_found");
        assert_eq!(call(&st, vid, "read_post", json!({"post": {"post_id": "zzz"}}), NOW).0, "invalid");
        assert_eq!(call(&st, vid, "read_post", json!({}), NOW).0, "invalid");
        assert_eq!(call(&st, vid, "nope", json!({}), NOW).0, "invalid");
        assert_eq!(call(&st, Uuid::from_u128(12345), "read_feed", json!({}), NOW).0, "not_found");
    }

    fn check_comment_view(st: &State, viewer: Uid, c: Cid, v: &Value) {
        let cm = &st.comments[c as usize];
        let ph = !cm.live || !st.users[cm.author as usize].active || blocked_naive(st, viewer, cm.author);
        assert_eq!(v["placeholder"], json!(ph));
        assert_eq!(v["comment_id"], json!(cm.id.to_string()));
        assert_eq!(v["top_comment_id"], json!(st.comments[cm.root as usize].id.to_string()));
        match cm.parent {
            None => assert!(v["parent_id"].is_null()),
            Some(p) => assert_eq!(v["parent_id"], json!(st.comments[p as usize].id.to_string())),
        }
        if ph {
            assert_eq!(v.as_object().unwrap().len(), 4);
        } else {
            assert_eq!(v["author_id"], json!(st.users[cm.author as usize].id.to_string()));
            assert_eq!(v["text"], json!(&*cm.body));
            assert_eq!(v.as_object().unwrap().len(), 6);
        }
    }

    #[test]
    fn comments_and_replies_random() {
        for seed in 0..6u64 {
            let rows = random_graph(seed + 100, 10, 150);
            let st = rows.load(false, None);
            let mut checked = 0;
            for viewer in 0..st.users.len() as Uid {
                if !st.users[viewer as usize].active {
                    continue;
                }
                let vid = st.users[viewer as usize].id;
                for p in 0..st.posts.len() as Pid {
                    let pr = post_ref(&st, p);
                    let mut top: Vec<Cid> = (0..st.comments.len() as Cid)
                        .filter(|&c| st.comments[c as usize].post == p && st.comments[c as usize].parent.is_none())
                        .collect();
                    top.sort_by(|a, b| st.comments[*b as usize].id.cmp(&st.comments[*a as usize].id));
                    let post = &st.posts[p as usize];
                    let visible = post.live && user_ok(&st, viewer, post.author);
                    let (o, _) = call(&st, vid, "read_comments", json!({"post": pr}), NOW);
                    if !visible {
                        assert_eq!(o, "not_found");
                        continue;
                    }
                    let (items, _) = all_pages(&st, vid, "read_comments", json!({"post": pr}), "comments", NOW);
                    let got = ids(&Value::Array(items.clone()), "comment_id");
                    assert_eq!(got, top.iter().map(|&c| st.comments[c as usize].id.to_string()).collect::<Vec<_>>());
                    for (it, &c) in items.iter().zip(&top) {
                        check_comment_view(&st, viewer, c, it);
                        let cid = st.comments[c as usize].id.to_string();
                        let cref = json!({"comment_id": cid, "top_comment_id": cid});
                        let (ritems, _) = all_pages(&st, vid, "read_replies", json!({"post": pr, "comment": cref}), "comments", NOW);
                        let mut want = Vec::new();
                        naive_dfs(&st, c, &mut want);
                        assert_eq!(
                            ids(&Value::Array(ritems.clone()), "comment_id"),
                            want.iter().map(|&x| st.comments[x as usize].id.to_string()).collect::<Vec<_>>()
                        );
                        for (ri, &wc) in ritems.iter().zip(&want) {
                            check_comment_view(&st, viewer, wc, ri);
                        }
                        checked += 1;
                    }
                }
            }
            assert!(checked > 0);
        }
    }

    #[test]
    fn comment_paging_sizes() {
        let mut st = State::new();
        let me = Uuid::from_u128(1);
        st.apply_user(me, "me", "Me", true, 1, 0, None);
        let post = mkid(NOW - 10, 1);
        st.apply_post(me, post, NOW - 10, "p", None, true, 1, None);
        let mut tops = Vec::new();
        for i in 0..120u64 {
            let id = mkid(NOW - 5000 + i as i64, 1000 + i);
            st.apply_comment(id, id, me, post, me, None, 0, "c", i != 7, if i == 7 { 2 } else { 1 }, 0);
            tops.push(id);
        }
        for j in 0..250u64 {
            let id = mkid(NOW - 4000 + j as i64, 5000 + j);
            st.apply_comment(tops[0], id, me, post, me, Some(tops[0]), 1, "r", true, 1, 0);
        }
        let pr = json!({"author_id": me.to_string(), "post_id": post.to_string()});
        let (items, sizes) = all_pages(&st, me, "read_comments", json!({"post": pr}), "comments", NOW);
        assert_eq!(sizes, vec![50, 50, 20]);
        let got = ids(&Value::Array(items.clone()), "comment_id");
        assert_eq!(got, tops.iter().rev().map(|t| t.to_string()).collect::<Vec<_>>());
        assert_eq!(items[120 - 1 - 7]["placeholder"], json!(true));
        let cref = json!({"comment_id": tops[0].to_string(), "top_comment_id": tops[0].to_string()});
        let (ritems, rsizes) = all_pages(&st, me, "read_replies", json!({"post": pr, "comment": cref}), "comments", NOW);
        assert_eq!(rsizes, vec![100, 100, 51]);
        assert_eq!(ritems[0]["comment_id"], json!(tops[0].to_string()));
        let rid = ids(&Value::Array(ritems), "comment_id");
        assert!(rid[1..].windows(2).all(|w| w[0] < w[1]));
        // A deleted comment is a valid subject, shown as a placeholder.
        let c7 = json!({"comment_id": tops[7].to_string(), "top_comment_id": tops[7].to_string()});
        let (o, r) = call(&st, me, "read_replies", json!({"post": pr, "comment": c7}), NOW);
        assert_eq!(o, "ok");
        assert_eq!(r["comments"][0]["placeholder"], json!(true));
        let bad = json!({"comment_id": tops[1].to_string(), "top_comment_id": tops[2].to_string()});
        assert_eq!(call(&st, me, "read_replies", json!({"post": pr, "comment": bad}), NOW).0, "not_found");
    }

    #[test]
    fn deep_thread_dfs_order() {
        let mut st = State::new();
        let me = Uuid::from_u128(1);
        st.apply_user(me, "me", "Me", true, 1, 0, None);
        let post = mkid(NOW - 10, 1);
        st.apply_post(me, post, NOW - 10, "p", None, true, 1, None);
        let mk = |n: u64| mkid(NOW - 4000 + n as i64, n);
        // 1 -> (2 -> (4), 3 -> (5 -> 6)), inserted in non-DFS order
        let spec = [(1u64, None), (3, Some(1)), (2, Some(1)), (5, Some(3)), (4, Some(2)), (6, Some(5))];
        for (n, par) in spec {
            let depth = if par.is_none() { 0 } else { 1 };
            st.apply_comment(mk(1), mk(n), me, post, me, par.map(mk), depth, "c", true, 1, 0);
        }
        let pr = json!({"author_id": me.to_string(), "post_id": post.to_string()});
        let cref = json!({"comment_id": mk(1).to_string(), "top_comment_id": mk(1).to_string()});
        let (_, r) = call(&st, me, "read_replies", json!({"post": pr, "comment": cref}), NOW);
        let want: Vec<String> = [1u64, 2, 4, 3, 5, 6].iter().map(|&n| mk(n).to_string()).collect();
        assert_eq!(ids(&r["comments"], "comment_id"), want);
        let cref = json!({"comment_id": mk(3).to_string(), "top_comment_id": mk(1).to_string()});
        let (_, r) = call(&st, me, "read_replies", json!({"post": pr, "comment": cref}), NOW);
        assert_eq!(ids(&r["comments"], "comment_id"), [3u64, 5, 6].iter().map(|&n| mk(n).to_string()).collect::<Vec<_>>());
        assert_eq!(r["comments"][0]["parent_id"], json!(mk(1).to_string()));
    }

    #[test]
    fn following_and_lookups() {
        let mut st = State::new();
        for i in 1..=250u128 {
            st.apply_user(Uuid::from_u128(i), &format!("u{i}"), "N", i % 10 != 0, 1, 0, None);
        }
        for i in 2..=250u128 {
            st.apply_edge(Uuid::from_u128(1), Uuid::from_u128(252 - i), true, 1, 0);
        }
        let me = Uuid::from_u128(1);
        let (items, sizes) = all_pages(&st, me, "list_following", json!({}), "users", NOW);
        assert_eq!(sizes, vec![100, 100, 49]);
        let got: Vec<Uuid> = items.iter().map(|x| Uuid::parse_str(x.as_str().unwrap()).unwrap()).collect();
        assert!(got.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(got.len(), 249); // deleted followees included
        let (o, r) = call(&st, me, "lookup_user", json!({"user_id": Uuid::from_u128(5).to_string()}), NOW);
        assert_eq!(o, "ok");
        assert_eq!(r, json!({"user_id": Uuid::from_u128(5).to_string(), "handle": "u5", "display_name": "N"}));
        assert_eq!(call(&st, me, "lookup_handle", json!({"handle": "u5"}), NOW).1["user_id"], json!(Uuid::from_u128(5).to_string()));
        assert_eq!(call(&st, me, "lookup_user", json!({"user_id": Uuid::from_u128(10).to_string()}), NOW).0, "not_found");
        assert_eq!(call(&st, me, "lookup_handle", json!({"handle": "u10"}), NOW).0, "not_found");
        assert_eq!(call(&st, me, "lookup_handle", json!({"handle": "nobody"}), NOW).0, "not_found");
        assert_eq!(call(&st, me, "lookup_handle", json!({}), NOW).0, "invalid");
        assert_eq!(call(&st, me, "lookup_user", json!({"user_id": "x"}), NOW).0, "invalid");
        st.apply_block(Uuid::from_u128(1), Uuid::from_u128(5), false, true, 1, 0);
        assert_eq!(call(&st, me, "lookup_user", json!({"user_id": Uuid::from_u128(5).to_string()}), NOW).0, "not_found");
        assert_eq!(call(&st, Uuid::from_u128(5), "lookup_handle", json!({"handle": "u1"}), NOW).0, "not_found");
        assert_eq!(call(&st, me, "lookup_user", json!({"user_id": me.to_string()}), NOW).0, "ok");
        assert_eq!(call(&st, Uuid::from_u128(10), "list_following", json!({}), NOW).0, "not_found");
    }

    #[test]
    fn cursor_misuse() {
        let rows = random_graph(9, 10, 500);
        let st = rows.load(true, None);
        let s = signer();
        let viewer = st
            .users
            .iter()
            .enumerate()
            .filter(|(i, u)| u.active && feed_naive(&st, *i as Uid, NOW).len() > 50)
            .map(|(_, u)| u.id)
            .next()
            .expect("a viewer with more than one feed page");
        let other = st.users.iter().find(|u| u.active && u.id != viewer).unwrap().id;
        let (_, r) = call(&st, viewer, "read_feed", json!({}), NOW);
        let c = r["next_cursor"].as_str().unwrap().to_string();
        assert_eq!(call(&st, viewer, "read_feed", json!({"cursor": c}), NOW + 299_000).0, "ok");
        assert_eq!(call(&st, viewer, "read_feed", json!({"cursor": c}), NOW + 301_000).0, "restart_paging");
        assert_eq!(call(&st, other, "read_feed", json!({"cursor": c}), NOW).0, "restart_paging");
        assert_eq!(call(&st, viewer, "read_feed", json!({"cursor": "garbage"}), NOW).0, "invalid");
        let mut t = c.clone().into_bytes();
        let n = t.len() - 3;
        t[n] = if t[n] == b'A' { b'B' } else { b'A' };
        assert_eq!(call(&st, viewer, "read_feed", json!({"cursor": String::from_utf8(t).unwrap()}), NOW).0, "invalid");
        assert_eq!(call(&st, viewer, "read_feed", json!({"cursor": 5}), NOW).0, "invalid");
        // wrong kind
        let exp = NOW / 1000 + 100;
        let fol = s.sign(&Cursor::Following { viewer, expires_s: exp, last: Uuid::nil() });
        assert_eq!(call(&st, viewer, "read_feed", json!({"cursor": fol}), NOW).0, "restart_paging");
        assert_eq!(call(&st, viewer, "list_following", json!({"cursor": c}), NOW).0, "restart_paging");
        // another subject
        let (a1, a2) = (st.users[0].id, st.users[1].id);
        let ac = s.sign(&Cursor::Author { viewer, expires_s: exp, author: a1, below: Uuid::max() });
        assert_eq!(call(&st, viewer, "read_author_posts", json!({"author_id": a2.to_string(), "cursor": ac}), NOW).0, "restart_paging");
        let pr = post_ref(&st, 0);
        let cc = s.sign(&Cursor::Comments { viewer, expires_s: exp, post: Uuid::from_u128(77), below: Uuid::max() });
        assert_eq!(call(&st, viewer, "read_comments", json!({"post": pr, "cursor": cc}), NOW).0, "restart_paging");
        let rc = s.sign(&Cursor::Replies { viewer, expires_s: exp, comment: Uuid::from_u128(1), last: Uuid::nil() });
        let cref = json!({"comment_id": Uuid::from_u128(2).to_string(), "top_comment_id": Uuid::from_u128(2).to_string()});
        assert_eq!(call(&st, viewer, "read_replies", json!({"post": pr, "comment": cref, "cursor": rc}), NOW).0, "restart_paging");
    }
}
