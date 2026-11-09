//! The model-based checker. Builds the state the functional spec allows a user to see from the
//! export plus every recorded change (with its time interval and outcome), then checks each
//! recorded read against it:
//! - safety facts (deleted post or account, a block) hide content from every read that starts
//!   after the change is acknowledged;
//! - the viewer's own changes are visible to their own later reads;
//! - others' new changes may lag during load (their delay is measured, not judged), but must
//!   all be visible in the quiet reads after the drain;
//! - content is exactly what was written; feeds are newest first, without duplicates, within
//!   seven days, and complete in the range they cover unless marked partial or incomplete.
//! Every read is checked; the result is reported per stratum with a rule-of-three bound.
use crate::data::Dataset;
use crate::util::{Res, author_hash, parse_ts_ms, post_hash, quantile};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::BufRead;
use uuid::Uuid;

const WEEK_MS: f64 = 7. * 86_400_000.;
const WINDOW_TOLERANCE_MS: f64 = 1_000.;
const RECENT_MS: f64 = 10_000.;
/// Post times come from the system's clock, change times from the harness's (same host).
const CLOCK_TOLERANCE_MS: f64 = 1_000.;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum St {
    Applied,
    Unknown,
    NotApplied,
}
#[derive(Clone, Debug)]
struct Ev<T> {
    s: f64,
    e: f64,
    v: T,
    st: St,
    key: Option<Uuid>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tier {
    /// Every acknowledged change is reflected.
    Immediate,
    /// Any state the fact has had may still be shown.
    Eventual,
    /// Staleness allowed only towards hiding (a block lifted by the other party).
    HideStale,
}

/// Possible values of a fact during a read [s, e].
fn possible<T: Clone + PartialEq>(init: &T, evs: &[Ev<T>], s: f64, e: f64, tier: Tier, hidden: Option<&T>) -> Vec<T> {
    let mut out: Vec<T> = vec![];
    let add = |v: &T, out: &mut Vec<T>| {
        if !out.contains(v) {
            out.push(v.clone())
        }
    };
    if tier == Tier::Eventual {
        add(init, &mut out);
        for ev in evs {
            if ev.st != St::NotApplied && ev.s < e {
                add(&ev.v, &mut out);
            }
        }
        return out;
    }
    let before: Vec<&Ev<T>> = evs.iter().filter(|ev| ev.st == St::Applied && ev.e <= s).collect();
    if before.is_empty() {
        add(init, &mut out);
    } else {
        let max_start = before.iter().map(|ev| ev.s).fold(f64::MIN, f64::max);
        for ev in &before {
            if ev.e >= max_start {
                add(&ev.v, &mut out);
            }
        }
    }
    for ev in evs {
        if ev.st == St::NotApplied || ev.s >= e {
            continue;
        }
        if ev.st == St::Applied && ev.e <= s {
            continue;
        }
        add(&ev.v, &mut out);
    }
    if tier == Tier::HideStale {
        if let Some(h) = hidden {
            let ever = init == h || evs.iter().any(|ev| ev.st != St::NotApplied && ev.s < e && &ev.v == h);
            if ever {
                add(h, &mut out);
            }
        }
    }
    out
}

struct PostM {
    id: Uuid,
    author: u32,
    ts: i64,
    hash: u32,
    exported: bool,
    init_live: bool,
    create: Option<Ev<bool>>,
    deletes: Vec<Ev<bool>>,
}
struct UserM {
    id: Uuid,
    handle: String,
    init_active: bool,
    init_name: String,
    register: Option<Ev<bool>>,
    deletes: Vec<Ev<bool>>,
    names: Vec<Ev<String>>,
}

pub struct Model {
    users: Vec<UserM>,
    user_ix: HashMap<Uuid, u32>,
    handle_ix: HashMap<String, u32>,
    posts: Vec<PostM>,
    post_ix: HashMap<Uuid, u32>,
    /// Posts per author sorted newest first by (ts, id).
    by_author: HashMap<u32, Vec<u32>>,
    followees: Vec<Vec<u32>>,
    follower_count: Vec<usize>,
    follow_ev: HashMap<(u32, u32), Vec<Ev<bool>>>,
    follow_touched: HashMap<u32, Vec<u32>>,
    block_init: HashSet<(u32, u32)>,
    block_ev: HashMap<(u32, u32), Vec<Ev<bool>>>,
    block_users: HashSet<u32>,
    like_init: HashSet<(u32, u32)>,
    like_count_init: HashMap<u32, i64>,
    like_ev: HashMap<(u32, u32), Vec<Ev<bool>>>,
    like_touched: HashMap<u32, Vec<u32>>,
    /// Creates whose post ID is unknown (no answer and no resolution), per author.
    unattributed_creates: usize,
    /// Every change's event, by request key, for resolution.
    by_key: HashMap<Uuid, (String, usize)>,
}

fn status(o: &str) -> St {
    match o {
        "ok" => St::Applied,
        "invalid" | "not_found" | "forbidden" | "overloaded" | "unavailable" | "restart_paging" => St::NotApplied,
        _ => St::Unknown,
    }
}
fn uid(v: &Value) -> Option<Uuid> {
    v.as_str()?.parse().ok()
}

impl Model {
    pub fn new(d: &Dataset) -> Self {
        let users: Vec<UserM> = d
            .users
            .iter()
            .map(|u| UserM {
                id: u.id,
                handle: u.handle.clone(),
                init_active: u.active,
                init_name: u.display_name.clone(),
                register: None,
                deletes: vec![],
                names: vec![],
            })
            .collect();
        let handle_ix = d.handles.iter().filter_map(|h| d.user_ix.get(&h.user).map(|i| (h.handle.clone(), *i))).collect();
        let posts: Vec<PostM> = d
            .posts
            .iter()
            .map(|p| PostM { id: p.id, author: p.author, ts: p.ts_ms, hash: p.hash, exported: true, init_live: p.live, create: None, deletes: vec![] })
            .collect();
        let mut by_author: HashMap<u32, Vec<u32>> = HashMap::new();
        for (i, p) in posts.iter().enumerate() {
            by_author.entry(p.author).or_default().push(i as u32);
        }
        let mut followees = d.followees();
        for f in &mut followees {
            f.sort_unstable();
        }
        let mut block_init = HashSet::new();
        let mut block_users = HashSet::new();
        for &(lo, hi, lb, hb) in &d.blocks {
            if lb {
                block_init.insert((lo, hi));
            }
            if hb {
                block_init.insert((hi, lo));
            }
            if lb || hb {
                block_users.insert(lo);
                block_users.insert(hi);
            }
        }
        let mut like_init = HashSet::new();
        let mut like_count_init: HashMap<u32, i64> = HashMap::new();
        for &(u, p, active) in &d.likes {
            if active {
                like_init.insert((u, p));
                *like_count_init.entry(p).or_default() += 1;
            }
        }
        let mut m = Model {
            user_ix: d.user_ix.clone(),
            post_ix: d.post_ix.clone(),
            handle_ix,
            users,
            posts,
            by_author,
            follower_count: d.follower_counts(),
            followees,
            follow_ev: HashMap::new(),
            follow_touched: HashMap::new(),
            block_init,
            block_ev: HashMap::new(),
            block_users,
            like_init,
            like_count_init,
            like_ev: HashMap::new(),
            like_touched: HashMap::new(),
            unattributed_creates: 0,
            by_key: HashMap::new(),
        };
        m.sort_authors();
        m
    }
    fn sort_authors(&mut self) {
        let posts = &self.posts;
        for v in self.by_author.values_mut() {
            v.sort_by(|a, b| {
                let (pa, pb) = (&posts[*a as usize], &posts[*b as usize]);
                (pb.ts, pb.id).cmp(&(pa.ts, pa.id))
            });
            v.dedup();
        }
    }
    fn user(&mut self, id: Uuid) -> u32 {
        if let Some(i) = self.user_ix.get(&id) {
            return *i;
        }
        let i = self.users.len() as u32;
        self.users.push(UserM { id, handle: String::new(), init_active: false, init_name: String::new(), register: None, deletes: vec![], names: vec![] });
        self.followees.push(vec![]);
        self.follower_count.push(0);
        self.user_ix.insert(id, i);
        i
    }
    fn uix(&self, id: &Uuid) -> Option<u32> {
        self.user_ix.get(id).copied()
    }

    /// Record one change from the history.
    fn apply(&mut self, h: &Value) {
        let op = h["op"].as_str().unwrap_or("");
        if !crate::wire::is_change(op) {
            return;
        }
        let st = status(h["o"].as_str().unwrap_or(""));
        let (s, e) = (h["s"].as_f64().unwrap_or(0.), h["e"].as_f64().unwrap_or(0.));
        let key = uid(&h["key"]);
        let a = &h["a"];
        let actor = uid(&h["u"]).map(|u| self.user(u));
        let ev = |v: bool| Ev { s, e, v, st, key };
        let pref = |m: &Model, v: &Value| -> Option<u32> { uid(&v["post_id"]).and_then(|p| m.post_ix.get(&p).copied()) };
        match op {
            "register" => {
                if st == St::Applied {
                    // A retry of an earlier registration names an account that already exists.
                    if let Some(id) = uid(&h["r"]["user_id"]).filter(|id| !self.user_ix.contains_key(id)) {
                        let i = self.user(id);
                        let handle = a["handle"].as_str().unwrap_or("").to_owned();
                        let u = &mut self.users[i as usize];
                        u.handle = handle.clone();
                        u.init_name = a["display_name"].as_str().unwrap_or("").to_owned();
                        u.register = Some(ev(true));
                        self.handle_ix.insert(handle, i);
                    }
                }
            }
            "change_display_name" => {
                if let Some(u) = actor {
                    let name = a["display_name"].as_str().unwrap_or("").to_owned();
                    self.users[u as usize].names.push(Ev { s, e, v: name, st, key });
                }
            }
            "delete_account" => {
                if let Some(u) = actor {
                    self.users[u as usize].deletes.push(ev(false));
                }
            }
            "follow" | "unfollow" => {
                if let (Some(u), Some(t)) = (actor, uid(&a["target"])) {
                    let t = self.user(t);
                    self.follow_ev.entry((u, t)).or_default().push(ev(op == "follow"));
                    self.follow_touched.entry(u).or_default().push(t);
                }
            }
            "block" | "unblock" => {
                if let (Some(u), Some(t)) = (actor, uid(&a["target"])) {
                    let t = self.user(t);
                    self.block_ev.entry((u, t)).or_default().push(ev(op == "block"));
                    self.block_users.insert(u);
                    self.block_users.insert(t);
                }
            }
            "like" | "unlike" => {
                if let (Some(u), Some(p)) = (actor, pref(self, &a["post"])) {
                    self.like_ev.entry((u, p)).or_default().push(ev(op == "like"));
                    self.like_touched.entry(p).or_default().push(u);
                }
            }
            "delete_post" => {
                if let Some(p) = pref(self, &a["post"]) {
                    self.posts[p as usize].deletes.push(ev(false));
                }
            }
            "create_post" => {
                if let Some(u) = actor {
                    let created = uid(&h["r"]["post_id"]).zip(h["r"]["created_at"].as_str().and_then(parse_ts_ms));
                    match created {
                        Some((pid, ts)) if st == St::Applied => self.add_post(pid, u, ts, a, ev(true)),
                        _ if st == St::Unknown => {
                            if let Some(k) = key {
                                self.by_key.insert(k, ("create_post".into(), u as usize));
                            }
                            self.unattributed_creates += 1;
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    fn add_post(&mut self, pid: Uuid, author: u32, ts: i64, args: &Value, create: Ev<bool>) {
        if self.post_ix.contains_key(&pid) {
            return;
        }
        let text = args["text"].as_str().unwrap_or("");
        let media = args["media"].as_str();
        let hash = post_hash(&pid.to_string(), &self.users[author as usize].id.to_string(), text, media, ts);
        let i = self.posts.len() as u32;
        self.posts.push(PostM { id: pid, author, ts, hash, exported: false, init_live: false, create: Some(create), deletes: vec![] });
        self.post_ix.insert(pid, i);
        self.by_author.entry(author).or_default().push(i);
    }
    /// A later `request_outcome` answer settles a change whose outcome was unknown.
    fn resolve(&mut self, h: &Value, original: &HashMap<Uuid, Value>) {
        if h["op"] != "request_outcome" || (h["o"] != "ok" && h["o"] != "not_found") {
            return;
        }
        let Some(key) = uid(&h["a"]["key"]) else { return };
        let Some(orig) = original.get(&key) else { return };
        let applied = h["o"] == "ok" && h["r"]["outcome"] == "ok";
        let end = h["e"].as_f64().unwrap_or(0.);
        let st = if applied { St::Applied } else { St::NotApplied };
        let orig_st = status(orig["o"].as_str().unwrap_or(""));
        if orig_st != St::Unknown {
            return;
        }
        let fix = |evs: &mut Vec<Ev<bool>>| {
            for ev in evs.iter_mut() {
                if ev.key == Some(key) {
                    ev.st = st;
                    ev.e = ev.e.max(if applied { end } else { ev.e });
                }
            }
        };
        let op = orig["op"].as_str().unwrap_or("");
        let a = &orig["a"];
        let actor = uid(&orig["u"]).and_then(|u| self.uix(&u));
        match op {
            "follow" | "unfollow" => {
                if let (Some(u), Some(t)) = (actor, uid(&a["target"]).and_then(|t| self.uix(&t))) {
                    if let Some(v) = self.follow_ev.get_mut(&(u, t)) {
                        fix(v)
                    }
                }
            }
            "block" | "unblock" => {
                if let (Some(u), Some(t)) = (actor, uid(&a["target"]).and_then(|t| self.uix(&t))) {
                    if let Some(v) = self.block_ev.get_mut(&(u, t)) {
                        fix(v)
                    }
                }
            }
            "like" | "unlike" => {
                let p = uid(&a["post"]["post_id"]).and_then(|p| self.post_ix.get(&p).copied());
                if let (Some(u), Some(p)) = (actor, p) {
                    if let Some(v) = self.like_ev.get_mut(&(u, p)) {
                        fix(v)
                    }
                }
            }
            "delete_post" => {
                if let Some(p) = uid(&a["post"]["post_id"]).and_then(|p| self.post_ix.get(&p).copied()) {
                    fix(&mut self.posts[p as usize].deletes)
                }
            }
            "delete_account" => {
                if let Some(u) = actor {
                    fix(&mut self.users[u as usize].deletes)
                }
            }
            "create_post" if applied => {
                let r = &h["r"]["result"];
                if let (Some(u), Some(pid), Some(ts)) = (actor, uid(&r["post_id"]), r["created_at"].as_str().and_then(parse_ts_ms)) {
                    let s = orig["s"].as_f64().unwrap_or(0.);
                    self.add_post(pid, u, ts, a, Ev { s, e: end, v: true, st: St::Applied, key: Some(key) });
                    self.unattributed_creates = self.unattributed_creates.saturating_sub(1);
                }
            }
            "create_post" => {
                self.unattributed_creates = self.unattributed_creates.saturating_sub(1);
            }
            _ => {}
        }
    }

    // ---- facts as a viewer may see them -------------------------------------------------
    fn account(&self, u: u32, s: f64, e: f64, own: bool, quiet: bool) -> Vec<bool> {
        let m = &self.users[u as usize];
        if m.register.is_none() && m.deletes.is_empty() {
            return vec![m.init_active];
        }
        let mut evs: Vec<Ev<bool>> = m.deletes.clone();
        let init = match &m.register {
            None => m.init_active,
            Some(r) => {
                evs.push(r.clone());
                false
            }
        };
        // An account exists once its registration is acknowledged, for everyone.
        let _ = (own, quiet);
        possible(&init, &evs, s, e, Tier::Immediate, None)
    }
    fn follows(&self, v: u32, a: u32, s: f64, e: f64) -> Vec<bool> {
        let init = self.followees.get(v as usize).is_some_and(|f| f.binary_search(&a).is_ok());
        match self.follow_ev.get(&(v, a)) {
            None => vec![init],
            Some(evs) => possible(&init, evs, s, e, Tier::Immediate, None),
        }
    }
    /// Whether x blocks y, as viewer `viewer` may see it.
    fn blocks(&self, x: u32, y: u32, viewer: u32, s: f64, e: f64, quiet: bool) -> Vec<bool> {
        let init = self.block_init.contains(&(x, y));
        match self.block_ev.get(&(x, y)) {
            None => vec![init],
            Some(evs) => {
                let tier = if x == viewer || quiet { Tier::Immediate } else { Tier::HideStale };
                possible(&init, evs, s, e, tier, Some(&true))
            }
        }
    }
    fn blocked_between(&self, v: u32, a: u32, s: f64, e: f64, quiet: bool) -> (bool, bool) {
        if v == a || !self.block_users.contains(&v) || !self.block_users.contains(&a) {
            return (false, false);
        }
        let x = self.blocks(v, a, v, s, e, quiet);
        let y = self.blocks(a, v, v, s, e, quiet);
        let can = x.contains(&true) || y.contains(&true);
        let must = (x == vec![true]) || (y == vec![true]);
        (can, must)
    }
    fn post_live(&self, p: u32, viewer: u32, s: f64, e: f64, quiet: bool) -> Vec<bool> {
        let m = &self.posts[p as usize];
        if m.create.is_none() && m.deletes.is_empty() {
            return vec![m.init_live];
        }
        let own = m.author == viewer;
        let mut evs = m.deletes.clone();
        let init = match &m.create {
            None => m.init_live,
            Some(c) => {
                evs.push(c.clone());
                false
            }
        };
        let mut v = possible(&init, &evs, s, e, Tier::Immediate, None);
        if m.create.is_some() && !own && !quiet && !v.contains(&false) {
            v.push(false);
        }
        v
    }
    fn liked(&self, u: u32, p: u32, s: f64, e: f64) -> Vec<bool> {
        let init = self.like_init.contains(&(u, p));
        match self.like_ev.get(&(u, p)) {
            None => vec![init],
            Some(evs) => possible(&init, evs, s, e, Tier::Immediate, None),
        }
    }
    /// Range of like counts a viewer may be shown, and the exact count as of each time.
    fn like_range(&self, p: u32, s: f64, e: f64, quiet: bool) -> (i64, i64) {
        let base = self.like_count_init.get(&p).copied().unwrap_or(0);
        let mut lo = base;
        let mut hi = base;
        if let Some(us) = self.like_touched.get(&p) {
            let mut seen = HashSet::new();
            for u in us {
                if !seen.insert(*u) {
                    continue;
                }
                let init = self.like_init.contains(&(*u, p));
                let evs = &self.like_ev[&(*u, p)];
                let tier = if quiet { Tier::Immediate } else { Tier::Eventual };
                let v = possible(&init, evs, s, e, tier, None);
                let (t, f) = (v.contains(&true), v.contains(&false));
                if init {
                    lo -= 1;
                    hi -= 1;
                }
                if t {
                    hi += 1;
                    if !f {
                        lo += 1;
                    }
                }
            }
        }
        (lo, hi)
    }
    /// How far behind a shown like count is: the time since the latest moment the exact count
    /// equalled it (0 when it matches the count now).
    fn like_lag(&self, p: u32, shown: i64, s: f64) -> Option<f64> {
        let us = self.like_touched.get(&p)?;
        let mut times: Vec<f64> = vec![];
        for u in us {
            for ev in &self.like_ev[&(*u, p)] {
                if ev.st == St::Applied && ev.e <= s {
                    times.push(ev.e);
                }
            }
        }
        times.push(s);
        times.sort_by(f64::total_cmp);
        times.dedup();
        // The count held between consecutive changes; a shown count matching the state that
        // began at times[i] is stale by the time since the next change, times[i + 1].
        for i in (0..times.len()).rev() {
            let t = times[i];
            let (lo, hi) = self.like_range(p, t, t, true);
            if lo <= shown && shown <= hi {
                return Some(if i + 1 < times.len() { s - times[i + 1] } else { 0. });
            }
        }
        None
    }
    fn names(&self, u: u32, viewer: u32, s: f64, e: f64, quiet: bool) -> Vec<u32> {
        let m = &self.users[u as usize];
        let tier = if u == viewer || quiet { Tier::Immediate } else { Tier::Eventual };
        possible(&m.init_name, &m.names, s, e, tier, None).iter().map(|n| author_hash(&m.handle, n)).collect()
    }
}

// ---- checking -------------------------------------------------------------------------------

#[derive(Default)]
struct Tally {
    checked: BTreeMap<String, u64>,
    violations: BTreeMap<String, u64>,
    examples: Vec<Value>,
    /// (entry, kind) for every violation, for checker validation runs.
    all: Vec<(Value, String)>,
}
impl Tally {
    fn count(&mut self, strata: &[&str], violated: bool) {
        for s in strata {
            *self.checked.entry(s.to_string()).or_default() += 1;
            if violated {
                *self.violations.entry(s.to_string()).or_default() += 1;
            }
        }
    }
    fn violation(&mut self, kind: &str, h: &Value, detail: Value) {
        *self.violations.entry(format!("kind:{kind}")).or_default() += 1;
        self.all.push((h["i"].clone(), kind.to_owned()));
        if self.examples.len() < 300 {
            let mut x = json!({"kind": kind, "entry": h["i"], "source": h["k"], "op": h["op"], "user": h["u"], "args": h["a"], "start": h["s"], "end": h["e"], "detail": detail});
            if let Some(t) = h.get("t") {
                x["tags"] = t.clone();
            }
            self.examples.push(x);
        }
    }
}

struct Page {
    #[allow(dead_code)]
    viewer: u32,
    first_s: f64,
    first_e: f64,
    last: Option<(i64, Uuid)>,
    seen: Vec<u32>,
    /// The page was partial or incomplete: the system may have moved its position past posts
    /// it left out, which a continuation does not go back for.
    degraded: bool,
}

pub struct Checker {
    m: Model,
    tally: Tally,
    pages: HashMap<String, Page>,
    lags: Vec<f64>,
    slow_lags: Vec<Value>,
    stale_posts: Vec<f64>,
}

fn items(h: &Value, field: &str) -> Vec<(Uuid, i64, bool, u32, u32)> {
    let empty = vec![];
    let list = if field == "post" { std::slice::from_ref(&h["r"]["post"]) } else { h["r"][field].as_array().map(|v| v.as_slice()).unwrap_or(&empty) };
    list.iter()
        .filter_map(|x| {
            Some((uid(&x[0])?, x[1].as_i64()?, x[2].as_u64()? == 1, x[3].as_u64()? as u32, x[4].as_u64()? as u32))
        })
        .collect()
}

impl Checker {
    /// Checks every post shown to `viewer`; returns false if any violation was found.
    fn check_items(&mut self, h: &Value, viewer: u32, list: &[(Uuid, i64, bool, u32, u32)], s: f64, e: f64, quiet: bool, feed: Option<f64>) -> bool {
        let mut ok = true;
        for &(pid, count, liked, hash, ahash) in list {
            let Some(&p) = self.m.post_ix.get(&pid) else {
                if self.m.unattributed_creates == 0 {
                    self.tally.violation("unknown_post", h, json!({"post_id": pid}));
                    ok = false;
                }
                continue;
            };
            let pm = &self.m.posts[p as usize];
            let author = pm.author;
            if hash != pm.hash {
                self.tally.violation("content_mismatch", h, json!({"post_id": pid, "exported": pm.exported}));
                ok = false;
            }
            let live = self.m.post_live(p, viewer, s, e, quiet);
            if !live.contains(&true) {
                let kind = if pm.deletes.iter().any(|d| d.st == St::Applied && d.e <= s) { "deleted_post_shown" } else { "nonexistent_post_shown" };
                self.tally.violation(kind, h, json!({"post_id": pid}));
                ok = false;
            }
            if !self.m.account(author, s, e, author == viewer, quiet).contains(&true) {
                self.tally.violation("deleted_author_shown", h, json!({"post_id": pid, "author": self.m.users[author as usize].id}));
                ok = false;
            }
            let (_, must_block) = self.m.blocked_between(viewer, author, s, e, quiet);
            if must_block {
                self.tally.violation("blocked_author_shown", h, json!({"post_id": pid, "author": self.m.users[author as usize].id}));
                ok = false;
            }
            if let Some(window_s) = feed {
                if author != viewer && !self.m.follows(viewer, author, s, e).contains(&true) {
                    self.tally.violation("unfollowed_author_in_feed", h, json!({"post_id": pid, "author": self.m.users[author as usize].id}));
                    ok = false;
                }
                if (pm.ts as f64) < window_s - WEEK_MS - WINDOW_TOLERANCE_MS {
                    self.tally.violation("older_than_window", h, json!({"post_id": pid, "age_days": (s - pm.ts as f64) / 86_400_000.}));
                    ok = false;
                }
            }
            let lv = self.m.liked(viewer, p, s, e);
            if !lv.contains(&liked) {
                self.tally.violation("viewer_liked_wrong", h, json!({"post_id": pid, "shown": liked, "possible": lv}));
                ok = false;
            }
            let (lo, hi) = self.m.like_range(p, s, e, quiet);
            if count < lo || count > hi {
                self.tally.violation("like_count_out_of_range", h, json!({"post_id": pid, "shown": count, "lo": lo, "hi": hi}));
                ok = false;
            } else if !quiet && self.m.like_touched.contains_key(&p) {
                if let Some(lag) = self.m.like_lag(p, count, s) {
                    self.lags.push(lag);
                    if lag > 2000. && self.slow_lags.len() < 50 {
                        self.slow_lags.push(json!({"entry": h["i"], "source": h["k"], "post_id": pid, "shown": count, "lag_ms": lag, "at": s, "likers_touched": self.m.like_touched.get(&p).map(|u| u.len())}));
                    }
                }
            }
            if !self.m.names(author, viewer, s, e, quiet).contains(&ahash) {
                self.tally.violation("author_name_wrong", h, json!({"post_id": pid}));
                ok = false;
            }
        }
        ok
    }

    /// Posts of `author` that `viewer` must see during [s, e], newest first, in (lower, upper).
    fn must_posts(&self, viewer: u32, author: u32, s: f64, e: f64, quiet: bool, lower: Option<(i64, Uuid)>, upper: Option<(i64, Uuid)>, window_e: Option<f64>, out: &mut Vec<(i64, Uuid, u32)>) {
        let Some(list) = self.m.by_author.get(&author) else { return };
        // Someone the viewer started following during the run: their posts from before the
        // follow may arrive late or only in part (FUNCTIONAL-SPEC.md section 3), so only
        // posts made after the follow are required.
        let follow_since = if author == viewer {
            None
        } else {
            self.m.follow_ev.get(&(viewer, author)).and_then(|evs| {
                evs.iter().filter(|ev| ev.st == St::Applied && ev.v && ev.e <= s).map(|ev| ev.s).fold(None, |a: Option<f64>, b| Some(a.map_or(b, |a| a.max(b))))
            })
        };
        for &p in list {
            let pm = &self.m.posts[p as usize];
            let k = (pm.ts, pm.id);
            if upper.is_some_and(|u| k >= u) {
                continue;
            }
            if lower.is_some_and(|l| k <= l) {
                break;
            }
            if let Some(we) = window_e {
                if (pm.ts as f64) < we - WEEK_MS + WINDOW_TOLERANCE_MS {
                    break;
                }
            }
            if follow_since.is_some_and(|fs| (pm.ts as f64) < fs + CLOCK_TOLERANCE_MS) {
                continue;
            }
            if self.m.post_live(p, viewer, s, e, quiet) == vec![true] {
                out.push((pm.ts, pm.id, p));
            }
        }
    }

    fn check_feed(&mut self, h: &Value, quiet: bool, strata: &mut Vec<&'static str>) -> bool {
        let Some(v) = uid(&h["u"]).and_then(|u| self.m.uix(&u)) else { return true };
        let (s, e) = (h["s"].as_f64().unwrap_or(0.), h["e"].as_f64().unwrap_or(0.));
        let r = &h["r"];
        let list = items(h, "posts");
        let cursor_in = h["a"]["cursor"].as_str().map(str::to_owned);
        let prev = cursor_in.as_ref().and_then(|c| self.pages.get(c));
        if cursor_in.is_some() {
            strata.push("continuation");
            if prev.is_none() {
                // A cursor from a page outside this history: nothing to anchor it to.
                return true;
            }
        }
        let (first_s, first_e) = prev.map(|p| (p.first_s, p.first_e)).unwrap_or((s, e));
        let upper = prev.and_then(|p| p.last);
        let after_degraded = prev.is_some_and(|p| p.degraded);
        let mut seen: HashSet<u32> = prev.map(|p| p.seen.iter().copied().collect()).unwrap_or_default();
        let partial = r["partial"] == true;
        let incomplete = r["incomplete"] == true;
        if partial || incomplete {
            strata.push("degraded");
        }
        let mut ok = true;
        if !self.m.account(v, s, e, true, quiet).contains(&true) {
            self.tally.violation("deleted_viewer_served", h, json!({}));
            ok = false;
        }
        ok &= self.check_items(h, v, &list, s, e, quiet, Some(first_s));
        // Order, duplicates, continuation bound.
        let mut last: Option<(i64, Uuid)> = upper;
        for (i, &(pid, ..)) in list.iter().enumerate() {
            let Some(&p) = self.m.post_ix.get(&pid) else { continue };
            let pm = &self.m.posts[p as usize];
            let k = (pm.ts, pm.id);
            if let Some(l) = last {
                if k >= l {
                    let kind = if i == 0 && upper.is_some() { "continuation_not_older" } else { "order_violation" };
                    self.tally.violation(kind, h, json!({"position": i, "post_id": pid}));
                    ok = false;
                }
            }
            if !seen.insert(p) {
                self.tally.violation("duplicate_in_session", h, json!({"post_id": pid}));
                ok = false;
            }
            last = Some(k);
        }
        // Completeness in the covered range.
        if !partial && !incomplete {
            let next = r["next_cursor"].as_str();
            let lower = if next.is_some() || list.len() >= 50 {
                list.last().and_then(|(pid, ..)| self.m.post_ix.get(pid)).map(|p| (self.m.posts[*p as usize].ts, self.m.posts[*p as usize].id))
            } else {
                None
            };
            // After a degraded page, an empty continuation covers no range at all.
            let covers = !(after_degraded && list.is_empty());
            if covers && (lower.is_some() || list.len() < 50) {
                let mut authors: Vec<u32> = vec![v];
                if let Some(f) = self.m.followees.get(v as usize) {
                    authors.extend(f.iter().copied());
                }
                if let Some(t) = self.m.follow_touched.get(&v) {
                    authors.extend(t.iter().copied());
                }
                authors.sort_unstable();
                authors.dedup();
                let shown: HashSet<Uuid> = list.iter().map(|x| x.0).collect();
                let mut must = vec![];
                // After a degraded page only this page's own range is known to be covered.
                let upper = if after_degraded {
                    list.first().and_then(|(pid, ..)| self.m.post_ix.get(pid)).map(|p| (self.m.posts[*p as usize].ts, self.m.posts[*p as usize].id))
                } else {
                    upper
                };
                for a in authors {
                    if a != v && self.m.follows(v, a, s, e) != vec![true] {
                        continue;
                    }
                    if self.m.account(a, s, e, a == v, quiet) != vec![true] {
                        continue;
                    }
                    if self.m.blocked_between(v, a, s, e, quiet).0 {
                        continue;
                    }
                    self.must_posts(v, a, s, e, quiet, lower, upper, Some(first_e), &mut must);
                }
                must.sort_by(|a, b| (b.0, b.1).cmp(&(a.0, a.1)));
                let missing: Vec<_> = must.iter().filter(|m| !shown.contains(&m.1)).collect();
                if !missing.is_empty() {
                    let own = missing.iter().any(|m| self.m.posts[m.2 as usize].author == v);
                    let kind = if own { "own_post_missing" } else { "post_missing_from_feed" };
                    self.tally.violation(kind, h, json!({"missing": missing.iter().take(5).map(|m| json!({"post_id": m.1, "author": self.m.users[self.m.posts[m.2 as usize].author as usize].id, "age_s": (s - m.0 as f64)/1000.})).collect::<Vec<_>>(), "missing_count": missing.len(), "shown": list.len()}));
                    ok = false;
                }
            }
            // Others' posts created during the run and not yet shown: freshness evidence.
            if !quiet && cursor_in.is_none() {
                if let Some(lowest) = list.last().and_then(|(pid, ..)| self.m.post_ix.get(pid)).map(|p| self.m.posts[*p as usize].ts) {
                    if let Some(f) = self.m.followees.get(v as usize) {
                        let shown: HashSet<Uuid> = list.iter().map(|x| x.0).collect();
                        for a in f.iter().take(5000) {
                            if let Some(ps) = self.m.by_author.get(a) {
                                for &p in ps.iter().take(3) {
                                    let pm = &self.m.posts[p as usize];
                                    if let Some(c) = &pm.create {
                                        if c.st == St::Applied && c.e < s && pm.ts > lowest && pm.deletes.is_empty() {
                                            if !shown.contains(&pm.id) {
                                                self.stale_posts.push(s - c.e);
                                            } else {
                                                self.stale_posts.push(0.);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        if let Some(next) = r["next_cursor"].as_str() {
            let last = list.last().and_then(|(pid, ..)| self.m.post_ix.get(pid)).map(|p| (self.m.posts[*p as usize].ts, self.m.posts[*p as usize].id)).or(upper);
            let seen_ids: Vec<u32> = seen.into_iter().collect();
            self.pages.insert(next.to_owned(), Page { viewer: v, first_s, first_e, last, seen: seen_ids, degraded: partial || incomplete });
        }
        ok
    }

    fn check_read_post(&mut self, h: &Value, quiet: bool) -> bool {
        let Some(v) = uid(&h["u"]).and_then(|u| self.m.uix(&u)) else { return true };
        let (s, e) = (h["s"].as_f64().unwrap_or(0.), h["e"].as_f64().unwrap_or(0.));
        let Some(pid) = uid(&h["a"]["post"]["post_id"]) else { return true };
        match h["o"].as_str().unwrap_or("") {
            "ok" => {
                let list = items(h, "post");
                if list.first().map(|x| x.0) != Some(pid) {
                    self.tally.violation("wrong_post_returned", h, json!({}));
                    return false;
                }
                self.check_items(h, v, &list, s, e, quiet, None)
            }
            "not_found" => {
                let Some(&p) = self.m.post_ix.get(&pid) else { return true };
                let a = self.m.posts[p as usize].author;
                let must = self.m.post_live(p, v, s, e, quiet) == vec![true]
                    && self.m.account(a, s, e, a == v, quiet) == vec![true]
                    && self.m.account(v, s, e, true, quiet) == vec![true]
                    && !self.m.blocked_between(v, a, s, e, quiet).0;
                if must {
                    self.tally.violation("visible_post_not_found", h, json!({"post_id": pid}));
                    return false;
                }
                true
            }
            _ => true,
        }
    }

    fn check_author_posts(&mut self, h: &Value, quiet: bool) -> bool {
        let Some(v) = uid(&h["u"]).and_then(|u| self.m.uix(&u)) else { return true };
        let (s, e) = (h["s"].as_f64().unwrap_or(0.), h["e"].as_f64().unwrap_or(0.));
        let Some(a) = uid(&h["a"]["author_id"]).and_then(|u| self.m.uix(&u)) else { return true };
        let visible_author = self.m.account(a, s, e, a == v, quiet) == vec![true]
            && self.m.account(v, s, e, true, quiet) == vec![true]
            && !self.m.blocked_between(v, a, s, e, quiet).0;
        match h["o"].as_str().unwrap_or("") {
            "ok" => {
                let list = items(h, "posts");
                let mut ok = self.check_items(h, v, &list, s, e, quiet, None);
                let mut last: Option<(i64, Uuid)> = None;
                for &(pid, ..) in &list {
                    let Some(&p) = self.m.post_ix.get(&pid) else { continue };
                    let pm = &self.m.posts[p as usize];
                    if pm.author != a {
                        self.tally.violation("other_authors_post_in_timeline", h, json!({"post_id": pid}));
                        ok = false;
                    }
                    let k = (pm.ts, pm.id);
                    if last.is_some_and(|l| k >= l) {
                        self.tally.violation("order_violation", h, json!({"post_id": pid}));
                        ok = false;
                    }
                    last = Some(k);
                }
                if h["a"]["cursor"].is_null() && visible_author {
                    let lower = if h["r"]["next_cursor"].is_string() { last } else { None };
                    let mut must = vec![];
                    self.must_posts(v, a, s, e, quiet, lower, None, None, &mut must);
                    let shown: HashSet<Uuid> = list.iter().map(|x| x.0).collect();
                    let missing: Vec<_> = must.iter().filter(|m| !shown.contains(&m.1)).collect();
                    if !missing.is_empty() {
                        self.tally.violation("post_missing_from_timeline", h, json!({"missing": missing.iter().take(5).map(|m| m.1).collect::<Vec<_>>(), "missing_count": missing.len()}));
                        ok = false;
                    }
                }
                ok
            }
            "not_found" => {
                if visible_author {
                    self.tally.violation("visible_author_not_found", h, json!({}));
                    return false;
                }
                true
            }
            _ => true,
        }
    }

    fn check_profile(&mut self, h: &Value, quiet: bool) -> bool {
        let Some(v) = uid(&h["u"]).and_then(|u| self.m.uix(&u)) else { return true };
        let (s, e) = (h["s"].as_f64().unwrap_or(0.), h["e"].as_f64().unwrap_or(0.));
        let subject = if h["op"] == "lookup_user" {
            uid(&h["a"]["user_id"]).and_then(|u| self.m.uix(&u))
        } else {
            h["a"]["handle"].as_str().and_then(|x| self.m.handle_ix.get(x).copied())
        };
        let Some(u) = subject else {
            if h["o"] == "ok" {
                self.tally.violation("unknown_profile_returned", h, json!({}));
                return false;
            }
            return true;
        };
        let active = self.m.account(u, s, e, u == v, quiet);
        match h["o"].as_str().unwrap_or("") {
            "ok" => {
                let r = &h["r"];
                let mut ok = true;
                if !active.contains(&true) {
                    self.tally.violation("deleted_profile_shown", h, json!({}));
                    ok = false;
                }
                let um = &self.m.users[u as usize];
                if r["user_id"].as_str() != Some(&um.id.to_string()) || r["handle"].as_str() != Some(um.handle.as_str()) {
                    self.tally.violation("profile_identity_wrong", h, json!({"shown": r}));
                    ok = false;
                }
                let name = r["display_name"].as_str().unwrap_or("");
                if !self.m.names(u, v, s, e, quiet).contains(&author_hash(&um.handle, name)) {
                    self.tally.violation("display_name_wrong", h, json!({"shown": name}));
                    ok = false;
                }
                ok
            }
            "not_found" => {
                // Stage 5 also hides profiles across a block; the spec does not require it.
                if active == vec![true] && self.m.account(v, s, e, true, quiet) == vec![true] && !self.m.blocked_between(v, u, s, e, quiet).0 {
                    self.tally.violation("visible_profile_not_found", h, json!({}));
                    return false;
                }
                true
            }
            _ => true,
        }
    }

    fn strata(&self, h: &Value, v: Option<u32>, s: f64, e: f64) -> Vec<&'static str> {
        let mut out = vec![];
        let Some(v) = v else { return out };
        if let Some(f) = self.m.followees.get(v as usize) {
            if f.iter().any(|a| self.m.follower_count.get(*a as usize).copied().unwrap_or(0) >= 10_000) {
                out.push("follows_10k_author");
            }
            if f.len() >= 1000 {
                out.push("viewer_1000_followees");
            }
        }
        if self.m.block_users.contains(&v) {
            out.push("viewer_with_blocks");
        }
        if let Some(t) = self.m.follow_touched.get(&v) {
            if t.iter().any(|a| self.m.follow_ev[&(v, *a)].iter().any(|ev| ev.e >= s - RECENT_MS && ev.s <= e)) {
                out.push("recent_own_follow_change");
            }
        }
        if self.m.block_users.contains(&v) && self.m.block_ev.iter().any(|((x, y), evs)| (*x == v || *y == v) && evs.iter().any(|ev| ev.e >= s - RECENT_MS && ev.s <= e)) {
            out.push("recent_block_change");
        }
        let op = h["op"].as_str().unwrap_or("");
        if op == "read_post" {
            if let Some(p) = uid(&h["a"]["post"]["post_id"]).and_then(|p| self.m.post_ix.get(&p)) {
                if self.m.posts[*p as usize].deletes.iter().any(|d| d.e >= s - RECENT_MS && d.s <= e) {
                    out.push("recent_post_delete");
                }
                if self.m.like_touched.get(p).is_some_and(|u| u.len() >= 3) {
                    out.push("hot_post");
                }
            }
        }
        out
    }

    fn check(&mut self, h: &Value) {
        let op = h["op"].as_str().unwrap_or("");
        if h["o"] != "ok" && h["o"] != "not_found" {
            return;
        }
        let quiet = h["k"] == "quiet";
        let v = uid(&h["u"]).and_then(|u| self.m.uix(&u));
        let (s, e) = (h["s"].as_f64().unwrap_or(0.), h["e"].as_f64().unwrap_or(0.));
        let mut strata = self.strata(h, v, s, e);
        let ok = match op {
            "read_feed" => {
                if h["o"] != "ok" {
                    return;
                }
                self.check_feed(h, quiet, &mut strata)
            }
            "read_post" => self.check_read_post(h, quiet),
            "read_author_posts" => self.check_author_posts(h, quiet),
            "lookup_user" | "lookup_handle" => self.check_profile(h, quiet),
            _ => return,
        };
        let kind = h["k"].as_str().unwrap_or("other");
        let mut all: Vec<&str> = vec!["all", op];
        let source = format!("source:{kind}");
        all.push(&source);
        all.extend(strata.iter().copied());
        self.tally.count(&all, !ok);
    }
}

fn read_lines(path: &str, mut f: impl FnMut(Value)) -> Res<()> {
    let file = std::fs::File::open(path)?;
    for line in std::io::BufReader::with_capacity(1 << 20, file).lines() {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        if let Ok(v) = serde_json::from_str::<Value>(&line) {
            f(v);
        }
    }
    Ok(())
}

/// `verify check --export DIR --history a.jsonl,b.jsonl --target b.jsonl --out FILE`
pub fn run(args: &[String]) -> Res<()> {
    let export = crate::util::arg(args, "--export").unwrap_or("/export");
    let histories: Vec<String> = crate::util::arg(args, "--history").unwrap_or("").split(',').filter(|s| !s.is_empty()).map(str::to_owned).collect();
    let targets: Vec<String> = crate::util::arg(args, "--target").map(|t| t.split(',').map(str::to_owned).collect()).unwrap_or_else(|| histories.clone());
    let out = crate::util::arg(args, "--out").unwrap_or("/out/check.json");
    let t0 = std::time::Instant::now();
    let d = crate::data::load(export)?;
    eprintln!("check: export loaded in {:.1}s", t0.elapsed().as_secs_f64());
    let mut m = Model::new(&d);
    let mut originals: HashMap<Uuid, Value> = HashMap::new();
    let mut resolutions = vec![];
    for path in &histories {
        read_lines(path, |h| {
            let op = h["op"].as_str().unwrap_or("");
            if crate::wire::is_change(op) {
                m.apply(&h);
                if let Some(k) = uid(&h["key"]) {
                    originals.insert(k, json!({"op": h["op"], "u": h["u"], "a": h["a"], "o": h["o"], "s": h["s"], "e": h["e"]}));
                }
            } else if op == "request_outcome" {
                resolutions.push(h);
            }
        })?;
    }
    m.sort_authors();
    for h in &resolutions {
        m.resolve(h, &originals);
    }
    m.sort_authors();
    drop(d);
    eprintln!("check: model built in {:.1}s", t0.elapsed().as_secs_f64());
    let mut c = Checker { m, tally: Tally::default(), pages: HashMap::new(), lags: vec![], slow_lags: vec![], stale_posts: vec![] };
    // Resolution consistency: a change that reported "no effect" must not have taken effect,
    // and an acknowledged one must have its recorded outcome.
    for h in &resolutions {
        let Some(k) = uid(&h["a"]["key"]) else { continue };
        let Some(orig) = originals.get(&k) else { continue };
        // The lookup itself: "ok" carries the recorded outcome; "not_found" means no change
        // with that key took effect; anything else (busy, down) settles nothing.
        let now = match h["o"].as_str().unwrap_or("") {
            "ok" => h["r"]["outcome"].as_str().unwrap_or("").to_owned(),
            "not_found" => "none".to_owned(),
            _ => {
                c.tally.count(&["outcome_lookups_unanswered"], false);
                continue;
            }
        };
        let was = orig["o"].as_str().unwrap_or("");
        let now = now.as_str();
        let violated = (status(was) == St::NotApplied && now == "ok") || (was == "ok" && now != "ok");
        let label = match (was, status(was)) {
            ("ok", _) => "outcome_lookup_acknowledged",
            (_, St::NotApplied) => "outcome_lookup_failed_change",
            _ => "outcome_lookup_unknown_outcome",
        };
        c.tally.count(&["outcome_lookups", label], violated);
        if violated {
            c.tally.violation(if was == "ok" { "acknowledged_change_lost" } else { "failed_change_took_effect" }, h, json!({"original": orig, "lookup": h["r"]}));
        }
    }
    for path in &targets {
        read_lines(path, |h| c.check(&h))?;
    }
    eprintln!("check: reads checked in {:.1}s", t0.elapsed().as_secs_f64());
    let mut bounds = serde_json::Map::new();
    for (k, n) in &c.tally.checked {
        let v = c.tally.violations.get(k).copied().unwrap_or(0);
        bounds.insert(
            k.clone(),
            json!({"checked": n, "violations": v, "violation_rate_upper_95": if v == 0 && *n > 0 { json!(3.0 / *n as f64) } else { Value::Null }}),
        );
    }
    let kinds: BTreeMap<_, _> = c.tally.violations.iter().filter(|(k, _)| k.starts_with("kind:")).map(|(k, v)| (k.trim_start_matches("kind:").to_owned(), *v)).collect();
    let mut lags = c.lags.clone();
    let mut stale = c.stale_posts.clone();
    let report = json!({
        "reads_checked": c.tally.checked.get("all").copied().unwrap_or(0),
        "violations_total": c.tally.violations.get("all").copied().unwrap_or(0),
        "violation_kinds": kinds,
        "by_stratum": bounds,
        "like_count_lag_ms": {"samples": lags.len(), "over_2s": lags.iter().filter(|x| **x > 2000.).count(), "p50": quantile(&mut lags.clone(), 0.5), "p99": quantile(&mut lags.clone(), 0.99), "max": quantile(&mut lags, 1.0), "slowest": c.slow_lags},
        "others_new_posts_in_first_pages": {"samples": stale.len(), "missing_after_ms_p99": quantile(&mut stale, 0.99), "missing_fraction": if stale.is_empty() { Value::Null } else { json!(stale.iter().filter(|x| **x > 0.).count() as f64 / stale.len() as f64) }},
        "unattributed_creates": c.m.unattributed_creates,
        "examples": c.tally.examples,
    });
    std::fs::write(out, serde_json::to_vec_pretty(&report)?)?;
    if let Some(path) = crate::util::arg(args, "--violations-out") {
        let lines: Vec<String> = c.tally.all.iter().map(|(i, k)| json!({"i": i, "kind": k}).to_string()).collect();
        std::fs::write(path, lines.join("\n"))?;
    }
    println!(
        "check: {} reads checked, {} with violations; kinds {}",
        report["reads_checked"], report["violations_total"], report["violation_kinds"]
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    //! The checker's rules on hand-made histories: each case states what a user may or must
    //! see, and the violations the checker must (or must not) report.
    use super::*;
    use crate::data::{Dataset, Post, User};
    use crate::util::{author_hash, ms_rfc3339, post_hash};

    const NOW: f64 = 1_800_000_000_000.;

    fn uid_of(i: u8) -> Uuid {
        Uuid::from_bytes([i; 16])
    }
    fn pid_of(i: u8) -> Uuid {
        Uuid::from_bytes([100 + i; 16])
    }
    /// Users 1..=3 (1 is the viewer), `follows` as (follower, followee), posts as
    /// (tag, author, age in ms).
    fn dataset(follows: &[(u8, u8)], posts: &[(u8, u8, f64)]) -> Dataset {
        let users: Vec<User> = (1..=3)
            .map(|i| User { id: uid_of(i), handle: format!("u{i}"), display_name: format!("User {i}"), active: true, active_followees: 0 })
            .collect();
        let user_ix: HashMap<Uuid, u32> = users.iter().enumerate().map(|(i, u)| (u.id, i as u32)).collect();
        let mut ps: Vec<Post> = posts
            .iter()
            .map(|&(t, a, age)| {
                let ts = (NOW - age) as i64;
                let text = format!("post {t}");
                Post { id: pid_of(t), author: user_ix[&uid_of(a)], ts_ms: ts, live: true, media: None, hash: post_hash(&pid_of(t).to_string(), &uid_of(a).to_string(), &text, None, ts), text }
            })
            .collect();
        ps.sort_by_key(|p| p.id);
        let post_ix = ps.iter().enumerate().map(|(i, p)| (p.id, i as u32)).collect();
        Dataset {
            anchor_ms: NOW as i64,
            manifest: Value::Null,
            follows: follows.iter().map(|&(a, b)| (user_ix[&uid_of(a)], user_ix[&uid_of(b)], true)).collect(),
            users,
            user_ix,
            handles: vec![],
            posts: ps,
            post_ix,
            likes: vec![],
            blocks: vec![],
            comments: vec![],
            requests: vec![],
        }
    }
    fn change(i: u64, user: u8, op: &str, args: Value, at: f64, result: Value) -> Value {
        json!({"i": i, "k": "trace", "op": op, "u": uid_of(user), "a": args, "key": Uuid::from_u128(i as u128 + 1), "s": NOW + at, "e": NOW + at + 10., "o": "ok", "r": result})
    }
    /// A shown post as the history records it (text "post {tag}", or `text`).
    fn item(tag: u8, author: u8, ts: i64, text: &str) -> Value {
        json!([pid_of(tag).to_string(), 0, 0, post_hash(&pid_of(tag).to_string(), &uid_of(author).to_string(), text, None, ts), author_hash(&format!("u{author}"), &format!("User {author}"))])
    }
    fn exported(tag: u8, author: u8, age: f64) -> Value {
        item(tag, author, (NOW - age) as i64, &format!("post {tag}"))
    }
    fn feed(i: u64, kind: &str, at: f64, posts: Vec<Value>) -> Value {
        json!({"i": i, "k": kind, "op": "read_feed", "u": uid_of(1), "a": {}, "s": NOW + at, "e": NOW + at + 20., "o": "ok",
               "r": {"posts": posts, "next_cursor": null, "partial": false, "incomplete": false}})
    }
    /// Violation kinds per entry, as the checker reports them.
    fn verdicts(d: &Dataset, entries: &[Value]) -> HashMap<u64, Vec<String>> {
        let mut m = Model::new(d);
        for h in entries {
            if crate::wire::is_change(h["op"].as_str().unwrap()) {
                m.apply(h);
            }
        }
        m.sort_authors();
        let mut c = Checker { m, tally: Tally::default(), pages: HashMap::new(), lags: vec![], slow_lags: vec![], stale_posts: vec![] };
        for h in entries {
            c.check(h);
        }
        let mut out: HashMap<u64, Vec<String>> = HashMap::new();
        for (i, k) in c.tally.all {
            out.entry(i.as_u64().unwrap()).or_default().push(k);
        }
        out
    }

    #[test]
    fn a_new_followees_earlier_posts_are_optional_even_when_quiet() {
        let d = dataset(&[], &[(1, 2, 3_600_000.)]);
        let h = vec![
            change(1, 1, "follow", json!({"target": uid_of(2)}), 1000., json!({})),
            feed(2, "trace", 2000., vec![]),
            feed(3, "quiet", 60_000., vec![]),
            feed(4, "quiet", 61_000., vec![exported(1, 2, 3_600_000.)]),
        ];
        assert!(verdicts(&d, &h).is_empty());
    }

    #[test]
    fn a_new_followees_later_posts_must_arrive_by_the_quiet_reads() {
        let d = dataset(&[], &[]);
        let ts = (NOW + 3005.) as i64;
        let created = json!({"post_id": pid_of(9), "created_at": ms_rfc3339(ts)});
        let h = vec![
            change(1, 1, "follow", json!({"target": uid_of(2)}), 1000., json!({})),
            change(2, 2, "create_post", json!({"text": "later", "media": null}), 3000., created),
            feed(3, "trace", 4000., vec![]),
            feed(4, "quiet", 60_000., vec![]),
            feed(5, "quiet", 61_000., vec![item(9, 2, ts, "later")]),
        ];
        let v = verdicts(&d, &h);
        assert_eq!(v.get(&3), None, "others' new posts may lag under load");
        assert_eq!(v.get(&4), Some(&vec!["post_missing_from_feed".to_string()]));
        assert_eq!(v.get(&5), None);
    }

    #[test]
    fn exported_follows_are_complete_and_deletions_hide_at_once() {
        let d = dataset(&[(1, 3)], &[(1, 3, 3_600_000.)]);
        let h = vec![
            feed(1, "trace", 1000., vec![]),
            feed(2, "trace", 2000., vec![exported(1, 3, 3_600_000.)]),
            change(3, 3, "delete_post", json!({"post": {"author_id": uid_of(3), "post_id": pid_of(1)}}), 4000., json!({})),
            feed(4, "trace", 5000., vec![exported(1, 3, 3_600_000.)]),
            feed(5, "trace", 6000., vec![]),
        ];
        let v = verdicts(&d, &h);
        assert_eq!(v.get(&1), Some(&vec!["post_missing_from_feed".to_string()]));
        assert_eq!(v.get(&2), None);
        assert_eq!(v.get(&4), Some(&vec!["deleted_post_shown".to_string()]));
        assert_eq!(v.get(&5), None);
    }

    #[test]
    fn own_posts_show_at_once_and_unfollows_hide_at_once() {
        let d = dataset(&[(1, 3)], &[(1, 3, 3_600_000.)]);
        let ts = (NOW + 1005.) as i64;
        let created = json!({"post_id": pid_of(8), "created_at": ms_rfc3339(ts)});
        let h = vec![
            change(1, 1, "create_post", json!({"text": "mine", "media": null}), 1000., created),
            feed(2, "trace", 2000., vec![exported(1, 3, 3_600_000.)]),
            change(3, 1, "unfollow", json!({"target": uid_of(3)}), 3000., json!({})),
            feed(4, "trace", 4000., vec![item(8, 1, ts, "mine"), exported(1, 3, 3_600_000.)]),
        ];
        let v = verdicts(&d, &h);
        assert_eq!(v.get(&2), Some(&vec!["own_post_missing".to_string()]));
        assert_eq!(v.get(&4), Some(&vec!["unfollowed_author_in_feed".to_string()]));
    }
}
