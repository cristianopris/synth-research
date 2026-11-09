//! The workload schedule: stage 5's bench trace (src/bench/workload.rs), derived the same way
//! from the same data, so every system sees the same open-loop action schedule per load level.
use crate::data::Dataset;
use crate::util::Pcg64;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub struct Resources {
    /// Active users, sorted by ID: dataset user indexes.
    pub users: Vec<u32>,
    /// Live posts sorted by post ID: (author user ID, post ID).
    pub posts: Vec<(Uuid, Uuid)>,
    pub author_choices: Vec<usize>,
    pub degree_choices: Vec<usize>,
    pub likes: Vec<(usize, usize)>,
    pub follows: Vec<(usize, usize)>,
    pub blocks: Vec<(usize, usize)>,
    pub hottest: Vec<usize>,
    /// Top-level live comments: (post author, post, thread root), sorted by root.
    pub roots: Vec<(Uuid, Uuid, Uuid)>,
    /// For each post, its author's position in `users` (usize::MAX if the author is not active).
    pub author_of: Vec<usize>,
}

#[derive(Clone, Debug)]
pub struct Req {
    pub at: f64,
    pub op: &'static str,
    pub actor: usize,
    pub target: usize,
    pub post: usize,
    pub key: Uuid,
    pub active: bool,
}

pub fn resources(d: &Dataset) -> Resources {
    let users: Vec<u32> = (0..d.users.len() as u32).filter(|&i| d.users[i as usize].active).collect();
    let map: HashMap<u32, usize> = users.iter().enumerate().map(|(i, u)| (*u, i)).collect();
    let mut posts = vec![];
    let mut post_dataset = vec![];
    // Live posts by active authors (stage 5's seed has no deleted accounts; the export's recent
    // activity does, and their posts are invisible to everyone).
    for (i, p) in d.posts.iter().enumerate() {
        if p.live && d.users[p.author as usize].active {
            posts.push((d.users[p.author as usize].id, p.id));
            post_dataset.push(i as u32);
        }
    }
    let post_map: HashMap<u32, usize> = post_dataset.iter().enumerate().map(|(i, p)| (*p, i)).collect();
    let author_choices = post_dataset.iter().filter_map(|p| map.get(&d.posts[*p as usize].author).copied()).collect();
    let degree_choices = users
        .iter()
        .enumerate()
        .flat_map(|(i, u)| std::iter::repeat_n(i, d.users[*u as usize].active_followees))
        .collect();
    let mut likes = vec![];
    let mut heat: HashMap<usize, i64> = HashMap::new();
    for &(u, p, active) in &d.likes {
        if !active {
            continue;
        }
        if let (Some(a), Some(p)) = (map.get(&u), post_map.get(&p)) {
            likes.push((*a, *p));
            *heat.entry(*p).or_default() += 1;
        }
    }
    let mut follows = vec![];
    for &(a, b, active) in &d.follows {
        if let (true, Some(a), Some(b)) = (active, map.get(&a), map.get(&b)) {
            follows.push((*a, *b));
        }
    }
    let mut blocks = vec![];
    for &(lo, hi, lo_blocks_hi, _) in &d.blocks {
        if let (true, Some(a), Some(b)) = (lo_blocks_hi, map.get(&lo), map.get(&hi)) {
            blocks.push((*a, *b));
        }
    }
    let mut roots = vec![];
    for c in &d.comments {
        if c.parent.is_none() && c.live {
            let p = &d.posts[c.post as usize];
            roots.push((d.users[p.author as usize].id, p.id, c.root));
        }
    }
    likes.sort_unstable();
    follows.sort_unstable();
    blocks.sort_unstable();
    roots.sort_by_key(|r| r.2);
    let mut hottest: Vec<_> = heat.into_iter().collect();
    hottest.sort_by_key(|(p, n)| (std::cmp::Reverse(*n), *p));
    let hottest = hottest.into_iter().take(100).map(|(p, _)| p).collect();
    let author_of = post_dataset
        .iter()
        .map(|p| map.get(&d.posts[*p as usize].author).copied().unwrap_or(usize::MAX))
        .collect();
    Resources { users, posts, author_choices, degree_choices, likes, follows, blocks, hottest, roots, author_of }
}

pub const OPERATIONS: [(&str, f64); 10] = [
    ("home", 160.),
    ("continuation", 40.),
    ("post", 2.),
    ("like", 50.),
    ("follow", 2.),
    ("block", 0.5),
    ("comment", 2.),
    ("delete", 0.1),
    ("direct", 10.),
    ("timeline", 10.),
];

/// The schedule. With `poisson`, each operation's arrivals are a Poisson process (independent
/// users) drawn from their own seeded stream, so everything else in the trace is unchanged;
/// otherwise every operation arrives at fixed intervals from time 0, as stage 5's bench does,
/// which makes operations with commensurate rates arrive at the same instants.
pub fn trace(seed: u128, mult: f64, seconds: f64, r: &Resources, poisson: bool) -> Vec<Req> {
    let mut rng = Pcg64::new(seed);
    let mut arrivals = Pcg64::new(seed ^ 0x5eed_a441_7a15);
    let mut v = vec![];
    for (op, rate) in OPERATIONS {
        let interval = 1. / (rate * mult);
        let mut gap = || if poisson { -arrivals.uniform().ln() * interval } else { interval };
        let mut at = if poisson { gap() } else { 0. };
        let mut operation_index = 0usize;
        while at < seconds {
            let mut actor = rng.next() as usize % r.users.len();
            if op == "home" && rng.uniform() < 0.2 && !r.degree_choices.is_empty() {
                actor = r.degree_choices[rng.next() as usize % r.degree_choices.len()]
            }
            if op == "post" {
                actor = r.author_choices[rng.next() as usize % r.author_choices.len()]
            }
            let key = rng.uuid4();
            v.push(Req {
                at,
                op,
                actor,
                target: if op == "comment" { (operation_index + 1) % 5 } else { rng.next() as usize % r.users.len() },
                post: rng.next() as usize % r.posts.len(),
                key,
                active: if op == "like" { operation_index % 5 != 4 } else { operation_index % 2 == 0 },
            });
            operation_index += 1;
            at += gap();
        }
    }
    v.sort_by(|a, b| a.at.total_cmp(&b.at).then(a.op.cmp(b.op)));
    let mut like_rows = r.likes.clone();
    let mut likes: HashSet<_> = like_rows.iter().copied().collect();
    let mut follow_rows = r.follows.clone();
    let mut follows: HashSet<_> = follow_rows.iter().copied().collect();
    let mut blocked: HashSet<_> = r.blocks.iter().map(|(a, b)| ((*a).min(*b), (*a).max(*b))).collect();
    let mut degrees = vec![0usize; r.users.len()];
    for (a, _) in &follow_rows {
        degrees[*a] += 1;
    }
    let mut block_step = 0usize;
    let mut deleted = HashSet::new();
    let author_of = &r.author_of;
    for q in &mut v {
        match q.op {
            "like" => {
                if q.active {
                    loop {
                        if rng.uniform() < 0.2 && !r.hottest.is_empty() {
                            q.post = r.hottest[rng.next() as usize % r.hottest.len()];
                        }
                        let a = author_of[q.post];
                        let pair = (q.actor.min(a), q.actor.max(a));
                        if !deleted.contains(&q.post) && !blocked.contains(&pair) && likes.insert((q.actor, q.post)) {
                            like_rows.push((q.actor, q.post));
                            break;
                        }
                        q.actor = rng.next() as usize % r.users.len();
                        q.post = rng.next() as usize % r.posts.len();
                    }
                } else {
                    loop {
                        let (a, p) = like_rows[rng.next() as usize % like_rows.len()];
                        let target = author_of[p];
                        if !deleted.contains(&p) && !blocked.contains(&(a.min(target), a.max(target))) && likes.remove(&(a, p)) {
                            q.actor = a;
                            q.post = p;
                            break;
                        }
                    }
                }
            }
            "follow" => {
                if q.active {
                    loop {
                        if q.actor != q.target
                            && degrees[q.actor] < 5000
                            && !blocked.contains(&(q.actor.min(q.target), q.actor.max(q.target)))
                            && follows.insert((q.actor, q.target))
                        {
                            degrees[q.actor] += 1;
                            follow_rows.push((q.actor, q.target));
                            break;
                        }
                        q.actor = rng.next() as usize % r.users.len();
                        q.target = rng.next() as usize % r.users.len();
                    }
                } else {
                    loop {
                        let (a, b) = follow_rows[rng.next() as usize % follow_rows.len()];
                        if follows.remove(&(a, b)) {
                            q.actor = a;
                            q.target = b;
                            degrees[a] -= 1;
                            break;
                        }
                    }
                }
            }
            "block" => {
                if !r.blocks.is_empty() {
                    let (a, b) = r.blocks[(block_step / 2) % r.blocks.len().min(32)];
                    q.actor = a;
                    q.target = b;
                    q.active = block_step % 2 == 1;
                    let pair = (a.min(b), a.max(b));
                    if q.active {
                        blocked.insert(pair);
                    } else {
                        blocked.remove(&pair);
                    }
                    block_step += 1;
                }
            }
            "delete" => {
                while deleted.contains(&q.post) {
                    q.post = rng.next() as usize % r.posts.len();
                }
                q.actor = author_of[q.post];
                deleted.insert(q.post);
            }
            "direct" | "timeline" | "comment" => {
                while deleted.contains(&q.post) {
                    q.post = rng.next() as usize % r.posts.len();
                }
                let target = author_of[q.post];
                if blocked.contains(&(q.actor.min(target), q.actor.max(target))) {
                    q.actor = target;
                }
            }
            _ => {}
        }
    }
    v
}

