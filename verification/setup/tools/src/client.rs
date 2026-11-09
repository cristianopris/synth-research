//! The harness side of the driver protocol, and the history every check is computed from.
use crate::util::{Clock, Res, author_hash, drop_cache, post_hash};
use crate::wire::{Act, Answer, deadline_ms};
use serde_json::{Value, json};
use std::{io::Write, sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}}, time::Duration};
use uuid::Uuid;

#[derive(Clone)]
pub struct Driver {
    http: reqwest::Client,
    url: String,
    pub clock: Clock,
    pub history: History,
    /// Every change made through this driver handle, for later outcome lookups.
    pub changes: Arc<Mutex<Vec<Change>>>,
}

#[derive(Clone)]
pub struct Change {
    pub user: Uuid,
    pub action: String,
    pub args: Value,
    pub key: Uuid,
    pub outcome: String,
    pub client_state: Option<String>,
    /// When its answer arrived (epoch ms).
    pub end: f64,
}

/// One recorded action. Times are epoch milliseconds on the harness clock.
pub struct Done {
    pub answer: Answer,
    pub start: f64,
    pub end: f64,
}

impl Driver {
    pub fn new(url: &str, clock: Clock, history: History) -> Res<Self> {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(4096)
            .tcp_nodelay(true)
            .build()?;
        Ok(Self { http, url: url.trim_end_matches('/').to_owned(), clock, history, changes: Arc::new(Mutex::new(vec![])) })
    }
    /// The same driver handle with its own HTTP client, for use on another runtime.
    pub fn fresh(&self) -> Res<Self> {
        let mut d = Self::new(&self.url, self.clock, self.history.clone())?;
        d.changes = self.changes.clone();
        Ok(d)
    }
    pub async fn ready(&self) -> bool {
        matches!(self.http.get(format!("{}/ready", self.url)).timeout(Duration::from_secs(5)).send().await, Ok(r) if r.status().is_success())
    }
    /// Perform one action and record it. `kind` labels the source (trace, probe, canary, …),
    /// `scheduled` is the trace's arrival time when there is one.
    pub async fn act(&self, kind: &str, user: Option<Uuid>, action: &str, args: Value, key: Option<Uuid>, client_state: Option<String>, scheduled: Option<f64>, tags: Value) -> Done {
        let deadline = deadline_ms(action);
        let act = Act { user, action: action.into(), args, key, client_state, deadline_ms: deadline };
        let start = self.clock.now();
        let r = self
            .http
            .post(format!("{}/act", self.url))
            .json(&act)
            .timeout(Duration::from_millis(deadline + 250))
            .send()
            .await;
        // The answer is complete when its last byte arrives: parsing it is the harness's time.
        let (answer, end) = match r {
            Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                Ok(body) => {
                    let end = self.clock.now();
                    (serde_json::from_slice::<Answer>(&body).unwrap_or_else(|_| Answer::of("driver_malformed")), end)
                }
                Err(e) if e.is_timeout() => (Answer::of("timed_out"), self.clock.now()),
                Err(_) => (Answer::of("driver_malformed"), self.clock.now()),
            },
            Ok(resp) => (Answer::of(&format!("driver_http_{}", resp.status().as_u16())), self.clock.now()),
            Err(e) if e.is_timeout() => (Answer::of("timed_out"), self.clock.now()),
            Err(_) => (Answer::of("driver_unreachable"), self.clock.now()),
        };
        // An answer arriving after the deadline is late however it ends.
        let answer = if end - start > deadline as f64 + 100. && answer.outcome != "timed_out" {
            Answer { outcome: "timed_out".into(), result: Value::Null, client_state: answer.client_state }
        } else {
            answer
        };
        self.history.record(kind, &act, &answer, start, end, scheduled, tags);
        if let (Some(key), true) = (act.key, crate::wire::is_change(&act.action)) {
            self.changes.lock().unwrap().push(Change {
                user: act.user.unwrap_or_else(Uuid::nil),
                action: act.action.clone(),
                args: act.args.clone(),
                key,
                outcome: answer.outcome.clone(),
                client_state: answer.client_state.clone(),
                end,
            });
        }
        Done { answer, start, end }
    }

    /// `act` for the load trace's hot path: the answer is only skimmed for what the trace
    /// needs, and its full parse and recording happen on the history writer's thread.
    pub async fn act_trace(&self, user: Option<Uuid>, action: &str, args: Value, key: Option<Uuid>, scheduled: f64, tags: Value) -> TraceDone {
        let deadline = deadline_ms(action);
        let act = Act { user, action: action.into(), args, key, client_state: None, deadline_ms: deadline };
        let start = self.clock.now();
        let r = self
            .http
            .post(format!("{}/act", self.url))
            .json(&act)
            .timeout(Duration::from_millis(deadline + 250))
            .send()
            .await;
        let (mut done, body) = match r {
            Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                Ok(body) => {
                    let end = self.clock.now();
                    match skim(&body) {
                        Some(d) => (TraceDone { start, end, ..d }, Some(body)),
                        None => (TraceDone::of("driver_malformed", start, end), None),
                    }
                }
                Err(e) if e.is_timeout() => (TraceDone::of("timed_out", start, self.clock.now()), None),
                Err(_) => (TraceDone::of("driver_malformed", start, self.clock.now()), None),
            },
            Ok(resp) => (TraceDone::of(&format!("driver_http_{}", resp.status().as_u16()), start, self.clock.now()), None),
            Err(e) if e.is_timeout() => (TraceDone::of("timed_out", start, self.clock.now()), None),
            Err(_) => (TraceDone::of("driver_unreachable", start, self.clock.now()), None),
        };
        // An answer arriving after the deadline is late however it ends.
        let late = done.end - start > deadline as f64 + 100. && done.outcome != "timed_out";
        if late {
            done = TraceDone { client_state: done.client_state, ..TraceDone::of("timed_out", start, done.end) };
        }
        let recorded = if late || body.is_none() { Err(Answer::of(&done.outcome)) } else { Ok(body.unwrap()) };
        if let (Some(key), true) = (act.key, crate::wire::is_change(&act.action)) {
            self.changes.lock().unwrap().push(Change {
                user: act.user.unwrap_or_else(Uuid::nil),
                action: act.action.clone(),
                args: act.args.clone(),
                key,
                outcome: done.outcome.clone(),
                client_state: done.client_state.clone(),
                end: done.end,
            });
        }
        self.history.record_raw("trace", act, recorded, start, done.end, Some(scheduled), tags);
        done
    }
}

/// What the trace needs from an answer.
pub struct TraceDone {
    pub outcome: String,
    pub next_cursor: Option<String>,
    pub comment_id: Option<Uuid>,
    /// A feed page marked partial or incomplete.
    pub degraded: bool,
    pub client_state: Option<String>,
    pub start: f64,
    pub end: f64,
}
impl TraceDone {
    fn of(outcome: &str, start: f64, end: f64) -> Self {
        Self { outcome: outcome.into(), next_cursor: None, comment_id: None, degraded: false, client_state: None, start, end }
    }
}

#[derive(serde::Deserialize)]
struct Skim<'a> {
    outcome: String,
    #[serde(default, borrow)]
    result: Option<&'a serde_json::value::RawValue>,
    #[serde(default)]
    client_state: Option<String>,
}
#[derive(serde::Deserialize, Default)]
struct SkimResult {
    #[serde(default)]
    next_cursor: Option<String>,
    #[serde(default)]
    partial: Option<bool>,
    #[serde(default)]
    incomplete: Option<bool>,
    #[serde(default)]
    comment_id: Option<String>,
}

/// Reads the outcome and the few result fields the trace uses, without building the answer.
/// `None` when the answer is not a well-formed driver answer.
fn skim(body: &[u8]) -> Option<TraceDone> {
    let a: Skim = serde_json::from_slice(body).ok()?;
    let r: SkimResult = match a.result {
        Some(raw) if raw.get().trim_start().starts_with('{') => serde_json::from_str(raw.get()).unwrap_or_default(),
        _ => SkimResult::default(),
    };
    Some(TraceDone {
        outcome: a.outcome,
        next_cursor: r.next_cursor,
        comment_id: r.comment_id.and_then(|x| x.parse().ok()),
        degraded: r.partial == Some(true) || r.incomplete == Some(true),
        client_state: a.client_state,
        start: 0.,
        end: 0.,
    })
}

/// Append-only JSON-lines history, written by a background thread and kept out of the page
/// cache.
#[derive(Clone)]
pub struct History {
    tx: Arc<Mutex<Option<std::sync::mpsc::Sender<Entry>>>>,
    seq: Arc<AtomicU64>,
    writer: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

/// Feed and timeline items reduced to what the checker needs: identity, counters and
/// content hashes.
pub fn compact_posts(posts: &Value) -> Value {
    Value::Array(
        posts
            .as_array()
            .map(|v| {
                v.iter()
                    .map(|p| match crate::wire::PostView::parse(p) {
                        Some(pv) => json!([
                            pv.post_id.to_string(),
                            pv.like_count,
                            pv.viewer_liked as u8,
                            post_hash(&pv.post_id.to_string(), &pv.author_id.to_string(), &pv.text, pv.media.as_deref(), pv.created_ms),
                            author_hash(&pv.author_handle, &pv.author_display_name),
                        ]),
                        None => json!(["malformed", p]),
                    })
                    .collect()
            })
            .unwrap_or_default(),
    )
}

/// A history entry on its way to the writer: a finished line, or a trace answer still to be
/// parsed (the full answer, or the outcome it was replaced with).
enum Entry {
    Line(String),
    Raw(Box<RawEntry>),
}
struct RawEntry {
    i: u64,
    kind: &'static str,
    act: Act,
    answer: Result<bytes::Bytes, Answer>,
    start: f64,
    end: f64,
    scheduled: Option<f64>,
    tags: Value,
}

impl History {
    pub fn open(path: &str) -> Res<Self> {
        let file = std::fs::File::create(path)?;
        let (tx, rx) = std::sync::mpsc::channel::<Entry>();
        let handle = std::thread::spawn(move || {
            let mut w = std::io::BufWriter::with_capacity(1 << 20, file);
            let mut last = std::time::Instant::now();
            for entry in rx {
                let line = match entry {
                    Entry::Line(line) => line,
                    Entry::Raw(e) => {
                        let answer = match e.answer {
                            Ok(body) => serde_json::from_slice::<Answer>(&body).unwrap_or_else(|_| Answer::of("driver_malformed")),
                            Err(answer) => answer,
                        };
                        render(e.i, e.kind, &e.act, &answer, e.start, e.end, e.scheduled, e.tags).to_string()
                    }
                };
                let _ = w.write_all(line.as_bytes());
                let _ = w.write_all(b"\n");
                if last.elapsed() > Duration::from_secs(2) {
                    let _ = w.flush();
                    drop_cache(w.get_ref());
                    last = std::time::Instant::now();
                }
            }
            let _ = w.flush();
            drop_cache(w.get_ref());
        });
        Ok(Self { tx: Arc::new(Mutex::new(Some(tx))), seq: Arc::new(AtomicU64::new(0)), writer: Arc::new(Mutex::new(Some(handle))) })
    }
    pub fn line(&self, v: Value) {
        self.send(Entry::Line(v.to_string()));
    }
    fn send(&self, e: Entry) {
        if let Some(tx) = self.tx.lock().unwrap().as_ref() {
            let _ = tx.send(e);
        }
    }
    pub fn record(&self, kind: &str, act: &Act, answer: &Answer, start: f64, end: f64, scheduled: Option<f64>, tags: Value) {
        let i = self.seq.fetch_add(1, Ordering::Relaxed);
        self.line(render(i, kind, act, answer, start, end, scheduled, tags));
    }
    /// Records a trace action whose answer the writer thread parses.
    fn record_raw(&self, kind: &'static str, act: Act, answer: Result<bytes::Bytes, Answer>, start: f64, end: f64, scheduled: Option<f64>, tags: Value) {
        let i = self.seq.fetch_add(1, Ordering::Relaxed);
        self.send(Entry::Raw(Box::new(RawEntry { i, kind, act, answer, start, end, scheduled, tags })));
    }
    pub fn close(&self) {
        self.tx.lock().unwrap().take();
        if let Some(h) = self.writer.lock().unwrap().take() {
            let _ = h.join();
        }
    }
}

/// One history line.
fn render(i: u64, kind: &str, act: &Act, answer: &Answer, start: f64, end: f64, scheduled: Option<f64>, tags: Value) -> Value {
    {
        let r = if answer.outcome != "ok" {
            Value::Null
        } else {
            match act.action.as_str() {
                "read_feed" | "read_author_posts" => {
                    let mut r = answer.result.clone();
                    r["posts"] = compact_posts(&answer.result["posts"]);
                    r
                }
                "read_post" => {
                    let mut r = answer.result.clone();
                    r["post"] = compact_posts(&json!([answer.result["post"]]))[0].clone();
                    r
                }
                _ => answer.result.clone(),
            }
        };
        let mut v = json!({
            "i": i, "k": kind, "op": act.action, "u": act.user, "a": act.args, "key": act.key,
            "s": start, "e": end, "o": answer.outcome, "r": r,
        });
        if let Some(t) = scheduled {
            v["sch"] = json!(t);
        }
        if let Some(cs) = &answer.client_state {
            v["cs"] = json!(cs);
        }
        if !tags.is_null() {
            v["t"] = tags;
        }
        v
    }
}

#[cfg(test)]
mod tests {
    use super::skim;

    #[test]
    fn skim_reads_what_the_trace_needs() {
        let page = br#"{"outcome":"ok","result":{"posts":[{"post_id":"x","text":"a \"quoted\" {brace}"}],"next_cursor":"c1","partial":false,"incomplete":true}}"#;
        let d = skim(page).unwrap();
        assert_eq!(d.outcome, "ok");
        assert_eq!(d.next_cursor.as_deref(), Some("c1"));
        assert!(d.degraded);
        let c = skim(br#"{"outcome":"ok","result":{"comment_id":"00000000-0691-7000-8000-000000000000"},"client_state":"s"}"#).unwrap();
        assert!(c.comment_id.is_some());
        assert_eq!(c.client_state.as_deref(), Some("s"));
        assert!(!c.degraded);
    }

    #[test]
    fn skim_accepts_any_result_shape_and_rejects_malformed_answers() {
        for body in [&br#"{"outcome":"ok"}"#[..], br#"{"outcome":"ok","result":null}"#, br#"{"outcome":"ok","result":[1,2]}"#, br#"{"outcome":"forbidden","result":"no"}"#] {
            let d = skim(body).unwrap();
            assert!(d.next_cursor.is_none() && !d.degraded);
        }
        assert!(skim(b"not json").is_none());
        assert!(skim(br#"{"result":{}}"#).is_none());
        assert!(skim(br#"{"outcome":"ok","result":{"next_cursor":5}}"#).is_some_and(|d| d.next_cursor.is_none()));
    }
}
