//! Small shared helpers: the stage 5 generator's PRNG, the run clock, content hashes and
//! PostgreSQL COPY text decoding.
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub type AnyError = Box<dyn std::error::Error + Send + Sync>;
pub type Res<T> = Result<T, AnyError>;

/// PCG XSL RR 128/64, identical to the stage 5 generator's, so the workload schedule is the
/// one stage 5's own bench derives from the same data.
#[derive(Clone)]
pub struct Pcg64 {
    state: u128,
    inc: u128,
}
impl Pcg64 {
    pub fn new(seed: u128) -> Self {
        let mut r = Self { state: 0, inc: 109 };
        r.next();
        r.state = r.state.wrapping_add(seed);
        r.next();
        r
    }
    pub fn next(&mut self) -> u64 {
        let old = self.state;
        self.state = old
            .wrapping_mul(47026247687942121848144207491837523525)
            .wrapping_add(self.inc);
        ((old as u64) ^ ((old >> 64) as u64)).rotate_right((old >> 122) as u32)
    }
    pub fn uniform(&mut self) -> f64 {
        ((self.next() >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    pub fn uuid4(&mut self) -> uuid::Uuid {
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&self.next().to_be_bytes());
        b[8..].copy_from_slice(&self.next().to_be_bytes());
        b[6] = (b[6] & 15) | 0x40;
        b[8] = (b[8] & 63) | 0x80;
        uuid::Uuid::from_bytes(b)
    }
    pub fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            let j = self.below(i + 1);
            v.swap(i, j);
        }
    }
}

/// Seed from the OS clock and process id: the secret per-run seed for sampling choices.
pub fn secret_seed() -> u128 {
    let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    t ^ ((std::process::id() as u128) << 64) ^ 0x0000000000017c15f39cc0605cedc834
}

/// Wall-clock milliseconds since the epoch, derived from one monotonic base per process so
/// intervals are monotonic while staying comparable across processes on the same host.
#[derive(Clone, Copy)]
pub struct Clock {
    base: Instant,
    base_ms: f64,
}
impl Clock {
    pub fn new() -> Self {
        let base_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64() * 1000.;
        Self { base: Instant::now(), base_ms }
    }
    pub fn now(&self) -> f64 {
        self.base_ms + self.base.elapsed().as_secs_f64() * 1000.
    }
    pub fn instant(&self, ms: f64) -> Instant {
        self.base + std::time::Duration::from_secs_f64(((ms - self.base_ms) / 1000.).max(0.))
    }
}

/// FNV-1a over the parts, separated, truncated to 32 bits. Used to compare content returned by
/// the system with the model without storing every text in the history.
pub fn h32(parts: &[&str]) -> u32 {
    let mut h: u64 = 0xcbf29ce484222325;
    for (i, p) in parts.iter().enumerate() {
        if i > 0 {
            h ^= 0x1f;
            h = h.wrapping_mul(0x100000001b3);
        }
        for b in p.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
    }
    (h ^ (h >> 32)) as u32
}

/// Content hash of a post as users see it: identity, text, media and creation time.
pub fn post_hash(post_id: &str, author_id: &str, text: &str, media: Option<&str>, created_ms: i64) -> u32 {
    h32(&[post_id, author_id, text, media.unwrap_or("\u{0}null"), &created_ms.to_string()])
}
pub fn author_hash(handle: &str, display_name: &str) -> u32 {
    h32(&[handle, display_name])
}

/// Split one COPY TEXT line into fields, decoding escapes; `None` is SQL NULL.
pub fn copy_fields(line: &str) -> Vec<Option<String>> {
    line.split('\t')
        .map(|f| {
            if f == "\\N" {
                None
            } else if !f.contains('\\') {
                Some(f.to_owned())
            } else {
                let mut out = String::with_capacity(f.len());
                let mut chars = f.chars();
                while let Some(c) = chars.next() {
                    if c != '\\' {
                        out.push(c);
                        continue;
                    }
                    match chars.next() {
                        Some('t') => out.push('\t'),
                        Some('n') => out.push('\n'),
                        Some('r') => out.push('\r'),
                        Some('b') => out.push('\u{8}'),
                        Some('f') => out.push('\u{c}'),
                        Some('v') => out.push('\u{b}'),
                        Some(o) => out.push(o),
                        None => {}
                    }
                }
                Some(out)
            }
        })
        .collect()
}

/// RFC 3339 / PostgreSQL timestamptz text to epoch milliseconds.
pub fn parse_ts_ms(s: &str) -> Option<i64> {
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(t.timestamp_millis());
    }
    // PostgreSQL text output: "1970-04-26 17:47:00.123+00"
    let fixed = if s.len() > 3 && (s.ends_with("+00") || s.ends_with("-00")) { format!("{s}:00") } else { s.to_owned() };
    chrono::DateTime::parse_from_str(&fixed, "%Y-%m-%d %H:%M:%S%.f%:z")
        .ok()
        .map(|t| t.timestamp_millis())
}
pub fn ms_rfc3339(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_default()
}

pub fn quantile(v: &mut [f64], p: f64) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    Some(v[((v.len() - 1) as f64 * p).ceil() as usize])
}

pub fn arg<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    args.windows(2).find(|w| w[0] == name).map(|w| w[1].as_str())
}
pub fn flag(args: &[String], name: &str) -> bool {
    args.iter().any(|a| a == name)
}

/// Write a file and drop it from the page cache, so large outputs never count against the
/// writer's memory limit.
pub fn drop_cache(f: &std::fs::File) {
    use std::os::fd::AsRawFd;
    let _ = f.sync_data();
    unsafe {
        libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
    }
}

/// CPU seconds and throttling of this process's own cgroup.
pub fn own_cgroup_cpu() -> serde_json::Value {
    let text = std::fs::read_to_string("/sys/fs/cgroup/cpu.stat").unwrap_or_default();
    let get = |k: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(k).and_then(|v| v.trim().parse::<f64>().ok()))
    };
    serde_json::json!({
        "usage_s": get("usage_usec").map(|u| u / 1e6),
        "nr_periods": get("nr_periods"),
        "nr_throttled": get("nr_throttled"),
        "throttled_s": get("throttled_usec").map(|u| u / 1e6),
        "memory_peak": std::fs::read_to_string("/sys/fs/cgroup/memory.peak").ok().map(|s| s.trim().to_owned()),
    })
}

/// Lets this thread's sleeps end when asked (Linux's default timer slack is 50 µs).
pub fn precise_timers() {
    #[cfg(target_os = "linux")]
    unsafe {
        libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
    }
}

/// Sleeps until `at`, spinning through the last few tens of microseconds.
pub fn sleep_until_precise(at: Instant) {
    loop {
        let now = Instant::now();
        if now >= at {
            return;
        }
        let left = at - now;
        if left > std::time::Duration::from_micros(80) {
            std::thread::sleep(left - std::time::Duration::from_micros(60));
        } else {
            std::hint::spin_loop();
        }
    }
}
