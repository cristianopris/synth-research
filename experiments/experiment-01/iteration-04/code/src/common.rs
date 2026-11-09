use postgres::{Client, NoTls};
use sha2::{Digest, Sha256};
use std::{env, fs, time::Duration};
use uuid::Uuid;
pub type AnyError = Box<dyn std::error::Error + Send + Sync>;
#[derive(Clone, Debug)]
pub struct Config {
    pub control_url: String,
    pub shard_urls: [String; 4],
}
impl Config {
    pub fn from_env() -> Result<Self, AnyError> {
        let password = env::var("DB_PASSWORD_FILE")
            .ok()
            .map(fs::read_to_string)
            .transpose()?
            .map(|s| s.trim().to_owned())
            .or_else(|| env::var("DB_PASSWORD").ok())
            .unwrap_or_else(|| "social".into());
        let role = env::var("DB_ROLE").unwrap_or_else(|_| "social".into());
        let url = |name: &str| format!("host={name} user={role} password={password} dbname=social");
        Ok(Self {
            control_url: env::var("CONTROL_DATABASE_URL").unwrap_or_else(|_| url("control")),
            shard_urls: std::array::from_fn(|i| {
                env::var(format!("SHARD{i}_DATABASE_URL"))
                    .unwrap_or_else(|_| url(&format!("shard{i}")))
            }),
        })
    }
    pub fn control(&self) -> Result<Client, AnyError> {
        connect(&self.control_url)
    }
    pub fn shard(&self, id: usize) -> Result<Client, AnyError> {
        connect(&self.shard_urls[id])
    }
}
pub fn connect(url: &str) -> Result<Client, AnyError> {
    connect_with_timeout(url, Duration::from_millis(250))
}
pub fn connect_with_timeout(url: &str, timeout: Duration) -> Result<Client, AnyError> {
    let mut c: postgres::Config = url.parse()?;
    c.connect_timeout(timeout);
    Ok(c.connect(NoTls)?)
}

pub fn user_bucket(id: Uuid) -> i16 {
    Sha256::digest(id.as_bytes())[0] as i16
}
pub fn thread_bucket(id: Uuid) -> i16 {
    user_bucket(id)
}
pub fn pair_bucket(a: Uuid, b: Uuid) -> i16 {
    let (lo, hi) = if a < b { (a, b) } else { (b, a) };
    let mut h = Sha256::new();
    h.update(lo.as_bytes());
    h.update(hi.as_bytes());
    h.finalize()[0] as i16
}
pub fn file_sha256(path: &str) -> Option<String> {
    fs::read(path)
        .ok()
        .map(|bytes| format!("{:x}", Sha256::digest(bytes)))
}
pub fn canonical_hash(value: &serde_json::Value) -> Vec<u8> {
    Sha256::digest(serde_json::to_vec(value).expect("JSON serializable")).to_vec()
}
/// Internal process telemetry; reads this container's own cgroup, without host mounts.
pub fn process_memory() -> serde_json::Value {
    let status = fs::read_to_string("/proc/self/status").ok();
    process_memory_status(status.as_deref())
}
fn process_memory_status(status: Option<&str>) -> serde_json::Value {
    let bytes = |field: &str| {
        status.and_then(|text| {
            text.lines().find_map(|line| {
                let mut columns = line.split_whitespace();
                if columns.next() != Some(field) {
                    return None;
                }
                let value = columns.next()?.parse::<u64>().ok()?;
                if columns.next() != Some("kB") {
                    return None;
                }
                value.checked_mul(1024)
            })
        })
    };
    serde_json::json!({"source":"Linux /proc/self/status for this instrumented process; distinct from cgroup memory/page cache","available":status.is_some(),"rss_bytes":bytes("VmRSS:"),"peak_rss_bytes":bytes("VmHWM:")})
}
pub fn start_telemetry(port: u16) -> Result<(), AnyError> {
    let listener = std::net::TcpListener::bind(("0.0.0.0", port))?;
    let process_instance = format!(
        "{}:{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    // Lets bench preflight detect containers still running a binary older than the image.
    let binary_sha256 = file_sha256("/proc/self/exe");
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        for stream in listener.incoming() {
            if let Ok(mut s) = stream {
                let mut request = [0u8; 1024];
                let _ = s.read(&mut request);
                let body=serde_json::json!({"at":chrono::Utc::now(),"process_instance":process_instance,"binary_sha256":binary_sha256,"api_feed":crate::api::telemetry::snapshot(),"process_memory":process_memory(),"cpu":fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok(),"memory_current":fs::read_to_string("/sys/fs/cgroup/memory.current").ok(),"memory_peak":fs::read_to_string("/sys/fs/cgroup/memory.peak").ok(),"memory_max":fs::read_to_string("/sys/fs/cgroup/memory.max").ok(),"cpu_max":fs::read_to_string("/sys/fs/cgroup/cpu.max").ok(),"io":fs::read_to_string("/sys/fs/cgroup/io.stat").ok(),"memory_events":fs::read_to_string("/sys/fs/cgroup/memory.events").ok()}).to_string();
                let _ = write!(
                    s,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
            }
        }
    });
    Ok(())
}
#[cfg(test)]
mod hash_tests {
    use super::*;
    #[test]
    fn process_memory_preserves_missing_and_validates_units() {
        let memory = process_memory_status(Some("VmRSS:\t123 kB\nVmHWM: 456 kB\n"));
        assert_eq!(memory["rss_bytes"], 123 * 1024);
        assert_eq!(memory["peak_rss_bytes"], 456 * 1024);
        assert!(process_memory_status(None)["rss_bytes"].is_null());
        assert!(process_memory_status(Some("VmRSS: 5 MB"))["rss_bytes"].is_null());
    }
    #[test]
    fn binary_hash_vectors() {
        let a: Uuid = "00112233-4455-6677-8899-aabbccddeeff".parse().unwrap();
        let b: Uuid = "ffeeddcc-bbaa-9988-7766-554433221100".parse().unwrap();
        assert_eq!(user_bucket(a), 168);
        assert_eq!(thread_bucket(a), 168);
        assert_eq!(pair_bucket(a, b), 239);
        assert_eq!(pair_bucket(b, a), 239);
    }
}
