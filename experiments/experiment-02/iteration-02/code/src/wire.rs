//! Request and answer shapes shared by engine, driver and check (USER-ACTIONS.md section 2).
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

/// The harness request, which `/v1/act` accepts verbatim.
#[derive(Debug, Deserialize)]
pub struct ActRequest {
    #[serde(default)]
    pub user: Option<Uuid>,
    pub action: String,
    #[serde(default)]
    pub args: Value,
    #[serde(default)]
    pub key: Option<Uuid>,
    #[serde(default)]
    pub client_state: Option<String>,
    #[serde(default)]
    pub deadline_ms: Option<u64>,
}

/// Only what the driver needs from a request.
#[derive(Debug, Deserialize)]
pub struct ActHeader {
    #[serde(default)]
    pub user: Option<Uuid>,
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub deadline_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Invalid,
    NotFound,
    Forbidden,
    Overloaded,
    Unavailable,
    TimedOut,
    RestartPaging,
}
impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Invalid => "invalid",
            Outcome::NotFound => "not_found",
            Outcome::Forbidden => "forbidden",
            Outcome::Overloaded => "overloaded",
            Outcome::Unavailable => "unavailable",
            Outcome::TimedOut => "timed_out",
            Outcome::RestartPaging => "restart_paging",
        }
    }
}

/// A complete answer body plus, for a successful `register`, the new user's credential.
#[derive(Debug, Clone)]
pub struct Answer {
    pub outcome: Outcome,
    /// `{"outcome":"...","result":{...}}` exactly as the driver must return it.
    pub body: Vec<u8>,
    pub credential: Option<String>,
}
impl Answer {
    pub fn outcome(o: Outcome) -> Self {
        Self { outcome: o, body: format!("{{\"outcome\":\"{}\"}}", o.as_str()).into_bytes(), credential: None }
    }
    /// `result` is a JSON object as text.
    pub fn ok(result: &str) -> Self {
        let mut body = Vec::with_capacity(result.len() + 24);
        body.extend_from_slice(b"{\"outcome\":\"ok\",\"result\":");
        body.extend_from_slice(result.as_bytes());
        body.push(b'}');
        Self { outcome: Outcome::Ok, body, credential: None }
    }
    /// A stored outcome replayed verbatim (outcome text + result JSON text).
    pub fn stored(outcome: &str, result: &str) -> Self {
        let o = match outcome {
            "ok" => Outcome::Ok,
            "invalid" => Outcome::Invalid,
            "not_found" => Outcome::NotFound,
            "forbidden" => Outcome::Forbidden,
            _ => Outcome::Unavailable,
        };
        if o == Outcome::Ok { Self::ok(result) } else { Self::outcome(o) }
    }
}

/// Actions that change state (everything else is a read or `request_outcome`).
pub const CHANGES: &[&str] = &[
    "register",
    "change_display_name",
    "delete_account",
    "follow",
    "unfollow",
    "block",
    "unblock",
    "create_post",
    "delete_post",
    "like",
    "unlike",
    "comment",
    "reply",
    "delete_comment",
];
pub fn is_change(action: &str) -> bool {
    CHANGES.contains(&action)
}

/// SHA-256 of the canonical `{"action":..,"args":..}` (serde_json sorts object keys).
pub fn request_hash(action: &str, args: &Value) -> [u8; 32] {
    use sha2::Digest;
    let canonical = serde_json::json!({"action": action, "args": args});
    let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
    sha2::Sha256::digest(&bytes).into()
}
