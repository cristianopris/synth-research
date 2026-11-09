//! The user-action protocol between the harness and a driver (USER-ACTIONS.md).
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub const CHANGES: [&str; 14] = [
    "register", "change_display_name", "delete_account", "follow", "unfollow", "block", "unblock",
    "create_post", "delete_post", "like", "unlike", "comment", "reply", "delete_comment",
];
pub fn is_change(action: &str) -> bool {
    CHANGES.contains(&action)
}
pub fn deadline_ms(action: &str) -> u64 {
    if action == "read_feed" {
        500
    } else if is_change(action) {
        1000
    } else {
        5000
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Act {
    pub user: Option<Uuid>,
    pub action: String,
    #[serde(default)]
    pub args: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_state: Option<String>,
    pub deadline_ms: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Answer {
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub result: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_state: Option<String>,
}
impl Answer {
    pub fn ok(result: Value) -> Self {
        Self { outcome: "ok".into(), result, client_state: None }
    }
    pub fn of(outcome: &str) -> Self {
        Self { outcome: outcome.into(), result: Value::Null, client_state: None }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PostRef {
    pub author_id: Uuid,
    pub post_id: Uuid,
}
#[derive(Clone, Debug)]
pub struct PostView {
    pub post_id: Uuid,
    pub author_id: Uuid,
    pub author_handle: String,
    pub author_display_name: String,
    pub text: String,
    pub media: Option<String>,
    pub created_ms: i64,
    pub like_count: i64,
    pub viewer_liked: bool,
}
impl PostView {
    pub fn parse(v: &Value) -> Option<Self> {
        Some(Self {
            post_id: v["post_id"].as_str()?.parse().ok()?,
            author_id: v["author_id"].as_str()?.parse().ok()?,
            author_handle: v["author_handle"].as_str()?.to_owned(),
            author_display_name: v["author_display_name"].as_str()?.to_owned(),
            text: v["text"].as_str()?.to_owned(),
            media: match &v["media"] {
                Value::Null => None,
                Value::String(s) => Some(s.clone()),
                _ => return None,
            },
            created_ms: crate::util::parse_ts_ms(v["created_at"].as_str()?)?,
            like_count: v["like_count"].as_i64()?,
            viewer_liked: v["viewer_liked"].as_bool()?,
        })
    }
}
