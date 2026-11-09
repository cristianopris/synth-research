//! Helpers shared by the cluster loader and the reference loader (the iteration 1 migrator's building blocks).
use serde_json::Value;
use std::collections::HashMap;
use synth::{parse_ts_ms, rfc3339_ms};
use uuid::Uuid;

/// Error = (exit code, message). Exit codes: 0 ok, 1 other failure, 2 database not empty, 3 export mismatch,
/// 4 rebuild/counts mismatch.
pub type R<T> = Result<T, (i32, String)>;

pub fn fail<T>(code: i32, msg: impl Into<String>) -> R<T> {
    Err((code, msg.into()))
}
pub fn dbe(e: tokio_postgres::Error) -> (i32, String) {
    let detail = match e.as_db_error() {
        Some(d) => format!("{} ({})", d.message(), d.code().code()),
        None => format!("{e:?}"),
    };
    (1, format!("database error: {detail}"))
}
pub fn ioe(e: std::io::Error) -> (i32, String) {
    (1, format!("io error: {e}"))
}

pub const ZERO: Uuid = Uuid::nil();
/// The export tables, in manifest order.
pub const TABLES: [&str; 8] = ["users", "handles", "follows", "posts", "likes", "blocks", "comments", "request_results"];

/// Append one COPY TEXT row (fields are already escaped).
pub fn row(out: &mut Vec<u8>, fields: &[&[u8]]) {
    for (i, f) in fields.iter().enumerate() {
        if i > 0 {
            out.push(b'\t');
        }
        out.extend_from_slice(f);
    }
    out.push(b'\n');
}

/// Split a line into exactly N tab-separated fields.
pub fn split<'a, const N: usize>(line: &'a [u8], table: &str) -> R<[&'a [u8]; N]> {
    let mut a: [&[u8]; N] = [&[]; N];
    let mut n = 0;
    for part in line.split(|&b| b == b'\t') {
        if n >= N {
            return fail(3, format!("{table}: more than {N} columns in a line"));
        }
        a[n] = part;
        n += 1;
    }
    if n != N {
        return fail(3, format!("{table}: expected {N} columns, got {n}"));
    }
    Ok(a)
}

pub fn uuid_of(f: &[u8], table: &str) -> R<Uuid> {
    std::str::from_utf8(f)
        .ok()
        .and_then(|s| Uuid::parse_str(s).ok())
        .map(Ok)
        .unwrap_or_else(|| fail(3, format!("{table}: bad uuid {:?}", String::from_utf8_lossy(f))))
}

pub struct Manifest {
    /// table -> (rows, sha256)
    pub tables: HashMap<String, (u64, String)>,
}

pub fn read_manifest(dir: &str) -> R<Manifest> {
    let text = std::fs::read_to_string(format!("{dir}/manifest.json")).map_err(ioe)?;
    let v: Value = serde_json::from_str(&text).map_err(|e| (3, format!("manifest.json: {e}")))?;
    let mut tables = HashMap::new();
    for t in TABLES {
        let e = &v["tables"][t];
        match (e["rows"].as_u64(), e["sha256"].as_str()) {
            (Some(r), Some(s)) => {
                tables.insert(t.to_string(), (r, s.to_string()));
            }
            _ => return fail(3, format!("manifest.json: table {t} missing rows/sha256")),
        }
    }
    Ok(Manifest { tables })
}

/// Translate one stored old-system response into (action, result json text).
pub fn translate(op: &str, body: &Value) -> Option<(String, String)> {
    let active = body["active"].as_bool().unwrap_or(false);
    let s = |k: &str| body[k].as_str().map(str::to_string);
    let pair = |a: &str, r: &str| Some((a.to_string(), r.to_string()));
    match op {
        "create-post" => {
            let id = s("post_id")?;
            let ts = parse_ts_ms(&s("post_ts")?)?;
            pair("create_post", &format!("{{\"post_id\":\"{id}\",\"created_at\":\"{}\"}}", rfc3339_ms(ts)))
        }
        "post" => pair("delete_post", "{}"),
        "follow" => pair(if active { "follow" } else { "unfollow" }, "{}"),
        "like" => pair(if active { "like" } else { "unlike" }, "{}"),
        "block" => pair(if active { "block" } else { "unblock" }, "{}"),
        "profile" => pair("change_display_name", "{}"),
        "account" => pair("delete_account", "{}"),
        "comment-create" => {
            let c = s("comment_id")?;
            let root = s("root_id")?;
            pair(if c == root { "comment" } else { "reply" }, &format!("{{\"comment_id\":\"{c}\"}}"))
        }
        "comment" => pair("delete_comment", "{}"),
        "registration" => {
            let u = s("user_id")?;
            pair("register", &format!("{{\"user_id\":\"{u}\"}}"))
        }
        _ => None,
    }
}

/// `comment:<uuid>` scope keys of the old system's comment deletions.
pub fn comment_id_of_scope(scope: &[u8]) -> Option<Uuid> {
    let s = std::str::from_utf8(scope).ok()?;
    Uuid::parse_str(s.strip_prefix("comment:")?).ok()
}

/// Depth-first search for a numeric field named `key` in a JSON document.
pub fn find_num(v: &Value, key: &str) -> Option<u64> {
    match v {
        Value::Object(m) => {
            if let Some(n) = m.get(key).and_then(|x| x.as_u64()) {
                return Some(n);
            }
            m.values().find_map(|x| find_num(x, key))
        }
        Value::Array(a) => a.iter().find_map(|x| find_num(x, key)),
        _ => None,
    }
}
/// Depth-first search for a flag named `key`: a JSON boolean, or the integers 0 and 1 that the cells'
/// `stats` use (`"loaded":1`).
pub fn find_bool(v: &Value, key: &str) -> Option<bool> {
    match v {
        Value::Object(m) => {
            if let Some(x) = m.get(key) {
                match x {
                    Value::Bool(b) => return Some(*b),
                    Value::Number(n) if n.as_u64() == Some(0) => return Some(false),
                    Value::Number(n) if n.as_u64() == Some(1) => return Some(true),
                    _ => {}
                }
            }
            m.values().find_map(|x| find_bool(x, key))
        }
        Value::Array(a) => a.iter().find_map(|x| find_bool(x, key)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn translate_table() {
        let t = translate("follow", &json!({"active": false})).unwrap();
        assert_eq!(t, ("unfollow".to_string(), "{}".to_string()));
        let t = translate("comment-create", &json!({"comment_id": "a", "root_id": "a"})).unwrap();
        assert_eq!(t.0, "comment");
        let t = translate("comment-create", &json!({"comment_id": "b", "root_id": "a"})).unwrap();
        assert_eq!(t, ("reply".to_string(), "{\"comment_id\":\"b\"}".to_string()));
        let t = translate("create-post", &json!({"post_id": "p", "post_ts": "1973-03-27T13:23:31.36+00:00"})).unwrap();
        assert_eq!(t.1, "{\"post_id\":\"p\",\"created_at\":\"1973-03-27T13:23:31.360Z\"}");
        assert!(translate("bogus", &json!({})).is_none());
    }

    #[test]
    fn scope_and_search() {
        let id = Uuid::from_u128(77);
        assert_eq!(comment_id_of_scope(format!("comment:{id}").as_bytes()), Some(id));
        assert_eq!(comment_id_of_scope(b"follow:x"), None);
        let v = json!({"a": {"b": [{"users": 5}], "loaded": true}});
        assert_eq!(find_num(&v, "users"), Some(5));
        assert_eq!(find_bool(&v, "loaded"), Some(true));
        assert_eq!(find_bool(&json!({"loaded": 0, "p_caught_up": 1}), "loaded"), Some(false));
        assert_eq!(find_bool(&json!({"loaded": 0, "p_caught_up": 1}), "p_caught_up"), Some(true));
        assert_eq!(find_bool(&json!({"loaded": 7}), "loaded"), None);
        assert_eq!(find_num(&v, "nope"), None);
    }

    #[test]
    fn split_checks_columns() {
        assert!(split::<3>(b"a\tb\tc", "t").is_ok());
        assert!(split::<3>(b"a\tb", "t").is_err());
        assert!(split::<3>(b"a\tb\tc\td", "t").is_err());
    }
}
