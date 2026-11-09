//! Byte-level JSON writing with RFC 8259 escaping. Owner: Coder 1.

const HEX: &[u8; 16] = b"0123456789abcdef";

/// Append `s` as a JSON string literal (with quotes) to `out`.
pub fn write_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: Option<&[u8]> = match b {
            b'"' => Some(b"\\\""),
            b'\\' => Some(b"\\\\"),
            b'\n' => Some(b"\\n"),
            b'\r' => Some(b"\\r"),
            b'\t' => Some(b"\\t"),
            0x08 => Some(b"\\b"),
            0x0c => Some(b"\\f"),
            0..=0x1f => None,
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        match esc {
            Some(e) => out.extend_from_slice(e),
            None => {
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(b >> 4) as usize]);
                out.push(HEX[(b & 15) as usize]);
            }
        }
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

/// Append a uuid as a quoted hyphenated lowercase string.
pub fn write_uuid(out: &mut Vec<u8>, id: uuid::Uuid) {
    out.push(b'"');
    let mut buf = [0u8; 36];
    id.hyphenated().encode_lower(&mut buf);
    out.extend_from_slice(&buf);
    out.push(b'"');
}

pub fn write_bool(out: &mut Vec<u8>, v: bool) {
    out.extend_from_slice(if v { b"true" } else { b"false" });
}

pub fn write_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(v.to_string().as_bytes());
}

pub fn write_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(v.to_string().as_bytes());
}

pub fn write_null(out: &mut Vec<u8>) {
    out.extend_from_slice(b"null");
}

/// A string or `null`.
pub fn write_opt_str(out: &mut Vec<u8>, s: Option<&str>) {
    match s {
        Some(s) => write_str(out, s),
        None => write_null(out),
    }
}

/// An object key including the colon: `"key":`.
pub fn write_key(out: &mut Vec<u8>, key: &str) {
    write_str(out, key);
    out.push(b':');
}

#[cfg(test)]
mod tests {
    use super::*;
    fn s(x: &str) -> String {
        let mut v = Vec::new();
        write_str(&mut v, x);
        String::from_utf8(v).unwrap()
    }
    #[test]
    fn escapes() {
        assert_eq!(s("plain"), "\"plain\"");
        assert_eq!(s("a\"b\\c"), r#""a\"b\\c""#);
        assert_eq!(s("l1\nl2\r\t"), r#""l1\nl2\r\t""#);
        assert_eq!(s("\u{1}\u{1f}\u{8}\u{c}"), r#""\u0001\u001f\b\f""#);
        assert_eq!(s("héllo ✓ 😀 \u{7f}"), "\"héllo ✓ 😀 \u{7f}\"");
        assert_eq!(s(""), "\"\"");
        assert_eq!(s("/"), "\"/\"");
    }
    #[test]
    fn matches_serde_json() {
        let mut all = String::new();
        for c in 0u32..0x300 {
            if let Some(c) = char::from_u32(c) {
                all.push(c);
            }
        }
        all.push_str("😀\u{2028}\u{2029}\"\\");
        let ours: serde_json::Value = serde_json::from_str(&s(&all)).unwrap();
        assert_eq!(ours, serde_json::Value::String(all));
    }
    #[test]
    fn uuid_and_misc() {
        let id = uuid::Uuid::from_u128(0x00000000069070008000000000000000);
        let mut v = Vec::new();
        write_uuid(&mut v, id);
        assert_eq!(String::from_utf8(v).unwrap(), "\"00000000-0690-7000-8000-000000000000\"");
        let mut v = Vec::new();
        write_bool(&mut v, true);
        v.push(b',');
        write_i64(&mut v, -5);
        v.push(b',');
        write_opt_str(&mut v, None);
        v.push(b',');
        write_opt_str(&mut v, Some("x"));
        assert_eq!(String::from_utf8(v).unwrap(), "true,-5,null,\"x\"");
    }
}
