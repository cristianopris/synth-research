//! PostgreSQL COPY TEXT escaping (spec section 8). Owner: Coder 3.

fn hexval(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Unescape one COPY TEXT field; `None` for `\N` (null).
pub fn unescape(field: &[u8]) -> Option<Vec<u8>> {
    if field == b"\\N" {
        return None;
    }
    let mut out = Vec::with_capacity(field.len());
    let mut i = 0;
    while i < field.len() {
        let c = field[i];
        if c != b'\\' || i + 1 >= field.len() {
            out.push(c);
            i += 1;
            continue;
        }
        let n = field[i + 1];
        i += 2;
        match n {
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(11),
            b'0'..=b'7' => {
                let mut v = (n - b'0') as u32;
                let mut k = 0;
                while k < 2 && i < field.len() && (b'0'..=b'7').contains(&field[i]) {
                    v = v * 8 + (field[i] - b'0') as u32;
                    i += 1;
                    k += 1;
                }
                out.push(v as u8);
            }
            b'x' => match field.get(i).copied().and_then(hexval) {
                Some(h) => {
                    let mut v = h;
                    i += 1;
                    if let Some(h2) = field.get(i).copied().and_then(hexval) {
                        v = v * 16 + h2;
                        i += 1;
                    }
                    out.push(v);
                }
                None => out.push(b'x'),
            },
            other => out.push(other),
        }
    }
    Some(out)
}

/// Escape raw bytes as one COPY TEXT field appended to `out`.
pub fn escape(raw: &[u8], out: &mut Vec<u8>) {
    for &c in raw {
        match c {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            8 => out.extend_from_slice(b"\\b"),
            12 => out.extend_from_slice(b"\\f"),
            11 => out.extend_from_slice(b"\\v"),
            _ => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn esc(b: &[u8]) -> Vec<u8> {
        let mut o = Vec::new();
        escape(b, &mut o);
        o
    }

    #[test]
    fn null_and_basic() {
        assert_eq!(unescape(b"\\N"), None);
        assert_eq!(unescape(b"abc"), Some(b"abc".to_vec()));
        assert_eq!(unescape(b""), Some(vec![]));
        assert_eq!(unescape(b"a\\tb\\nc\\\\d"), Some(b"a\tb\nc\\d".to_vec()));
        assert_eq!(unescape(b"\\b\\f\\r\\v"), Some(vec![8, 12, 13, 11]));
    }
    #[test]
    fn octal_hex_other() {
        assert_eq!(unescape(b"\\101"), Some(b"A".to_vec()));
        assert_eq!(unescape(b"\\1012"), Some(b"A2".to_vec()));
        assert_eq!(unescape(b"\\7"), Some(vec![7]));
        assert_eq!(unescape(b"\\41"), Some(b"!".to_vec()));
        assert_eq!(unescape(b"\\x41"), Some(b"A".to_vec()));
        assert_eq!(unescape(b"\\x4"), Some(vec![4]));
        assert_eq!(unescape(b"\\x4g"), Some(b"\x04g".to_vec()));
        assert_eq!(unescape(b"\\xg"), Some(b"xg".to_vec()));
        assert_eq!(unescape(b"\\q"), Some(b"q".to_vec()));
        assert_eq!(unescape(b"\\N\\N"), Some(b"NN".to_vec()));
    }
    #[test]
    fn escape_forms() {
        assert_eq!(esc(b"a\\b\tc\nd\re"), b"a\\\\b\\tc\\nd\\re".to_vec());
        assert_eq!(esc(&[8, 12, 11, 1]), b"\\b\\f\\v\x01".to_vec());
        // a literal backslash-N text must not read back as null
        assert_eq!(unescape(&esc(b"\\N")), Some(b"\\N".to_vec()));
    }
    #[test]
    fn round_trip_random() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(7);
        for _ in 0..2000 {
            let n = rng.gen_range(0..64);
            let raw: Vec<u8> = (0..n)
                .map(|_| match rng.gen_range(0..4) {
                    0 => rng.gen_range(0..32u8),
                    1 => *b"\\\t\n\rNx0".get(rng.gen_range(0..7)).unwrap(),
                    _ => rng.r#gen::<u8>(),
                })
                .collect();
            let e = esc(&raw);
            assert!(!e.contains(&b'\t') && !e.contains(&b'\n') && !e.contains(&b'\r'));
            assert_eq!(unescape(&e), Some(raw));
        }
    }
}
