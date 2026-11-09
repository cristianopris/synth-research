//! Signed, viewer-bound, expiring cursors (spec 5.7). Owner: Coder 1.
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use uuid::Uuid;

#[derive(Clone)]
pub struct Signer {
    key: Vec<u8>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cursor {
    Feed { viewer: Uuid, expires_s: i64, window_start_ms: i64, below: Uuid },
    Author { viewer: Uuid, expires_s: i64, author: Uuid, below: Uuid },
    Comments { viewer: Uuid, expires_s: i64, post: Uuid, below: Uuid },
    Replies { viewer: Uuid, expires_s: i64, comment: Uuid, last: Uuid },
    Following { viewer: Uuid, expires_s: i64, last: Uuid },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorError {
    /// Malformed or bad MAC.
    Invalid,
    /// Expired, or another viewer's or subject's.
    Restart,
}

const MAC_LEN: usize = 16;

impl Cursor {
    pub fn viewer(&self) -> Uuid {
        match self {
            Cursor::Feed { viewer, .. }
            | Cursor::Author { viewer, .. }
            | Cursor::Comments { viewer, .. }
            | Cursor::Replies { viewer, .. }
            | Cursor::Following { viewer, .. } => *viewer,
        }
    }
    pub fn expires_s(&self) -> i64 {
        match self {
            Cursor::Feed { expires_s, .. }
            | Cursor::Author { expires_s, .. }
            | Cursor::Comments { expires_s, .. }
            | Cursor::Replies { expires_s, .. }
            | Cursor::Following { expires_s, .. } => *expires_s,
        }
    }
    fn payload(&self) -> Vec<u8> {
        let mut p = Vec::with_capacity(1 + 16 + 8 + 8 + 16);
        let (kind, viewer, exp) = match self {
            Cursor::Feed { viewer, expires_s, .. } => (1u8, viewer, expires_s),
            Cursor::Author { viewer, expires_s, .. } => (2, viewer, expires_s),
            Cursor::Comments { viewer, expires_s, .. } => (3, viewer, expires_s),
            Cursor::Replies { viewer, expires_s, .. } => (4, viewer, expires_s),
            Cursor::Following { viewer, expires_s, .. } => (5, viewer, expires_s),
        };
        p.push(kind);
        p.extend_from_slice(viewer.as_bytes());
        p.extend_from_slice(&exp.to_be_bytes());
        match self {
            Cursor::Feed { window_start_ms, below, .. } => {
                p.extend_from_slice(&window_start_ms.to_be_bytes());
                p.extend_from_slice(below.as_bytes());
            }
            Cursor::Author { author: a, below: b, .. }
            | Cursor::Comments { post: a, below: b, .. }
            | Cursor::Replies { comment: a, last: b, .. } => {
                p.extend_from_slice(a.as_bytes());
                p.extend_from_slice(b.as_bytes());
            }
            Cursor::Following { last, .. } => p.extend_from_slice(last.as_bytes()),
        }
        p
    }
}

fn uuid_at(p: &[u8], at: usize) -> Uuid {
    let mut b = [0u8; 16];
    b.copy_from_slice(&p[at..at + 16]);
    Uuid::from_bytes(b)
}

impl Signer {
    pub fn new(key: Vec<u8>) -> Self {
        Self { key }
    }
    pub fn key(&self) -> &[u8] {
        &self.key
    }
    fn mac(&self, payload: &[u8]) -> Hmac<Sha256> {
        let mut m = <Hmac<Sha256> as Mac>::new_from_slice(&self.key).expect("hmac accepts any key length");
        m.update(payload);
        m
    }
    pub fn sign(&self, c: &Cursor) -> String {
        let mut p = c.payload();
        let tag = self.mac(&p).finalize().into_bytes();
        p.extend_from_slice(&tag[..MAC_LEN]);
        URL_SAFE_NO_PAD.encode(p)
    }
    /// Verify the MAC and expiry; the caller checks the viewer and the subject.
    pub fn verify(&self, token: &str, now_s: i64) -> Result<Cursor, CursorError> {
        let raw = URL_SAFE_NO_PAD.decode(token.as_bytes()).map_err(|_| CursorError::Invalid)?;
        if raw.len() < 1 + 16 + 8 + MAC_LEN {
            return Err(CursorError::Invalid);
        }
        let (p, tag) = raw.split_at(raw.len() - MAC_LEN);
        if self.mac(p).verify_truncated_left(tag).is_err() {
            return Err(CursorError::Invalid);
        }
        let viewer = uuid_at(p, 1);
        let mut e = [0u8; 8];
        e.copy_from_slice(&p[17..25]);
        let expires_s = i64::from_be_bytes(e);
        let rest = &p[25..];
        let bad = || Err(CursorError::Invalid);
        let c = match (p[0], rest.len()) {
            (1, 24) => {
                let mut w = [0u8; 8];
                w.copy_from_slice(&rest[..8]);
                Cursor::Feed { viewer, expires_s, window_start_ms: i64::from_be_bytes(w), below: uuid_at(rest, 8) }
            }
            (2, 32) => Cursor::Author { viewer, expires_s, author: uuid_at(rest, 0), below: uuid_at(rest, 16) },
            (3, 32) => Cursor::Comments { viewer, expires_s, post: uuid_at(rest, 0), below: uuid_at(rest, 16) },
            (4, 32) => Cursor::Replies { viewer, expires_s, comment: uuid_at(rest, 0), last: uuid_at(rest, 16) },
            (5, 16) => Cursor::Following { viewer, expires_s, last: uuid_at(rest, 0) },
            _ => return bad(),
        };
        if expires_s <= now_s {
            return Err(CursorError::Restart);
        }
        Ok(c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn u(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }
    fn all(exp: i64) -> Vec<Cursor> {
        vec![
            Cursor::Feed { viewer: u(1), expires_s: exp, window_start_ms: 10000040123, below: u(2) },
            Cursor::Author { viewer: u(1), expires_s: exp, author: u(3), below: u(4) },
            Cursor::Comments { viewer: u(1), expires_s: exp, post: u(5), below: u(6) },
            Cursor::Replies { viewer: u(1), expires_s: exp, comment: u(7), last: u(8) },
            Cursor::Following { viewer: u(1), expires_s: exp, last: u(9) },
        ]
    }
    #[test]
    fn round_trip() {
        let s = Signer::new(vec![9; 32]);
        for c in all(1000) {
            let t = s.sign(&c);
            assert!(t.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
            assert_eq!(s.verify(&t, 999), Ok(c));
        }
    }
    #[test]
    fn tamper_and_garbage() {
        let s = Signer::new(vec![9; 32]);
        let other = Signer::new(vec![10; 32]);
        for c in all(1000) {
            let t = s.sign(&c);
            assert_eq!(other.verify(&t, 0), Err(CursorError::Invalid));
            let raw = URL_SAFE_NO_PAD.decode(&t).unwrap();
            for i in 0..raw.len() {
                let mut r = raw.clone();
                r[i] ^= 1;
                assert_eq!(s.verify(&URL_SAFE_NO_PAD.encode(&r), 0), Err(CursorError::Invalid), "byte {i}");
            }
            assert_eq!(s.verify(&URL_SAFE_NO_PAD.encode(&raw[..raw.len() - 1]), 0), Err(CursorError::Invalid));
        }
        assert_eq!(s.verify("", 0), Err(CursorError::Invalid));
        assert_eq!(s.verify("!!!", 0), Err(CursorError::Invalid));
        assert_eq!(s.verify("AAAA", 0), Err(CursorError::Invalid));
    }
    #[test]
    fn expiry() {
        let s = Signer::new(vec![9; 32]);
        let t = s.sign(&all(1000)[0]);
        assert!(s.verify(&t, 999).is_ok());
        assert_eq!(s.verify(&t, 1000), Err(CursorError::Restart));
        assert_eq!(s.verify(&t, 5000), Err(CursorError::Restart));
    }
}
