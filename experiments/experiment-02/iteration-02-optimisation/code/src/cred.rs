//! Credentials: base64url(HMAC-SHA256(engine-key, user id bytes)[0..16]) (spec 5.8).
//! Owner: Coder 1.
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use uuid::Uuid;

fn mac16(key: &[u8], user: Uuid) -> [u8; 16] {
    let mut m = <Hmac<Sha256> as Mac>::new_from_slice(key).expect("hmac accepts any key length");
    m.update(user.as_bytes());
    let full = m.finalize().into_bytes();
    let mut out = [0u8; 16];
    out.copy_from_slice(&full[..16]);
    out
}

pub fn credential(key: &[u8], user: Uuid) -> String {
    URL_SAFE_NO_PAD.encode(mac16(key, user))
}

/// Constant-time comparison of the presented token with the recomputed credential.
pub fn verify(key: &[u8], user: Uuid, token: &str) -> bool {
    let want = credential(key, user);
    let (a, b) = (want.as_bytes(), token.as_bytes());
    let mut diff = (a.len() ^ b.len()) as u8 | ((a.len() ^ b.len()) >> 8) as u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b.get(i).copied().unwrap_or(0);
    }
    diff == 0
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if s.is_empty() || s.len() % 2 != 0 {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect()
}

fn read_key(path: &std::path::Path) -> std::io::Result<Vec<u8>> {
    let text = std::fs::read_to_string(path)?;
    hex_decode(&text).ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "engine key is not hex"))
}

/// Read `/secrets/engine-key` or create it atomically if absent (spec 3.4); returns the key bytes.
pub fn load_or_create_key(path: &std::path::Path) -> std::io::Result<Vec<u8>> {
    match read_key(path) {
        Ok(k) => return Ok(k),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    use rand::RngCore;
    let mut raw = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut raw);
    let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
    let mut tmp_name = path.as_os_str().to_owned();
    tmp_name.push(format!(".tmp.{}", std::process::id()));
    let tmp = std::path::PathBuf::from(tmp_name);
    std::fs::write(&tmp, &hex)?;
    let linked = std::fs::hard_link(&tmp, path);
    let _ = std::fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(raw.to_vec()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => read_key(path),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_shape_and_verify() {
        let key = [7u8; 32];
        let u = Uuid::from_u128(0x00000000000170008000000000000001);
        let c = credential(&key, u);
        assert_eq!(c.len(), 22);
        assert!(c.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
        assert!(verify(&key, u, &c));
        assert!(!verify(&key, Uuid::from_u128(2), &c));
        assert!(!verify(&[8u8; 32], u, &c));
        assert!(!verify(&key, u, ""));
        assert!(!verify(&key, u, &c[..21]));
        assert!(!verify(&key, u, &format!("{c}A")));
        let mut bad = c.clone().into_bytes();
        bad[0] = if bad[0] == b'A' { b'B' } else { b'A' };
        assert!(!verify(&key, u, std::str::from_utf8(&bad).unwrap()));
    }

    #[test]
    fn key_create_and_reload() {
        let dir = std::env::temp_dir().join(format!("synth-cred-{}-{}", std::process::id(), rand::random::<u32>()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("engine-key");
        let k1 = load_or_create_key(&p).unwrap();
        assert_eq!(k1.len(), 32);
        let text = std::fs::read_to_string(&p).unwrap();
        assert_eq!(text.len(), 64);
        let k2 = load_or_create_key(&p).unwrap();
        assert_eq!(k1, k2);
        // no temp files left behind
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn key_race_all_agree() {
        let dir = std::env::temp_dir().join(format!("synth-credrace-{}-{}", std::process::id(), rand::random::<u32>()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("engine-key");
        let hs: Vec<_> = (0..8)
            .map(|_| {
                let p = p.clone();
                std::thread::spawn(move || load_or_create_key(&p).unwrap())
            })
            .collect();
        let keys: Vec<_> = hs.into_iter().map(|h| h.join().unwrap()).collect();
        assert!(keys.windows(2).all(|w| w[0] == w[1]));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
