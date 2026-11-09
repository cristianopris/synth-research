use super::service::{ApiError, Result};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::{Serialize, de::DeserializeOwned};
use sha2::Sha256;
#[derive(Clone)]
pub struct Signer {
    keys: Vec<(Vec<u8>, Option<chrono::DateTime<chrono::Utc>>)>,
}
impl Signer {
    pub fn new(key: Vec<u8>, previous: Option<Vec<u8>>) -> Self {
        let mut keys = vec![(key, None)];
        if let Some(k) = previous {
            keys.push((k, Some(chrono::Utc::now() + chrono::Duration::minutes(5))))
        }
        Self { keys }
    }
    pub fn with_previous(mut self, key: Vec<u8>, until: chrono::DateTime<chrono::Utc>) -> Self {
        self.keys.push((key, Some(until)));
        self
    }
    pub fn sign<T: Serialize>(&self, value: &T) -> Result<String> {
        let body = serde_json::to_vec(value).map_err(|_| ApiError::invalid())?;
        let mut m = Hmac::<Sha256>::new_from_slice(&self.keys[0].0).unwrap();
        m.update(&body);
        Ok(format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(&body),
            URL_SAFE_NO_PAD.encode(m.finalize().into_bytes())
        ))
    }
    pub fn verify<T: DeserializeOwned>(&self, token: &str) -> Result<T> {
        let (a, b) = token.split_once('.').ok_or_else(ApiError::invalid)?;
        let body = URL_SAFE_NO_PAD.decode(a).map_err(|_| ApiError::invalid())?;
        let sig = URL_SAFE_NO_PAD.decode(b).map_err(|_| ApiError::invalid())?;
        if !self.keys.iter().any(|(k, until)| {
            if until.is_some_and(|u| u <= chrono::Utc::now()) {
                return false;
            }
            let mut m = Hmac::<Sha256>::new_from_slice(k).unwrap();
            m.update(&body);
            m.verify_slice(&sig).is_ok()
        }) {
            return Err(ApiError::invalid());
        }
        serde_json::from_slice(&body).map_err(|_| ApiError::invalid())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tampering_is_rejected() {
        let s = Signer::new(vec![1; 32], None);
        let t = s.sign(&serde_json::json!({"a":1})).unwrap();
        assert!(s.verify::<serde_json::Value>(&t).is_ok());
        assert!(s.verify::<serde_json::Value>(&format!("{t}x")).is_err());
    }
}

#[cfg(test)]
mod rotation_tests {
    use super::*;
    #[test]
    fn previous_key_has_bounded_overlap() {
        let old = Signer::new(vec![1; 32], None);
        let token = old.sign(&serde_json::json!({"v":1})).unwrap();
        let active = Signer::new(vec![2; 32], None).with_previous(
            vec![1; 32],
            chrono::Utc::now() + chrono::Duration::seconds(1),
        );
        assert!(active.verify::<serde_json::Value>(&token).is_ok());
        let expired = Signer::new(vec![2; 32], None).with_previous(
            vec![1; 32],
            chrono::Utc::now() - chrono::Duration::seconds(1),
        );
        assert!(expired.verify::<serde_json::Value>(&token).is_err());
    }
}
