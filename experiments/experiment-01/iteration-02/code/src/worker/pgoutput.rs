//! pgoutput protocol v1 transaction decoder. No pre-COMMIT row is exposed.
use crate::common::AnyError;
use serde_json::{Map, Value};
use std::collections::HashMap;
#[derive(Default)]
pub struct Decoder {
    relations: HashMap<u32, Vec<String>>,
    events: Vec<Value>,
    transaction_open: bool,
}
pub struct Commit {
    pub commit: u64,
    pub end: u64,
    pub micros: i64,
    pub events: Vec<Value>,
}
struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], AnyError> {
        let end = self.pos.checked_add(n).ok_or("overflow")?;
        let v = self.bytes.get(self.pos..end).ok_or("truncated pgoutput")?;
        self.pos = end;
        Ok(v)
    }
    fn u8(&mut self) -> Result<u8, AnyError> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, AnyError> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into()?))
    }
    fn u32(&mut self) -> Result<u32, AnyError> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into()?))
    }
    fn u64(&mut self) -> Result<u64, AnyError> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into()?))
    }
    fn cstr(&mut self) -> Result<String, AnyError> {
        let n = self.bytes[self.pos..]
            .iter()
            .position(|x| *x == 0)
            .ok_or("unterminated pgoutput string")?;
        let s = String::from_utf8(self.take(n)?.to_vec())?;
        self.take(1)?;
        Ok(s)
    }
}
impl Decoder {
    pub fn transaction_open(&self) -> bool {
        self.transaction_open
    }

    pub fn message(&mut self, bytes: &[u8]) -> Result<Option<Commit>, AnyError> {
        let mut r = Reader { bytes, pos: 0 };
        match r.u8()? {
            b'B' => {
                if self.transaction_open {
                    return Err("nested transaction".into());
                }
                self.transaction_open = true;
                if !self.events.is_empty() {
                    return Err("nested transaction".into());
                }
                r.take(20)?;
            }
            b'R' => {
                let id = r.u32()?;
                let ns = r.cstr()?;
                let table = r.cstr()?;
                r.u8()?;
                let n = r.u16()?;
                let mut names = Vec::new();
                for _ in 0..n {
                    r.u8()?;
                    names.push(r.cstr()?);
                    r.take(8)?;
                }
                if ns != "public" || table != "outbox" {
                    return Err("unexpected publication relation".into());
                }
                self.relations.insert(id, names);
            }
            b'I' => {
                let rel = r.u32()?;
                if r.u8()? != b'N' {
                    return Err("invalid INSERT tuple".into());
                }
                let n = r.u16()?;
                let names = self.relations.get(&rel).ok_or("unknown relation")?;
                if n as usize != names.len() {
                    return Err("schema changed".into());
                }
                let mut obj = Map::new();
                for name in names {
                    let tag = r.u8()?;
                    let value = match tag {
                        b'n' => Value::Null,
                        b't' => {
                            let n = r.u32()? as usize;
                            let s = std::str::from_utf8(r.take(n)?)?;
                            match name.as_str() {
                                "schema_version" | "bucket" | "owner_epoch" | "entity_version" => {
                                    serde_json::from_str(s)?
                                }
                                "payload" | "entity_key" => serde_json::from_str(s)?,
                                _ => Value::String(s.to_owned()),
                            }
                        }
                        _ => return Err("unsupported tuple format".into()),
                    };
                    obj.insert(name.clone(), value);
                }
                let event = Value::Object(obj);
                if event["schema_version"] != 1 {
                    return Err("unsupported schema_version".into());
                }
                if serde_json::to_vec(&event)?.len() > 65536 {
                    return Err("oversized event".into());
                }
                self.events.push(event);
            }
            b'C' => {
                self.transaction_open = false;
                r.u8()?;
                let commit = r.u64()?;
                let end = r.u64()?;
                let micros = r.u64()? as i64;
                return Ok(Some(Commit {
                    commit,
                    end,
                    micros,
                    events: std::mem::take(&mut self.events),
                }));
            }
            b'Y' => {}
            b'O' => {}
            _ => return Err("unsupported pgoutput message".into()),
        };
        Ok(None)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn truncated_never_commits() {
        assert!(Decoder::default().message(&[b'C', 0]).is_err());
    }
    #[test]
    fn transaction_without_inserts() {
        let mut d = Decoder::default();
        let mut c = vec![b'C', 0];
        c.extend(7u64.to_be_bytes());
        c.extend(9u64.to_be_bytes());
        c.extend(1u64.to_be_bytes());
        let c = d.message(&c).unwrap().unwrap();
        assert_eq!(c.end, 9);
        assert!(c.events.is_empty());
    }
}
