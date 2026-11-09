//! The binary protocol of the cells (IMPLEMENTATION-SPEC-2.md section 5.1; the C side is `ext/cell.h`).
//!
//! Every frame is `u32 len` (the bytes after this field), `u32 req_id`, `u8 type`, payload. All integers are
//! little-endian. `str` inside a request is `u16 len` + UTF-8 bytes; a `uuid` is its 16 raw bytes.
//! Shared by the driver, the migrator and the check tools.
use bytes::{Bytes, BytesMut};
use serde_json::Value;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

// ---- frame types (cell.h: enum CellFrameType)
pub const FT_REQUEST: u8 = 1;
pub const FT_RESPONSE: u8 = 2;
pub const FT_PING: u8 = 3;
pub const FT_PONG: u8 = 4;
pub const FT_MAP_REQ: u8 = 5;
pub const FT_MAP_RESP: u8 = 6;
pub const FT_ADMIN_REQ: u8 = 7;
pub const FT_ADMIN_RESP: u8 = 8;
pub const FT_FORWARD: u8 = 9;

/// Largest frame the tools accept (answers carry at most a few hundred kilobytes; admin dumps more).
pub const MAX_FRAME: usize = 256 << 20;

// ---- opcodes (cell.h: enum CellOp)
pub mod op {
    pub const REGISTER: u8 = 1;
    pub const CHANGE_DISPLAY_NAME: u8 = 2;
    pub const DELETE_ACCOUNT: u8 = 3;
    pub const LOOKUP_USER: u8 = 4;
    pub const LOOKUP_HANDLE: u8 = 5;
    pub const FOLLOW: u8 = 6;
    pub const UNFOLLOW: u8 = 7;
    pub const BLOCK: u8 = 8;
    pub const UNBLOCK: u8 = 9;
    pub const LIST_FOLLOWING: u8 = 10;
    pub const CREATE_POST: u8 = 11;
    pub const DELETE_POST: u8 = 12;
    pub const READ_POST: u8 = 13;
    pub const LIKE: u8 = 14;
    pub const UNLIKE: u8 = 15;
    pub const COMMENT: u8 = 16;
    pub const REPLY: u8 = 17;
    pub const DELETE_COMMENT: u8 = 18;
    pub const READ_COMMENTS: u8 = 19;
    pub const READ_REPLIES: u8 = 20;
    pub const READ_FEED: u8 = 21;
    pub const READ_AUTHOR_POSTS: u8 = 22;
    pub const REQUEST_OUTCOME: u8 = 23;
}

/// `OP_IS_CHANGE` of cell.h.
pub fn is_change_op(o: u8) -> bool {
    use op::*;
    matches!(
        o,
        REGISTER | CHANGE_DISPLAY_NAME | DELETE_ACCOUNT | FOLLOW | UNFOLLOW | BLOCK | UNBLOCK | CREATE_POST
            | DELETE_POST | LIKE | UNLIKE | COMMENT | REPLY | DELETE_COMMENT
    )
}

// ---- outcome codes (cell.h: enum CellOutcome)
pub const OC_OK: u8 = 0;
pub const OC_INVALID: u8 = 1;
pub const OC_NOT_FOUND: u8 = 2;
pub const OC_FORBIDDEN: u8 = 3;
pub const OC_OVERLOADED: u8 = 4;
pub const OC_UNAVAILABLE: u8 = 5;
pub const OC_TIMED_OUT: u8 = 6;
pub const OC_RESTART_PAGING: u8 = 7;
pub const OUTCOME_NAMES: [&str; 8] =
    ["ok", "invalid", "not_found", "forbidden", "overloaded", "unavailable", "timed_out", "restart_paging"];

pub fn outcome_name(code: u8) -> &'static str {
    OUTCOME_NAMES.get(code as usize).copied().unwrap_or("unavailable")
}
pub fn outcome_code(name: &str) -> Option<u8> {
    OUTCOME_NAMES.iter().position(|n| *n == name).map(|i| i as u8)
}
/// `{"outcome":"<name>"}` as the driver answers a failure it produced itself.
pub fn outcome_body(code: u8) -> Bytes {
    Bytes::from(format!("{{\"outcome\":\"{}\"}}", outcome_name(code)))
}

// ---- sharding (cell.h: fnv1a64, shard_of_uuid, shard_of_handle)
pub fn fnv1a64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}
/// Zero-based shard of a user (group = shard + 1).
pub fn shard_of_uuid(u: &Uuid, k: usize) -> usize {
    (fnv1a64(u.as_bytes()) % k as u64) as usize
}
/// Zero-based shard of a handle.
pub fn shard_of_handle(h: &str, k: usize) -> usize {
    (fnv1a64(h.as_bytes()) % k as u64) as usize
}

// ---- encoding

/// A growable little-endian writer; a string over 65,535 bytes sets `too_long` (the caller answers `invalid`).
#[derive(Default)]
pub struct Enc {
    pub buf: Vec<u8>,
    pub too_long: bool,
}
impl Enc {
    pub fn with_capacity(n: usize) -> Self {
        Self { buf: Vec::with_capacity(n), too_long: false }
    }
    pub fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }
    pub fn u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    pub fn u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    pub fn uuid(&mut self, u: &Uuid) {
        self.buf.extend_from_slice(u.as_bytes());
    }
    pub fn bytes(&mut self, b: &[u8]) {
        self.buf.extend_from_slice(b);
    }
    pub fn str16(&mut self, s: &str) {
        if s.len() > u16::MAX as usize {
            self.too_long = true;
            self.u16(0);
        } else {
            self.u16(s.len() as u16);
            self.bytes(s.as_bytes());
        }
    }
}

/// A complete frame: `u32 len, u32 req_id, u8 type, payload`.
pub fn frame(req_id: u32, ftype: u8, payload: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(9 + payload.len());
    v.extend_from_slice(&((5 + payload.len()) as u32).to_le_bytes());
    v.extend_from_slice(&req_id.to_le_bytes());
    v.push(ftype);
    v.extend_from_slice(payload);
    v
}

/// The fixed part of a type-1 request.
#[derive(Debug, Clone, PartialEq)]
pub struct ReqHeader {
    pub deadline_ms: u32,
    /// All-zero for `register`.
    pub user: Uuid,
    /// All-zero for reads; for `request_outcome` the key being asked about.
    pub key: Uuid,
    pub cred: Option<[u8; 16]>,
    /// Present exactly for changes.
    pub args_hash: Option<[u8; 32]>,
}

/// The op-specific fields of a type-1 request, one variant per opcode (spec 5.1 table).
#[derive(Debug, Clone, PartialEq)]
pub enum Fields {
    Register { handle: String, display_name: String },
    ChangeDisplayName { display_name: String },
    DeleteAccount,
    LookupUser { user_id: Uuid },
    LookupHandle { handle: String },
    Follow { target: Uuid },
    Unfollow { target: Uuid },
    Block { target: Uuid },
    Unblock { target: Uuid },
    ListFollowing { cursor: String },
    CreatePost { text: String, media: Option<String> },
    DeletePost { author: Uuid, post: Uuid },
    ReadPost { author: Uuid, post: Uuid },
    Like { author: Uuid, post: Uuid },
    Unlike { author: Uuid, post: Uuid },
    Comment { author: Uuid, post: Uuid, text: String },
    Reply { author: Uuid, post: Uuid, parent: Uuid, top: Uuid, text: String },
    DeleteComment { author: Uuid, post: Uuid, comment: Uuid, top: Uuid },
    ReadComments { author: Uuid, post: Uuid, cursor: String },
    ReadReplies { author: Uuid, post: Uuid, comment: Uuid, top: Uuid, cursor: String },
    ReadFeed { cursor: String },
    ReadAuthorPosts { author: Uuid, cursor: String },
    RequestOutcome,
}

impl Fields {
    pub fn op(&self) -> u8 {
        use Fields::*;
        match self {
            Register { .. } => op::REGISTER,
            ChangeDisplayName { .. } => op::CHANGE_DISPLAY_NAME,
            DeleteAccount => op::DELETE_ACCOUNT,
            LookupUser { .. } => op::LOOKUP_USER,
            LookupHandle { .. } => op::LOOKUP_HANDLE,
            Follow { .. } => op::FOLLOW,
            Unfollow { .. } => op::UNFOLLOW,
            Block { .. } => op::BLOCK,
            Unblock { .. } => op::UNBLOCK,
            ListFollowing { .. } => op::LIST_FOLLOWING,
            CreatePost { .. } => op::CREATE_POST,
            DeletePost { .. } => op::DELETE_POST,
            ReadPost { .. } => op::READ_POST,
            Like { .. } => op::LIKE,
            Unlike { .. } => op::UNLIKE,
            Comment { .. } => op::COMMENT,
            Reply { .. } => op::REPLY,
            DeleteComment { .. } => op::DELETE_COMMENT,
            ReadComments { .. } => op::READ_COMMENTS,
            ReadReplies { .. } => op::READ_REPLIES,
            ReadFeed { .. } => op::READ_FEED,
            ReadAuthorPosts { .. } => op::READ_AUTHOR_POSTS,
            RequestOutcome => op::REQUEST_OUTCOME,
        }
    }

    fn encode(&self, e: &mut Enc) {
        use Fields::*;
        match self {
            Register { handle, display_name } => {
                e.str16(handle);
                e.str16(display_name);
            }
            ChangeDisplayName { display_name } => e.str16(display_name),
            DeleteAccount | RequestOutcome => {}
            LookupUser { user_id } => e.uuid(user_id),
            LookupHandle { handle } => e.str16(handle),
            Follow { target } | Unfollow { target } | Block { target } | Unblock { target } => e.uuid(target),
            ListFollowing { cursor } | ReadFeed { cursor } => e.str16(cursor),
            CreatePost { text, media } => {
                e.str16(text);
                e.u8(media.is_some() as u8);
                e.str16(media.as_deref().unwrap_or(""));
            }
            DeletePost { author, post } | ReadPost { author, post } | Like { author, post } | Unlike { author, post } => {
                e.uuid(author);
                e.uuid(post);
            }
            Comment { author, post, text } => {
                e.uuid(author);
                e.uuid(post);
                e.str16(text);
            }
            Reply { author, post, parent, top, text } => {
                e.uuid(author);
                e.uuid(post);
                e.uuid(parent);
                e.uuid(top);
                e.str16(text);
            }
            DeleteComment { author, post, comment, top } => {
                e.uuid(author);
                e.uuid(post);
                e.uuid(comment);
                e.uuid(top);
            }
            ReadComments { author, post, cursor } => {
                e.uuid(author);
                e.uuid(post);
                e.str16(cursor);
            }
            ReadReplies { author, post, comment, top, cursor } => {
                e.uuid(author);
                e.uuid(post);
                e.uuid(comment);
                e.uuid(top);
                e.str16(cursor);
            }
            ReadAuthorPosts { author, cursor } => {
                e.uuid(author);
                e.str16(cursor);
            }
        }
    }
}

/// The type-1 payload: `u8 op, u8 flags, u32 deadline_ms, uuid user, uuid key, [credential 16],
/// [args_hash 32], fields`. `None` when a string exceeds the 16-bit length (the request is `invalid`).
pub fn request_payload(h: &ReqHeader, f: &Fields) -> Option<Vec<u8>> {
    let mut e = Enc::with_capacity(96);
    e.u8(f.op());
    e.u8(h.cred.is_some() as u8);
    e.u32(h.deadline_ms);
    e.uuid(&h.user);
    e.uuid(&h.key);
    if let Some(c) = &h.cred {
        e.bytes(c);
    }
    if let Some(a) = &h.args_hash {
        e.bytes(a);
    }
    f.encode(&mut e);
    if e.too_long { None } else { Some(e.buf) }
}

/// A complete type-1 frame.
pub fn request_frame(req_id: u32, h: &ReqHeader, f: &Fields) -> Option<Vec<u8>> {
    request_payload(h, f).map(|p| frame(req_id, FT_REQUEST, &p))
}

// ---- decoding (used by the unit tests, mock cells and the tools)

/// A bounds-checked little-endian reader.
pub struct Dec<'a> {
    pub p: &'a [u8],
    pub pos: usize,
}
impl<'a> Dec<'a> {
    pub fn new(p: &'a [u8]) -> Self {
        Self { p, pos: 0 }
    }
    pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let s = self.p.get(self.pos..self.pos.checked_add(n)?)?;
        self.pos += n;
        Some(s)
    }
    pub fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    pub fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_le_bytes([b[0], b[1]]))
    }
    pub fn u32(&mut self) -> Option<u32> {
        self.take(4).map(|b| u32::from_le_bytes(b.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Option<u64> {
        self.take(8).map(|b| u64::from_le_bytes(b.try_into().unwrap()))
    }
    pub fn uuid(&mut self) -> Option<Uuid> {
        self.take(16).map(|b| Uuid::from_slice(b).unwrap())
    }
    pub fn str16(&mut self) -> Option<String> {
        let n = self.u16()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
    pub fn rest(&self) -> &'a [u8] {
        &self.p[self.pos..]
    }
}

/// Decode a type-1 payload (the inverse of `request_payload`).
pub fn decode_request(payload: &[u8]) -> Option<(ReqHeader, Fields)> {
    let mut d = Dec::new(payload);
    let o = d.u8()?;
    let flags = d.u8()?;
    let deadline_ms = d.u32()?;
    let user = d.uuid()?;
    let key = d.uuid()?;
    let cred = if flags & 1 != 0 { Some(d.take(16)?.try_into().ok()?) } else { None };
    let args_hash = if is_change_op(o) { Some(d.take(32)?.try_into().ok()?) } else { None };
    use op::*;
    let f = match o {
        REGISTER => Fields::Register { handle: d.str16()?, display_name: d.str16()? },
        CHANGE_DISPLAY_NAME => Fields::ChangeDisplayName { display_name: d.str16()? },
        DELETE_ACCOUNT => Fields::DeleteAccount,
        LOOKUP_USER => Fields::LookupUser { user_id: d.uuid()? },
        LOOKUP_HANDLE => Fields::LookupHandle { handle: d.str16()? },
        FOLLOW => Fields::Follow { target: d.uuid()? },
        UNFOLLOW => Fields::Unfollow { target: d.uuid()? },
        BLOCK => Fields::Block { target: d.uuid()? },
        UNBLOCK => Fields::Unblock { target: d.uuid()? },
        LIST_FOLLOWING => Fields::ListFollowing { cursor: d.str16()? },
        CREATE_POST => {
            let text = d.str16()?;
            let has = d.u8()? != 0;
            let media = d.str16()?;
            Fields::CreatePost { text, media: has.then_some(media) }
        }
        DELETE_POST => Fields::DeletePost { author: d.uuid()?, post: d.uuid()? },
        READ_POST => Fields::ReadPost { author: d.uuid()?, post: d.uuid()? },
        LIKE => Fields::Like { author: d.uuid()?, post: d.uuid()? },
        UNLIKE => Fields::Unlike { author: d.uuid()?, post: d.uuid()? },
        COMMENT => Fields::Comment { author: d.uuid()?, post: d.uuid()?, text: d.str16()? },
        REPLY => Fields::Reply { author: d.uuid()?, post: d.uuid()?, parent: d.uuid()?, top: d.uuid()?, text: d.str16()? },
        DELETE_COMMENT => {
            Fields::DeleteComment { author: d.uuid()?, post: d.uuid()?, comment: d.uuid()?, top: d.uuid()? }
        }
        READ_COMMENTS => Fields::ReadComments { author: d.uuid()?, post: d.uuid()?, cursor: d.str16()? },
        READ_REPLIES => Fields::ReadReplies {
            author: d.uuid()?,
            post: d.uuid()?,
            comment: d.uuid()?,
            top: d.uuid()?,
            cursor: d.str16()?,
        },
        READ_FEED => Fields::ReadFeed { cursor: d.str16()? },
        READ_AUTHOR_POSTS => Fields::ReadAuthorPosts { author: d.uuid()?, cursor: d.str16()? },
        REQUEST_OUTCOME => Fields::RequestOutcome,
        _ => return None,
    };
    if !d.rest().is_empty() {
        return None;
    }
    Some((ReqHeader { deadline_ms, user, key, cred, args_hash }, f))
}

/// A type-2 response: `u8 outcome, u8 flags (bit0: 16-byte credential follows), [credential], body`.
#[derive(Debug, Clone, PartialEq)]
pub struct Response {
    pub outcome: u8,
    pub credential: Option<[u8; 16]>,
    pub body: Bytes,
}
pub fn parse_response(payload: &Bytes) -> Option<Response> {
    if payload.len() < 2 {
        return None;
    }
    let (outcome, flags) = (payload[0], payload[1]);
    let (cred, at) = if flags & 1 != 0 {
        if payload.len() < 18 {
            return None;
        }
        (Some(<[u8; 16]>::try_from(&payload[2..18]).ok()?), 18)
    } else {
        (None, 2)
    };
    Some(Response { outcome, credential: cred, body: payload.slice(at..) })
}
pub fn response_payload(outcome: u8, cred: Option<&[u8; 16]>, body: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(18 + body.len());
    v.push(outcome);
    v.push(cred.is_some() as u8);
    if let Some(c) = cred {
        v.extend_from_slice(c);
    }
    v.extend_from_slice(body);
    v
}

/// Type-4 pong payload: `u8 serving_allowed, u8 loaded, u64 map_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pong {
    pub serving_allowed: bool,
    pub loaded: bool,
    pub map_version: u64,
}
pub fn parse_pong(p: &[u8]) -> Option<Pong> {
    let mut d = Dec::new(p);
    Some(Pong { serving_allowed: d.u8()? != 0, loaded: d.u8()? != 0, map_version: d.u64()? })
}
pub fn pong_payload(p: &Pong) -> Vec<u8> {
    let mut v = vec![p.serving_allowed as u8, p.loaded as u8];
    v.extend_from_slice(&p.map_version.to_le_bytes());
    v
}

// ---- async framing

/// Read one frame; returns `(req_id, type)` and the payload. `buf` is the connection's read buffer.
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R, buf: &mut BytesMut) -> std::io::Result<(u32, u8, Bytes)> {
    use std::io::{Error, ErrorKind};
    loop {
        if buf.len() >= 4 {
            let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
            if !(5..=MAX_FRAME).contains(&len) {
                return Err(Error::new(ErrorKind::InvalidData, format!("bad frame length {len}")));
            }
            if buf.len() >= 4 + len {
                let mut f = buf.split_to(4 + len);
                let _ = f.split_to(4);
                let req_id = u32::from_le_bytes([f[0], f[1], f[2], f[3]]);
                let ftype = f[4];
                let payload = f.split_off(5).freeze();
                return Ok((req_id, ftype, payload));
            }
            buf.reserve(4 + len - buf.len());
        }
        if r.read_buf(buf).await? == 0 {
            return Err(Error::new(ErrorKind::UnexpectedEof, "connection closed"));
        }
    }
}

/// One-shot admin call to a cell's port 7000: send a type-7 JSON command and return the raw type-8 payload.
/// Used by the migrator and the tools (the driver keeps its own persistent connections).
pub async fn admin_call_raw(addr: &str, cmd: &Value, timeout: Duration) -> Result<Bytes, String> {
    let fut = async {
        let mut s = tokio::net::TcpStream::connect(addr).await.map_err(|e| format!("connect {addr}: {e}"))?;
        let _ = s.set_nodelay(true);
        let body = serde_json::to_vec(cmd).map_err(|e| e.to_string())?;
        s.write_all(&frame(1, FT_ADMIN_REQ, &body)).await.map_err(|e| format!("write {addr}: {e}"))?;
        let mut buf = BytesMut::with_capacity(8192);
        loop {
            let (_, t, payload) = read_frame(&mut s, &mut buf).await.map_err(|e| format!("read {addr}: {e}"))?;
            if t == FT_ADMIN_RESP {
                return Ok(payload);
            }
        }
    };
    match tokio::time::timeout(timeout, fut).await {
        Ok(r) => r,
        Err(_) => Err(format!("admin call to {addr} timed out after {timeout:?}")),
    }
}

/// `admin_call_raw` with the answer parsed as JSON.
pub async fn admin_call(addr: &str, cmd: &Value, timeout: Duration) -> Result<Value, String> {
    let raw = admin_call_raw(addr, cmd, timeout).await?;
    serde_json::from_slice::<Value>(&raw).map_err(|e| format!("{addr}: admin answer is not JSON: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }
    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn fnv1a_vectors() {
        // published FNV-1a 64-bit vectors
        assert_eq!(fnv1a64(b""), 0xcbf29ce484222325);
        assert_eq!(fnv1a64(b"a"), 0xaf63dc4c8601ec8c);
        assert_eq!(fnv1a64(b"foobar"), 0x85944171f73967e8);
        let id = u(0x0123456789abcdef_fedcba9876543210);
        assert_eq!(shard_of_uuid(&id, 1), 0);
        assert_eq!(shard_of_uuid(&id, 4), (fnv1a64(id.as_bytes()) % 4) as usize);
        assert_eq!(shard_of_handle("alice", 3), (fnv1a64(b"alice") % 3) as usize);
    }

    #[test]
    fn frame_layout() {
        // len = 4 (req_id) + 1 (type) + payload
        assert_eq!(frame(0x01020304, FT_PING, &[]), vec![5, 0, 0, 0, 4, 3, 2, 1, 3]);
        assert_eq!(frame(7, FT_ADMIN_REQ, b"{}"), vec![7, 0, 0, 0, 7, 0, 0, 0, 7, b'{', b'}']);
    }

    #[test]
    fn register_layout() {
        // op 1, flags 0 (register carries no credential), deadline 1000, zero user, key, args_hash, then two u16 strings
        let key = u(0x11);
        let h = ReqHeader { deadline_ms: 1000, user: Uuid::nil(), key, cred: None, args_hash: Some([0xab; 32]) };
        let p = request_payload(&h, &Fields::Register { handle: "al".into(), display_name: "Al B".into() }).unwrap();
        let mut want = vec![1u8, 0];
        want.extend_from_slice(&1000u32.to_le_bytes());
        want.extend_from_slice(&[0u8; 16]);
        want.extend_from_slice(key.as_bytes());
        want.extend_from_slice(&[0xab; 32]);
        want.extend_from_slice(&[2, 0, b'a', b'l']);
        want.extend_from_slice(&[4, 0, b'A', b'l', b' ', b'B']);
        assert_eq!(p, want);
        assert_eq!(hex(&p[..6]), "0100e8030000");
    }

    #[test]
    fn read_feed_with_credential_exact_bytes() {
        let user = u(0xaabbccdd_00000000_00000000_00000001);
        let h = ReqHeader { deadline_ms: 500, user, key: Uuid::nil(), cred: Some([0x5a; 16]), args_hash: None };
        let p = request_payload(&h, &Fields::ReadFeed { cursor: String::new() }).unwrap();
        let mut want = Vec::new();
        want.push(21); // op
        want.push(1); // flags: credential present
        want.extend_from_slice(&500u32.to_le_bytes());
        want.extend_from_slice(user.as_bytes());
        want.extend_from_slice(&[0u8; 16]); // key
        want.extend_from_slice(&[0x5a; 16]); // credential
        want.extend_from_slice(&[0, 0]); // empty cursor: u16 0
        assert_eq!(p, want);
        assert_eq!(p.len(), 1 + 1 + 4 + 16 + 16 + 16 + 2);
        // and as a frame
        let fr = request_frame(0xdeadbeef, &h, &Fields::ReadFeed { cursor: String::new() }).unwrap();
        assert_eq!(&fr[0..4], &((5 + p.len()) as u32).to_le_bytes());
        assert_eq!(&fr[4..8], &0xdeadbeefu32.to_le_bytes());
        assert_eq!(fr[8], FT_REQUEST);
        assert_eq!(&fr[9..], &p[..]);
    }

    #[test]
    fn credential_precedes_args_hash_and_fields_follow() {
        let user = u(5);
        let key = u(6);
        let h = ReqHeader { deadline_ms: 1000, user, key, cred: Some([1; 16]), args_hash: Some([2; 32]) };
        let (author, post) = (u(7), u(8));
        let p = request_payload(&h, &Fields::Like { author, post }).unwrap();
        let mut want = vec![op::LIKE, 1];
        want.extend_from_slice(&1000u32.to_le_bytes());
        want.extend_from_slice(user.as_bytes());
        want.extend_from_slice(key.as_bytes());
        want.extend_from_slice(&[1; 16]);
        want.extend_from_slice(&[2; 32]);
        want.extend_from_slice(author.as_bytes());
        want.extend_from_slice(post.as_bytes());
        assert_eq!(p, want);
    }

    #[test]
    fn create_post_media_flag() {
        let h = ReqHeader { deadline_ms: 1, user: u(1), key: u(2), cred: Some([0; 16]), args_hash: Some([0; 32]) };
        let with = request_payload(&h, &Fields::CreatePost { text: "hi".into(), media: Some("m/1".into()) }).unwrap();
        let without = request_payload(&h, &Fields::CreatePost { text: "hi".into(), media: None }).unwrap();
        let tail = 1 + 1 + 4 + 16 + 16 + 16 + 32;
        // str text, bool has_media, str media
        assert_eq!(&with[tail..], &[2, 0, b'h', b'i', 1, 3, 0, b'm', b'/', b'1']);
        assert_eq!(&without[tail..], &[2, 0, b'h', b'i', 0, 0, 0]);
    }

    #[test]
    fn every_op_round_trips() {
        let (a, p, c, t) = (u(1), u(2), u(3), u(4));
        let all = vec![
            Fields::Register { handle: "h_1".into(), display_name: "D é 日本".into() },
            Fields::ChangeDisplayName { display_name: "x".into() },
            Fields::DeleteAccount,
            Fields::LookupUser { user_id: a },
            Fields::LookupHandle { handle: "abc".into() },
            Fields::Follow { target: a },
            Fields::Unfollow { target: a },
            Fields::Block { target: a },
            Fields::Unblock { target: a },
            Fields::ListFollowing { cursor: "cur".into() },
            Fields::CreatePost { text: "t".into(), media: Some("m".into()) },
            Fields::CreatePost { text: "t".into(), media: None },
            Fields::DeletePost { author: a, post: p },
            Fields::ReadPost { author: a, post: p },
            Fields::Like { author: a, post: p },
            Fields::Unlike { author: a, post: p },
            Fields::Comment { author: a, post: p, text: "c".into() },
            Fields::Reply { author: a, post: p, parent: c, top: t, text: "r".into() },
            Fields::DeleteComment { author: a, post: p, comment: c, top: t },
            Fields::ReadComments { author: a, post: p, cursor: String::new() },
            Fields::ReadReplies { author: a, post: p, comment: c, top: t, cursor: "z".into() },
            Fields::ReadFeed { cursor: String::new() },
            Fields::ReadAuthorPosts { author: a, cursor: "q".into() },
            Fields::RequestOutcome,
        ];
        let mut ops = std::collections::BTreeSet::new();
        for f in all {
            ops.insert(f.op());
            let change = is_change_op(f.op());
            let h = ReqHeader {
                deadline_ms: 42,
                user: if f.op() == op::REGISTER { Uuid::nil() } else { u(9) },
                key: u(10),
                cred: if f.op() == op::REGISTER { None } else { Some([3; 16]) },
                args_hash: change.then_some([4; 32]),
            };
            let pl = request_payload(&h, &f).unwrap();
            assert_eq!(pl[0], f.op());
            let (h2, f2) = decode_request(&pl).unwrap_or_else(|| panic!("decode {f:?}"));
            assert_eq!(h2, h);
            assert_eq!(f2, f);
        }
        assert_eq!(ops.len(), 23, "all 23 opcodes covered");
        assert_eq!(ops.iter().copied().collect::<Vec<_>>(), (1..=23).collect::<Vec<u8>>());
    }

    /// One canonical text line for a request, printed identically by the C side (`rq_parse` of ext/proto.h) in the
    /// cross-language byte-layout check (see `xcheck_dump`).
    fn canon(h: &ReqHeader, f: &Fields) -> String {
        use Fields::*;
        let nil = Uuid::nil();
        let (mut u1, mut u2, mut u3, mut u4) = (nil, nil, nil, nil);
        let (mut s1, mut s2) = (String::new(), String::new());
        let mut media = 0;
        match f {
            Register { handle, display_name } => {
                s1 = handle.clone();
                s2 = display_name.clone();
            }
            ChangeDisplayName { display_name } => s1 = display_name.clone(),
            DeleteAccount | RequestOutcome => {}
            LookupUser { user_id } => u1 = *user_id,
            LookupHandle { handle } => s1 = handle.clone(),
            Follow { target } | Unfollow { target } | Block { target } | Unblock { target } => u1 = *target,
            ListFollowing { cursor } | ReadFeed { cursor } => s1 = cursor.clone(),
            CreatePost { text, media: m } => {
                s1 = text.clone();
                media = m.is_some() as u8;
                s2 = m.clone().unwrap_or_default();
            }
            DeletePost { author, post } | ReadPost { author, post } | Like { author, post } | Unlike { author, post } => {
                u1 = *author;
                u2 = *post;
            }
            Comment { author, post, text } => {
                u1 = *author;
                u2 = *post;
                s1 = text.clone();
            }
            Reply { author, post, parent, top, text } => {
                u1 = *author;
                u2 = *post;
                u3 = *parent;
                u4 = *top;
                s1 = text.clone();
            }
            DeleteComment { author, post, comment, top } => {
                u1 = *author;
                u2 = *post;
                u3 = *comment;
                u4 = *top;
            }
            ReadComments { author, post, cursor } => {
                u1 = *author;
                u2 = *post;
                s1 = cursor.clone();
            }
            ReadReplies { author, post, comment, top, cursor } => {
                u1 = *author;
                u2 = *post;
                u3 = *comment;
                u4 = *top;
                s1 = cursor.clone();
            }
            ReadAuthorPosts { author, cursor } => {
                u1 = *author;
                s1 = cursor.clone();
            }
        }
        format!(
            "op={} deadline={} user={} key={} cred={} hash={} u1={u1} u2={u2} u3={u3} u4={u4} s1={}:{s1} s2={}:{s2} media={media}",
            f.op(),
            h.deadline_ms,
            h.user,
            h.key,
            h.cred.map(|c| hex(&c)).unwrap_or_else(|| "-".into()),
            h.args_hash.map(|c| hex(&c)).unwrap_or_else(|| "-".into()),
            s1.len(),
            s2.len()
        )
    }

    /// With XCHECK_DIR set, writes `reqs.hex` (one request payload per line) and `expected.txt` (its canonical text)
    /// for a C program that decodes the payloads with ext/proto.h's `rq_parse` and must print the same text.
    #[test]
    fn xcheck_dump() {
        let Ok(dir) = std::env::var("XCHECK_DIR") else { return };
        let u = |n: u128| Uuid::from_u128(0x00000000000170008000000000000000 + n);
        let all = vec![
            Fields::Register { handle: "al_1".into(), display_name: "Al B \u{65e5}\u{672c}".into() },
            Fields::ChangeDisplayName { display_name: "New".into() },
            Fields::DeleteAccount,
            Fields::LookupUser { user_id: u(1) },
            Fields::LookupHandle { handle: "bob_2".into() },
            Fields::Follow { target: u(2) },
            Fields::Unfollow { target: u(3) },
            Fields::Block { target: u(4) },
            Fields::Unblock { target: u(5) },
            Fields::ListFollowing { cursor: "".into() },
            Fields::ListFollowing { cursor: "cur-sor".into() },
            Fields::CreatePost { text: "hello".into(), media: Some("m/1".into()) },
            Fields::CreatePost { text: "".into(), media: None },
            Fields::DeletePost { author: u(6), post: u(7) },
            Fields::ReadPost { author: u(6), post: u(7) },
            Fields::Like { author: u(8), post: u(9) },
            Fields::Unlike { author: u(8), post: u(9) },
            Fields::Comment { author: u(10), post: u(11), text: "c".repeat(300) },
            Fields::Reply { author: u(10), post: u(11), parent: u(12), top: u(13), text: "r".into() },
            Fields::DeleteComment { author: u(10), post: u(11), comment: u(12), top: u(13) },
            Fields::ReadComments { author: u(14), post: u(15), cursor: "x".into() },
            Fields::ReadReplies { author: u(14), post: u(15), comment: u(16), top: u(17), cursor: "y".into() },
            Fields::ReadFeed { cursor: "page2".into() },
            Fields::ReadAuthorPosts { author: u(18), cursor: "".into() },
            Fields::RequestOutcome,
        ];
        let (mut reqs, mut exp) = (String::new(), String::new());
        for (i, f) in all.iter().enumerate() {
            let reg = f.op() == op::REGISTER;
            let h = ReqHeader {
                deadline_ms: 100 + i as u32,
                user: if reg { Uuid::nil() } else { u(1000 + i as u128) },
                key: if f.op() >= op::LOOKUP_USER && !is_change_op(f.op()) && f.op() != op::REQUEST_OUTCOME { Uuid::nil() } else { u(2000 + i as u128) },
                cred: if reg { None } else { Some([i as u8 + 1; 16]) },
                args_hash: is_change_op(f.op()).then_some([0xa0 + i as u8; 32]),
            };
            let p = request_payload(&h, f).unwrap();
            reqs.push_str(&hex(&p));
            reqs.push('\n');
            exp.push_str(&canon(&h, f));
            exp.push('\n');
        }
        std::fs::write(format!("{dir}/reqs.hex"), reqs).unwrap();
        std::fs::write(format!("{dir}/expected.txt"), exp).unwrap();
    }

    #[test]
    fn change_ops_match_cell_h() {
        let changes: Vec<u8> = (1..=23).filter(|o| is_change_op(*o)).collect();
        assert_eq!(changes, vec![1, 2, 3, 6, 7, 8, 9, 11, 12, 14, 15, 16, 17, 18]);
    }

    #[test]
    fn long_strings_are_refused() {
        let h = ReqHeader { deadline_ms: 1, user: u(1), key: u(2), cred: Some([0; 16]), args_hash: Some([0; 32]) };
        let big = "x".repeat(65_536);
        assert!(request_payload(&h, &Fields::Comment { author: u(1), post: u(2), text: big }).is_none());
        let ok = "x".repeat(65_535);
        assert!(request_payload(&h, &Fields::Comment { author: u(1), post: u(2), text: ok }).is_some());
    }

    #[test]
    fn response_and_pong_layout() {
        let body = br#"{"outcome":"ok"}"#;
        let cred = [9u8; 16];
        let p = Bytes::from(response_payload(OC_OK, Some(&cred), body));
        assert_eq!(&p[..2], &[0, 1]);
        assert_eq!(&p[2..18], &cred);
        let r = parse_response(&p).unwrap();
        assert_eq!(r.outcome, OC_OK);
        assert_eq!(r.credential, Some(cred));
        assert_eq!(&r.body[..], body);
        let p = Bytes::from(response_payload(OC_NOT_FOUND, None, br#"{"outcome":"not_found"}"#));
        assert_eq!(&p[..2], &[2, 0]);
        let r = parse_response(&p).unwrap();
        assert_eq!(r.credential, None);
        assert_eq!(outcome_name(r.outcome), "not_found");
        assert!(parse_response(&Bytes::from_static(&[0, 1, 1, 2])).is_none());
        let pong = Pong { serving_allowed: true, loaded: false, map_version: 0x0102030405060708 };
        let pp = pong_payload(&pong);
        assert_eq!(pp, vec![1, 0, 8, 7, 6, 5, 4, 3, 2, 1]);
        assert_eq!(parse_pong(&pp), Some(pong));
        assert_eq!(parse_pong(&pp[..9]), None);
    }

    #[test]
    fn outcome_names_and_codes() {
        for (i, n) in OUTCOME_NAMES.iter().enumerate() {
            assert_eq!(outcome_code(n), Some(i as u8));
            assert_eq!(outcome_name(i as u8), *n);
        }
        assert_eq!(outcome_code("nonsense"), None);
        assert_eq!(&outcome_body(OC_TIMED_OUT)[..], br#"{"outcome":"timed_out"}"#);
    }

    #[tokio::test]
    async fn read_frame_handles_split_and_coalesced_input() {
        use tokio::io::AsyncWriteExt;
        let (mut a, mut b) = tokio::io::duplex(64);
        let mut wire = frame(1, FT_RESPONSE, b"hello");
        wire.extend_from_slice(&frame(2, FT_PONG, &[1, 1, 0, 0, 0, 0, 0, 0, 0, 0]));
        let w = tokio::spawn(async move {
            for chunk in wire.chunks(3) {
                a.write_all(chunk).await.unwrap();
            }
        });
        let mut buf = BytesMut::new();
        let (id, t, p) = read_frame(&mut b, &mut buf).await.unwrap();
        assert_eq!((id, t, &p[..]), (1, FT_RESPONSE, &b"hello"[..]));
        let (id, t, p) = read_frame(&mut b, &mut buf).await.unwrap();
        assert_eq!((id, t, p.len()), (2, FT_PONG, 10));
        w.await.unwrap();
        assert!(read_frame(&mut b, &mut buf).await.is_err());
    }
}
