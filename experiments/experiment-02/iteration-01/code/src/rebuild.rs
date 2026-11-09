//! Binary COPY of the eight tables out of PostgreSQL into a fresh `State` (spec 5.3).
//! Owner: Coder 1.
use crate::state::{State, Stored};
use futures_util::TryStreamExt;
use std::fmt;
use std::time::Instant;
use uuid::Uuid;

#[derive(Debug, Default, Clone)]
pub struct RebuildReport {
    pub seconds: f64,
    pub seconds_per_table: Vec<(String, f64)>,
}

/// A rebuild failure: a database error, or a COPY stream / row that does not have the
/// expected shape.
#[derive(Debug)]
pub enum RebuildError {
    Pg(tokio_postgres::Error),
    Format(String),
}
impl fmt::Display for RebuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RebuildError::Pg(e) => write!(f, "{e}"),
            RebuildError::Format(s) => write!(f, "bad COPY data: {s}"),
        }
    }
}
impl std::error::Error for RebuildError {}
impl From<tokio_postgres::Error> for RebuildError {
    fn from(e: tokio_postgres::Error) -> Self {
        RebuildError::Pg(e)
    }
}
fn bad<T>(msg: impl Into<String>) -> Result<T, RebuildError> {
    Err(RebuildError::Format(msg.into()))
}

const SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";
const PG_EPOCH_UNIX_MS: i64 = 946_684_800_000;

/// Incremental parser of the binary COPY format. Feed arbitrary chunks, then pull rows.
#[derive(Default)]
pub struct BinCopy {
    buf: Vec<u8>,
    pos: usize,
    header_done: bool,
    pub done: bool,
    fields: Vec<Option<(usize, usize)>>,
}

/// One parsed tuple: field accessors over the parser's buffer.
pub struct Row<'a> {
    buf: &'a [u8],
    fields: &'a [Option<(usize, usize)>],
}

impl BinCopy {
    pub fn feed(&mut self, chunk: &[u8]) {
        if self.pos > (1 << 20) || (self.pos > 0 && self.pos == self.buf.len()) {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        self.buf.extend_from_slice(chunk);
    }

    fn avail(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    /// Parse the next tuple if it is fully buffered. `Ok(true)`: `row()` is valid until the
    /// next call. `Ok(false)`: need more data, or the trailer was reached (`done`).
    pub fn next_row(&mut self) -> Result<bool, RebuildError> {
        if self.done {
            return Ok(false);
        }
        if !self.header_done {
            let a = self.avail();
            if a.len() < 19 {
                return Ok(false);
            }
            if &a[..11] != SIGNATURE {
                return bad("missing PGCOPY signature");
            }
            let ext = u32::from_be_bytes(a[15..19].try_into().unwrap()) as usize;
            if a.len() < 19 + ext {
                return Ok(false);
            }
            self.pos += 19 + ext;
            self.header_done = true;
        }
        let pos = self.pos;
        let a = &self.buf[pos..];
        if a.len() < 2 {
            return Ok(false);
        }
        let n = i16::from_be_bytes([a[0], a[1]]);
        if n == -1 {
            self.pos += 2;
            self.done = true;
            return Ok(false);
        }
        if n < 0 {
            return bad("negative field count");
        }
        let mut off = 2usize;
        self.fields.clear();
        for _ in 0..n {
            if a.len() < off + 4 {
                return Ok(false);
            }
            let len = i32::from_be_bytes(a[off..off + 4].try_into().unwrap());
            off += 4;
            if len < 0 {
                self.fields.push(None);
            } else {
                let len = len as usize;
                if a.len() < off + len {
                    return Ok(false);
                }
                self.fields.push(Some((pos + off, pos + off + len)));
                off += len;
            }
        }
        self.pos += off;
        Ok(true)
    }

    pub fn row(&self) -> Row<'_> {
        Row { buf: &self.buf, fields: &self.fields }
    }
}

impl Row<'_> {
    pub fn len(&self) -> usize {
        self.fields.len()
    }
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }
    fn raw(&self, i: usize) -> Result<Option<&[u8]>, RebuildError> {
        match self.fields.get(i) {
            None => bad(format!("missing column {i}")),
            Some(None) => Ok(None),
            Some(Some((a, b))) => Ok(Some(&self.buf[*a..*b])),
        }
    }
    fn req(&self, i: usize) -> Result<&[u8], RebuildError> {
        match self.raw(i)? {
            Some(x) => Ok(x),
            None => bad(format!("unexpected NULL in column {i}")),
        }
    }
    pub fn uuid(&self, i: usize) -> Result<Uuid, RebuildError> {
        let b = self.req(i)?;
        match <[u8; 16]>::try_from(b) {
            Ok(a) => Ok(Uuid::from_bytes(a)),
            Err(_) => bad(format!("column {i}: uuid of {} bytes", b.len())),
        }
    }
    pub fn text(&self, i: usize) -> Result<&str, RebuildError> {
        std::str::from_utf8(self.req(i)?).or_else(|_| bad(format!("column {i}: invalid UTF-8")))
    }
    pub fn opt_text(&self, i: usize) -> Result<Option<&str>, RebuildError> {
        match self.raw(i)? {
            None => Ok(None),
            Some(b) => std::str::from_utf8(b).map(Some).or_else(|_| bad(format!("column {i}: invalid UTF-8"))),
        }
    }
    pub fn bool(&self, i: usize) -> Result<bool, RebuildError> {
        match self.req(i)? {
            [x] => Ok(*x != 0),
            _ => bad(format!("column {i}: bad bool")),
        }
    }
    pub fn i64(&self, i: usize) -> Result<i64, RebuildError> {
        match <[u8; 8]>::try_from(self.req(i)?) {
            Ok(a) => Ok(i64::from_be_bytes(a)),
            Err(_) => bad(format!("column {i}: bad int8")),
        }
    }
    pub fn i16(&self, i: usize) -> Result<i16, RebuildError> {
        match <[u8; 2]>::try_from(self.req(i)?) {
            Ok(a) => Ok(i16::from_be_bytes(a)),
            Err(_) => bad(format!("column {i}: bad int2")),
        }
    }
    /// timestamptz (microseconds since 2000-01-01) as Unix milliseconds.
    pub fn ts_ms(&self, i: usize) -> Result<i64, RebuildError> {
        Ok(self.i64(i)?.div_euclid(1000) + PG_EPOCH_UNIX_MS)
    }
    pub fn opt_ts_ms(&self, i: usize) -> Result<Option<i64>, RebuildError> {
        if self.raw(i)?.is_none() { Ok(None) } else { self.ts_ms(i).map(Some) }
    }
    pub fn opt_bytes(&self, i: usize) -> Result<Option<&[u8]>, RebuildError> {
        self.raw(i)
    }
    /// jsonb: a version byte (1) followed by the JSON text.
    pub fn jsonb(&self, i: usize) -> Result<&str, RebuildError> {
        match self.req(i)? {
            [1, rest @ ..] => std::str::from_utf8(rest).or_else(|_| bad(format!("column {i}: invalid UTF-8"))),
            _ => bad(format!("column {i}: bad jsonb version")),
        }
    }
}

/// Stream one COPY statement, calling `f` for each tuple.
async fn copy_table(
    client: &tokio_postgres::Client,
    sql: &str,
    ncols: usize,
    mut f: impl FnMut(&Row<'_>) -> Result<(), RebuildError>,
) -> Result<(), RebuildError> {
    let stream = client.copy_out(sql).await?;
    futures_util::pin_mut!(stream);
    let mut p = BinCopy::default();
    while let Some(chunk) = stream.try_next().await? {
        p.feed(&chunk);
        while p.next_row()? {
            let row = p.row();
            if row.len() != ncols {
                return bad(format!("{sql}: expected {ncols} columns, got {}", row.len()));
            }
            f(&row)?;
        }
    }
    if !p.done {
        return bad(format!("{sql}: stream ended without trailer"));
    }
    Ok(())
}

fn state_flag(r: &Row<'_>, i: usize, yes: &str, no: &str, what: &str) -> Result<bool, RebuildError> {
    let s = r.text(i)?;
    if s == yes {
        Ok(true)
    } else if s == no {
        Ok(false)
    } else {
        bad(format!("{what} {s:?}"))
    }
}

/// One REPEATABLE READ READ ONLY snapshot; tables in the order users, handles, follows,
/// posts, likes, blocks, comments, request_results; `finish_load` at the end.
pub async fn rebuild(client: &tokio_postgres::Client) -> Result<(State, RebuildReport), RebuildError> {
    let t0 = Instant::now();
    client.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").await?;
    let r = rebuild_in_tx(client, t0).await;
    // Always leave the connection out of the transaction.
    let end = client.batch_execute(if r.is_ok() { "COMMIT" } else { "ROLLBACK" }).await;
    let out = r?;
    end?;
    Ok(out)
}

async fn rebuild_in_tx(client: &tokio_postgres::Client, t0: Instant) -> Result<(State, RebuildReport), RebuildError> {
    let mut st = State::new();
    st.loading = true;
    let mut times: Vec<(String, f64)> = Vec::new();
    let mut t = Instant::now();
    macro_rules! mark {
        ($name:expr) => {{
            times.push(($name.to_string(), t.elapsed().as_secs_f64()));
            t = Instant::now();
        }};
    }

    copy_table(
        client,
        "COPY users(id, handle, display_name, state, version, created_at, deleted_at) TO STDOUT (FORMAT binary)",
        7,
        |r| {
            let active = state_flag(r, 3, "ACTIVE", "DELETED", "users.state")?;
            st.apply_user(r.uuid(0)?, r.text(1)?, r.text(2)?, active, r.i64(4)? as u64, r.ts_ms(5)?, r.opt_ts_ms(6)?);
            Ok(())
        },
    )
    .await?;
    mark!("users");

    copy_table(client, "COPY handles(handle, user_id) TO STDOUT (FORMAT binary)", 2, |r| {
        st.apply_handle(r.text(0)?, r.uuid(1)?);
        Ok(())
    })
    .await?;
    mark!("handles");

    copy_table(
        client,
        "COPY follows(follower_id, followee_id, active, edge_version, updated_at) TO STDOUT (FORMAT binary)",
        5,
        |r| {
            st.apply_edge(r.uuid(0)?, r.uuid(1)?, r.bool(2)?, r.i64(3)? as u64, r.ts_ms(4)?);
            Ok(())
        },
    )
    .await?;
    mark!("follows");

    copy_table(
        client,
        "COPY posts(author_id, post_id, post_ts, body, media_key, state, entity_version, deleted_at) TO STDOUT (FORMAT binary)",
        8,
        |r| {
            let live = state_flag(r, 5, "LIVE", "DELETED", "posts.state")?;
            st.apply_post(r.uuid(0)?, r.uuid(1)?, r.ts_ms(2)?, r.text(3)?, r.opt_text(4)?, live, r.i64(6)? as u64, r.opt_ts_ms(7)?);
            Ok(())
        },
    )
    .await?;
    mark!("posts");

    copy_table(
        client,
        "COPY likes(user_id, post_author_id, post_id, active, edge_version, updated_at) TO STDOUT (FORMAT binary)",
        6,
        |r| {
            st.apply_like(r.uuid(0)?, r.uuid(1)?, r.uuid(2)?, r.bool(3)?, r.i64(4)? as u64, r.ts_ms(5)?);
            Ok(())
        },
    )
    .await?;
    mark!("likes");

    copy_table(
        client,
        "COPY blocks(lo_id, hi_id, lo_blocks_hi, hi_blocks_lo, version, updated_at) TO STDOUT (FORMAT binary)",
        6,
        |r| {
            st.apply_block(r.uuid(0)?, r.uuid(1)?, r.bool(2)?, r.bool(3)?, r.i64(4)? as u64, r.ts_ms(5)?);
            Ok(())
        },
    )
    .await?;
    mark!("blocks");

    copy_table(
        client,
        "COPY (SELECT root_id, comment_id, post_author_id, post_id, author_id, parent_id, depth, body, state, \
         entity_version, created_at FROM comments ORDER BY depth, root_id, comment_id) TO STDOUT (FORMAT binary)",
        11,
        |r| {
            let live = state_flag(r, 8, "LIVE", "DELETED", "comments.state")?;
            let parent = if r.opt_bytes(5)?.is_some() { Some(r.uuid(5)?) } else { None };
            st.apply_comment(
                r.uuid(0)?,
                r.uuid(1)?,
                r.uuid(2)?,
                r.uuid(3)?,
                r.uuid(4)?,
                parent,
                r.i16(6)? as u8,
                r.text(7)?,
                live,
                r.i64(9)? as u64,
                r.ts_ms(10)?,
            );
            Ok(())
        },
    )
    .await?;
    mark!("comments");

    copy_table(
        client,
        "COPY request_results(actor_id, request_key, action, args_hash, outcome, result, created_at) TO STDOUT (FORMAT binary)",
        7,
        |r| {
            let hash = match r.opt_bytes(3)? {
                None => None,
                Some(b) => match <[u8; 32]>::try_from(b) {
                    Ok(h) => Some(h),
                    Err(_) => return bad("request_results.args_hash is not 32 bytes"),
                },
            };
            st.apply_request(
                r.uuid(0)?,
                r.uuid(1)?,
                Stored {
                    action: r.text(2)?.into(),
                    hash,
                    outcome: r.text(4)?.into(),
                    result: r.jsonb(5)?.into(),
                    created_at: r.ts_ms(6)?,
                },
            );
            Ok(())
        },
    )
    .await?;
    mark!("request_results");

    st.finish_load();
    times.push(("finish_load".to_string(), t.elapsed().as_secs_f64()));
    let report = RebuildReport { seconds: t0.elapsed().as_secs_f64(), seconds_per_table: times };
    Ok((st, report))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tuple(fields: &[Option<&[u8]>]) -> Vec<u8> {
        let mut v = (fields.len() as i16).to_be_bytes().to_vec();
        for f in fields {
            match f {
                None => v.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    v.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    v.extend_from_slice(b);
                }
            }
        }
        v
    }

    #[test]
    fn parser_handles_any_chunking() {
        let mut data = SIGNATURE.to_vec();
        data.extend_from_slice(&0u32.to_be_bytes());
        data.extend_from_slice(&3u32.to_be_bytes());
        data.extend_from_slice(b"xyz"); // header extension
        let id = Uuid::from_u128(0x1234);
        let ts: i64 = 1_000_000 * 86_400; // one day after 2000-01-01, in microseconds
        let mut json = vec![1u8];
        json.extend_from_slice(b"{\"a\":1}");
        for i in 0..3i64 {
            data.extend(tuple(&[
                Some(id.as_bytes()),
                Some("héllo ✓".as_bytes()),
                None,
                Some(&[1]),
                Some(&(i + 7).to_be_bytes()),
                Some(&(ts + 1999).to_be_bytes()),
                Some(&json),
                Some(&5i16.to_be_bytes()),
            ]));
        }
        data.extend_from_slice(&(-1i16).to_be_bytes());
        for chunk in [1usize, 2, 3, 5, 7, 64, data.len()] {
            let mut p = BinCopy::default();
            let mut n = 0;
            for c in data.chunks(chunk) {
                p.feed(c);
                while p.next_row().unwrap() {
                    let r = p.row();
                    assert_eq!(r.len(), 8);
                    assert_eq!(r.uuid(0).unwrap(), id);
                    assert_eq!(r.text(1).unwrap(), "héllo ✓");
                    assert_eq!(r.opt_text(2).unwrap(), None);
                    assert!(r.text(2).is_err());
                    assert!(r.bool(3).unwrap());
                    assert_eq!(r.i64(4).unwrap(), n + 7);
                    assert_eq!(r.ts_ms(5).unwrap(), 946_684_800_000 + 86_400_000 + 1);
                    assert_eq!(r.jsonb(6).unwrap(), "{\"a\":1}");
                    assert_eq!(r.i16(7).unwrap(), 5);
                    n += 1;
                }
            }
            assert_eq!(n, 3, "chunk {chunk}");
            assert!(p.done);
        }
        let mut p = BinCopy::default();
        p.feed(b"NOT A COPY STREAM AT ALL");
        assert!(p.next_row().is_err());
    }

    /// Needs a PostgreSQL with a scratch database: SYNTH_TEST_DATABASE_URL="host=db user=synth
    /// password=synth dbname=synth_c1". Truncates the eight tables.
    #[tokio::test]
    async fn rebuild_from_database() {
        let Ok(url) = std::env::var("SYNTH_TEST_DATABASE_URL") else {
            eprintln!("SYNTH_TEST_DATABASE_URL not set: skipping");
            return;
        };
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(conn);
        client.batch_execute(include_str!("../sql/schema.sql")).await.unwrap();
        client
            .batch_execute(
                "TRUNCATE users, handles, follows, posts, likes, blocks, comments, request_results;
INSERT INTO users VALUES
 ('00000000-0000-0000-0000-000000000001','alice','Alice \"A\"','ACTIVE',3,'1973-03-24 00:24:47.840+00',NULL),
 ('00000000-0000-0000-0000-000000000002','bob','Bob \u{e9}\u{2713}','DELETED',2,'1973-03-12 19:34:00+00','1973-03-23 07:34:00.5+00'),
 ('00000000-0000-0000-0000-000000000003','carol','Carol','ACTIVE',1,'1973-03-13 19:34:00+00',NULL);
INSERT INTO handles VALUES
 ('alice','00000000-0000-0000-0000-000000000001','1973-03-24 00:24:47.840+00'),
 ('bob','00000000-0000-0000-0000-000000000002','1973-03-12 19:34:00+00'),
 ('carol','00000000-0000-0000-0000-000000000003','1973-03-13 19:34:00+00'),
 ('reserved_x','00000000-0000-0000-0000-0000000000ff','1973-03-13 19:34:00+00');
INSERT INTO follows VALUES
 ('00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000003',true,2,'1973-03-23 19:34:00+00'),
 ('00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000002',false,3,'1973-03-23 19:34:00+00'),
 ('00000000-0000-0000-0000-000000000003','00000000-0000-0000-0000-000000000001',true,1,'1973-03-23 19:34:00+00');
INSERT INTO posts VALUES
 ('00000000-0000-0000-0000-000000000003','00000000-067a-7000-8000-000000000000','1973-03-22 05:34:00.123+00','hello\ttab \u{1f600}','media/1','LIVE',1,NULL),
 ('00000000-0000-0000-0000-000000000003','00000000-067b-7000-8000-000000000000','1973-03-22 06:34:00+00','gone',NULL,'DELETED',2,'1973-03-22 07:34:00+00'),
 ('00000000-0000-0000-0000-000000000001','00000000-067c-7000-8000-000000000000','1973-03-23 06:34:00+00','mine',NULL,'LIVE',1,NULL);
INSERT INTO likes VALUES
 ('00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000003','00000000-067a-7000-8000-000000000000',true,1,'1973-03-23 19:34:00+00'),
 ('00000000-0000-0000-0000-000000000003','00000000-0000-0000-0000-000000000003','00000000-067a-7000-8000-000000000000',true,1,'1973-03-23 19:34:00+00'),
 ('00000000-0000-0000-0000-000000000003','00000000-0000-0000-0000-000000000001','00000000-067c-7000-8000-000000000000',false,2,'1973-03-23 19:34:00+00');
INSERT INTO blocks VALUES
 ('00000000-0000-0000-0000-000000000002','00000000-0000-0000-0000-000000000003',false,true,1,'1973-03-23 19:34:00+00');
INSERT INTO comments VALUES
 ('00000000-067d-7000-8000-000000000000','00000000-067d-7000-8000-000000000000','00000000-0000-0000-0000-000000000003','00000000-067a-7000-8000-000000000000','00000000-0000-0000-0000-000000000001',NULL,0,'top','LIVE',1,'1973-03-22 06:04:00+00'),
 ('00000000-067d-7000-8000-000000000000','00000000-067e-7000-8000-000000000000','00000000-0000-0000-0000-000000000003','00000000-067a-7000-8000-000000000000','00000000-0000-0000-0000-000000000003','00000000-067d-7000-8000-000000000000',1,'reply','DELETED',2,'1973-03-22 06:05:00+00');
INSERT INTO request_results VALUES
 ('00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-0000000000a1','like',NULL,'ok','{\"x\": [1, 2]}','1973-03-23 19:34:00+00'),
 ('00000000-0000-0000-0000-000000000000','00000000-0000-0000-0000-0000000000a2','register',decode(repeat('ab',32),'hex'),'ok','{\"user_id\":\"u\"}','1973-03-23 19:34:00+00');",
            )
            .await
            .unwrap();
        let (st, report) = rebuild(&client).await.unwrap();
        assert!(!st.loading);
        assert_eq!(report.seconds_per_table.len(), 9);
        let c = st.counts;
        assert_eq!((c.users, c.handles, c.follows, c.posts, c.likes, c.blocks, c.comments, c.requests), (3, 4, 3, 3, 3, 1, 2, 2));
        assert_eq!(st.skipped, 0);
        let u1 = st.uid(Uuid::from_u128(1)).unwrap();
        let u2 = st.uid(Uuid::from_u128(2)).unwrap();
        let u3 = st.uid(Uuid::from_u128(3)).unwrap();
        assert_eq!(&*st.users[u1 as usize].display_name, "Alice \"A\"");
        assert_eq!(st.users[u1 as usize].created_at, crate::parse_ts_ms("1973-03-24 00:24:47.840+00").unwrap());
        assert!(!st.users[u2 as usize].active);
        assert_eq!(st.users[u2 as usize].deleted_at, crate::parse_ts_ms("1973-03-23 07:34:00.5+00"));
        assert_eq!(&*st.users[u2 as usize].display_name, "Bob \u{e9}\u{2713}");
        assert!(st.handle_taken("reserved_x") && st.handle_taken("bob"));
        assert_eq!(st.following[u1 as usize], vec![u3]);
        assert_eq!(st.following[u3 as usize], vec![u1]);
        let p1 = st.pid(Uuid::parse_str("00000000-067a-7000-8000-000000000000").unwrap()).unwrap();
        let p2 = st.pid(Uuid::parse_str("00000000-067b-7000-8000-000000000000").unwrap()).unwrap();
        assert_eq!(&*st.posts[p1 as usize].body, "hello\ttab \u{1f600}");
        assert_eq!(st.posts[p1 as usize].media.as_deref(), Some("media/1"));
        assert_eq!(st.posts[p1 as usize].ts_ms, crate::parse_ts_ms("1973-03-22 05:34:00.123+00").unwrap());
        assert_eq!(st.posts[p1 as usize].like_count, 2);
        assert!(!st.posts[p2 as usize].live);
        assert_eq!(st.posts[p2 as usize].deleted_at, crate::parse_ts_ms("1973-03-22 07:34:00+00"));
        assert_eq!(st.posts_by_author[u3 as usize], vec![p1, p2]);
        assert_eq!(st.liked[u1 as usize], vec![p1]);
        assert_eq!(st.blocked_peers[u2 as usize], vec![u3]);
        assert!(st.blocked_either(u3, u2));
        let c1 = st.cid(Uuid::parse_str("00000000-067d-7000-8000-000000000000").unwrap()).unwrap();
        let c2 = st.cid(Uuid::parse_str("00000000-067e-7000-8000-000000000000").unwrap()).unwrap();
        assert_eq!(st.comments[c2 as usize].parent, Some(c1));
        assert_eq!(st.comments[c2 as usize].root, c1);
        assert!(!st.comments[c2 as usize].live);
        assert_eq!(st.comments[c1 as usize].children, vec![c2]);
        assert_eq!(st.top_comments[&p1], vec![c1]);
        let s = &st.requests[&(Uuid::from_u128(1), Uuid::from_u128(0xa1))];
        assert_eq!((&*s.action, s.hash, &*s.outcome), ("like", None, "ok"));
        assert_eq!(serde_json::from_str::<serde_json::Value>(&s.result).unwrap(), serde_json::json!({"x": [1, 2]}));
        let s = &st.requests[&(Uuid::nil(), Uuid::from_u128(0xa2))];
        assert_eq!(s.hash, Some([0xab; 32]));
        // The connection is usable afterwards (transaction ended) and a second rebuild agrees.
        let (st2, _) = rebuild(&client).await.unwrap();
        assert_eq!(st.canonical_hash(), st2.canonical_hash());
    }
}
