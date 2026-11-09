//! One engine over one PostgreSQL: see IMPLEMENTATION-SPEC.md.
//!
//! Module ownership during the build (keep the crate compiling at all times):
//! - Coder 1: state, rebuild, read, json, cursor, cred
//! - Coder 2: write, bin/engine, sql/*
//! - Coder 3: copytext, bin/migrate, bin/driver, bin/check, tests/*
pub mod copytext;
pub mod cred;
pub mod cursor;
pub mod json;
pub mod read;
pub mod rebuild;
pub mod state;
pub mod wire;
pub mod write;

/// Unix milliseconds now.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Milliseconds encoded in a UUIDv7 (the first 48 bits), for any uuid.
pub fn uuid_ms(id: uuid::Uuid) -> i64 {
    let b = id.as_bytes();
    ((b[0] as i64) << 40)
        | ((b[1] as i64) << 32)
        | ((b[2] as i64) << 24)
        | ((b[3] as i64) << 16)
        | ((b[4] as i64) << 8)
        | (b[5] as i64)
}

/// A fresh UUIDv7 for `ms`, strictly increasing within one process: the 12 `rand_a` bits
/// hold a per-millisecond counter (4,096 ids per millisecond; overflow advances the
/// millisecond), the 62 `rand_b` bits are random. The clock never goes backwards.
pub fn new_uuid_v7(ms: i64) -> uuid::Uuid {
    use std::sync::Mutex;
    static LAST: Mutex<(i64, u16)> = Mutex::new((0, 0));
    let (ms, ctr) = {
        let mut g = LAST.lock().unwrap_or_else(|e| e.into_inner());
        let mut m = ms.max(g.0);
        let c = if m == g.0 { g.1.wrapping_add(1) } else { 0 };
        let c = if c >= 4096 { m += 1; 0 } else { c };
        *g = (m, c);
        (m, c)
    };
    let mut b = [0u8; 16];
    b[..6].copy_from_slice(&(ms as u64).to_be_bytes()[2..]);
    b[6] = 0x70 | ((ctr >> 8) as u8 & 0x0f);
    b[7] = ctr as u8;
    b[8..].copy_from_slice(&rand::random::<u64>().to_be_bytes());
    b[8] = (b[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(b)
}

/// RFC 3339 with millisecond precision in UTC, e.g. 1973-03-24T00:24:47.840Z.
pub fn rfc3339_ms(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let msec = ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    // Civil-from-days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        y,
        m,
        d,
        sod / 3600,
        (sod % 3600) / 60,
        sod % 60,
        msec
    )
}

/// Parse `YYYY-MM-DD HH:MM:SS[.frac][+00]` (PostgreSQL text output in UTC) or RFC 3339 into ms.
pub fn parse_ts_ms(s: &str) -> Option<i64> {
    let s = s.trim();
    if s.len() < 19 {
        return None;
    }
    let b = s.as_bytes();
    let num = |a: usize, n: usize| -> Option<i64> { s.get(a..a + n)?.parse::<i64>().ok() };
    let (y, mo, d) = (num(0, 4)?, num(5, 2)?, num(8, 2)?);
    let (h, mi, sec) = (num(11, 2)?, num(14, 2)?, num(17, 2)?);
    let mut i = 19;
    let mut frac_ms = 0i64;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        let digits = &s[start..i];
        let mut v = 0i64;
        for (k, c) in digits.bytes().enumerate() {
            if k < 3 {
                v = v * 10 + (c - b'0') as i64;
            }
        }
        for _ in digits.len().min(3)..3 {
            v *= 10;
        }
        frac_ms = v;
    }
    let mut offset_s = 0i64;
    if i < b.len() {
        match b[i] {
            b'Z' | b'z' => {}
            b'+' | b'-' => {
                let sign = if b[i] == b'+' { 1 } else { -1 };
                let oh = num(i + 1, 2)?;
                let om = if s.len() >= i + 6 { num(i + 4, 2).unwrap_or(0) } else { 0 };
                offset_s = sign * (oh * 3600 + om * 60);
            }
            _ => return None,
        }
    }
    // Days-from-civil.
    let (yy, mm) = if mo <= 2 { (y - 1, mo + 9) } else { (y, mo - 3) };
    let era = yy.div_euclid(400);
    let yoe = yy - era * 400;
    let doy = (153 * mm + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 86_400 + h * 3600 + mi * 60 + sec - offset_s) * 1000) + frac_ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn time_round_trip() {
        let ms = 101000040123i64;
        let s = rfc3339_ms(ms);
        assert_eq!(parse_ts_ms(&s), Some(ms));
        assert_eq!(
            parse_ts_ms("1973-03-24 00:24:47.84+00"),
            Some(parse_ts_ms("1973-03-24T00:24:47.840Z").unwrap())
        );
        assert_eq!(rfc3339_ms(0), "1970-01-01T00:00:00.000Z");
    }
    #[test]
    fn uuid_v7_time() {
        let ms = now_ms();
        let mut prev = new_uuid_v7(ms);
        assert_eq!(uuid_ms(prev), ms);
        for i in 1..5000 {
            let next = new_uuid_v7(ms);
            assert!(next > prev, "ids must increase");
            // 4,096 ids per millisecond; the counter rollover advances the millisecond.
            assert_eq!(uuid_ms(next), ms + i / 4096);
            prev = next;
        }
    }
}
