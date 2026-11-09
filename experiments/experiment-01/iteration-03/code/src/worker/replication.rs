//! Dedicated libpq CopyBoth connection. Feedback is sent only after journal commit.
use crate::common::AnyError;
use std::{
    ffi::{CStr, CString, c_char, c_int, c_void},
    ptr,
};
#[link(name = "pq")]
unsafe extern "C" {
    fn PQconnectdb(s: *const c_char) -> *mut c_void;
    fn PQstatus(c: *const c_void) -> c_int;
    fn PQerrorMessage(c: *const c_void) -> *const c_char;
    fn PQexec(c: *mut c_void, s: *const c_char) -> *mut c_void;
    fn PQresultStatus(r: *const c_void) -> c_int;
    fn PQclear(r: *mut c_void);
    fn PQfinish(c: *mut c_void);
    fn PQgetCopyData(c: *mut c_void, b: *mut *mut c_char, asynchronous: c_int) -> c_int;
    fn PQfreemem(b: *mut c_void);
    fn PQputCopyData(c: *mut c_void, b: *const c_char, len: c_int) -> c_int;
    fn PQflush(c: *mut c_void) -> c_int;
    fn PQsetnonblocking(c: *mut c_void, value: c_int) -> c_int;
    fn PQconsumeInput(c: *mut c_void) -> c_int;
    fn PQsocket(c: *const c_void) -> c_int;
}
#[repr(C)]
struct PollFd {
    fd: c_int,
    events: i16,
    revents: i16,
}
unsafe extern "C" {
    fn poll(fds: *mut PollFd, nfds: std::ffi::c_ulong, timeout: c_int) -> c_int;
}
pub struct Replication {
    conn: *mut c_void,
}
impl Replication {
    pub fn open(url: &str, start: &str) -> Result<Self, AnyError> {
        let config: postgres::Config = url.parse()?;
        let host = config
            .get_hosts()
            .first()
            .ok_or("replication host required")?;
        let host = match host {
            postgres::config::Host::Tcp(s) => s.clone(),
            _ => return Err("replication requires TCP".into()),
        };
        let port = config.get_ports().first().copied().unwrap_or(5432);
        let password = String::from_utf8(config.get_password().unwrap_or_default().to_vec())?;
        let quote = |s: &str| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"));
        let conninfo = CString::new(format!(
            "host={} port={} user={} password={} dbname={} replication=database connect_timeout=5",
            quote(&host),
            port,
            quote(config.get_user().unwrap_or("postgres")),
            quote(&password),
            quote(config.get_dbname().unwrap_or("social"))
        ))?;
        let conn = unsafe { PQconnectdb(conninfo.as_ptr()) };
        let this = Self { conn };
        if unsafe { PQstatus(conn) } != 0 {
            return Err(this.error().into());
        }
        let q = CString::new(format!(
            "START_REPLICATION SLOT social_capture LOGICAL {start} (proto_version '1', publication_names 'social_outbox', streaming 'off')"
        ))?;
        let res = unsafe { PQexec(conn, q.as_ptr()) };
        let status = unsafe { PQresultStatus(res) };
        unsafe { PQclear(res) };
        if status != 8 {
            return Err(this.error().into());
        }
        if unsafe { PQsetnonblocking(conn, 1) } != 0 {
            return Err(this.error().into());
        }
        Ok(this)
    }
    fn error(&self) -> String {
        unsafe { CStr::from_ptr(PQerrorMessage(self.conn)) }
            .to_string_lossy()
            .into_owned()
    }
    pub fn read(&mut self) -> Result<Option<Vec<u8>>, AnyError> {
        let mut ptr = ptr::null_mut();
        if unsafe { PQconsumeInput(self.conn) } != 1 {
            return Err(self.error().into());
        }
        let n = unsafe { PQgetCopyData(self.conn, &mut ptr, 1) };
        if n == 0 {
            return Ok(None);
        }
        if n <= 0 {
            return Err(self.error().into());
        }
        let data = unsafe { std::slice::from_raw_parts(ptr as *const u8, n as usize) }.to_vec();
        unsafe { PQfreemem(ptr.cast()) };
        Ok(Some(data))
    }
    /// Blocks until the replication socket is readable or `timeout` passes.
    pub fn wait_readable(&mut self, timeout: std::time::Duration) {
        let fd = unsafe { PQsocket(self.conn) };
        if fd < 0 {
            std::thread::sleep(timeout);
            return;
        }
        let mut p = PollFd {
            fd,
            events: 1, // POLLIN
            revents: 0,
        };
        unsafe { poll(&mut p, 1, timeout.as_millis() as c_int) };
    }
    pub fn feedback(&mut self, lsn: u64) -> Result<(), AnyError> {
        let mut msg = vec![b'r'];
        for _ in 0..3 {
            msg.extend(lsn.to_be_bytes());
        }
        let epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_micros() as i64
            - 946684800000000;
        msg.extend(epoch.to_be_bytes());
        msg.push(0);
        if unsafe { PQputCopyData(self.conn, msg.as_ptr().cast(), msg.len() as c_int) } != 1
            || unsafe { PQflush(self.conn) } < 0
        {
            return Err(self.error().into());
        }
        Ok(())
    }
}
impl Drop for Replication {
    fn drop(&mut self) {
        unsafe { PQfinish(self.conn) }
    }
}
