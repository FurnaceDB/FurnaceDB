//! Bounded threaded TCP server exposing KV and SQL over the FurnaceDB protocol.

use std::io;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use furnacedb_kv::{Error as KvError, IterOptions, Kv, DB};
use furnacedb_sql::SQL;

use crate::config::ServerConfig;
use crate::error::{Error, Result};
use crate::protocol::{
    decode_put_body, decode_scan_body, decode_utf8_body, encode_error_body,
    encode_error_body_limited, encode_result_set, encode_scan_page, encode_u64_body, Op, Status,
    MAX_TOKEN_BYTES,
};
use crate::wire::{self, Frame};

const MAX_AUTH_ATTEMPTS: u32 = 5;

/// Bound TCP server; call [`Server::serve`] or [`Server::spawn`] to accept.
pub struct Server {
    listener: TcpListener,
    addr: SocketAddr,
    config: ServerConfig,
    db: DB,
}

/// Handle to a background server thread.
pub struct ServerHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<Result<()>>>,
}

impl Server {
    /// Validate `config`, bind the listener and prepare the server.
    ///
    /// The listener is set non-blocking so the accept loop can observe the
    /// shutdown flag without an extra wake-up socket.
    pub fn bind(db: DB, config: ServerConfig) -> Result<Self> {
        config.validate()?;
        let listener = TcpListener::bind(config.bind).map_err(Error::Io)?;
        listener.set_nonblocking(true).map_err(Error::Io)?;
        let addr = listener.local_addr().map_err(Error::Io)?;
        Ok(Server {
            listener,
            addr,
            config,
            db,
        })
    }

    /// Actual bound address (useful with port `0`).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Run the accept loop until a fatal listener error occurs.
    pub fn serve(self) -> Result<()> {
        self.run(Arc::new(AtomicBool::new(false)))
    }

    /// Spawn the accept loop on a dedicated thread.
    pub fn spawn(self) -> Result<ServerHandle> {
        let addr = self.addr;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = Arc::clone(&stop);
        let join = thread::Builder::new()
            .name("furnacedb-net-accept".into())
            .spawn(move || self.run(stop_thread))
            .map_err(Error::Io)?;
        Ok(ServerHandle {
            addr,
            stop,
            join: Some(join),
        })
    }

    fn run(self, stop: Arc<AtomicBool>) -> Result<()> {
        let active = Arc::new(AtomicUsize::new(0));
        let max_connections = self.config.max_connections;
        while !stop.load(Ordering::Acquire) {
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    // Accepted sockets may inherit non-blocking mode on some
                    // platforms; restore blocking I/O so timeouts apply.
                    if stream.set_nonblocking(false).is_err() {
                        continue;
                    }
                    if !try_acquire_connection(&active, max_connections) {
                        let _ = stream.shutdown(Shutdown::Both);
                        continue;
                    }
                    let db = self.db.clone();
                    let config = self.config.clone();
                    let active_child = Arc::clone(&active);
                    let spawned = thread::Builder::new()
                        .name("furnacedb-net-conn".into())
                        .spawn(move || {
                            let _guard = ActiveGuard(active_child);
                            let _ = serve_connection(stream, db, config);
                        });
                    if spawned.is_err() {
                        active.fetch_sub(1, Ordering::AcqRel);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(Error::Io(e)),
            }
        }
        Ok(())
    }
}

impl ServerHandle {
    /// Actual bound server address.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Signal shutdown, wait for the accept loop to exit and report its result.
    pub fn shutdown(mut self) -> Result<()> {
        self.stop.store(true, Ordering::Release);
        if let Some(join) = self.join.take() {
            match join.join() {
                Ok(result) => result,
                Err(_) => Err(Error::Protocol("server thread panicked".into())),
            }
        } else {
            Ok(())
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

struct ActiveGuard(Arc<AtomicUsize>);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn try_acquire_connection(active: &AtomicUsize, max: usize) -> bool {
    let mut current = active.load(Ordering::Acquire);
    loop {
        if current >= max {
            return false;
        }
        match active.compare_exchange_weak(
            current,
            current + 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return true,
            Err(actual) => current = actual,
        }
    }
}

struct ConnState {
    db: DB,
    sql: SQL,
}

impl ConnState {
    fn new(db: DB) -> Self {
        let sql = SQL::new(db.clone());
        ConnState { db, sql }
    }
}

fn serve_connection(mut stream: TcpStream, db: DB, config: ServerConfig) -> Result<()> {
    stream.set_nodelay(true).map_err(Error::Io)?;
    stream
        .set_read_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    stream
        .set_write_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    let mut state = ConnState::new(db);
    let mut authenticated = config.auth_token.is_none();
    let mut failed_auth = 0u32;

    loop {
        let frame = match wire::read_frame(&mut stream, wire::REQUEST_MAGIC, config.max_frame_bytes)
        {
            Ok(Some(frame)) => frame,
            // Clean EOF, timeout, malformed framing, or oversized body: close
            // the connection without trusting any partially received frame.
            Ok(None) | Err(_) => return Ok(()),
        };
        let (status, body) = handle_request(
            &frame,
            &mut state,
            &config,
            &mut authenticated,
            &mut failed_auth,
        );
        let (status, body) = if body.len() > config.max_frame_bytes {
            if status == Status::Ok {
                (
                    Status::TooLarge,
                    encode_error_body_limited(
                        "response exceeds configured max frame bytes",
                        config.max_frame_bytes,
                    ),
                )
            } else {
                let message = std::str::from_utf8(&body).unwrap_or("protocol error");
                (
                    status,
                    encode_error_body_limited(message, config.max_frame_bytes),
                )
            }
        } else {
            (status, body)
        };
        if wire::write_frame(
            &mut stream,
            wire::RESPONSE_MAGIC,
            status.as_u8(),
            frame.request_id,
            &body,
            config.max_frame_bytes,
        )
        .is_err()
        {
            return Ok(());
        }
        if status == Status::AuthFailed && failed_auth >= MAX_AUTH_ATTEMPTS {
            return Ok(());
        }
    }
}

fn error(status: Status, message: &str) -> (Status, Vec<u8>) {
    (status, encode_error_body(message))
}

fn kv_error(err: KvError) -> (Status, Vec<u8>) {
    match err {
        KvError::NotFound => (Status::NotFound, Vec::new()),
        KvError::TooLarge => (Status::TooLarge, encode_error_body(&err.to_string())),
        other => error(Status::Kv, &other.to_string()),
    }
}

fn handle_request(
    frame: &Frame,
    state: &mut ConnState,
    config: &ServerConfig,
    authenticated: &mut bool,
    failed_auth: &mut u32,
) -> (Status, Vec<u8>) {
    let op = match Op::from_u8(frame.code) {
        Ok(op) => op,
        Err(_) => return error(Status::InvalidRequest, "unknown operation code"),
    };
    if !*authenticated && !matches!(op, Op::Ping | Op::Auth) {
        return error(Status::AuthRequired, "authentication required");
    }
    match op {
        Op::Ping => {
            if frame.body.is_empty() {
                (Status::Ok, Vec::new())
            } else {
                error(Status::InvalidRequest, "ping takes no payload")
            }
        }
        Op::Auth => handle_auth(&frame.body, config, authenticated, failed_auth),
        Op::KvGet => match state.db.get(&frame.body) {
            Ok(value) => (Status::Ok, value),
            Err(e) => kv_error(e),
        },
        Op::KvPut => {
            let (key, value) = match decode_put_body(&frame.body) {
                Ok(pair) => pair,
                Err(_) => return error(Status::InvalidRequest, "invalid put payload"),
            };
            match state.db.set(&key, &value) {
                Ok(()) => (Status::Ok, Vec::new()),
                Err(e) => kv_error(e),
            }
        }
        Op::KvDelete => match state.db.delete(&frame.body) {
            Ok(()) => (Status::Ok, Vec::new()),
            Err(e) => kv_error(e),
        },
        Op::KvScan => handle_scan(state, &frame.body, config.max_frame_bytes),
        Op::SqlExec | Op::SqlQuery | Op::SqlScript => {
            let sql = match decode_utf8_body(&frame.body) {
                Ok(sql) => sql,
                Err(_) => return error(Status::InvalidRequest, "invalid SQL payload"),
            };
            match op {
                Op::SqlExec => match state.sql.exec(&sql) {
                    Ok(count) => (Status::Ok, encode_u64_body(count)),
                    Err(e) => error(Status::Sql, &e.to_string()),
                },
                Op::SqlScript => match state.sql.exec_script(&sql) {
                    Ok(count) => (Status::Ok, encode_u64_body(count)),
                    Err(e) => error(Status::Sql, &e.to_string()),
                },
                Op::SqlQuery => match state.sql.query(&sql) {
                    Ok(rs) => match encode_result_set(&rs, config.max_frame_bytes) {
                        Ok(body) => (Status::Ok, body),
                        Err(Error::FrameTooLarge) => {
                            error(Status::TooLarge, "query result exceeds max frame bytes")
                        }
                        Err(_) => error(Status::Internal, "failed to encode query result"),
                    },
                    Err(e) => error(Status::Sql, &e.to_string()),
                },
                _ => unreachable!(),
            }
        }
    }
}

fn handle_scan(state: &mut ConnState, body: &[u8], max_frame_bytes: usize) -> (Status, Vec<u8>) {
    let (prefix, limit) = match decode_scan_body(body) {
        Ok(v) => v,
        Err(_) => return error(Status::InvalidRequest, "invalid scan payload"),
    };
    let opts = IterOptions {
        prefix: Some(prefix),
        ..IterOptions::default()
    };
    let mut it = match state.db.new_iter(opts) {
        Ok(it) => it,
        Err(e) => return kv_error(e),
    };
    if let Err(e) = it.seek_to_first() {
        return kv_error(e);
    }
    let mut entries: Vec<Kv> = Vec::new();
    let mut has_more = false;
    let mut approx_bytes = 1usize;
    while it.valid() {
        if entries.len() == limit as usize {
            has_more = it.valid();
            break;
        }
        let key = it.key();
        let value = it.value();
        let entry_bytes = key.len().saturating_add(value.len()).saturating_add(20);
        if approx_bytes.saturating_add(entry_bytes) > max_frame_bytes {
            return error(Status::TooLarge, "scan response exceeds max frame bytes");
        }
        approx_bytes = approx_bytes.saturating_add(entry_bytes);
        entries.push(Kv {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        if let Err(e) = it.next() {
            return kv_error(e);
        }
    }
    if let Some(e) = it.err().cloned() {
        return kv_error(e);
    }
    let page = encode_scan_page(
        entries
            .iter()
            .map(|kv| (kv.key.as_slice(), kv.value.as_slice())),
        entries.len(),
        has_more,
        max_frame_bytes,
    );
    match page {
        Ok(body) => (Status::Ok, body),
        Err(Error::FrameTooLarge) => {
            error(Status::TooLarge, "scan response exceeds max frame bytes")
        }
        Err(_) => error(Status::Internal, "failed to encode scan response"),
    }
}

fn handle_auth(
    body: &[u8],
    config: &ServerConfig,
    authenticated: &mut bool,
    failed_auth: &mut u32,
) -> (Status, Vec<u8>) {
    let Some(expected) = config.auth_token.as_deref() else {
        *authenticated = true;
        return (Status::Ok, Vec::new());
    };
    if *authenticated {
        return (Status::Ok, Vec::new());
    }
    if body.len() > MAX_TOKEN_BYTES || !constant_time_eq(expected, body) {
        *failed_auth = failed_auth.saturating_add(1);
        return error(Status::AuthFailed, "authentication failed");
    }
    *authenticated = true;
    *failed_auth = 0;
    (Status::Ok, Vec::new())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let n = a.len().max(b.len());
    for i in 0..n {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}
