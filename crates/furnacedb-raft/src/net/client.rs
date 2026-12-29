//! TCP client for the Raft client-port protocol.

use super::wire::{decode_client_response, read_frame, write_frame};
use super::*;

/// TCP client for the client-port protocol. Connect to any node; followers
/// forward through Raft. On transport failure or an abort answer the caller
/// retries with the SAME request id so the leader dedup cache makes retries
/// at-most-once.
pub struct Client {
    addr: String,
    conn: Option<TcpStream>,
    next_id: u64,
    pub(super) attempt_timeout: Duration,
}

impl Client {
    /// Creates a client session whose request ids derive from `id_base`
    /// (alias for [`Client::open`]).
    pub fn new(addr: impl Into<String>, id_base: u64) -> Result<Self> {
        Self::open(addr, id_base)
    }

    /// Creates a client session whose request ids derive from `id_base`.
    /// `id_base` must be nonzero and unique per session.
    pub fn open(addr: impl Into<String>, id_base: u64) -> Result<Self> {
        if id_base == 0 {
            return Err(Error::InvalidClientId);
        }
        Ok(Self {
            addr: addr.into(),
            conn: None,
            // Multiplication by an odd constant is bijective, so distinct
            // nonzero bases start at distinct ids; step 2 preserves parity
            // (sessions of different parity never overlap).
            next_id: id_base.wrapping_mul(0x9E3779B97F4A7C15),
            attempt_timeout: CLIENT_ATTEMPT_TIMEOUT,
        })
    }

    /// Sets the per-attempt I/O deadline (zero uses the 2s default).
    pub fn set_attempt_timeout(&mut self, timeout: Duration) {
        self.attempt_timeout = timeout;
    }

    fn drop_conn(&mut self) {
        if let Some(c) = self.conn.take() {
            let _ = c.shutdown(Shutdown::Both);
        }
    }

    /// Drops the underlying connection (idempotent).
    pub fn close(&mut self) {
        self.drop_conn();
    }

    /// Sends one request over a fresh-or-reused connection, retrying with the
    /// same id up to `attempts` rounds (reconnect included). Abort answers
    /// count as retryable. Returns [`Error::ClientExhausted`] if all attempts
    /// fail.
    pub fn request(&mut self, kind: ClientKind, body: &[u8], attempts: i32) -> Result<Response> {
        if attempts <= 0 {
            return Err(Error::InvalidAttempts);
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(2);
        let timeout = if self.attempt_timeout.is_zero() {
            CLIENT_ATTEMPT_TIMEOUT
        } else {
            self.attempt_timeout
        };
        let frame = client_request_frame(id, kind, body)?;
        for attempt in 0..attempts {
            if self.conn.is_none() {
                match connect_client(&self.addr, Duration::from_secs(1)) {
                    Ok(conn) => self.conn = Some(conn),
                    Err(_) => continue,
                }
            }
            let stream = match self.conn.as_ref() {
                Some(s) => s,
                None => continue,
            };
            if stream.set_read_timeout(Some(timeout)).is_err() {
                self.drop_conn();
                continue;
            }
            if stream.set_write_timeout(Some(timeout)).is_err() {
                self.drop_conn();
                continue;
            }
            let stream = match self.conn.as_ref() {
                Some(s) => s,
                None => continue,
            };
            if write_frame(stream, &frame).is_err() {
                self.drop_conn();
                continue;
            }
            let rframe = match self.conn.as_ref().map(read_frame) {
                Some(Ok(f)) => f,
                _ => {
                    self.drop_conn();
                    continue;
                }
            };
            let parsed = match parse_client_response(&rframe) {
                Some(p) => p,
                None => {
                    self.drop_conn();
                    continue;
                }
            };
            if parsed.id != id {
                self.drop_conn();
                continue;
            }
            let resp = match decode_client_response(kind, parsed) {
                Ok(r) => r,
                Err(Error::RequestIdReused) => {
                    self.drop_conn();
                    return Err(Error::RequestIdReused);
                }
                Err(_) => {
                    self.drop_conn();
                    continue;
                }
            };
            if resp.kind == ResponseKind::Err
                && resp.err == ClientError::Abort
                && attempt + 1 < attempts
            {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            if let Some(s) = self.conn.as_ref() {
                let _ = s.set_read_timeout(None);
                let _ = s.set_write_timeout(None);
            }
            return Ok(resp);
        }
        Err(Error::ClientExhausted)
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.drop_conn();
    }
}

/// Creates a client session (Go-style free function name).
pub fn open_client(addr: impl Into<String>, id_base: u64) -> Result<Client> {
    Client::open(addr, id_base)
}

fn connect_client(addr: &str, timeout: Duration) -> io::Result<TcpStream> {
    let addrs: Vec<SocketAddr> = addr.to_socket_addrs()?.collect();
    let mut last_err = io::Error::new(io::ErrorKind::InvalidInput, "raft: no address");
    for sa in addrs {
        match TcpStream::connect_timeout(&sa, timeout) {
            Ok(s) => return Ok(s),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}
