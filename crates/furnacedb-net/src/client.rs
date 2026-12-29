//! Synchronous TCP client for the FurnaceDB request/response protocol.
//!
//! Each `Client` owns one connection and one SQL session (transactions and
//! savepoints persist across requests until the client disconnects). Requests
//! are sequential; every response must echo the request id or the connection
//! is closed fail-closed.

use std::io;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};

use furnacedb_kv::Kv;
use furnacedb_sql::ResultSet;

use crate::config::ClientConfig;
use crate::error::{Error, Result, ServerErrorKind};
use crate::protocol::{
    decode_error_body, decode_result_set, decode_scan_page, decode_u64_body, encode_put_body,
    encode_scan_body, Op, Status, MAX_SCAN_LIMIT, MAX_TOKEN_BYTES,
};
use crate::wire;

/// One bounded scan result page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPage {
    /// Matching entries in ascending key order.
    pub entries: Vec<Kv>,
    /// Whether at least one more matching key exists after this page.
    pub has_more: bool,
}

/// A connected database client; see the crate docs for usage.
pub struct Client {
    stream: Option<TcpStream>,
    config: ClientConfig,
    next_id: u64,
}

impl Client {
    /// Connect to `addr`, validate config and authenticate if configured.
    pub fn connect(addr: impl ToSocketAddrs, config: ClientConfig) -> Result<Self> {
        config.validate()?;
        let addrs: Vec<_> = addr.to_socket_addrs().map_err(Error::Io)?.collect();
        if addrs.is_empty() {
            return Err(Error::InvalidInput(
                "address resolved to no endpoints".into(),
            ));
        }
        let mut last_err = None;
        let mut stream = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, config.connect_timeout) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let stream = match stream {
            Some(s) => s,
            None => {
                return Err(Error::Io(
                    last_err.unwrap_or_else(|| io::Error::other("connect failed")),
                ))
            }
        };
        configure_stream(&stream, &config)?;
        let mut client = Client {
            stream: Some(stream),
            config,
            next_id: 1,
        };
        if let Some(token) = client.config.auth_token.clone() {
            client.auth(&token)?;
        }
        Ok(client)
    }

    /// Convenience wrapper using default [`ClientConfig`].
    pub fn connect_default(addr: impl ToSocketAddrs) -> Result<Self> {
        Self::connect(addr, ClientConfig::default())
    }

    /// Authenticate this connection with a pre-shared token.
    pub fn auth(&mut self, token: &[u8]) -> Result<()> {
        if token.is_empty() || token.len() > MAX_TOKEN_BYTES {
            return Err(Error::InvalidInput(format!(
                "auth token length must be in 1..={MAX_TOKEN_BYTES}"
            )));
        }
        let (status, body) = self.request(Op::Auth, token.to_vec())?;
        expect_ok_empty(status, &body)
    }

    /// Health check; allowed before authentication.
    pub fn ping(&mut self) -> Result<()> {
        let (status, body) = self.request(Op::Ping, Vec::new())?;
        expect_ok_empty(status, &body)
    }

    /// Read a key; returns `Ok(None)` when the server reports `NotFound`.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (status, body) = self.request(Op::KvGet, key.to_vec())?;
        match status {
            Status::Ok => Ok(Some(body)),
            Status::NotFound => Ok(None),
            other => Err(remote_error(other, &body)),
        }
    }

    /// Set a key to a value (including empty values).
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let body = encode_put_body(key, value);
        let (status, resp) = self.request(Op::KvPut, body)?;
        expect_ok_empty(status, &resp)
    }

    /// Delete a key (idempotent on the KV engine).
    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        let (status, body) = self.request(Op::KvDelete, key.to_vec())?;
        expect_ok_empty(status, &body)
    }

    /// Scan keys with `prefix`, returning at most `limit` entries.
    ///
    /// `limit` must be in `1..=MAX_SCAN_LIMIT`; `has_more` reports whether
    /// another key exists after the page. The protocol has no cursor; callers
    /// needing full scans should choose a sufficient limit or scan narrower
    /// prefixes.
    pub fn scan(&mut self, prefix: &[u8], limit: u32) -> Result<ScanPage> {
        if limit == 0 || limit > MAX_SCAN_LIMIT {
            return Err(Error::InvalidInput(format!(
                "scan limit must be in 1..={MAX_SCAN_LIMIT}"
            )));
        }
        let body = encode_scan_body(prefix, limit)?;
        let (status, resp) = self.request(Op::KvScan, body)?;
        if status != Status::Ok {
            return Err(remote_error(status, &resp));
        }
        let (entries, has_more) = decode_scan_page(&resp, limit)?;
        Ok(ScanPage { entries, has_more })
    }

    /// Execute one mutating/SQL statement, returning affected rows.
    pub fn exec(&mut self, sql: &str) -> Result<u64> {
        self.sql_count(Op::SqlExec, sql)
    }

    /// Execute a multi-statement SQL script, returning total affected rows.
    pub fn script(&mut self, sql: &str) -> Result<u64> {
        self.sql_count(Op::SqlScript, sql)
    }

    /// Execute a SELECT/EXPLAIN query and return its typed result set.
    pub fn query(&mut self, sql: &str) -> Result<ResultSet> {
        let (status, body) = self.request(Op::SqlQuery, sql.as_bytes().to_vec())?;
        if status != Status::Ok {
            return Err(remote_error(status, &body));
        }
        decode_result_set(&body)
    }

    fn sql_count(&mut self, op: Op, sql: &str) -> Result<u64> {
        let (status, body) = self.request(op, sql.as_bytes().to_vec())?;
        if status != Status::Ok {
            return Err(remote_error(status, &body));
        }
        decode_u64_body(&body)
    }

    /// Close the connection explicitly; dropping the client also closes it.
    pub fn close(mut self) -> Result<()> {
        if let Some(stream) = self.stream.take() {
            stream.shutdown(Shutdown::Both).map_err(Error::Io)?;
        }
        Ok(())
    }

    fn request(&mut self, op: Op, body: Vec<u8>) -> Result<(Status, Vec<u8>)> {
        let id = self.next_id;
        let Some(next) = self.next_id.checked_add(1) else {
            self.stream = None;
            return Err(Error::Protocol("request id space exhausted".into()));
        };
        self.next_id = next;
        let Some(stream) = self.stream.as_mut() else {
            return Err(Error::Protocol("connection is closed".into()));
        };
        let result = exchange(stream, op, id, &body, self.config.max_frame_bytes);
        if result.is_err() {
            // Any I/O, framing or protocol error desynchronizes the stream;
            // never reuse it for a later request.
            if let Some(stream) = self.stream.take() {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
        result
    }
}

fn configure_stream(stream: &TcpStream, config: &ClientConfig) -> Result<()> {
    stream.set_nodelay(true).map_err(Error::Io)?;
    stream
        .set_read_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    stream
        .set_write_timeout(Some(config.io_timeout))
        .map_err(Error::Io)?;
    Ok(())
}

fn exchange(
    stream: &mut TcpStream,
    op: Op,
    id: u64,
    body: &[u8],
    max_frame_bytes: usize,
) -> Result<(Status, Vec<u8>)> {
    wire::write_frame(
        stream,
        wire::REQUEST_MAGIC,
        op.as_u8(),
        id,
        body,
        max_frame_bytes,
    )?;
    let frame = wire::read_frame(stream, wire::RESPONSE_MAGIC, max_frame_bytes)?
        .ok_or_else(|| Error::Protocol("server closed connection before responding".into()))?;
    if frame.request_id != id {
        return Err(Error::Protocol(format!(
            "response id {} does not match request id {id}",
            frame.request_id
        )));
    }
    let status = Status::from_u8(frame.code)?;
    Ok((status, frame.body))
}

fn expect_ok_empty(status: Status, body: &[u8]) -> Result<()> {
    if status != Status::Ok {
        return Err(remote_error(status, body));
    }
    if !body.is_empty() {
        return Err(Error::Protocol(
            "unexpected payload in empty response".into(),
        ));
    }
    Ok(())
}

fn remote_error(status: Status, body: &[u8]) -> Error {
    let message =
        decode_error_body(body).unwrap_or_else(|_| "malformed server error payload".into());
    let kind = status.kind().unwrap_or(ServerErrorKind::Internal);
    Error::Server { kind, message }
}
