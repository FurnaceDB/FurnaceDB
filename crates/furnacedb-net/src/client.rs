//! Synchronous TCP client for the FurnaceDB request/response protocol.
//!
//! Each [`Client`] owns one connection and one SQL session (transactions and
//! savepoints persist across requests until the client disconnects). Requests
//! are sequential; every response must echo the request id or the connection
//! is closed fail-closed.
//!
//! # Layering
//! - `transport.rs`: TCP connect/configure, request ids, frame exchange and
//!   fail-closed connection shutdown;
//! - `response.rs`: status/body decoding helpers and remote-error mapping;
//! - `tests.rs`: malformed-reply connection-close regression;
//! - `client.rs`: public [`Client`] operations and [`ScanPage`].

mod response;
#[cfg(test)]
mod tests;
mod transport;

use std::net::ToSocketAddrs;

use furnacedb_kv::Kv;
use furnacedb_sql::ResultSet;

use self::response::{decode_count_reply, expect_ok_empty, remote_error, require_ok};
use self::transport::Transport;
use crate::config::ClientConfig;
use crate::error::{Error, Result};
use crate::limits::{MAX_SCAN_LIMIT, MAX_TOKEN_BYTES};
use crate::protocol::{
    decode_result_set, decode_scan_page, encode_put_body, encode_scan_body, Op, Status,
};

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
    transport: Transport,
}

impl Client {
    /// Connect to `addr`, validate config and authenticate if configured.
    pub fn connect(addr: impl ToSocketAddrs, config: ClientConfig) -> Result<Self> {
        config.validate()?;
        let mut config = config;
        // Consume the token once for auto-AUTH so the connected client does
        // not keep the secret in memory after the handshake.
        let token = config.auth_token.take();
        let transport = Transport::connect(addr, &config)?;
        let mut client = Client { transport };
        if let Some(token) = token {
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
        self.request(Op::Auth, token.to_vec(), |status, body| {
            expect_ok_empty(status, &body)
        })
    }

    /// Health check; allowed before authentication.
    pub fn ping(&mut self) -> Result<()> {
        self.request(Op::Ping, Vec::new(), |status, body| {
            expect_ok_empty(status, &body)
        })
    }

    /// Read a key; returns `Ok(None)` when the server reports `NotFound`.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.request(Op::KvGet, key.to_vec(), |status, body| match status {
            Status::Ok => Ok(Some(body)),
            Status::NotFound => Ok(None),
            other => Err(remote_error(other, &body)),
        })
    }

    /// Set a key to a value (including empty values).
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let body = encode_put_body(key, value);
        self.request(Op::KvPut, body, |status, response| {
            expect_ok_empty(status, &response)
        })
    }

    /// Delete a key (idempotent on the KV engine).
    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.request(Op::KvDelete, key.to_vec(), |status, body| {
            expect_ok_empty(status, &body)
        })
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
        self.request(Op::KvScan, body, |status, response| {
            require_ok(status, &response)?;
            let (entries, has_more) = decode_scan_page(&response, limit)?;
            Ok(ScanPage { entries, has_more })
        })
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
        self.request(Op::SqlQuery, sql.as_bytes().to_vec(), |status, body| {
            require_ok(status, &body)?;
            decode_result_set(&body)
        })
    }

    fn sql_count(&mut self, op: Op, sql: &str) -> Result<u64> {
        self.request(op, sql.as_bytes().to_vec(), decode_count_reply)
    }

    /// Close the connection explicitly; dropping the client also closes it.
    pub fn close(self) -> Result<()> {
        self.transport.close()
    }

    /// Send one request and decode its reply. A protocol violation in the
    /// reply closes the connection before returning the error.
    fn request<T>(
        &mut self,
        op: Op,
        body: Vec<u8>,
        decode: impl FnOnce(Status, Vec<u8>) -> Result<T>,
    ) -> Result<T> {
        let (status, body) = self.transport.request(op, body)?;
        let decoded = decode(status, body);
        if matches!(
            &decoded,
            Err(error) if matches!(error, Error::Protocol(_) | Error::FrameTooLarge)
        ) {
            self.transport.close_now();
        }
        decoded
    }
}
