//! Server binding, resource-limit and authentication configuration.

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use super::validate::{redacted, validate_common, validate_max_connections};
use crate::error::{Error, Result};
use crate::limits::{DEFAULT_IO_TIMEOUT, DEFAULT_MAX_FRAME_BYTES};

const DEFAULT_MAX_CONNECTIONS: usize = 64;

/// TCP server configuration.
#[derive(Clone)]
pub struct ServerConfig {
    /// Address to bind. Non-loopback addresses require an auth token.
    pub bind: SocketAddr,
    /// Optional pre-shared token required before non-PING operations.
    pub auth_token: Option<Vec<u8>>,
    /// Maximum simultaneous accepted connections.
    pub max_connections: usize,
    /// Maximum request/response body bytes.
    pub max_frame_bytes: usize,
    /// Per-connection read/write timeout.
    pub io_timeout: Duration,
}

impl ServerConfig {
    /// Create a loopback-friendly default configuration for `bind`.
    ///
    /// Defaults: tokenless (loopback only), 64 connections, 8 MiB frame
    /// limit and a 30-second I/O timeout.
    pub fn new(bind: SocketAddr) -> Self {
        ServerConfig {
            bind,
            auth_token: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            io_timeout: DEFAULT_IO_TIMEOUT,
        }
    }

    /// Set the pre-shared authentication token.
    pub fn with_auth_token(mut self, token: impl Into<Vec<u8>>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    /// Set the simultaneous connection cap.
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.max_connections = max;
        self
    }

    /// Set the maximum frame body size in bytes.
    pub fn with_max_frame_bytes(mut self, max: usize) -> Self {
        self.max_frame_bytes = max;
        self
    }

    /// Set the read/write timeout.
    pub fn with_io_timeout(mut self, timeout: Duration) -> Self {
        self.io_timeout = timeout;
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        validate_common(
            self.auth_token.as_deref(),
            self.max_frame_bytes,
            self.io_timeout,
        )?;
        validate_max_connections(self.max_connections)?;
        self.validate_bind_policy()
    }

    fn validate_bind_policy(&self) -> Result<()> {
        if !self.bind.ip().is_loopback() && self.auth_token.is_none() {
            return Err(Error::InvalidConfig(
                "non-loopback bind requires an auth_token".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("bind", &self.bind)
            .field("auth_token", &redacted(self.auth_token.as_deref()))
            .field("max_connections", &self.max_connections)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("io_timeout", &self.io_timeout)
            .finish()
    }
}
