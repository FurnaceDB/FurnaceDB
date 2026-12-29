//! Validated server and client configuration; secrets are redacted in Debug.

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use crate::error::{Error, Result};
use crate::protocol::{DEFAULT_MAX_FRAME_BYTES, MAX_FRAME_BYTES_LIMIT, MAX_TOKEN_BYTES};

/// Hard cap on simultaneous connections accepted by a server.
pub const MAX_CONNECTIONS_LIMIT: usize = 4096;
/// Default connection idle/request timeout.
pub const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Default TCP connect timeout.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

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
    pub fn new(bind: SocketAddr) -> Self {
        ServerConfig {
            bind,
            auth_token: None,
            max_connections: 64,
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
        if !self.bind.ip().is_loopback() && self.auth_token.is_none() {
            return Err(Error::InvalidConfig(
                "non-loopback bind requires an auth_token".into(),
            ));
        }
        if self.max_connections == 0 || self.max_connections > MAX_CONNECTIONS_LIMIT {
            return Err(Error::InvalidConfig(format!(
                "max_connections must be in 1..={MAX_CONNECTIONS_LIMIT}"
            )));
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

/// TCP client configuration.
#[derive(Clone)]
pub struct ClientConfig {
    /// Optional token sent via AUTH immediately after connecting.
    pub auth_token: Option<Vec<u8>>,
    /// Maximum request/response body bytes accepted by the client.
    pub max_frame_bytes: usize,
    /// Per-address TCP connect timeout.
    pub connect_timeout: Duration,
    /// Socket read/write timeout per request.
    pub io_timeout: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig {
            auth_token: None,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            io_timeout: DEFAULT_IO_TIMEOUT,
        }
    }
}

impl ClientConfig {
    /// Create a default client configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the authentication token sent on connect.
    pub fn with_auth_token(mut self, token: impl Into<Vec<u8>>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    /// Set the maximum frame body size in bytes.
    pub fn with_max_frame_bytes(mut self, max: usize) -> Self {
        self.max_frame_bytes = max;
        self
    }

    /// Set the connect timeout.
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Set the per-request socket timeout.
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
        if self.connect_timeout.is_zero() {
            return Err(Error::InvalidConfig(
                "connect_timeout must be positive".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig")
            .field("auth_token", &redacted(self.auth_token.as_deref()))
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .finish()
    }
}

fn redacted(token: Option<&[u8]>) -> &'static str {
    if token.is_some() {
        "<redacted>"
    } else {
        "None"
    }
}

fn validate_common(
    token: Option<&[u8]>,
    max_frame_bytes: usize,
    io_timeout: Duration,
) -> Result<()> {
    if let Some(token) = token {
        if token.is_empty() {
            return Err(Error::InvalidConfig("auth_token must not be empty".into()));
        }
        if token.len() > MAX_TOKEN_BYTES {
            return Err(Error::InvalidConfig(format!(
                "auth_token exceeds {MAX_TOKEN_BYTES} bytes"
            )));
        }
    }
    if max_frame_bytes == 0 || max_frame_bytes > MAX_FRAME_BYTES_LIMIT {
        return Err(Error::InvalidConfig(format!(
            "max_frame_bytes must be in 1..={MAX_FRAME_BYTES_LIMIT}"
        )));
    }
    if io_timeout.is_zero() {
        return Err(Error::InvalidConfig("io_timeout must be positive".into()));
    }
    Ok(())
}
