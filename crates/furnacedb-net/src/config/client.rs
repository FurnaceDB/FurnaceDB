//! Client connection and timeout configuration.

use std::fmt;
use std::time::Duration;

use super::validate::{redacted, validate_common, validate_positive_duration};
use crate::error::Result;
use crate::limits::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_IO_TIMEOUT, DEFAULT_MAX_FRAME_BYTES};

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
        validate_positive_duration("connect_timeout", self.connect_timeout)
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
