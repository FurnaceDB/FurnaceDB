//! Public error type for the FurnaceDB network protocol.

use std::fmt;
use std::io;

/// Coarse category of error returned by the remote server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerErrorKind {
    /// Requested key/object was not found.
    NotFound,
    /// Request framing was valid but operation arguments were invalid.
    InvalidRequest,
    /// SQL execution or parsing failed.
    Sql,
    /// Underlying KV operation failed.
    Kv,
    /// Operation requires authentication first.
    AuthRequired,
    /// Authentication token was rejected.
    AuthFailed,
    /// Request or response exceeded the configured size limit.
    TooLarge,
    /// Operation is not supported by this server/protocol.
    Unsupported,
    /// Server-side invariant or internal failure.
    Internal,
}

/// Errors produced by [`crate::Server`], [`crate::Client`] or wiring.
#[derive(Debug)]
pub enum Error {
    /// Local socket I/O failure (including timeouts).
    Io(io::Error),
    /// Invalid server/client configuration.
    InvalidConfig(String),
    /// Invalid client-side request argument (empty token, bad scan limit, ...).
    InvalidInput(String),
    /// Malformed or unexpected protocol frame/data.
    Protocol(String),
    /// A frame body exceeded the configured maximum.
    FrameTooLarge,
    /// Remote server returned a non-OK status.
    Server {
        kind: ServerErrorKind,
        message: String,
    },
}

impl Error {
    /// Remote status category, if this error came from a server response.
    pub fn server_kind(&self) -> Option<ServerErrorKind> {
        match self {
            Error::Server { kind, .. } => Some(*kind),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "network I/O error: {e}"),
            Error::InvalidConfig(msg) => write!(f, "invalid network config: {msg}"),
            Error::InvalidInput(msg) => write!(f, "invalid network input: {msg}"),
            Error::Protocol(msg) => write!(f, "network protocol error: {msg}"),
            Error::FrameTooLarge => f.write_str("network frame exceeds the configured size limit"),
            Error::Server { kind, message } => write!(f, "server error ({kind:?}): {message}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

/// Crate result alias.
pub type Result<T> = std::result::Result<T, Error>;
