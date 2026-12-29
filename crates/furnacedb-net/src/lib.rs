//! Secure, bounded TCP access to a FurnaceDB database.
//!
//! The crate provides a small versioned request/response protocol with
//! explicit framing limits, per-connection SQL sessions and optional
//! pre-shared-token authentication. Public entry points are [`Server`] /
//! [`ServerConfig`] and [`Client`] / [`ClientConfig`].
//!
//! # Layering
//! - `wire`: fixed-size bounded frame header + payload I/O;
//! - `protocol`: operation/status codes and strict payload codecs;
//! - `server`: accept loop, connection cap, timeouts, auth, KV/SQL dispatch;
//! - `client`: synchronous request/response API with strict response checks;
//! - `config` / `error`: validated redacting configs and typed errors.
//!
//! # Security defaults
//! - Non-loopback binds require an authentication token; loopback may run
//!   tokenless for local development.
//! - Request/response payloads are capped (default 8 MiB, hard cap 64 MiB),
//!   connection count is capped, and every socket has read/write timeouts.
//! - Malformed frames fail closed by closing the connection; malformed
//!   payloads receive `InvalidRequest` without panicking. Authentication
//!   tokens are compared in constant time and never appear in `Debug`.
//! - A connection's SQL session is isolated from other connections; dropping
//!   the connection rolls back any active transaction.

mod client;
mod config;
mod error;
mod protocol;
mod server;
mod wire;

#[cfg(test)]
mod tests;

pub use client::{Client, ScanPage};
pub use config::{
    ClientConfig, ServerConfig, DEFAULT_CONNECT_TIMEOUT, DEFAULT_IO_TIMEOUT, MAX_CONNECTIONS_LIMIT,
};
pub use error::{Error, Result, ServerErrorKind};
pub use server::{Server, ServerHandle};

/// Protocol version byte carried by every frame.
pub const PROTOCOL_VERSION: u8 = 1;
/// Default maximum request/response body size.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
/// Hard cap on configured frame body size.
pub const MAX_FRAME_BYTES_LIMIT: usize = 64 * 1024 * 1024;
/// Maximum number of entries returned by one scan request.
pub const MAX_SCAN_LIMIT: u32 = 4096;
/// Maximum authentication token length.
pub const MAX_TOKEN_BYTES: usize = 4096;
