//! Secure, bounded TCP access to a FurnaceDB database.
//!
//! The crate provides a small versioned request/response protocol with
//! explicit framing limits, per-connection SQL sessions and optional
//! pre-shared-token authentication. Public entry points are [`Server`] /
//! [`ServerConfig`] and [`Client`] / [`ClientConfig`].
//!
//! # Layering
//! - `limits`: single source of protocol version, defaults and hard bounds;
//! - `wire`: fixed 20-byte frame header + bounded payload I/O;
//! - `protocol` (`op` / `codec` / `kv` / `sql`): operation/status codes and
//!   strict payload codecs shared by both sides;
//! - `server` (`accept` / `connection` / `dispatch` / `auth` / `response` /
//!   `scan`): admission loop, connection state machine, auth gate, response
//!   sizing and KV/SQL handlers;
//! - `client` (`transport` / `response`): synchronous request/response API
//!   with fail-closed reply decoding;
//! - `config` (`server` / `client` / `validate`): validated redacting configs;
//! - `error`: typed public errors and remote status categories.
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
mod limits;
mod protocol;
mod server;
mod wire;

pub use client::{Client, ScanPage};
pub use config::{ClientConfig, ServerConfig};
pub use error::{Error, Result, ServerErrorKind};
pub use limits::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_IO_TIMEOUT, DEFAULT_MAX_FRAME_BYTES, MAX_CONNECTIONS_LIMIT,
    MAX_FRAME_BYTES_LIMIT, MAX_SCAN_LIMIT, MAX_TOKEN_BYTES, PROTOCOL_VERSION,
};
pub use server::{Server, ServerHandle};
