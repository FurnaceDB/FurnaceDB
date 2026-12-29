//! Single source of truth for protocol version, defaults and hard bounds.
//!
//! Keeping every cap here prevents client, server, config and codec layers
//! from drifting apart (for example validating against one frame limit while
//! encoding against another).

use std::time::Duration;

/// Protocol version byte carried by every frame.
pub const PROTOCOL_VERSION: u8 = 1;
/// Default maximum request/response body size (8 MiB).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
/// Hard cap on configured frame body size (64 MiB).
pub const MAX_FRAME_BYTES_LIMIT: usize = 64 * 1024 * 1024;
/// Maximum number of entries returned by one scan request.
pub const MAX_SCAN_LIMIT: u32 = 4096;
/// Maximum authentication token length in bytes.
pub const MAX_TOKEN_BYTES: usize = 4096;
/// Maximum error message bytes carried by a non-OK response.
pub(crate) const MAX_ERROR_MESSAGE_BYTES: usize = 2048;
/// Maximum columns in one encoded SQL result set.
pub(crate) const MAX_RESULT_COLS: usize = 4096;
/// Maximum rows in one encoded SQL result set.
pub(crate) const MAX_RESULT_ROWS: usize = 1_000_000;
/// Failed AUTH attempts tolerated on one connection before it is closed.
pub(crate) const MAX_AUTH_ATTEMPTS: u32 = 5;
/// Hard cap on simultaneous server connections.
pub const MAX_CONNECTIONS_LIMIT: usize = 4096;
/// Default per-connection socket read/write timeout.
pub const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Default TCP connect timeout.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
