//! Engine error type and result alias.
//!
//! 对应 Zig: `src/kv/errors.zig`；对应 Go: `kv/errors.go`。
//!
//! The variants mirror the Go sentinel errors; I/O failures keep their
//! [`std::io::ErrorKind`] so callers can distinguish "not found" from real
//! storage errors without string matching.

use std::fmt;
use std::io::ErrorKind;

/// Crate-wide error enum for the FurnaceDB KV engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Key does not exist under the requested snapshot.
    NotFound,
    /// Malformed disk/wire data or checksum mismatch.
    Corruption,
    /// Unknown compression codec (or zstd unavailable).
    UnsupportedCompression,
    /// `Options::validate` failed.
    InvalidOptions,
    /// Write attempted on a read-only handle.
    ReadOnly,
    /// Database handle has been closed.
    Closed,
    /// Declared output exceeds the decompression safety bound.
    TooLarge,
    /// Varint truncated at the end of the buffer.
    Truncated,
    /// Varint overflowed `u64` or exceeded the maximum encoded length.
    Overflow,
    /// Underlying compression codec failed.
    CompressionFailed,
    /// Paged scan was given `limit == 0`.
    BadLimit,
    /// Row or resource lock is held by another active transaction.
    LockConflict,
    /// Lock wait exceeded its timeout.
    LockTimeout,
    /// Waiting for lock would create a deadlock cycle in the wait-for graph.
    Deadlock,
    /// Unique-index prefix is occupied by another pending transaction.
    UniqueConflict,
    /// Transaction has already committed or rolled back.
    TxnClosed,
    /// Operation is not supported on this path.
    Unsupported,
    /// Unknown merger name in `Options`.
    UnknownMerger,
    /// Unknown comparer name in `Options`.
    UnknownComparer,
    /// Range operation had an empty or inverted `[start, end)` range.
    EmptyRange,
    /// Atomic transaction commit conflicted (point/range/read/schema/fence).
    TxnConflict,
    /// Red-black tree internal invariant failure (tests/diagnostics).
    RbInvariant,
    /// Internal keys arrived out of order when building a table or writing.
    InvalidOrder,
    /// Read-style operation called on a non-indexed batch.
    NotIndexed,
    /// Target already exists (e.g. `error_if_exists`).
    AlreadyExists,
    /// Format major version cannot be downgraded.
    InvalidDowngrade,
    /// I/O failure with portable error kind and message.
    Io { kind: ErrorKind, message: String },
}

impl Error {
    /// Convert a [`std::io::Error`] into an [`Error::Io`].
    pub fn from_io(err: &std::io::Error) -> Self {
        Error::Io {
            kind: err.kind(),
            message: err.to_string(),
        }
    }

    /// Convenience constructor for a synthetic I/O error.
    pub fn io(kind: ErrorKind, message: impl Into<String>) -> Self {
        Error::Io {
            kind,
            message: message.into(),
        }
    }

    /// True when this error represents a missing file/key.
    pub fn is_not_found(&self) -> bool {
        matches!(
            self,
            Error::NotFound
                | Error::Io {
                    kind: ErrorKind::NotFound,
                    ..
                }
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotFound => f.write_str("furnacedb: not found"),
            Error::Corruption => f.write_str("furnacedb: corruption"),
            Error::UnsupportedCompression => f.write_str("furnacedb: unsupported compression"),
            Error::InvalidOptions => f.write_str("furnacedb: invalid options"),
            Error::ReadOnly => f.write_str("furnacedb: read-only"),
            Error::Closed => f.write_str("furnacedb: closed"),
            Error::TooLarge => f.write_str("furnacedb: too large"),
            Error::Truncated => f.write_str("furnacedb: truncated"),
            Error::Overflow => f.write_str("furnacedb: varint overflow"),
            Error::CompressionFailed => f.write_str("furnacedb: compression failed"),
            Error::BadLimit => f.write_str("furnacedb: bad limit"),
            Error::LockConflict => f.write_str("furnacedb: lock conflict"),
            Error::LockTimeout => f.write_str("furnacedb: lock wait timeout"),
            Error::Deadlock => f.write_str("furnacedb: deadlock detected"),
            Error::UniqueConflict => f.write_str("furnacedb: unique pending conflict"),
            Error::TxnClosed => f.write_str("furnacedb: transaction closed"),
            Error::Unsupported => f.write_str("furnacedb: unsupported"),
            Error::UnknownMerger => f.write_str("furnacedb: unknown merger"),
            Error::UnknownComparer => f.write_str("furnacedb: unknown comparer"),
            Error::EmptyRange => f.write_str("furnacedb: empty range"),
            Error::TxnConflict => f.write_str("furnacedb: transaction conflict"),
            Error::RbInvariant => f.write_str("furnacedb: rbtree invariant"),
            Error::InvalidOrder => f.write_str("furnacedb: invalid key order"),
            Error::NotIndexed => f.write_str("furnacedb: batch not indexed"),
            Error::AlreadyExists => f.write_str("furnacedb: already exists"),
            Error::InvalidDowngrade => f.write_str("furnacedb: invalid downgrade"),
            Error::Io { message, .. } => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Error::from_io(&err)
    }
}

/// Crate-wide result alias.
pub type Result<T> = std::result::Result<T, Error>;
