//! Transaction error type and mapping from KV errors.

use std::fmt;

use furnacedb_kv as kv;

/// Transaction errors.
///
/// 对应 Go: `txn/txn.go` 中的哨兵错误；底层 `kv` 错误由 [`Error::Kv`] 携带。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// A concurrent commit invalidated this transaction's write, read, fence
    /// or schema dependency. 对应 Go: `ErrWriteConflict`.
    WriteConflict,
    /// The transaction has already committed or rolled back.
    /// 对应 Go: `ErrTxnClosed`.
    TxnClosed,
    /// A row/resource lock or pending unique claim is held by another live
    /// transaction. 对应 Go: `ErrLockConflict`.
    LockConflict,
    /// Waiting for a lock exceeded the requested timeout.
    LockTimeout,
    /// Waiting for a lock would create a deadlock cycle.
    Deadlock,
    /// A row write was recorded for a table whose schema was never observed via
    /// [`crate::Txn::note_schema`]. 对应 Go: `ErrSchemaUntracked`.
    SchemaUntracked,
    /// [`crate::Txn::savepoint`] was called with a name that already exists.
    /// 对应 Go: `ErrDuplicateSavepoint`.
    DuplicateSavepoint,
    /// [`crate::Txn::rollback_to`] or [`crate::Txn::release_savepoint`] referenced an unknown
    /// savepoint. 对应 Go: `ErrNoSuchSavepoint`.
    NoSuchSavepoint,
    /// Internal transaction invariant violation. 对应 Go: `ErrInternal`.
    Internal,
    /// An error propagated from the underlying storage engine.
    Kv(kv::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::WriteConflict => f.write_str("furnacedb: write conflict"),
            Error::TxnClosed => f.write_str("furnacedb: transaction closed"),
            Error::LockConflict => f.write_str("furnacedb: lock conflict"),
            Error::LockTimeout => f.write_str("furnacedb: lock wait timeout"),
            Error::Deadlock => f.write_str("furnacedb: deadlock detected"),
            Error::SchemaUntracked => f.write_str("furnacedb: schema untracked"),
            Error::DuplicateSavepoint => f.write_str("furnacedb: duplicate savepoint"),
            Error::NoSuchSavepoint => f.write_str("furnacedb: no such savepoint"),
            Error::Internal => f.write_str("furnacedb: internal txn error"),
            Error::Kv(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Kv(err) => Some(err),
            _ => None,
        }
    }
}

impl From<kv::Error> for Error {
    fn from(err: kv::Error) -> Self {
        Error::Kv(err)
    }
}

/// Result alias for this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Maps lock-manager conflicts returned by KV APIs onto transaction errors.
/// Unique-index contention stays a KV error so SQL can distinguish duplicate
/// index claims from row-lock contention.
pub(super) fn map_kv_lock_error(err: kv::Error) -> Error {
    match err {
        kv::Error::LockConflict => Error::LockConflict,
        kv::Error::LockTimeout => Error::LockTimeout,
        kv::Error::Deadlock => Error::Deadlock,
        kv::Error::UniqueConflict => Error::Kv(kv::Error::UniqueConflict),
        other => Error::Kv(other),
    }
}
