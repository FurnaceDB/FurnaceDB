//! FurnaceDB snapshot-isolation transactions.
//!
//! 对应 Go: `txn/txn.go`（测试对应 `txn/txn_test.go`）
//! 对应 Zig: `src/txn/txn.zig`
//!
//! A [`Txn`] pins a database snapshot at [`begin`], buffers point writes with
//! an in-memory read-your-writes overlay, tracks schema, read-key and
//! row-fence dependencies, and commits atomically through
//! [`kv::DB::commit_txn`]. Conflicting transactions fail with
//! [`Error::WriteConflict`] (first-committer-wins) and are automatically
//! rolled back, releasing locks, unique-pending claims and the pinned
//! snapshot. Dropping an active transaction without committing rolls it back.
//!
//! # Layering
//!
//! `Txn` is defined here; its behavior is split by responsibility:
//! - `lifecycle`: begin / commit / rollback / abort and commit-request assembly;
//! - `locks`: row/table/range/metadata lock facade and write-lock checks
//!   (split into `row`, `table` and `write_checks` submodules);
//! - `write`: buffered point mutations and the read-your-writes overlay update;
//! - `read`: point reads, prefix scans and merging overlay over the snapshot;
//! - `deps`: schema, row-fence and strict read-dependency registration;
//! - `savepoint`: savepoint lifecycle and unique-index pending claims;
//! - `error`: public error enum and KV error mapping.

use std::collections::{HashMap, HashSet};

use furnacedb_kv as kv;

mod deps;
mod error;
mod lifecycle;
mod locks;
mod read;
mod savepoint;
mod write;

#[cfg(test)]
mod tests;

pub use error::{Error, Result};
pub use lifecycle::begin;
pub use read::{ScanBounds, TxnScanIter};

/// One owned row returned by [`Txn::scan_prefix`].
///
/// 对应 Go: `txn.KV`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kv {
    /// User key bytes.
    pub key: Vec<u8>,
    /// User value bytes.
    pub value: Vec<u8>,
}

/// Alias matching Go's exported `KV` spelling.
pub type KV = Kv;

/// One buffered point mutation, kept in call order so savepoints can truncate
/// the transaction batch and so commit can rebuild the `kv::Batch` verbatim.
///
/// 对应 Go: `kv.Batch.Ops` entries appended by `Txn.Set/Delete/Merge`.
#[derive(Debug, Clone)]
enum PointOp {
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Merge { key: Vec<u8>, value: Vec<u8> },
}

/// Buffered overlay state for one key.
///
/// 对应 Go: `mirrorOp` in `txn/txn.go`.
#[derive(Debug, Clone, Default)]
struct MirrorOp {
    /// Owned SET value; `None` means no SET base, `Some(vec![])` is a present
    /// empty value (Go distinguishes nil from non-nil empty slices).
    base: Option<Vec<u8>>,
    /// Whether the latest point mutation was a delete.
    deleted: bool,
    /// MERGE operands in call order (oldest-first).
    merges: Vec<Vec<u8>>,
}

/// First committed catalog observation for one table.
///
/// 对应 Go: `seenSchema` in `txn/txn.go`.
#[derive(Debug, Clone)]
struct SeenSchema {
    catkey: Vec<u8>,
    /// `None` expects the catalog key absent; `Some(bytes)` (including empty)
    /// expects an exact match.
    bytes: Option<Vec<u8>>,
}

/// Saved rollback point: batch length plus a clone of the mirror overlay.
///
/// 对应 Go: `savepoint` in `txn/txn.go`.
#[derive(Debug, Clone)]
struct Savepoint {
    name: Vec<u8>,
    batch_len: usize,
    mirror: HashMap<Vec<u8>, MirrorOp>,
    /// Unique prefixes observed by this transaction at savepoint creation.
    unique_prefixes: HashSet<Vec<u8>>,
    /// Monotonic unique-claim cursor at savepoint creation. Rolling back
    /// removes claims registered at/after this cursor without touching claims
    /// that already existed before the savepoint.
    unique_cursor: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Active,
    Committed,
    RolledBack,
}

/// A snapshot-isolation transaction.
///
/// 对应 Go: `Txn` in `txn/txn.go`.
///
/// Writes are buffered and visible only inside the transaction until
/// [`Txn::commit`] succeeds. Commit performs first-committer-wins conflict
/// validation and batch application atomically in the database. Reads observe
/// the snapshot pinned at [`Txn::begin`] merged with this transaction's own
/// writes.
pub struct Txn {
    db: kv::DB,
    id: u64,
    begin_seq: kv::SequenceNum,
    /// Snapshot guard, taken and released early on commit/rollback.
    snap: Option<kv::Snapshot>,
    /// Buffered point ops in call order (mirrors Go `batch.Ops` for savepoints
    /// and unique pending cursors).
    ops: Vec<PointOp>,
    /// Read-your-writes overlay keyed by user key.
    mirror: HashMap<Vec<u8>, MirrorOp>,
    /// Savepoints in creation order.
    sps: Vec<Savepoint>,
    /// Next cursor assigned to a successful unique-index claim.
    next_unique_cursor: usize,
    /// First schema observation per table.
    schema_seen: HashMap<Vec<u8>, SeenSchema>,
    /// Tables that received row writes (schema checks at commit).
    rows_written: HashSet<Vec<u8>>,
    /// Keys read or depended on by this transaction.
    read_keys: HashSet<Vec<u8>>,
    /// User-key prefixes read by a strict-serializable transaction
    /// (anti-phantom dependency on any key inserted/updated/deleted/range-deleted
    /// in that prefix after `begin_seq`).
    read_prefixes: HashSet<Vec<u8>>,
    /// Unique-index value prefixes scanned/claimed by this transaction. Commit
    /// checks these against recent writes so a concurrent insert with the same
    /// value cannot slip between the snapshot scan and commit; savepoint
    /// rollback restores this set with the buffered writes.
    unique_prefixes: HashSet<Vec<u8>>,
    /// Key prefixes of tables whose entire row set this transaction depends on.
    row_fences: HashSet<Vec<u8>>,
    state: State,
}
