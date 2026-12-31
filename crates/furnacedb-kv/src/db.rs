//! Storage engine orchestrator: memtable + WAL + SSTables + manifest +
//! compaction + snapshots + iterators + transactions hooks.
//!
//! 对应 Go: `kv/db.go`；对应 Zig: `src/kv/db.zig`。
//!
//! # Layering
//!
//! [`DB`] is a cheap, thread-safe handle around `Mutex<DbInner>`. The
//! implementation is split by responsibility under `src/db/`:
//!
//! - `open` — manifest reload, WAL replay and database construction;
//! - `write` — batch validation, WAL append, memtable apply and range deletes;
//! - `read` — point reads, blob resolution, iterators and snapshots;
//! - `txn` — active transaction registry, locks, unique claims and atomic
//!   commit validation (`TxnTracker` owns all transaction bookkeeping);
//! - `keyspans` — crash-safe `RANGEDELS`/`RANGEKEYS` sidecar encoding;
//! - `flush`, `compact` — immutable memtable flushes and LSM compaction;
//! - `maintenance` — checkpoint, ingest, excise, blob GC, stats and close;
//! - `store` — the narrow [`crate::kvstore::KvStore`] adapter.
//!
//! Every `*_locked` method expects the caller to already hold the `DB` mutex;
//! blocking lock acquisition releases it through the `Condvar` in `txn`.
//!
//! 对应 Go: `kv/db.go`；对应 Zig: `src/kv/db.zig`。

use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use crate::batch::Batch;
use crate::blockprop::BlockPropertyFactory;
use crate::errors::{Error, Result};
use crate::filecache::FileCache;
use crate::keys::SequenceNum;
use crate::keyspan::{RangeDelStore, RangeKeyStore};
use crate::manifest::{FormatMajorVersion, Version};
use crate::memtable::MemTable;
use crate::options::{Metrics, Options};
use crate::util::BlockCache;
use crate::wal::WalWriter;

mod compact;
mod events;
mod flush;
mod helpers;
mod keyspans;
mod maintenance;
mod open;
mod parts;
mod read;
mod stats;
mod store;
mod txn;
mod write;

#[cfg(test)]
mod tests;

pub use crate::options::Snapshot;
pub use store::{from_db, DbStore, FromDb};

use txn::TxnTracker;

/// Resolver callback used by lazy iterators for blob-handle values.
type ResolveFn =
    Arc<dyn Fn(&[u8], &[u8], crate::keys::SequenceNum) -> Result<Vec<u8>> + Send + Sync>;

/// 活跃事务登记（first-committer-wins 与行锁归属）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveTxn {
    pub id: u64,
    pub begin_seq: SequenceNum,
}

/// 待提交唯一索引前缀占用登记。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingUnique {
    pub owner: u64,
    pub cursor: usize,
}

/// 表统计聚合结果。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableStats {
    pub num_files: usize,
    pub num_entries: usize,
    pub total_bytes: u64,
}

/// 一个事务提交时钉住的一项已提交目录键观察值。
/// `value == None` 表示键应不存在；`Some`（包括空）表示精确字节匹配。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnSchemaCheck {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

/// 原子事务提交请求：冲突校验与 batch 应用在同一 DB 锁内完成。
pub struct TxnCommitRequest {
    pub begin_seq: SequenceNum,
    pub batch: Batch,
    pub write_keys: Vec<Vec<u8>>,
    pub read_keys: Vec<Vec<u8>>,
    /// User-key prefixes read by a transaction (strict-serializable scan
    /// anti-phantom dependencies).
    pub read_prefixes: Vec<Vec<u8>>,
    pub fence_prefixes: Vec<Vec<u8>>,
    pub schemas: Vec<TxnSchemaCheck>,
    pub check_range: bool,
}

struct DbInner {
    dirname: String,
    opts: Options,

    mem: Option<MemTable>,
    immutables: Vec<MemTable>,

    version: Version,
    next_file: u64,
    last_seq: SequenceNum,
    format_ver: FormatMajorVersion,
    wal_num: u64,
    log: WalWriter,
    snapshots: Vec<SequenceNum>,
    range_dels: RangeDelStore,
    range_keys: RangeKeyStore,
    file_cache: FileCache,
    block_cache: Option<BlockCache>,
    closed: bool,
    dirty: bool,
    keyspans_dirty: bool,
    metrics: Metrics,

    txns: TxnTracker,

    // WAL files whose records fed the active memtable at Open; removed once
    // that memtable is flushed.
    replayed_wals: Vec<u64>,
    replay_mem_log: u64,

    // Callbacks queued under the lock and dispatched after releasing it.
    pending_events: Vec<Box<dyn FnOnce() + Send>>,

    property_factories: Vec<Arc<dyn BlockPropertyFactory>>,
}

/// LSM 存储编排器（线程安全，Clone 廉价）。
#[derive(Clone)]
pub struct DB {
    inner: Arc<Mutex<DbInner>>,
    lock_cv: Arc<Condvar>,
}

impl DB {
    fn lock_inner(&self) -> MutexGuard<'_, DbInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn run<T>(&self, f: impl FnOnce(&mut DbInner) -> Result<T>) -> Result<T> {
        let (res, events) = {
            let mut g = self.lock_inner();
            let res = f(&mut g);
            let events = std::mem::take(&mut g.pending_events);
            (res, events)
        };
        for ev in events {
            ev();
        }
        res
    }

    fn run_plain<T>(&self, f: impl FnOnce(&mut DbInner) -> T) -> T {
        let (res, events) = {
            let mut g = self.lock_inner();
            let res = f(&mut g);
            let events = std::mem::take(&mut g.pending_events);
            (res, events)
        };
        for ev in events {
            ev();
        }
        res
    }

    fn make_external_resolver(&self) -> ResolveFn {
        let db = self.clone();
        Arc::new(
            move |key: &[u8], raw: &[u8], seq: crate::keys::SequenceNum| -> Result<Vec<u8>> {
                let (res, events) = {
                    let mut g = db.lock_inner();
                    let r = if g.closed {
                        Err(Error::Closed)
                    } else {
                        g.resolve_value_locked(key, raw, seq)
                    };
                    let ev = std::mem::take(&mut g.pending_events);
                    (r, ev)
                };
                for e in events {
                    e();
                }
                res
            },
        )
    }
}
