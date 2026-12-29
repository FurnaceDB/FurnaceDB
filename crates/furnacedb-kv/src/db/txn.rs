//! Transaction coordination: active transaction registry, lock manager,
//! unique-index claims and atomic commit validation.
//!
//! [`TxnTracker`] is the single owner of all transaction-scoped bookkeeping
//! inside `DbInner`. Keeping it in one small state machine makes the lock,
//! unique-claim and first-committer-wins invariants easy to audit, while the
//! `impl DB` block below exposes the locking/transaction facade and the
//! `Condvar` wait loop.

use std::collections::HashMap;
use std::time::Instant;

use crate::batch::Batch;
use crate::errors::{Error, Result};
use crate::keys::SequenceNum;
use crate::locks::{LockManager, LockMode, LockPoll, LockResource, LockStats, LockWait};

use super::helpers::map_lock_err;
use super::{ActiveTxn, DbInner, PendingUnique, TxnCommitRequest, DB};

/// Transaction-scoped state protected by the database mutex.
pub(super) struct TxnTracker {
    recent_writes: HashMap<Vec<u8>, SequenceNum>,
    active: Vec<ActiveTxn>,
    next_id: u64,
    pub(super) locks: LockManager,
    pending_unique: HashMap<Vec<u8>, PendingUnique>,
    last_range_seq: SequenceNum,
}

impl Default for TxnTracker {
    fn default() -> Self {
        TxnTracker {
            recent_writes: HashMap::new(),
            active: Vec::new(),
            next_id: 1,
            locks: LockManager::new(),
            pending_unique: HashMap::new(),
            last_range_seq: 0,
        }
    }
}

impl TxnTracker {
    pub(super) fn new() -> Self {
        TxnTracker::default()
    }

    pub(super) fn next_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        id
    }

    pub(super) fn register(&mut self, id: u64, begin_seq: SequenceNum) {
        self.active.push(ActiveTxn { id, begin_seq });
    }

    /// Remove `id` from the active set and release every resource it owns.
    /// `last_seq` is the database's current sequence watermark, used to prune
    /// conflict history that no live snapshot can observe.
    pub(super) fn unregister(&mut self, id: u64, last_seq: SequenceNum) {
        if let Some(pos) = self.active.iter().position(|t| t.id == id) {
            self.active.remove(pos);
        }
        self.locks.release_all(id);
        self.pending_unique.retain(|_, p| p.owner != id);
        self.prune_recent_writes(last_seq);
    }

    pub(super) fn live(&self, id: u64) -> bool {
        self.active.iter().any(|t| t.id == id)
    }

    pub(super) fn prune_recent_writes(&mut self, last_seq: SequenceNum) {
        if self.recent_writes.is_empty() {
            return;
        }
        let mut floor = last_seq.wrapping_add(1);
        for t in self.active.iter() {
            if t.begin_seq < floor {
                floor = t.begin_seq;
            }
        }
        self.recent_writes.retain(|_, s| *s > floor);
    }

    pub(super) fn record_commit(&mut self, b: &Batch, base: SequenceNum) {
        if self.active.is_empty() {
            return;
        }
        for (i, op) in b.ops.iter().enumerate() {
            self.recent_writes
                .insert(op.key.clone(), base.wrapping_add(i as SequenceNum));
        }
        if !b.range_dels.is_empty() || !b.range_keys.is_empty() {
            self.last_range_seq = base.wrapping_add(b.len() as SequenceNum).wrapping_sub(1);
        }
    }

    pub(super) fn point_conflict(&self, key: &[u8], begin_seq: SequenceNum) -> bool {
        self.recent_writes.get(key).is_some_and(|s| *s > begin_seq)
    }

    pub(super) fn range_conflict(&self, begin_seq: SequenceNum) -> bool {
        self.last_range_seq > begin_seq
    }

    pub(super) fn prefix_conflict(&self, prefix: &[u8], begin_seq: SequenceNum) -> bool {
        self.recent_writes
            .iter()
            .any(|(k, s)| *s > begin_seq && k.starts_with(prefix))
    }

    pub(super) fn check_unique_pending(&self, prefix: &[u8], me: u64) -> Result<()> {
        let Some(pend) = self.pending_unique.get(prefix) else {
            return Ok(());
        };
        if pend.owner == me || !self.live(pend.owner) {
            return Ok(());
        }
        Err(Error::LockConflict)
    }

    pub(super) fn claim_unique(&mut self, prefix: &[u8], owner: u64, cursor: usize) -> Result<()> {
        self.check_unique_pending(prefix, owner)?;
        if self.pending_unique.contains_key(prefix) {
            return Ok(());
        }
        self.pending_unique
            .insert(prefix.to_vec(), PendingUnique { owner, cursor });
        Ok(())
    }

    pub(super) fn truncate_unique_pending(&mut self, owner: u64, cursor: usize) {
        self.pending_unique
            .retain(|_, p| !(p.owner == owner && p.cursor >= cursor));
    }
}

impl DbInner {
    /// Validate every transaction dependency and apply the buffered batch
    /// under the same database lock. Conflict checks are ordered cheapest
    /// first (point write set, range fence, read set, prefix sets, schemas).
    pub(super) fn commit_txn_locked(&mut self, req: TxnCommitRequest) -> Result<()> {
        for k in req.write_keys.iter() {
            if self.txns.point_conflict(k, req.begin_seq) {
                return self.note_conflict();
            }
        }
        let has_reads = !req.read_keys.is_empty() || !req.read_prefixes.is_empty();
        if req.check_range
            && (!req.write_keys.is_empty() || has_reads)
            && self.txns.range_conflict(req.begin_seq)
        {
            return self.note_conflict();
        }
        for k in req.read_keys.iter() {
            if self.txns.point_conflict(k, req.begin_seq) {
                return self.note_conflict();
            }
        }
        for pfx in req.read_prefixes.iter().chain(req.fence_prefixes.iter()) {
            if self.txns.prefix_conflict(pfx, req.begin_seq) {
                return self.note_conflict();
            }
        }
        for sc in req.schemas.iter() {
            let (has, cur_val) = match self.get_at_locked(&sc.key, self.last_seq) {
                Ok(v) => (true, Some(v)),
                Err(Error::NotFound) => (false, None),
                Err(e) => return Err(e),
            };
            let same = match &sc.value {
                Some(v) => has && cur_val.as_deref() == Some(v.as_slice()),
                None => !has,
            };
            if !same {
                return self.note_conflict();
            }
        }
        let mut req = req;
        self.apply_locked(&mut req.batch, crate::options::WriteOptions::default())
    }

    fn note_conflict(&mut self) -> Result<()> {
        self.metrics.write_conflicts += 1;
        Err(Error::TxnConflict)
    }
}

impl DB {
    // -- transaction lifecycle ---------------------------------------------

    /// 分配新的唯一事务 id。
    pub fn next_txn_id(&self) -> u64 {
        self.run_plain(|g| {
            if g.closed {
                return 0;
            }
            g.txns.next_id()
        })
    }

    /// 登记活跃事务用于 first-committer-wins 跟踪。
    pub fn register_txn(&self, id: u64, begin_seq: SequenceNum) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.txns.register(id, begin_seq);
            Ok(())
        })
    }

    /// 移除事务，释放其行锁与 pending unique 登记并裁剪冲突索引。
    pub fn unregister_txn(&self, id: u64) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            let last_seq = g.last_seq;
            g.txns.unregister(id, last_seq);
        });
        self.lock_cv.notify_all();
    }

    // -- locks --------------------------------------------------------------

    /// 为 id 获取行锁（fail-fast NOWAIT，兼容旧接口）。
    pub fn try_lock(&self, key: &[u8], id: u64) -> Result<()> {
        let resource = LockResource::row(key.to_vec());
        self.run(|g| {
            g.check_open()?;
            g.txns
                .locks
                .try_acquire(id, &resource, LockMode::Exclusive)
                .map_err(map_lock_err)
        })
    }

    /// Return the current lock mode held by `id` on a row key.
    pub fn held_lock_mode(&self, key: &[u8], id: u64) -> Option<LockMode> {
        let resource = LockResource::row(key.to_vec());
        self.run_plain(|g| {
            if g.closed {
                None
            } else {
                g.txns.locks.held_mode(id, &resource)
            }
        })
    }

    /// Return all locks currently held by `id` (sorted by resource).
    pub fn held_locks(&self, id: u64) -> Vec<(LockResource, LockMode)> {
        self.run_plain(|g| {
            if g.closed {
                Vec::new()
            } else {
                g.txns.locks.held_resources(id)
            }
        })
    }

    /// Return the current lock mode held by `id` on a table-scoped row.
    pub fn held_table_row_lock_mode(&self, table: &[u8], key: &[u8], id: u64) -> Option<LockMode> {
        let resource = LockResource::table_row(table.to_vec(), key.to_vec());
        self.run_plain(|g| {
            if g.closed {
                None
            } else {
                g.txns.locks.held_mode(id, &resource)
            }
        })
    }

    /// 返回 key 是否被除 id 之外的活跃事务以不兼容模式锁定。
    pub fn locked_by_other(&self, key: &[u8], id: u64) -> bool {
        let resource = LockResource::row(key.to_vec());
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.txns
                .locks
                .conflicts_with_other(&resource, id, LockMode::Exclusive)
        })
    }

    /// Check X write conflicts for a table-scoped row against both scoped and
    /// raw row locks held by other transactions.
    pub fn locked_by_other_in_table(&self, table: &[u8], key: &[u8], id: u64) -> bool {
        let raw = LockResource::row(key.to_vec());
        let scoped = LockResource::table_row(table.to_vec(), key.to_vec());
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.txns
                .locks
                .conflicts_with_other(&raw, id, LockMode::Exclusive)
                || g.txns
                    .locks
                    .conflicts_with_other(&scoped, id, LockMode::Exclusive)
        })
    }

    /// Acquire a row lock with an explicit mode and wait policy.
    pub fn acquire_lock(
        &self,
        key: &[u8],
        txn_id: u64,
        mode: LockMode,
        wait: LockWait,
    ) -> Result<()> {
        self.acquire_resource_lock(&LockResource::row(key.to_vec()), txn_id, mode, wait)
    }

    /// Acquire a lock on any lock-manager resource (row/table/range/metadata).
    ///
    /// Blocking waits release the database mutex through `Condvar`; every
    /// wakeup retries under the lock because another waiter may have won the
    /// race, the transaction may have closed, or the deadline may have passed.
    pub fn acquire_resource_lock(
        &self,
        resource: &LockResource,
        txn_id: u64,
        mode: LockMode,
        wait: LockWait,
    ) -> Result<()> {
        let deadline = match wait {
            LockWait::Timeout(d) => Some(Instant::now() + d),
            _ => None,
        };
        let blocking = !matches!(wait, LockWait::NoWait);
        let mut g = self.lock_inner();
        loop {
            if let Err(err) = g.check_open() {
                if blocking {
                    g.txns.locks.cancel_wait(txn_id, resource);
                }
                drop(g);
                self.lock_cv.notify_all();
                return Err(err);
            }
            if blocking && !g.txns.live(txn_id) {
                g.txns.locks.cancel_wait(txn_id, resource);
                drop(g);
                self.lock_cv.notify_all();
                return Err(Error::TxnClosed);
            }
            if !blocking {
                let res = g
                    .txns
                    .locks
                    .try_acquire(txn_id, resource, mode)
                    .map_err(map_lock_err);
                drop(g);
                if res.is_ok() {
                    self.lock_cv.notify_all();
                }
                return res;
            }
            match g.txns.locks.begin_wait(txn_id, resource, mode) {
                LockPoll::Acquired => {
                    drop(g);
                    self.lock_cv.notify_all();
                    return Ok(());
                }
                LockPoll::Deadlock => {
                    drop(g);
                    self.lock_cv.notify_all();
                    return Err(Error::Deadlock);
                }
                LockPoll::Waiting => {}
            }
            g = match deadline {
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        g.txns.locks.cancel_wait(txn_id, resource);
                        g.txns.locks.note_timeout();
                        drop(g);
                        self.lock_cv.notify_all();
                        return Err(Error::LockTimeout);
                    }
                    let (mut ng, out) = self
                        .lock_cv
                        .wait_timeout(g, d - now)
                        .unwrap_or_else(|p| p.into_inner());
                    if out.timed_out() {
                        ng.txns.locks.cancel_wait(txn_id, resource);
                        ng.txns.locks.note_timeout();
                        drop(ng);
                        self.lock_cv.notify_all();
                        return Err(Error::LockTimeout);
                    }
                    ng
                }
                None => self.lock_cv.wait(g).unwrap_or_else(|p| p.into_inner()),
            };
        }
    }

    /// Snapshot of lock manager gauges/counters.
    pub fn lock_stats(&self) -> LockStats {
        self.run_plain(|g| g.txns.locks.stats())
    }

    // -- unique-index claims ------------------------------------------------

    /// 在相同唯一前缀被其他活跃事务占用时返回 `Error::LockConflict`。
    pub fn check_unique_pending(&self, prefix: &[u8], me: u64) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.txns.check_unique_pending(prefix, me)
        })
    }

    /// 为 owner 占用唯一前缀；重复占用保留最早 cursor。
    pub fn claim_unique(&self, prefix: &[u8], owner: u64, cursor: usize) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.txns.claim_unique(prefix, owner, cursor)
        })
    }

    /// 丢弃 owner 在 cursor 及之后登记的前缀（savepoint 回滚）。
    pub fn truncate_unique_pending(&self, owner: u64, cursor: usize) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            g.txns.truncate_unique_pending(owner, cursor);
        });
    }

    // -- conflict probes / commit -------------------------------------------

    /// 返回 key 是否在 begin_seq 之后被点提交过。
    pub fn has_conflict(&self, begin_seq: SequenceNum, key: &[u8]) -> bool {
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.txns.point_conflict(key, begin_seq)
        })
    }

    /// 返回 begin_seq 之后是否提交过任何范围操作。
    pub fn range_conflicted(&self, begin_seq: SequenceNum) -> bool {
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.txns.range_conflict(begin_seq)
        })
    }

    /// 记录一次写冲突计数。
    pub fn note_write_conflict(&self) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            g.metrics.write_conflicts += 1;
        });
    }

    /// 原子校验并提交事务批次。
    pub fn commit_txn(&self, req: TxnCommitRequest) -> Result<()> {
        self.run(|g| g.commit_txn_locked(req))
    }
}
