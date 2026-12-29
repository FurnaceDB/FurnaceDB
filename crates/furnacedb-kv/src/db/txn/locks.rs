//! DB lock facade: row/table/range/metadata queries and non-blocking helpers.

use crate::errors::Result;
use crate::locks::{LockMode, LockResource, LockStats, LockWait};

use super::super::helpers::map_lock_err;
use super::super::DB;

impl DB {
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
        super::wait::acquire_resource_lock(self, resource, txn_id, mode, wait)
    }

    /// Snapshot of lock manager gauges/counters.
    pub fn lock_stats(&self) -> LockStats {
        self.run_plain(|g| g.txns.locks.stats())
    }
}
