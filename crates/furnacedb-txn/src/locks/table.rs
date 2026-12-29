//! Table, metadata, scoped-row and range lock facade.

use furnacedb_kv as kv;

use crate::error::{map_kv_lock_error, Error, Result};
use crate::Txn;

impl Txn {
    /// Ensure this transaction holds at least table IX before an in-table
    /// write. Idempotent and fail-fast: the table intention hierarchy is an
    /// invariant of the transaction layer, not something SQL must remember.
    pub(crate) fn ensure_table_write_intent(&mut self, table: &[u8]) -> Result<()> {
        self.lock_table(
            table,
            kv::LockMode::IntentionExclusive,
            kv::LockWait::NoWait,
        )
    }

    /// Acquire a table-level lock (`IS/IX/S/SIX/X/U`) with an explicit wait policy.
    pub fn lock_table(
        &mut self,
        table: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        let resource = kv::LockResource::table(table.to_vec());
        self.db
            .acquire_resource_lock(&resource, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire a metadata/catalog lock with an explicit wait policy.
    pub fn lock_metadata(
        &mut self,
        name: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        let resource = kv::LockResource::metadata(name.to_vec());
        self.db
            .acquire_resource_lock(&resource, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire a table-scoped row lock. Row locks automatically take the
    /// matching table intention lock first (S/U -> IS, X -> IX).
    pub fn lock_table_row(
        &mut self,
        table: &[u8],
        key: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        let intent = match mode {
            kv::LockMode::Shared | kv::LockMode::Update => kv::LockMode::IntentionShared,
            kv::LockMode::Exclusive => kv::LockMode::IntentionExclusive,
            other => other,
        };
        self.db
            .acquire_resource_lock(
                &kv::LockResource::table(table.to_vec()),
                self.id,
                intent,
                wait,
            )
            .map_err(map_kv_lock_error)?;
        self.db
            .acquire_resource_lock(
                &kv::LockResource::table_row(table.to_vec(), key.to_vec()),
                self.id,
                mode,
                wait,
            )
            .map_err(map_kv_lock_error)
    }

    /// Acquire a half-open table key-range lock `[start, end)` (`end == None` is
    /// unbounded). Automatically takes the matching table intention lock.
    pub fn lock_table_range(
        &mut self,
        table: &[u8],
        start: &[u8],
        end: Option<&[u8]>,
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        self.check_active()?;
        if let Some(end) = end {
            if start >= end {
                return Err(Error::Kv(kv::Error::EmptyRange));
            }
        }
        let intent = match mode {
            kv::LockMode::Shared | kv::LockMode::Update => kv::LockMode::IntentionShared,
            kv::LockMode::Exclusive => kv::LockMode::IntentionExclusive,
            other => other,
        };
        self.db
            .acquire_resource_lock(
                &kv::LockResource::table(table.to_vec()),
                self.id,
                intent,
                wait,
            )
            .map_err(map_kv_lock_error)?;
        let resource =
            kv::LockResource::table_range(table.to_vec(), start.to_vec(), end.map(|e| e.to_vec()));
        self.db
            .acquire_resource_lock(&resource, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire a prefix-range lock for keys in `table` starting with `prefix`.
    pub fn lock_table_prefix(
        &mut self,
        table: &[u8],
        prefix: &[u8],
        mode: kv::LockMode,
        wait: kv::LockWait,
    ) -> Result<()> {
        let end = kv::prefix_successor(prefix);
        self.lock_table_range(table, prefix, end.as_deref(), mode, wait)
    }

    /// Return the lock mode held by this transaction on a table-scoped row.
    pub fn held_table_row_lock_mode(&self, table: &[u8], key: &[u8]) -> Option<kv::LockMode> {
        self.db.held_table_row_lock_mode(table, key, self.id)
    }
}
