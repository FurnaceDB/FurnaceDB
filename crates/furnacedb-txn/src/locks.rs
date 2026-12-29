//! Lock facade for transactions plus write-path lock conflict checks.

use furnacedb_kv as kv;

use crate::error::{map_kv_lock_error, Error, Result};

use super::Txn;

impl Txn {
    pub(super) fn check_write_lock(&self, key: &[u8]) -> Result<()> {
        if self.db.locked_by_other(key, self.id) {
            return Err(Error::LockConflict);
        }
        Ok(())
    }

    pub(super) fn check_table_write_lock(&self, table: &[u8], key: &[u8]) -> Result<()> {
        if self.db.locked_by_other_in_table(table, key, self.id) {
            return Err(Error::LockConflict);
        }
        Ok(())
    }

    fn key_in_range(key: &[u8], start: &[u8], end: &Option<Vec<u8>>) -> bool {
        key >= start && end.as_deref().is_none_or(|e| key < e)
    }

    /// If this transaction already holds a weaker lock on `key` (raw or
    /// table-scoped/range on the same key bytes), upgrade it to X before
    /// buffering a write. Transactions without an explicit lock keep the
    /// historical optimistic-write behavior.
    pub(super) fn upgrade_lock_for_write(&mut self, key: &[u8]) -> Result<()> {
        let key = key.to_vec();
        let held = self.db.held_locks(self.id);
        for (resource, mode) in held {
            if mode.covers(kv::LockMode::Exclusive) {
                continue;
            }
            match resource {
                kv::LockResource::Row(rk) if rk == key => {
                    self.lock_mode(&key, kv::LockMode::Exclusive, kv::LockWait::NoWait)?;
                }
                kv::LockResource::TableRow { table, key: rk } if rk == key => {
                    self.lock_table_row(
                        &table,
                        &key,
                        kv::LockMode::Exclusive,
                        kv::LockWait::NoWait,
                    )?;
                }
                kv::LockResource::TableRange { table, start, end }
                    if Self::key_in_range(&key, &start, &end) =>
                {
                    self.lock_table_range(
                        &table,
                        &start,
                        end.as_deref(),
                        kv::LockMode::Exclusive,
                        kv::LockWait::NoWait,
                    )?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Upgrade any weak raw/scoped/range lock held by this transaction on a
    /// table row before an in-table write.
    pub(super) fn upgrade_table_write_locks(&mut self, table: &[u8], key: &[u8]) -> Result<()> {
        let table = table.to_vec();
        let key = key.to_vec();
        let held = self.db.held_locks(self.id);
        for (resource, mode) in held {
            if mode.covers(kv::LockMode::Exclusive) {
                continue;
            }
            match resource {
                kv::LockResource::TableRow { table: t, key: k } if t == table && k == key => {
                    self.lock_table_row(
                        &table,
                        &key,
                        kv::LockMode::Exclusive,
                        kv::LockWait::NoWait,
                    )?;
                }
                kv::LockResource::Row(rk) if rk == key => {
                    self.lock_mode(&key, kv::LockMode::Exclusive, kv::LockWait::NoWait)?;
                }
                kv::LockResource::TableRange {
                    table: t,
                    start,
                    end,
                } if t == table && Self::key_in_range(&key, &start, &end) => {
                    self.lock_table_range(
                        &table,
                        &start,
                        end.as_deref(),
                        kv::LockMode::Exclusive,
                        kv::LockWait::NoWait,
                    )?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Acquire a row lock with an explicit mode and wait policy.
    ///
    /// `NoWait` fails immediately with [`Error::LockConflict`]; `Timeout`
    /// returns [`Error::LockTimeout`] after the deadline; `Forever` blocks
    /// until granted, cancelled, closed, or a deadlock cycle is detected
    /// ([`Error::Deadlock`]).
    pub fn lock_mode(&mut self, key: &[u8], mode: kv::LockMode, wait: kv::LockWait) -> Result<()> {
        self.check_active()?;
        self.db
            .acquire_lock(key, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire an exclusive row lock (fail-fast NOWAIT). Returns
    /// [`Error::LockConflict`] when another live transaction holds an
    /// incompatible lock.
    ///
    /// 对应 Go: `Txn.Lock`.
    pub fn lock(&mut self, key: &[u8]) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Exclusive, kv::LockWait::NoWait)
    }

    /// Return the lock mode currently held by this transaction on `key`.
    pub fn held_lock_mode(&self, key: &[u8]) -> Option<kv::LockMode> {
        self.db.held_lock_mode(key, self.id)
    }

    /// Acquire a shared (S) row lock fail-fast NOWAIT.
    pub fn lock_shared(&mut self, key: &[u8]) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Shared, kv::LockWait::NoWait)
    }

    /// Acquire an exclusive row lock using an explicit wait policy.
    pub fn lock_exclusive(&mut self, key: &[u8], wait: kv::LockWait) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Exclusive, wait)
    }

    /// Acquire a shared row lock using an explicit wait policy.
    pub fn lock_shared_wait(&mut self, key: &[u8], wait: kv::LockWait) -> Result<()> {
        self.lock_mode(key, kv::LockMode::Shared, wait)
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
