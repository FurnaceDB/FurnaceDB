//! Write-path lock conflict checks and cross-namespace upgrades.

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::Txn;

impl Txn {
    pub(crate) fn check_write_lock(&self, key: &[u8]) -> Result<()> {
        if self.db.locked_by_other(key, self.id) {
            return Err(Error::LockConflict);
        }
        Ok(())
    }

    pub(crate) fn check_table_write_lock(&self, table: &[u8], key: &[u8]) -> Result<()> {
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
    pub(crate) fn upgrade_lock_for_write(&mut self, key: &[u8]) -> Result<()> {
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
    pub(crate) fn upgrade_table_write_locks(&mut self, table: &[u8], key: &[u8]) -> Result<()> {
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
}
