//! Buffered point writes and read-your-writes overlay maintenance.

use furnacedb_kv as kv;

use crate::error::Result;

use super::{MirrorOp, PointOp, Txn};

impl Txn {
    fn mirror_for(&mut self, key: &[u8]) -> &mut MirrorOp {
        self.mirror.entry(key.to_vec()).or_default()
    }

    /// Buffer a SET write. Visible only inside this transaction until commit.
    ///
    /// Fails with [`Error::LockConflict`] if another live transaction holds the
    /// row lock for `key`. 对应 Go: `Txn.Set`.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_write_lock(key)?;
        self.upgrade_lock_for_write(key)?;
        self.ops.push(PointOp::Set {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        let m = self.mirror_for(key);
        m.base = Some(value.to_vec());
        m.deleted = false;
        m.merges.clear();
        Ok(())
    }

    /// Buffer a point deletion tombstone.
    ///
    /// Fails with [`Error::LockConflict`] if another live transaction holds the
    /// row lock for `key`. 对应 Go: `Txn.Delete`.
    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_write_lock(key)?;
        self.upgrade_lock_for_write(key)?;
        self.ops.push(PointOp::Delete { key: key.to_vec() });
        let m = self.mirror_for(key);
        m.base = None;
        m.deleted = true;
        m.merges.clear();
        Ok(())
    }

    /// Buffer a MERGE operand. Merges fold over the snapshot base (or the
    /// buffered SET base) newest-first when read or scanned.
    ///
    /// Fails with [`Error::LockConflict`] if another live transaction holds the
    /// row lock for `key`. 对应 Go: `Txn.Merge`.
    pub fn merge(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_write_lock(key)?;
        self.upgrade_lock_for_write(key)?;
        self.ops.push(PointOp::Merge {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        let m = self.mirror_for(key);
        m.merges.push(value.to_vec());
        Ok(())
    }

    /// Buffer a SET for a SQL table row. Respects table-scoped row locks and
    /// upgrades this transaction's own S/U row lock to X on write.
    pub fn set_in_table(&mut self, table: &[u8], key: &[u8], value: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_table_write_lock(table, key)?;
        if let Some(mode) = self.held_table_row_lock_mode(table, key) {
            if !mode.covers(kv::LockMode::Exclusive) {
                self.lock_table_row(table, key, kv::LockMode::Exclusive, kv::LockWait::NoWait)?;
            }
        }
        self.ops.push(PointOp::Set {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        let m = self.mirror_for(key);
        m.base = Some(value.to_vec());
        m.deleted = false;
        m.merges.clear();
        Ok(())
    }

    /// Buffer a DELETE for a SQL table row with the same lock semantics as
    /// [`Txn::set_in_table`].
    pub fn delete_in_table(&mut self, table: &[u8], key: &[u8]) -> Result<()> {
        self.check_active()?;
        self.check_table_write_lock(table, key)?;
        if let Some(mode) = self.held_table_row_lock_mode(table, key) {
            if !mode.covers(kv::LockMode::Exclusive) {
                self.lock_table_row(table, key, kv::LockMode::Exclusive, kv::LockWait::NoWait)?;
            }
        }
        self.ops.push(PointOp::Delete { key: key.to_vec() });
        let m = self.mirror_for(key);
        m.base = None;
        m.deleted = true;
        m.merges.clear();
        Ok(())
    }
}
