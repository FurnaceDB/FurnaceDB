//! SQL executor lock acquisition wrappers.
//!
//! All translation from SQL lock policy (`LOCK TABLE`, DDL metadata/table
//! locks, DML table intention) to `furnacedb_txn::Txn` lock calls lives here.
//! Keeping it out of catalog/scan code makes the lock hierarchy auditable and
//! prevents DDL/DML paths from assembling lock resources ad hoc.

use furnacedb_kv as kv;

use crate::error::{translate_txn_err, Error, Result};
use crate::parse::{kv_lock_wait, LockTable, TableLockMode};

use super::SQL;

impl SQL {
    pub(super) fn exec_lock_table(&mut self, lt: &LockTable) -> Result<u64> {
        if !self.session.is_active() {
            return Err(Error::NoTransaction);
        }
        self.load_schema(&lt.table)?;
        let mode = match lt.mode {
            TableLockMode::Share => kv::LockMode::Shared,
            TableLockMode::Exclusive => kv::LockMode::Exclusive,
        };
        let wait = kv_lock_wait(lt.wait);
        let Some(t) = self.session.txn_mut() else {
            return Err(Error::NoTransaction);
        };
        t.lock_table(lt.table.as_bytes(), mode, wait)
            .map_err(translate_txn_err)?;
        Ok(0)
    }

    pub(super) fn lock_ddl_table(&mut self, table: &str) -> Result<()> {
        if !self.session.is_active() {
            return Ok(());
        }
        let Some(t) = self.session.txn_mut() else {
            return Ok(());
        };
        t.lock_metadata(
            table.as_bytes(),
            kv::LockMode::Exclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        t.lock_table(
            table.as_bytes(),
            kv::LockMode::Exclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        Ok(())
    }

    pub(super) fn lock_ddl_metadata(&mut self, name: &str) -> Result<()> {
        let Some(t) = self.session.txn_mut() else {
            return Ok(());
        };
        t.lock_metadata(
            name.as_bytes(),
            kv::LockMode::Exclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        Ok(())
    }

    pub(super) fn begin_table_write(&mut self, table: &str) -> Result<()> {
        let Some(t) = self.session.txn_mut() else {
            return Ok(());
        };
        t.lock_table(
            table.as_bytes(),
            kv::LockMode::IntentionExclusive,
            kv::LockWait::NoWait,
        )
        .map_err(translate_txn_err)?;
        Ok(())
    }
}
