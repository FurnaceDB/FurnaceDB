//! SELECT locking policy: validation, range/gap lock and per-row lock calls.
//!
//! Projection calls this module so expression evaluation never manipulates
//! lock resources directly.

use furnacedb_txn as txn;

use crate::error::{translate_txn_err, Error, Result};
use crate::exec::SQL;
use crate::parse::{Select, SelectLock, SelectLockStrength, SelectLockWait};
use crate::scope::Scope;
use crate::value::row_key;

use super::model::BoundTable;

/// Resolved row-lock target for the single-table non-aggregate SELECT path.
#[derive(Clone)]
pub(super) struct LockTarget {
    pub(super) table: String,
    pub(super) pk: i32,
    pub(super) spec: SelectLock,
    pub(super) range_prefix: Option<Vec<u8>>,
}

impl SQL {
    /// Validate a `FOR UPDATE/FOR SHARE` clause and build its lock target.
    pub(super) fn resolve_select_lock(
        &self,
        sel: &Select,
        tables: &[BoundTable],
        need_agg: bool,
    ) -> Result<Option<LockTarget>> {
        let spec = sel.lock.or_else(|| {
            sel.for_update.then_some(SelectLock {
                strength: SelectLockStrength::Update,
                wait: SelectLockWait::NoWait,
            })
        });
        let Some(spec) = spec else {
            return Ok(None);
        };
        if !self.in_transaction() {
            return Err(Error::NoTransaction);
        }
        if sel.distinct {
            return Err(Error::ForUpdateUnsupported);
        }
        if tables.len() != 1 {
            return Err(Error::ForUpdateUnsupported);
        }
        if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
            return Err(Error::ForUpdateUnsupported);
        }
        let bt = &tables[0];
        let Some(schema) = &bt.schema else {
            return Err(Error::ForUpdateUnsupported);
        };
        if need_agg {
            return Err(Error::ForUpdateUnsupported);
        }
        Ok(Some(LockTarget {
            table: schema.name.clone(),
            pk: schema.pk_index,
            spec,
            range_prefix: bt.lock_range.clone(),
        }))
    }

    /// Acquire the index-prefix range lock, returning true when `SKIP LOCKED`
    /// says the entire statement should yield no rows.
    pub(super) fn acquire_range_lock(&mut self, lock: Option<&LockTarget>) -> Result<bool> {
        let Some(lock) = lock else {
            return Ok(false);
        };
        let Some(pfx) = &lock.range_prefix else {
            return Ok(false);
        };
        let wait = crate::parse::kv_lock_wait(lock.spec.wait);
        let Some(t) = self.txn_mut() else {
            return Err(Error::Corruption);
        };
        match t.lock_table_prefix(
            lock.table.as_bytes(),
            pfx,
            furnacedb_kv::LockMode::Shared,
            wait,
        ) {
            Ok(()) => Ok(false),
            Err(txn::Error::LockConflict) if lock.spec.wait == SelectLockWait::SkipLocked => {
                Ok(true)
            }
            Err(err) => Err(translate_txn_err(err)),
        }
    }

    /// Acquire the per-row lock, returning true when `SKIP LOCKED` omits it.
    pub(super) fn acquire_row_lock(&mut self, lock: &LockTarget, scope: &Scope) -> Result<bool> {
        if lock.pk < 0 || lock.pk as usize >= scope.bindings.len() {
            return Err(Error::Corruption);
        }
        let key = row_key(&lock.table, &scope.bindings[lock.pk as usize].val)?;
        let mode = match lock.spec.strength {
            SelectLockStrength::Update => furnacedb_kv::LockMode::Exclusive,
            SelectLockStrength::Share => furnacedb_kv::LockMode::Shared,
        };
        let wait = crate::parse::kv_lock_wait(lock.spec.wait);
        let Some(t) = self.txn_mut() else {
            return Err(Error::Corruption);
        };
        match t.lock_table_row(lock.table.as_bytes(), &key, mode, wait) {
            Ok(()) => Ok(false),
            Err(txn::Error::LockConflict) if lock.spec.wait == SelectLockWait::SkipLocked => {
                Ok(true)
            }
            Err(err) => Err(translate_txn_err(err)),
        }
    }
}
