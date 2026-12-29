//! Savepoints and pending UNIQUE-index claims for a transaction.

use crate::error::{map_kv_lock_error, Error, Result};

use super::{Savepoint, Txn};

impl Txn {
    fn find_savepoint(&self, name: &[u8]) -> Option<usize> {
        self.sps.iter().position(|sp| sp.name.as_slice() == name)
    }

    /// Create a named savepoint capturing the batch and overlay state.
    ///
    /// Returns [`Error::DuplicateSavepoint`] if `name` already exists.
    /// 对应 Go: `Txn.Savepoint`.
    pub fn savepoint(&mut self, name: &[u8]) -> Result<()> {
        self.check_active()?;
        if self.find_savepoint(name).is_some() {
            return Err(Error::DuplicateSavepoint);
        }
        self.sps.push(Savepoint {
            name: name.to_vec(),
            batch_len: self.ops.len(),
            mirror: self.mirror.clone(),
            unique_prefixes: self.unique_prefixes.clone(),
            unique_cursor: self.next_unique_cursor,
        });
        Ok(())
    }

    /// Roll both the buffered writes, the read-your-writes overlay and the
    /// unique-prefix dependency set back to the state captured by savepoint
    /// `name`. Also truncates pending unique claims registered at or after the
    /// savepoint's independent cursor. The savepoint itself is kept and may be
    /// rolled back to repeatedly.
    ///
    /// Returns [`Error::NoSuchSavepoint`] if `name` does not exist.
    /// 对应 Go: `Txn.RollbackTo`.
    pub fn rollback_to(&mut self, name: &[u8]) -> Result<()> {
        self.check_active()?;
        let idx = self.find_savepoint(name).ok_or(Error::NoSuchSavepoint)?;
        let sp = self.sps[idx].clone();
        // A Txn only buffers point ops, so Go's guard for range/log entries in
        // the batch (returning ErrInternal) is unreachable here.
        if self.ops.len() > sp.batch_len {
            self.ops.truncate(sp.batch_len);
        }
        // Claims registered after this savepoint carry cursors >= its cursor;
        // claims made earlier keep their smaller cursors even if `ops.len()`
        // happens to equal `batch_len` at savepoint creation.
        self.db.truncate_unique_pending(self.id, sp.unique_cursor);
        self.mirror = sp.mirror;
        self.unique_prefixes = sp.unique_prefixes;
        // Savepoints created after the target are no longer valid rollback
        // points once the transaction rewinds past them.
        self.sps.truncate(idx + 1);
        Ok(())
    }

    /// Destroy savepoint `name`.
    ///
    /// Returns [`Error::NoSuchSavepoint`] if `name` does not exist.
    /// 对应 Go: `Txn.ReleaseSavepoint`.
    pub fn release_savepoint(&mut self, name: &[u8]) -> Result<()> {
        self.check_active()?;
        let idx = self.find_savepoint(name).ok_or(Error::NoSuchSavepoint)?;
        self.sps.remove(idx);
        Ok(())
    }

    /// Claim a pending UNIQUE-index prefix for this transaction (fail-fast)
    /// and record the prefix as a commit-time dependency so a concurrent
    /// commit with the same unique value conflicts instead of duplicating it.
    /// Re-claiming the same prefix by the same owner succeeds; contention with
    /// another live owner returns [`Error::LockConflict`]; a reported unique
    /// conflict is kept as [`Error::Kv`]`(kv::Error::UniqueConflict)`.
    ///
    /// 对应 Go: `Txn.RegisterUnique`.
    pub fn register_unique(&mut self, prefix: &[u8]) -> Result<()> {
        self.check_active()?;
        let cursor = self.next_unique_cursor;
        let next = cursor.checked_add(1).ok_or(Error::Internal)?;
        match self.db.claim_unique(prefix, self.id, cursor) {
            Ok(()) => {
                self.next_unique_cursor = next;
                // The unique-value scan runs against this transaction's
                // snapshot. Record the prefix as a read dependency so a
                // concurrent commit inserting the same unique value after our
                // snapshot (and after the other claim was released) aborts our
                // commit instead of committing a duplicate index entry.
                self.unique_prefixes.insert(prefix.to_vec());
                Ok(())
            }
            Err(err) => Err(map_kv_lock_error(err)),
        }
    }
}
