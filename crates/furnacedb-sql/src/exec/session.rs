//! Per-session transaction state for [`crate::SQL`].
//!
//! One [`TxnSession`] owns the active transaction, the first-error poison
//! marker and the strict-serializable read-tracking flag. Keeping these three
//! pieces together makes begin/commit/rollback/close the only places that can
//! transition session state, so a failed statement cannot leave a stale
//! `serializable` flag or a half-cleared poison error behind.

use furnacedb_kv as kv;
use furnacedb_txn as txn;

use crate::error::{translate_txn_err, Error, Result};

pub(super) struct TxnSession {
    txn: Option<txn::Txn>,
    poison: Option<Error>,
    serializable: bool,
}

impl TxnSession {
    pub(super) fn new() -> TxnSession {
        TxnSession {
            txn: None,
            poison: None,
            serializable: false,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.txn.is_some()
    }

    pub(super) fn txn(&self) -> Option<&txn::Txn> {
        self.txn.as_ref()
    }

    pub(super) fn txn_mut(&mut self) -> Option<&mut txn::Txn> {
        self.txn.as_mut()
    }

    pub(super) fn poison_error(&self) -> Option<Error> {
        self.poison.clone()
    }

    pub(super) fn begin(&mut self, db: &kv::DB, serializable: bool) -> Result<()> {
        if self.txn.is_some() {
            return Err(Error::AlreadyInTransaction);
        }
        let t = txn::Txn::begin(db).map_err(translate_txn_err)?;
        self.txn = Some(t);
        self.serializable = serializable;
        Ok(())
    }

    /// Commit the active transaction. A poisoned transaction is rolled back
    /// and reports the first root cause instead of committing partial work.
    pub(super) fn commit(&mut self) -> Result<()> {
        if self.txn.is_none() {
            return Err(Error::NoTransaction);
        }
        if let Some(e) = self.poison.take() {
            if let Some(t) = self.txn.take() {
                t.rollback();
            }
            self.serializable = false;
            return Err(e);
        }
        let t = self.txn.take().ok_or(Error::NoTransaction)?;
        self.serializable = false;
        t.commit().map_err(translate_txn_err)
    }

    pub(super) fn rollback(&mut self) -> Result<()> {
        let Some(t) = self.txn.take() else {
            return Err(Error::NoTransaction);
        };
        self.poison = None;
        self.serializable = false;
        t.rollback();
        Ok(())
    }

    pub(super) fn close(&mut self) {
        if let Some(t) = self.txn.take() {
            t.rollback();
        }
        self.poison = None;
        self.serializable = false;
    }

    pub(super) fn poison(&mut self, err: Error) {
        if self.txn.is_some() && self.poison.is_none() {
            self.poison = Some(err);
        }
    }

    pub(super) fn savepoint(&mut self, name: &str) -> Result<()> {
        let Some(t) = self.txn.as_mut() else {
            return Err(Error::NoTransaction);
        };
        t.savepoint(name.as_bytes()).map_err(translate_txn_err)
    }

    /// Rolling back to a savepoint also heals the poison marker because the
    /// failing statement's partial writes have been discarded.
    pub(super) fn rollback_to(&mut self, name: &str) -> Result<()> {
        let Some(t) = self.txn.as_mut() else {
            return Err(Error::NoTransaction);
        };
        t.rollback_to(name.as_bytes()).map_err(translate_txn_err)?;
        self.poison = None;
        Ok(())
    }

    pub(super) fn release_savepoint(&mut self, name: &str) -> Result<()> {
        let Some(t) = self.txn.as_mut() else {
            return Err(Error::NoTransaction);
        };
        t.release_savepoint(name.as_bytes())
            .map_err(translate_txn_err)
    }

    pub(super) fn note_read_key(&mut self, key: &[u8]) -> Result<()> {
        if self.serializable {
            if let Some(t) = self.txn.as_mut() {
                t.note_read_key(key).map_err(translate_txn_err)?;
            }
        }
        Ok(())
    }

    pub(super) fn note_read_prefix(&mut self, prefix: &[u8]) -> Result<()> {
        if self.serializable {
            if let Some(t) = self.txn.as_mut() {
                t.note_read_prefix(prefix).map_err(translate_txn_err)?;
            }
        }
        Ok(())
    }
}
