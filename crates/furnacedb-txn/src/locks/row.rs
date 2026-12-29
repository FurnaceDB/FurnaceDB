//! Row-level lock facade.

use furnacedb_kv as kv;

use crate::error::{map_kv_lock_error, Result};
use crate::Txn;

impl Txn {
    /// Acquire a row lock with an explicit mode and wait policy.
    ///
    /// `NoWait` fails immediately with [`crate::Error::LockConflict`]; `Timeout`
    /// returns [`crate::Error::LockTimeout`] after the deadline; `Forever` blocks
    /// until granted, cancelled, closed, or a deadlock cycle is detected
    /// ([`crate::Error::Deadlock`]).
    pub fn lock_mode(&mut self, key: &[u8], mode: kv::LockMode, wait: kv::LockWait) -> Result<()> {
        self.check_active()?;
        self.db
            .acquire_lock(key, self.id, mode, wait)
            .map_err(map_kv_lock_error)
    }

    /// Acquire an exclusive row lock (fail-fast NOWAIT). Returns
    /// [`crate::Error::LockConflict`] when another live transaction holds an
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
}
