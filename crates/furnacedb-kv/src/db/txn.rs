//! Transaction coordination: active transaction registry, lock manager,
//! unique-index claims and atomic commit validation.
//!
//! [`TxnTracker`] is the single owner of all transaction-scoped bookkeeping
//! inside `DbInner`; the `DB` facade methods live in focused sibling modules:
//!
//! - `tracker`: active set, recent-write conflict history, pending unique
//!   claims and lock manager ownership/stats;
//! - `commit`: conflict validation followed by atomic batch apply;
//! - `lifecycle`: transaction ids/registration and pending-unique facade;
//! - `locks`: lock queries and explicit acquisition facade;
//! - `wait`: `Condvar` wait loop, deadlines and timeout/grant race handling;
//! - `tests`: lock-wait helpers and concurrency regressions.

use std::collections::HashMap;

use crate::keys::SequenceNum;
use crate::locks::LockManager;

use super::{ActiveTxn, PendingUnique};

mod commit;
mod lifecycle;
mod locks;
mod tracker;
mod wait;

#[cfg(test)]
mod tests;

/// Transaction-scoped state protected by the database mutex.
pub(super) struct TxnTracker {
    recent_writes: HashMap<Vec<u8>, SequenceNum>,
    active: Vec<ActiveTxn>,
    next_id: u64,
    locks: LockManager,
    pending_unique: HashMap<Vec<u8>, PendingUnique>,
    last_range_seq: SequenceNum,
}

impl Default for TxnTracker {
    fn default() -> Self {
        TxnTracker {
            recent_writes: HashMap::new(),
            active: Vec::new(),
            next_id: 1,
            locks: LockManager::new(),
            pending_unique: HashMap::new(),
            last_range_seq: 0,
        }
    }
}

impl TxnTracker {
    pub(in crate::db) fn new() -> Self {
        TxnTracker::default()
    }
}
