//! Wait policy, polling result and lock statistics.

use std::time::Duration;

/// Wait policy for acquiring a lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum LockWait {
    /// Fail immediately with `LockConflict` if the lock cannot be granted.
    #[default]
    NoWait,
    /// Wait up to the duration, then fail with `LockTimeout`.
    Timeout(Duration),
    /// Wait until granted, cancelled, deadlocked or the database closes.
    Forever,
}

/// Result of a non-blocking lock attempt or deadlock check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockError {
    /// Another live transaction holds an incompatible lock.
    Conflict,
    /// Waiting would create a cycle in the wait-for graph.
    Deadlock,
}

/// Result of polling/deferring a waiting request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockPoll {
    /// The lock is granted (or already held in a covering mode).
    Acquired,
    /// The request was queued and the caller should wait on the Condvar.
    Waiting,
    /// Granting this request would create a deadlock.
    Deadlock,
}

/// Snapshot of lock manager gauges and counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LockStats {
    pub active_locks: usize,
    pub waiting_transactions: usize,
    pub waits: u64,
    pub timeouts: u64,
    pub deadlocks: u64,
    pub upgrades: u64,
    pub conflict_rejects: u64,
}
