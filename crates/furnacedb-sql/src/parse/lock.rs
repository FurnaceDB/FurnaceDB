//! SQL lock-clause AST types and wait-policy translation.
//!
//! `SELECT ... FOR UPDATE/FOR SHARE`, `LOCK TABLE ... IN ... MODE` and their
//! wait policies (`NOWAIT`, `SKIP LOCKED`, `WAIT n`, `WAIT FOREVER`) live here;
//! execution mapping to KV lock resources is in `exec/lock.rs` and
//! `select/lock.rs`.

/// Row-lock strength requested by a `FOR UPDATE` / `FOR SHARE` clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectLockStrength {
    /// Exclusive write lock (`FOR UPDATE`).
    Update,
    /// Shared read lock (`FOR SHARE`).
    Share,
}

/// Wait policy attached to a `SELECT ... FOR ...` lock clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectLockWait {
    /// Default fail-fast behavior (`NOWAIT`).
    NoWait,
    /// Wait until the lock is granted (`WAIT FOREVER`).
    Forever,
    /// Wait up to the given number of milliseconds (`WAIT n`).
    TimeoutMillis(u64),
    /// Skip rows whose lock cannot be acquired immediately (`SKIP LOCKED`).
    SkipLocked,
}

/// Parsed `FOR UPDATE` / `FOR SHARE` row-lock clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectLock {
    pub strength: SelectLockStrength,
    pub wait: SelectLockWait,
}

/// Table-level lock strength for `LOCK TABLE ... IN ... MODE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableLockMode {
    Share,
    Exclusive,
}

/// Parsed `LOCK TABLE name IN {SHARE|EXCLUSIVE} MODE [wait]` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockTable {
    pub table: String,
    pub mode: TableLockMode,
    pub wait: SelectLockWait,
}

/// Convert an AST wait policy into the KV lock manager wait policy.
pub(crate) fn kv_lock_wait(wait: SelectLockWait) -> furnacedb_kv::LockWait {
    match wait {
        SelectLockWait::NoWait | SelectLockWait::SkipLocked => furnacedb_kv::LockWait::NoWait,
        SelectLockWait::Forever => furnacedb_kv::LockWait::Forever,
        SelectLockWait::TimeoutMillis(ms) => {
            furnacedb_kv::LockWait::Timeout(std::time::Duration::from_millis(ms))
        }
    }
}
