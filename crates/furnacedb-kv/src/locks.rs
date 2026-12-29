//! Transaction lock manager: modes, compatibility, FIFO wait queues and
//! deadlock detection.
//!
//! The lock manager is pure in-memory state owned by `DbInner`; `DB` provides
//! the owning mutex and `Condvar` used by blocking acquisitions. Lock lifetime
//! is transaction-scoped: all locks held by a transaction are released when it
//! commits, rolls back or is dropped.
//!
//! # Layering
//!
//! The public surface stays here as re-exports; behavior is split by
//! responsibility under `locks/`:
//! - `mode.rs`: `LockMode` compatibility matrix and combination rules;
//! - `resource.rs`: `LockResource` namespaces, prefix/range helpers;
//! - `policy.rs`: wait policy, poll/error results and statistics;
//! - `state.rs`: per-resource holder map and FIFO waiter queue;
//! - `conflict.rs`: point/range/table-hierarchy conflict resolution and blockers;
//! - `manager.rs`: grants, wait queues, wakeups, wait-for graph and release;
//! - `tests.rs`: compatibility, conflict, FIFO, timeout and deadlock tests.
//!
//! 对应 Go: 锁管理语义扩展（行锁/表锁/意向锁统一模型）；对应 Zig:
//! `src/kv/txn_lock.zig` 的设计扩展。

mod conflict;
mod manager;
mod mode;
mod policy;
mod resource;
mod state;
#[cfg(test)]
mod tests;

pub use manager::LockManager;
pub use mode::LockMode;
pub use policy::{LockError, LockPoll, LockStats, LockWait};
pub use resource::{prefix_successor, LockResource};
