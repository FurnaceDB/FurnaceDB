//! Transaction lock manager: modes, compatibility, FIFO wait queues and
//! deadlock detection.
//!
//! The lock manager is pure in-memory state owned by `DbInner`; `DB` provides
//! the owning mutex and `Condvar` used by blocking acquisitions. Lock lifetime
//! is transaction-scoped: all locks held by a transaction are released when it
//! commits, rolls back or is dropped.
//!
//! 对应 Go: 锁管理语义扩展（行锁/表锁/意向锁统一模型）；对应 Zig:
//! `src/kv/txn_lock.zig` 的设计扩展。

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

/// Lock modes with SQL-style compatibility semantics.
///
/// | mode | meaning |
/// |---|---|
/// | `Shared` (S) | read lock |
/// | `Update` (U) | read lock intending to upgrade to X |
/// | `Exclusive` (X) | write lock |
/// | `IntentionShared` (IS) | table-level intent to take S below |
/// | `IntentionExclusive` (IX) | table-level intent to take X below |
/// | `SharedIntentionExclusive` (SIX) | S + IX |
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LockMode {
    Shared,
    Update,
    Exclusive,
    IntentionShared,
    IntentionExclusive,
    SharedIntentionExclusive,
}

impl LockMode {
    /// True when two modes may be held by different live transactions.
    pub fn compatible(self, other: LockMode) -> bool {
        use LockMode::*;
        matches!(
            (self, other),
            (Shared, Shared)
                | (Shared, Update)
                | (Shared, IntentionShared)
                | (Update, Shared)
                | (Update, IntentionShared)
                | (IntentionShared, Shared)
                | (IntentionShared, Update)
                | (IntentionShared, IntentionShared)
                | (IntentionShared, IntentionExclusive)
                | (IntentionShared, SharedIntentionExclusive)
                | (IntentionExclusive, IntentionShared)
                | (IntentionExclusive, IntentionExclusive)
                | (SharedIntentionExclusive, IntentionShared)
        )
    }

    /// True when the two modes cannot coexist on the same resource.
    pub fn conflicts_with(self, other: LockMode) -> bool {
        !self.compatible(other)
    }

    /// Combine an already-held mode with a newly requested mode for the same
    /// owner. The result is the weakest mode that covers both requests.
    pub fn combine(self, other: LockMode) -> LockMode {
        fn parts(mode: LockMode) -> (bool, bool, bool, bool, bool) {
            // (IS, IX, S, U, X)
            match mode {
                LockMode::IntentionShared => (true, false, false, false, false),
                LockMode::IntentionExclusive => (false, true, false, false, false),
                LockMode::Shared => (true, false, true, false, false),
                LockMode::Update => (true, false, true, true, false),
                LockMode::SharedIntentionExclusive => (true, true, true, false, false),
                LockMode::Exclusive => (false, false, false, false, true),
            }
        }
        let (is_a, ix_a, s_a, u_a, x_a) = parts(self);
        let (is_b, ix_b, s_b, u_b, x_b) = parts(other);
        let (is, ix, s, u, x) = (
            is_a || is_b,
            ix_a || ix_b,
            s_a || s_b,
            u_a || u_b,
            x_a || x_b,
        );
        if x || (u && ix) {
            // No dedicated mode represents Update + IX; promote to Exclusive
            // rather than dropping IX (which would let covers() lie about
            // conflicts with other IX holders).
            LockMode::Exclusive
        } else if u {
            LockMode::Update
        } else if s && ix {
            LockMode::SharedIntentionExclusive
        } else if s {
            LockMode::Shared
        } else if ix {
            LockMode::IntentionExclusive
        } else if is {
            LockMode::IntentionShared
        } else {
            // Should be unreachable for non-empty combinations; keep a safe
            // fallback in case a future mode is added.
            LockMode::Shared
        }
    }

    /// True when holding `self` already satisfies a request for `wanted`.
    pub fn covers(self, wanted: LockMode) -> bool {
        self.combine(wanted) == self
    }
}

/// Resource hierarchy keys. Using explicit namespaces avoids collisions
/// between row keys, table names and catalog metadata.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum LockResource {
    Row(Vec<u8>),
    Table(Vec<u8>),
    TableRow {
        table: Vec<u8>,
        key: Vec<u8>,
    },
    /// Half-open key range `[start, end)` within one table; `end == None`
    /// means unbounded above. Used for gap/next-key/predicate locks.
    TableRange {
        table: Vec<u8>,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
    },
    Metadata(Vec<u8>),
}

/// Lexicographic upper bound for all keys starting with `prefix`: increment
/// the last non-0xFF byte. `None` means the prefix is unbounded (e.g. empty or
/// all 0xFF bytes).
pub fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut out = prefix.to_vec();
    while let Some(last) = out.pop() {
        if last != 0xFF {
            out.push(last + 1);
            return Some(out);
        }
    }
    None
}

impl LockResource {
    /// Row-resource key for a raw KV key (used by SQL row key / `FOR UPDATE`).
    pub fn row(key: impl Into<Vec<u8>>) -> Self {
        LockResource::Row(key.into())
    }

    /// Table-resource key for a table name.
    pub fn table(table: impl Into<Vec<u8>>) -> Self {
        LockResource::Table(table.into())
    }

    /// Table-scoped row-resource key (used by SQL DML/SELECT locking).
    pub fn table_row(table: impl Into<Vec<u8>>, key: impl Into<Vec<u8>>) -> Self {
        LockResource::TableRow {
            table: table.into(),
            key: key.into(),
        }
    }

    /// Half-open table-scoped key range `[start, end)`.
    pub fn table_range(
        table: impl Into<Vec<u8>>,
        start: impl Into<Vec<u8>>,
        end: Option<Vec<u8>>,
    ) -> Self {
        LockResource::TableRange {
            table: table.into(),
            start: start.into(),
            end,
        }
    }

    /// Prefix range for all keys starting with `prefix` in `table`.
    pub fn table_prefix(table: impl Into<Vec<u8>>, prefix: &[u8]) -> Self {
        LockResource::table_range(table, prefix, prefix_successor(prefix))
    }

    /// Catalog/metadata-resource key for a metadata object name.
    pub fn metadata(name: impl Into<Vec<u8>>) -> Self {
        LockResource::Metadata(name.into())
    }
}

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

#[derive(Clone, Debug)]
struct Waiter {
    txn: u64,
    mode: LockMode,
    _seq: u64,
}

#[derive(Clone, Debug, Default)]
struct ResourceState {
    holders: HashMap<u64, LockMode>,
    waiters: VecDeque<Waiter>,
}

/// In-memory lock table with strict-FIFO wait queues and wait-for graph.
#[derive(Clone, Debug, Default)]
pub struct LockManager {
    resources: HashMap<LockResource, ResourceState>,
    /// Per-transaction reverse index of held locks.
    grants: HashMap<u64, HashMap<LockResource, LockMode>>,
    /// Wait-for graph: waiting txn -> transactions that block it (holders or
    /// an earlier waiter in the FIFO queue).
    wait_for: HashMap<u64, Vec<u64>>,
    next_seq: u64,
    waits: u64,
    timeouts: u64,
    deadlocks: u64,
    upgrades: u64,
    conflict_rejects: u64,
}

impl LockManager {
    /// Create an empty lock manager.
    pub fn new() -> Self {
        Self::default()
    }

    /// Held mode for `txn` on `resource`, if any.
    pub fn held_mode(&self, txn: u64, resource: &LockResource) -> Option<LockMode> {
        self.grants.get(&txn).and_then(|m| m.get(resource).copied())
    }

    /// All `(resource, mode)` locks currently held by `txn`, sorted by
    /// resource for deterministic upgrade handling.
    pub fn held_resources(&self, txn: u64) -> Vec<(LockResource, LockMode)> {
        let mut out: Vec<(LockResource, LockMode)> = self
            .grants
            .get(&txn)
            .map(|m| m.iter().map(|(r, m)| (r.clone(), *m)).collect())
            .unwrap_or_default();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// True when another transaction holds an incompatible lock that
    /// conflicts with `wanted` on `resource`, including overlapping/containing
    /// TableRow and TableRange resources in the same table.
    pub fn conflicts_with_other(
        &self,
        resource: &LockResource,
        txn: u64,
        wanted: LockMode,
    ) -> bool {
        !self.conflicting_holders(txn, resource, wanted).is_empty()
    }

    fn conflicting_holders(&self, txn: u64, resource: &LockResource, mode: LockMode) -> Vec<u64> {
        let mut out: Vec<u64> = Vec::new();
        let push_state = |state: &ResourceState, out: &mut Vec<u64>| {
            for (holder, held) in state.holders.iter() {
                if *holder != txn && !mode.compatible(*held) {
                    out.push(*holder);
                }
            }
        };
        if let Some(state) = self.resources.get(resource) {
            push_state(state, &mut out);
        }
        match resource {
            LockResource::Row(key) => {
                // Raw row locks share identity with scoped rows/ranges on the
                // same key bytes across tables (conservative, raw has no table).
                for (res, state) in self.resources.iter() {
                    let touches = match res {
                        LockResource::TableRow { key: rk, .. } => rk == key,
                        LockResource::TableRange { start, end, .. } => {
                            range_contains(start, end, key)
                        }
                        _ => false,
                    };
                    if touches {
                        push_state(state, &mut out);
                    }
                }
            }
            LockResource::TableRow { table, key } => {
                if let Some(state) = self.resources.get(&LockResource::Row(key.clone())) {
                    push_state(state, &mut out);
                }
                for (res, state) in self.resources.iter() {
                    let LockResource::TableRange {
                        table: rt,
                        start,
                        end,
                    } = res
                    else {
                        continue;
                    };
                    if rt == table && range_contains(start, end, key) {
                        push_state(state, &mut out);
                    }
                }
            }
            LockResource::TableRange { table, start, end } => {
                for (res, state) in self.resources.iter() {
                    let other_touches = match res {
                        LockResource::Row(rk) => range_contains(start, end, rk),
                        LockResource::TableRow { table: rt, key } => {
                            rt == table && range_contains(start, end, key)
                        }
                        LockResource::TableRange {
                            table: rt,
                            start: rs,
                            end: re,
                        } => rt == table && ranges_overlap(start, end, rs, re),
                        _ => false,
                    };
                    if !other_touches {
                        continue;
                    }
                    push_state(state, &mut out);
                }
            }
            _ => {}
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Try to acquire `mode` immediately. Existing reservations/waiters ahead
    /// in the FIFO queue are respected for fairness.
    pub fn try_acquire(
        &mut self,
        txn: u64,
        resource: &LockResource,
        mode: LockMode,
    ) -> Result<(), LockError> {
        if let Some(held) = self.held_mode(txn, resource) {
            if held.covers(mode) {
                return Ok(());
            }
        }
        let holders_ok = self.conflicting_holders(txn, resource, mode).is_empty();
        let queue_busy = match self.resources.get(resource) {
            Some(state) => state.waiters.iter().any(|w| w.txn != txn),
            None => false,
        };
        if !holders_ok || queue_busy {
            self.conflict_rejects += 1;
            return Err(LockError::Conflict);
        }
        let removed_own_waiter = if let Some(state) = self.resources.get_mut(resource) {
            let before = state.waiters.len();
            state.waiters.retain(|w| w.txn != txn);
            state.waiters.len() != before
        } else {
            false
        };
        self.grant(txn, resource, mode);
        if removed_own_waiter {
            self.wait_for.remove(&txn);
            self.refresh_wait_for(resource);
        }
        Ok(())
    }

    /// Acquire `mode`, enqueueing the transaction if necessary and checking
    /// the wait-for graph for deadlocks when a new wait is created.
    pub fn begin_wait(&mut self, txn: u64, resource: &LockResource, mode: LockMode) -> LockPoll {
        if let Some(held) = self.held_mode(txn, resource) {
            if held.covers(mode) {
                return LockPoll::Acquired;
            }
        }
        let existing_pos = self
            .resources
            .get(resource)
            .and_then(|s| s.waiters.iter().position(|w| w.txn == txn));
        let holders_ok = self.conflicting_holders(txn, resource, mode).is_empty();
        let can_grant = match existing_pos {
            Some(pos) => pos == 0 && holders_ok,
            None => {
                self.resources
                    .get(resource)
                    .is_none_or(|s| s.waiters.is_empty())
                    && holders_ok
            }
        };
        if can_grant {
            if let Some(pos) = existing_pos {
                if let Some(state) = self.resources.get_mut(resource) {
                    state.waiters.remove(pos);
                }
            }
            self.wait_for.remove(&txn);
            self.grant(txn, resource, mode);
            self.refresh_wait_for(resource);
            return LockPoll::Acquired;
        }

        // A new waiter may create a cycle. Existing waiters are only woken to
        // retry; they already passed this check when enqueued.
        match existing_pos {
            None => {
                let blockers = self.blockers_for(resource, txn, mode, None);
                if self.would_cycle(txn, &blockers) {
                    self.deadlocks += 1;
                    return LockPoll::Deadlock;
                }
                let seq = self.next_seq;
                self.next_seq = self.next_seq.wrapping_add(1);
                self.resources
                    .entry(resource.clone())
                    .or_default()
                    .waiters
                    .push_back(Waiter {
                        txn,
                        mode,
                        _seq: seq,
                    });
                self.waits += 1;
            }
            Some(pos) => {
                // Upgrading an already-queued request can add incompatible
                // holders as blockers; re-check the wait-for graph before
                // changing the stored mode.
                let blockers = self.blockers_for(resource, txn, mode, Some(pos));
                if self.would_cycle(txn, &blockers) {
                    if let Some(state) = self.resources.get_mut(resource) {
                        state.waiters.retain(|w| w.txn != txn);
                    }
                    self.wait_for.remove(&txn);
                    self.deadlocks += 1;
                    self.wake_ready(resource);
                    self.refresh_wait_for(resource);
                    return LockPoll::Deadlock;
                }
                if let Some(state) = self.resources.get_mut(resource) {
                    if let Some(w) = state.waiters.get_mut(pos) {
                        w.mode = mode;
                    }
                }
            }
        }
        self.refresh_wait_for(resource);
        LockPoll::Waiting
    }

    /// Cancel a queued waiter (timeout, close, or caller abort). Returns true
    /// when a waiter was removed.
    pub fn cancel_wait(&mut self, txn: u64, resource: &LockResource) -> bool {
        let mut removed = false;
        if let Some(state) = self.resources.get_mut(resource) {
            let before = state.waiters.len();
            state.waiters.retain(|w| w.txn != txn);
            removed = state.waiters.len() != before;
        }
        self.wait_for.remove(&txn);
        if removed {
            self.wake_ready(resource);
            self.refresh_wait_for(resource);
        }
        removed
    }

    /// Record a waiter timeout for metrics (called after removing the waiter).
    pub fn note_timeout(&mut self) {
        self.timeouts += 1;
    }

    /// Release every lock held or awaited by `txn`. Returns true if anything
    /// was released or dequeued.
    pub fn release_all(&mut self, txn: u64) -> bool {
        let mut changed = false;
        let held_resources: Vec<LockResource> = self
            .grants
            .remove(&txn)
            .map(|m| m.into_keys().collect())
            .unwrap_or_default();
        for res in held_resources {
            if let Some(state) = self.resources.get_mut(&res) {
                if state.holders.remove(&txn).is_some() {
                    changed = true;
                }
            }
            if self.wake_ready(&res) {
                changed = true;
            }
            self.refresh_wait_for(&res);
        }
        // Cancellation also handles a txn that was waiting without holding
        // anything, and stale waiters on resources from a failed acquire.
        let mut affected: Vec<LockResource> = Vec::new();
        for (res, state) in self.resources.iter_mut() {
            let before = state.waiters.len();
            state.waiters.retain(|w| w.txn != txn);
            if state.waiters.len() != before {
                changed = true;
                affected.push(res.clone());
            }
        }
        self.wait_for.remove(&txn);
        for res in affected {
            self.wake_ready(&res);
            self.refresh_wait_for(&res);
        }
        self.resources
            .retain(|_, state| !state.holders.is_empty() || !state.waiters.is_empty());
        changed
    }

    /// Points-in-time lock table statistics.
    pub fn stats(&self) -> LockStats {
        LockStats {
            active_locks: self.grants.values().map(|m| m.len()).sum(),
            waiting_transactions: self.resources.values().map(|s| s.waiters.len()).sum(),
            waits: self.waits,
            timeouts: self.timeouts,
            deadlocks: self.deadlocks,
            upgrades: self.upgrades,
            conflict_rejects: self.conflict_rejects,
        }
    }

    /// Current wait-for edges for tests/diagnostics.
    pub fn wait_for_edges(&self) -> HashMap<u64, Vec<u64>> {
        self.wait_for.clone()
    }

    fn grant(&mut self, txn: u64, resource: &LockResource, mode: LockMode) {
        let old = self.held_mode(txn, resource);
        let combined = match old {
            Some(prev) => prev.combine(mode),
            None => mode,
        };
        if let Some(prev) = old {
            if prev != combined {
                self.upgrades += 1;
            }
        }
        self.resources
            .entry(resource.clone())
            .or_default()
            .holders
            .insert(txn, combined);
        self.grants
            .entry(txn)
            .or_default()
            .insert(resource.clone(), combined);
    }

    fn blockers_for(
        &self,
        resource: &LockResource,
        txn: u64,
        mode: LockMode,
        at_pos: Option<usize>,
    ) -> Vec<u64> {
        let mut blockers = self.conflicting_holders(txn, resource, mode);
        if let Some(state) = self.resources.get(resource) {
            let predecessor = match at_pos {
                Some(pos) => pos.checked_sub(1).and_then(|i| state.waiters.get(i)),
                None => state.waiters.back(),
            };
            if let Some(prev) = predecessor {
                if prev.txn != txn {
                    blockers.push(prev.txn);
                }
            }
        }
        blockers.sort_unstable();
        blockers.dedup();
        blockers
    }

    fn would_cycle(&self, start: u64, blockers: &[u64]) -> bool {
        let mut stack: Vec<u64> = blockers.to_vec();
        let mut seen: HashSet<u64> = HashSet::new();
        while let Some(current) = stack.pop() {
            if current == start {
                return true;
            }
            if !seen.insert(current) {
                continue;
            }
            if let Some(next) = self.wait_for.get(&current) {
                stack.extend(next.iter().copied());
            }
        }
        false
    }

    fn wake_ready(&mut self, resource: &LockResource) -> bool {
        let mut progressed = false;
        loop {
            let front = self
                .resources
                .get(resource)
                .and_then(|s| s.waiters.front().cloned());
            let Some(front) = front else {
                break;
            };
            let compatible = self
                .conflicting_holders(front.txn, resource, front.mode)
                .is_empty();
            if !compatible {
                break;
            }
            if let Some(state) = self.resources.get_mut(resource) {
                state.waiters.pop_front();
            }
            self.wait_for.remove(&front.txn);
            self.grant(front.txn, resource, front.mode);
            progressed = true;
        }
        if progressed {
            self.refresh_wait_for(resource);
        }
        progressed
    }

    fn refresh_wait_for(&mut self, resource: &LockResource) {
        let snapshot = self.resources.get(resource).cloned();
        let Some(state) = snapshot else {
            return;
        };
        for (pos, waiter) in state.waiters.iter().enumerate() {
            let blockers = self.blockers_for(resource, waiter.txn, waiter.mode, Some(pos));
            if blockers.is_empty() {
                self.wait_for.remove(&waiter.txn);
            } else {
                self.wait_for.insert(waiter.txn, blockers);
            }
        }
    }
}

fn range_contains(start: &[u8], end: &Option<Vec<u8>>, key: &[u8]) -> bool {
    key >= start && end.as_deref().is_none_or(|e| key < e)
}

fn ranges_overlap(
    a_start: &[u8],
    a_end: &Option<Vec<u8>>,
    b_start: &[u8],
    b_end: &Option<Vec<u8>>,
) -> bool {
    let a_before_b_end = b_end.as_deref().is_none_or(|be| a_start < be);
    let b_before_a_end = a_end.as_deref().is_none_or(|ae| b_start < ae);
    a_before_b_end && b_before_a_end
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_mode_compatibility_and_combination() {
        use LockMode::*;
        assert!(Shared.compatible(Shared));
        assert!(Shared.compatible(Update));
        assert!(!Shared.compatible(Exclusive));
        assert!(IntentionShared.compatible(IntentionExclusive));
        assert!(IntentionExclusive.compatible(IntentionExclusive));
        assert!(!IntentionExclusive.compatible(Shared));
        assert!(!SharedIntentionExclusive.compatible(IntentionExclusive));
        assert!(!Exclusive.compatible(IntentionShared));
        assert!(Exclusive.covers(Shared));
        assert!(Exclusive.covers(IntentionExclusive));
        assert!(Update.covers(Shared));
        assert!(!Update.covers(Exclusive));
        assert!(SharedIntentionExclusive.covers(Shared));
        assert!(SharedIntentionExclusive.covers(IntentionExclusive));
        assert_eq!(Shared.combine(IntentionExclusive), SharedIntentionExclusive);
        assert_eq!(
            IntentionShared.combine(IntentionExclusive),
            IntentionExclusive
        );
        assert_eq!(Shared.combine(Exclusive), Exclusive);
        assert_eq!(Update.combine(Shared), Update);
        // Update + IX cannot drop IX; promote conservatively to Exclusive.
        assert_eq!(Update.combine(IntentionExclusive), Exclusive);
        assert_eq!(IntentionExclusive.combine(Update), Exclusive);
        assert_eq!(SharedIntentionExclusive.combine(Update), Exclusive);
        assert!(!Update.covers(IntentionExclusive));
        assert!(!SharedIntentionExclusive.covers(Update));
        assert!(Update.covers(Shared));
        assert!(SharedIntentionExclusive.covers(IntentionExclusive));
    }

    #[test]
    fn lock_manager_shared_exclusive_and_upgrade() {
        let mut lm = LockManager::new();
        let row = LockResource::row(b"k");
        lm.try_acquire(1, &row, LockMode::Shared).unwrap();
        lm.try_acquire(2, &row, LockMode::Shared).unwrap();
        assert_eq!(
            lm.try_acquire(3, &row, LockMode::Exclusive),
            Err(LockError::Conflict)
        );
        assert_eq!(lm.held_mode(1, &row), Some(LockMode::Shared));
        // Upgrading while another S holder exists waits/fails.
        assert_eq!(
            lm.try_acquire(1, &row, LockMode::Exclusive),
            Err(LockError::Conflict)
        );
        assert!(lm.release_all(2));
        lm.try_acquire(1, &row, LockMode::Exclusive).unwrap();
        assert_eq!(lm.held_mode(1, &row), Some(LockMode::Exclusive));
        assert_eq!(lm.stats().active_locks, 1);
        assert_eq!(lm.stats().upgrades, 1);
        assert!(lm.release_all(1));
        assert_eq!(lm.stats().active_locks, 0);
    }

    #[test]
    fn lock_manager_wait_queue_and_deadlock_graph() {
        let mut lm = LockManager::new();
        let a = LockResource::row(b"a");
        let b = LockResource::row(b"b");
        lm.try_acquire(1, &a, LockMode::Exclusive).unwrap();
        lm.try_acquire(2, &b, LockMode::Exclusive).unwrap();
        assert_eq!(lm.begin_wait(2, &a, LockMode::Exclusive), LockPoll::Waiting);
        // T1 waiting for b (held by T2) would create T1 -> T2 -> T1.
        assert_eq!(
            lm.begin_wait(1, &b, LockMode::Exclusive),
            LockPoll::Deadlock
        );
        assert_eq!(lm.stats().deadlocks, 1);
        assert!(lm.release_all(1));
        assert_eq!(lm.held_mode(2, &a), Some(LockMode::Exclusive));
        assert_eq!(lm.held_mode(2, &b), Some(LockMode::Exclusive));
        assert_eq!(lm.stats().waiting_transactions, 0);
    }

    #[test]
    fn lock_manager_table_range_and_point_conflicts() {
        let mut lm = LockManager::new();
        let table = LockResource::table(b"t");
        let prefix = LockResource::table_prefix(b"t", b"p/");
        let row_in = LockResource::table_row(b"t", b"p/a");
        let row_out = LockResource::table_row(b"t", b"q/a");
        lm.try_acquire(1, &table, LockMode::IntentionShared)
            .unwrap();
        lm.try_acquire(1, &prefix, LockMode::Shared).unwrap();
        assert!(lm.conflicts_with_other(&row_in, 2, LockMode::Exclusive));
        assert!(!lm.conflicts_with_other(&row_out, 2, LockMode::Exclusive));
        assert!(lm.conflicts_with_other(
            &LockResource::table_range(b"t", b"p/sub/", Some(b"p/sub0".to_vec())),
            2,
            LockMode::Exclusive
        ));
        assert!(!lm.conflicts_with_other(
            &LockResource::table_range(b"t", b"r/", Some(b"s/".to_vec())),
            2,
            LockMode::Exclusive
        ));
        // Point X held first also conflicts with a later range S request.
        lm.try_acquire(2, &row_out, LockMode::Exclusive).unwrap();
        let range_all = LockResource::table_range(b"t", b"", None);
        assert_eq!(
            lm.try_acquire(3, &range_all, LockMode::Shared),
            Err(LockError::Conflict)
        );
        assert_eq!(prefix_successor(b"p/"), Some(b"p0".to_vec()));
        assert_eq!(prefix_successor(&[0xff, 0xff]), None);
    }

    #[test]
    fn lock_manager_cross_namespace_row_table_conflicts() {
        let mut lm = LockManager::new();
        let raw = LockResource::row(b"rk");
        let scoped = LockResource::table_row(b"t", b"rk");
        let range = LockResource::table_range(b"t", b"r", Some(b"s".to_vec()));
        let table = LockResource::table(b"t");
        // Scoped row X blocks raw row X/write check.
        lm.try_acquire(1, &scoped, LockMode::Exclusive).unwrap();
        assert_eq!(
            lm.try_acquire(2, &raw, LockMode::Exclusive),
            Err(LockError::Conflict)
        );
        assert_eq!(
            lm.try_acquire(2, &table, LockMode::IntentionExclusive),
            Ok(())
        );
        lm.release_all(1);
        // Raw row X blocks scoped row/range X.
        lm.try_acquire(1, &raw, LockMode::Exclusive).unwrap();
        assert_eq!(
            lm.try_acquire(2, &scoped, LockMode::Exclusive),
            Err(LockError::Conflict)
        );
        assert_eq!(
            lm.try_acquire(2, &range, LockMode::Exclusive),
            Err(LockError::Conflict)
        );
        lm.release_all(2);
        lm.release_all(1);
        // Range S blocks a raw row inside it, not outside.
        lm.try_acquire(1, &range, LockMode::Shared).unwrap();
        assert!(lm.conflicts_with_other(&raw, 2, LockMode::Exclusive));
        let outside = LockResource::row(b"x");
        assert!(!lm.conflicts_with_other(&outside, 2, LockMode::Exclusive));
        lm.release_all(1);
    }

    #[test]
    fn lock_manager_upgrade_wait_deadlock_and_try_acquire_clears_waiter() {
        let mut lm = LockManager::new();
        let a = LockResource::row(b"a");
        let b = LockResource::row(b"b");
        // Queue-induced cycle: t1 holds a; t2 holds b and waits on a; t3 waits
        // on b ahead of t1, so t1's S wait on b would close
        // t1 -> t3 -> t2 -> t1 and must fail as Deadlock instead of queueing.
        lm.try_acquire(1, &a, LockMode::Exclusive).unwrap();
        lm.try_acquire(2, &b, LockMode::Shared).unwrap();
        assert_eq!(lm.begin_wait(2, &a, LockMode::Shared), LockPoll::Waiting);
        assert_eq!(lm.begin_wait(3, &b, LockMode::Exclusive), LockPoll::Waiting);
        assert_eq!(lm.begin_wait(1, &b, LockMode::Shared), LockPoll::Deadlock);
        assert_eq!(lm.stats().deadlocks, 1);
        assert_eq!(lm.stats().waiting_transactions, 2);
        lm.release_all(1);
        lm.release_all(2);
        lm.release_all(3);

        // try_acquire for an already-queued txn clears its stale waiter.
        let r = LockResource::row(b"r");
        lm.try_acquire(1, &r, LockMode::Shared).unwrap();
        lm.try_acquire(2, &r, LockMode::Shared).unwrap();
        assert_eq!(lm.begin_wait(2, &r, LockMode::Exclusive), LockPoll::Waiting);
        assert_eq!(lm.stats().waiting_transactions, 1);
        assert_eq!(lm.try_acquire(2, &r, LockMode::Update), Ok(()));
        assert_eq!(lm.stats().waiting_transactions, 0);
        assert_eq!(lm.held_mode(2, &r), Some(LockMode::Update));
    }

    #[test]
    fn lock_manager_fifo_fairness_and_timeout_cleanup() {
        let mut lm = LockManager::new();
        let r = LockResource::row(b"r");
        lm.try_acquire(1, &r, LockMode::Exclusive).unwrap();
        assert_eq!(lm.begin_wait(2, &r, LockMode::Exclusive), LockPoll::Waiting);
        assert_eq!(lm.begin_wait(3, &r, LockMode::Shared), LockPoll::Waiting);
        assert!(lm.release_all(1));
        // T2 was first and gets X; T3 must wait behind it even though S
        // would be compatible with the initial state.
        assert_eq!(lm.held_mode(2, &r), Some(LockMode::Exclusive));
        assert_eq!(lm.held_mode(3, &r), None);
        assert!(lm.cancel_wait(3, &r));
        lm.note_timeout();
        assert!(lm.cancel_wait(2, &r) || lm.held_mode(2, &r).is_some());
        assert!(lm.release_all(2));
        assert_eq!(lm.stats().active_locks, 0);
        assert_eq!(lm.stats().waiting_transactions, 0);
        assert!(lm.stats().timeouts >= 1);
    }
}
