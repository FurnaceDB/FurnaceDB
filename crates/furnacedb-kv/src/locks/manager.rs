use std::collections::{HashMap, HashSet};

use super::conflict::{blockers_for, conflicting_holders};
use super::mode::LockMode;
use super::policy::{LockError, LockPoll, LockStats};
use super::resource::LockResource;
use super::state::{ResourceState, Waiter};

/// In-memory lock table with strict-FIFO wait queues and wait-for graph.
#[derive(Clone, Debug, Default)]
pub struct LockManager {
    resources: HashMap<LockResource, ResourceState>,
    /// Per-transaction reverse index of held locks.
    grants: HashMap<u64, HashMap<LockResource, LockMode>>,
    /// Wait-for graph: waiting txn -> transactions that block it (holders or
    /// an earlier waiter in the FIFO queue).
    wait_for: HashMap<u64, Vec<u64>>,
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
    /// TableRow and TableRange resources, raw rows, and the table hierarchy.
    pub fn conflicts_with_other(
        &self,
        resource: &LockResource,
        txn: u64,
        wanted: LockMode,
    ) -> bool {
        !conflicting_holders(&self.resources, txn, resource, wanted).is_empty()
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
        let holders_ok = conflicting_holders(&self.resources, txn, resource, mode).is_empty();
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
        let holders_ok = conflicting_holders(&self.resources, txn, resource, mode).is_empty();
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
                let blockers = blockers_for(&self.resources, resource, txn, mode, None);
                if self.would_cycle(txn, &blockers) {
                    self.deadlocks += 1;
                    return LockPoll::Deadlock;
                }
                self.resources
                    .entry(resource.clone())
                    .or_default()
                    .waiters
                    .push_back(Waiter { txn, mode });
                self.waits += 1;
            }
            Some(pos) => {
                // Upgrading an already-queued request can add incompatible
                // holders as blockers; re-check the wait-for graph before
                // changing the stored mode.
                let blockers = blockers_for(&self.resources, resource, txn, mode, Some(pos));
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
        let removed = if let Some(state) = self.resources.get_mut(resource) {
            let before = state.waiters.len();
            state.waiters.retain(|w| w.txn != txn);
            state.waiters.len() != before
        } else {
            false
        };
        if !removed {
            // The waiter may have been granted or belong to another resource;
            // never erase unrelated wait-for edges for this transaction.
            return false;
        }
        self.wait_for.remove(&txn);
        self.wake_ready(resource);
        self.refresh_wait_for(resource);
        true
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
            let mut removed_own_waiter = false;
            if let Some(state) = self.resources.get_mut(&res) {
                if state.holders.remove(&txn).is_some() {
                    changed = true;
                }
                // Drop any own queued request on this resource before waking
                // waiters, so this release can never re-grant a stale waiter.
                let before = state.waiters.len();
                state.waiters.retain(|w| w.txn != txn);
                if state.waiters.len() != before {
                    changed = true;
                    removed_own_waiter = true;
                }
            }
            if removed_own_waiter {
                self.wait_for.remove(&txn);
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
            let compatible =
                conflicting_holders(&self.resources, front.txn, resource, front.mode).is_empty();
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
            let blockers = blockers_for(
                &self.resources,
                resource,
                waiter.txn,
                waiter.mode,
                Some(pos),
            );
            if blockers.is_empty() {
                self.wait_for.remove(&waiter.txn);
            } else {
                self.wait_for.insert(waiter.txn, blockers);
            }
        }
    }
}
