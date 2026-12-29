//! Cross-resource conflict resolution: raw/scoped rows, table ranges, table
//! hierarchy and FIFO predecessors.
//!
//! The lock manager is the single source of truth for compatibility. These
//! helpers walk the resource table and answer two questions without mutating
//! anything: which other transactions block a request, and whether a wait
//! would close a cycle through those blockers.

use std::collections::HashMap;

use super::mode::LockMode;
use super::resource::{range_contains, ranges_overlap, required_table_intent, LockResource};
use super::state::ResourceState;

fn push_state(state: &ResourceState, txn: u64, mode: LockMode, out: &mut Vec<u64>) {
    for (holder, held) in state.holders.iter() {
        if *holder != txn && !mode.compatible(*held) {
            out.push(*holder);
        }
    }
}

fn push_table_intent_state(
    state: &ResourceState,
    txn: u64,
    required_intent: LockMode,
    out: &mut Vec<u64>,
) {
    for (holder, held) in state.holders.iter() {
        if *holder != txn && !held.compatible(required_intent) {
            out.push(*holder);
        }
    }
}

fn push_table_children(
    resources: &HashMap<LockResource, ResourceState>,
    table_name: &[u8],
    requested: LockMode,
    txn: u64,
    out: &mut Vec<u64>,
) {
    for (res, state) in resources.iter() {
        let child = match res {
            LockResource::TableRow { table, .. } => table.as_slice() == table_name,
            LockResource::TableRange { table, .. } => table.as_slice() == table_name,
            _ => false,
        };
        if !child {
            continue;
        }
        for (holder, held) in state.holders.iter() {
            if *holder != txn && !requested.compatible(required_table_intent(*held)) {
                out.push(*holder);
            }
        }
    }
}

/// Other transactions holding (or hierarchically covering) locks that
/// conflict with `mode` on `resource`.
pub(super) fn conflicting_holders(
    resources: &HashMap<LockResource, ResourceState>,
    txn: u64,
    resource: &LockResource,
    mode: LockMode,
) -> Vec<u64> {
    if let LockResource::TableRange {
        start,
        end: Some(end),
        ..
    } = resource
    {
        if start >= end {
            // Half-open empty/inverted ranges contain no keys.
            return Vec::new();
        }
    }
    let mut out: Vec<u64> = Vec::new();
    if let Some(state) = resources.get(resource) {
        push_state(state, txn, mode, &mut out);
    }
    match resource {
        LockResource::Row(key) => {
            // Raw row locks share identity with scoped rows/ranges on the same
            // key bytes across tables (conservative: raw has no table context).
            for (res, state) in resources.iter() {
                let touches = match res {
                    LockResource::TableRow { key: rk, .. } => rk == key,
                    LockResource::TableRange { start, end, .. } => range_contains(start, end, key),
                    _ => false,
                };
                if touches {
                    push_state(state, txn, mode, &mut out);
                }
            }
        }
        LockResource::TableRow { table, key } => {
            if let Some(state) = resources.get(&LockResource::Row(key.clone())) {
                push_state(state, txn, mode, &mut out);
            }
            let required = required_table_intent(mode);
            if let Some(state) = resources.get(&LockResource::Table(table.clone())) {
                push_table_intent_state(state, txn, required, &mut out);
            }
            for (res, state) in resources.iter() {
                let LockResource::TableRange {
                    table: rt,
                    start,
                    end,
                } = res
                else {
                    continue;
                };
                if rt == table && range_contains(start, end, key) {
                    push_state(state, txn, mode, &mut out);
                }
            }
        }
        LockResource::TableRange { table, start, end } => {
            let required = required_table_intent(mode);
            if let Some(state) = resources.get(&LockResource::Table(table.clone())) {
                push_table_intent_state(state, txn, required, &mut out);
            }
            for (res, state) in resources.iter() {
                if res == resource {
                    continue; // exact resource already checked above
                }
                let touches = match res {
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
                if touches {
                    push_state(state, txn, mode, &mut out);
                }
            }
        }
        LockResource::Table(table) => {
            push_table_children(resources, table, mode, txn, &mut out);
        }
        LockResource::Metadata(_) => {}
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// Blockers for a new waiter: conflicting holders plus the FIFO predecessor
/// waiter (the only waiter that can legally run before this request).
pub(super) fn blockers_for(
    resources: &HashMap<LockResource, ResourceState>,
    resource: &LockResource,
    txn: u64,
    mode: LockMode,
    at_pos: Option<usize>,
) -> Vec<u64> {
    let mut blockers = conflicting_holders(resources, txn, resource, mode);
    if let Some(state) = resources.get(resource) {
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
