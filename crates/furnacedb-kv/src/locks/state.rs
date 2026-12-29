//! Per-resource holder/wait-queue state.

use std::collections::{HashMap, VecDeque};

use super::mode::LockMode;

#[derive(Clone, Debug)]
pub(super) struct Waiter {
    pub(super) txn: u64,
    pub(super) mode: LockMode,
}

#[derive(Clone, Debug, Default)]
pub(super) struct ResourceState {
    pub(super) holders: HashMap<u64, LockMode>,
    pub(super) waiters: VecDeque<Waiter>,
}
