//! TxnTracker state machine: active transactions, recent-write conflict
//! history, pending unique claims and lock-manager ownership.

use crate::batch::Batch;
use crate::errors::{Error, Result};
use crate::keys::SequenceNum;
use crate::locks::LockStats;

use super::super::{ActiveTxn, PendingUnique, TxnTracker};

impl TxnTracker {
    pub(in crate::db) fn next_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        id
    }

    pub(in crate::db) fn register(&mut self, id: u64, begin_seq: SequenceNum) {
        self.active.push(ActiveTxn { id, begin_seq });
    }

    /// Remove `id` from the active set and release every resource it owns.
    /// `last_seq` is the database's current sequence watermark, used to prune
    /// conflict history that no live snapshot can observe.
    pub(in crate::db) fn unregister(&mut self, id: u64, last_seq: SequenceNum) {
        if let Some(pos) = self.active.iter().position(|t| t.id == id) {
            self.active.remove(pos);
        }
        self.locks.release_all(id);
        self.pending_unique.retain(|_, p| p.owner != id);
        self.prune_recent_writes(last_seq);
    }

    pub(in crate::db) fn live(&self, id: u64) -> bool {
        self.active.iter().any(|t| t.id == id)
    }

    pub(in crate::db) fn prune_recent_writes(&mut self, last_seq: SequenceNum) {
        if self.recent_writes.is_empty() {
            return;
        }
        let mut floor = last_seq.wrapping_add(1);
        for t in self.active.iter() {
            if t.begin_seq < floor {
                floor = t.begin_seq;
            }
        }
        self.recent_writes.retain(|_, s| *s > floor);
    }

    pub(in crate::db) fn record_commit(&mut self, b: &Batch, base: SequenceNum) {
        if self.active.is_empty() {
            return;
        }
        for (i, op) in b.ops.iter().enumerate() {
            self.recent_writes
                .insert(op.key.clone(), base.wrapping_add(i as SequenceNum));
        }
        if !b.range_dels.is_empty() || !b.range_keys.is_empty() {
            self.last_range_seq = base.wrapping_add(b.len() as SequenceNum).wrapping_sub(1);
        }
    }

    pub(in crate::db) fn point_conflict(&self, key: &[u8], begin_seq: SequenceNum) -> bool {
        self.recent_writes.get(key).is_some_and(|s| *s > begin_seq)
    }

    pub(in crate::db) fn range_conflict(&self, begin_seq: SequenceNum) -> bool {
        self.last_range_seq > begin_seq
    }

    pub(in crate::db) fn prefix_conflict(&self, prefix: &[u8], begin_seq: SequenceNum) -> bool {
        self.recent_writes
            .iter()
            .any(|(k, s)| *s > begin_seq && k.starts_with(prefix))
    }

    pub(in crate::db) fn check_unique_pending(&self, prefix: &[u8], me: u64) -> Result<()> {
        let Some(pend) = self.pending_unique.get(prefix) else {
            return Ok(());
        };
        if pend.owner == me || !self.live(pend.owner) {
            return Ok(());
        }
        Err(Error::LockConflict)
    }

    pub(in crate::db) fn claim_unique(
        &mut self,
        prefix: &[u8],
        owner: u64,
        cursor: usize,
    ) -> Result<()> {
        self.check_unique_pending(prefix, owner)?;
        if self.pending_unique.contains_key(prefix) {
            return Ok(());
        }
        self.pending_unique
            .insert(prefix.to_vec(), PendingUnique { owner, cursor });
        Ok(())
    }

    pub(in crate::db) fn truncate_unique_pending(&mut self, owner: u64, cursor: usize) {
        self.pending_unique
            .retain(|_, p| !(p.owner == owner && p.cursor >= cursor));
    }

    pub(in crate::db) fn lock_stats(&self) -> LockStats {
        self.locks.stats()
    }
}
