//! Raft node snapshot.

use super::*;

impl Node {
    /// Snapshot the applied prefix once it outgrows the threshold.
    pub(super) fn maybe_snapshot(&mut self) -> Result<()> {
        let threshold = self.config.snapshot_threshold;
        if threshold == 0 {
            return Ok(());
        }
        let span = self.log.last_index().saturating_sub(self.log.base_index);
        let threshold = u64::try_from(threshold).map_err(|_| Error::Overflow)?;
        if span < threshold {
            return Ok(());
        }
        if self.applied_index <= self.log.base_index {
            return Ok(());
        }
        let data = self.sm.take_snapshot()?;
        let term_at = if self.applied_index == self.log.base_index {
            self.log.base_term
        } else if let Some(e) = self.log.get(self.applied_index) {
            e.term
        } else {
            return Ok(()); // compacted concurrently; retry later
        };
        let snap = Snapshot {
            last_index: self.applied_index,
            last_term: term_at,
            data,
            voters: self.voters(),
            voters_index: self.voters_index,
        };
        save_snapshot(self.store.as_ref(), &snap)?;
        let old_base = self.log.base_index;
        self.log.compact(self.applied_index, term_at)?;
        let from = old_base.checked_add(1).ok_or(Error::Overflow)?;
        delete_log_range(self.store.as_ref(), from, self.applied_index)?;
        Ok(())
    }
}
