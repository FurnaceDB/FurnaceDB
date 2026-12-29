//! In-memory replicated Raft log with snapshot base.
//!
//! 对应 Zig: src/raft/raft_log.zig
//! 对应 Go: raft/raft_log.go

use crate::types::{Entry, Error, Index, Result, Term};

/// Exact suffix mutation performed by [`RaftLog::splice`] so persistence can
/// rewrite overwritten entries as well as appended ones.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpliceChange {
    /// Whether the log actually changed.
    pub changed: bool,
    /// First index whose entry was replaced/truncated.
    pub cut_at: Index,
    /// Log last index before the splice.
    pub old_last: Index,
    /// Log last index after the splice.
    pub new_last: Index,
}

/// In-memory replicated log with snapshot base.
///
/// Entries are 1-based and contiguous from `base_index + 1`; base fields
/// track the compacted snapshot prefix. Invariants: contiguous, non-decreasing
/// terms, and committed entries are never truncated or replaced.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RaftLog {
    /// Contiguous entries starting at `base_index + 1` (`entries[0].index ==
    /// base_index + 1` when non-empty).
    pub entries: Vec<Entry>,
    /// Last compacted index (0 = none).
    pub base_index: Index,
    /// Term of `base_index` (0 = none).
    pub base_term: Term,
    /// Highest committed index.
    pub commit_index: Index,
}

impl RaftLog {
    /// Return an empty log (identical to `RaftLog::default()`).
    pub fn new() -> Self {
        RaftLog::default()
    }

    /// Index of the last entry, or `base_index` when empty.
    pub fn last_index(&self) -> Index {
        match self.entries.last() {
            Some(e) => e.index,
            None => self.base_index,
        }
    }

    /// Term of the last entry, or `base_term` when empty.
    pub fn last_term(&self) -> Term {
        match self.entries.last() {
            Some(e) => e.term,
            None => self.base_term,
        }
    }

    /// Report whether `index`/`term` match a stored entry. Index 0 always
    /// matches; the compacted base matches its recorded term.
    pub fn has(&self, index: Index, term: Term) -> bool {
        if index == 0 {
            return true;
        }
        if index == self.base_index {
            return term == self.base_term;
        }
        match self.get(index) {
            Some(e) => e.term == term,
            None => false,
        }
    }

    /// Return the entry at `index`, or `None` (including the compacted-away
    /// prefix and out-of-range indices).
    pub fn get(&self, index: Index) -> Option<&Entry> {
        if index <= self.base_index {
            return None;
        }
        let pos = index - self.base_index - 1;
        let pos = usize::try_from(pos).ok()?;
        self.entries.get(pos)
    }

    /// Append one entry at the current term and return its index.
    ///
    /// `command == None` appends the leader-election noop;
    /// `Some(Vec::new())` appends a present-but-empty command.
    pub fn append(&mut self, term: Term, command: Option<Vec<u8>>) -> Result<Index> {
        if term == 0 || term < self.last_term() {
            return Err(Error::Corruption);
        }
        let idx = self.last_index().checked_add(1).ok_or(Error::Overflow)?;
        self.entries.push(Entry {
            index: idx,
            term,
            command,
            conf: None,
        });
        Ok(idx)
    }

    /// Append a membership-change entry at the current term.
    pub fn append_conf(&mut self, term: Term, conf: crate::types::ConfChange) -> Result<Index> {
        if term == 0 || term < self.last_term() {
            return Err(Error::Corruption);
        }
        let idx = self.last_index().checked_add(1).ok_or(Error::Overflow)?;
        self.entries.push(Entry {
            index: idx,
            term,
            command: None,
            conf: Some(conf),
        });
        Ok(idx)
    }

    /// Advance the commit index (never regresses; the entry must exist).
    pub fn commit(&mut self, index: Index) -> Result<()> {
        if index == 0 {
            return Err(Error::Corruption);
        }
        if self.get(index).is_none() && index != self.base_index {
            return Err(Error::Corruption);
        }
        if index > self.commit_index {
            self.commit_index = index;
        }
        Ok(())
    }

    /// Merge leader entries starting at `first_index`: skip the identical
    /// prefix, then overwrite and truncate the tail. Committed entries are
    /// never replaced and the returned change tracks the rewritten suffix.
    pub fn splice(&mut self, first_index: Index, new_entries: &[Entry]) -> Result<SpliceChange> {
        if new_entries.is_empty() {
            return Ok(SpliceChange::default());
        }
        if first_index < 1 {
            return Err(Error::Corruption);
        }
        if first_index <= self.base_index {
            return Err(Error::Corruption);
        }
        let last_plus_one = self.last_index().checked_add(1).ok_or(Error::Overflow)?;
        if first_index > last_plus_one {
            return Err(Error::Corruption);
        }
        // Validate the incoming range before touching the log so malformed
        // wire input cannot leave a partial mutation behind.
        for (i, e) in new_entries.iter().enumerate() {
            let expected = first_index.checked_add(i as Index).ok_or(Error::Overflow)?;
            if e.index != expected || e.term == 0 {
                return Err(Error::Corruption);
            }
            e.validate()?;
            if let Some(conf) = &e.conf {
                conf.validate()?;
            }
        }
        // Skip entries identical to what we already store.
        let mut start = 0usize;
        while start < new_entries.len() {
            let idx = first_index
                .checked_add(start as Index)
                .ok_or(Error::Overflow)?;
            let incoming = &new_entries[start];
            let Some(existing) = self.get(idx) else {
                break;
            };
            if existing.term != incoming.term {
                break;
            }
            // Entries with the same term/index must also have identical
            // payload; otherwise a same-term conflict is either a fatal
            // committed mutation or an uncommitted tail that must be
            // overwritten rather than silently kept.
            let identical = existing.command == incoming.command && existing.conf == incoming.conf;
            if !identical {
                if idx <= self.commit_index {
                    return Err(Error::Corruption);
                }
                break;
            }
            start += 1;
        }
        if start == new_entries.len() {
            return Ok(SpliceChange::default()); // fully redundant
        }
        let cut_at = first_index
            .checked_add(start as Index)
            .ok_or(Error::Overflow)?;
        if cut_at <= self.commit_index {
            return Err(Error::Corruption);
        }
        // Retained prefix term must not exceed the divergent suffix's terms,
        // and terms must be non-decreasing across the whole log.
        let prev_index = cut_at - 1;
        let mut prev_term = if prev_index == self.base_index {
            self.base_term
        } else {
            self.get(prev_index).ok_or(Error::Corruption)?.term
        };
        for e in &new_entries[start..] {
            if e.term < prev_term {
                return Err(Error::Corruption);
            }
            prev_term = e.term;
        }
        let old_last = self.last_index();
        // Truncate tail from cut_at onward.
        while self.last_index() >= cut_at && !self.entries.is_empty() {
            self.entries.pop();
        }
        for e in &new_entries[start..] {
            self.entries.push(e.clone());
        }
        Ok(SpliceChange {
            changed: true,
            cut_at,
            old_last,
            new_last: self.last_index(),
        })
    }

    /// Drop entries through `last_index` (inclusive) after a snapshot. The
    /// snapshot's own index/term become the new base.
    pub fn compact(&mut self, last_index: Index, last_term: Term) -> Result<()> {
        if last_index < self.base_index || last_index > self.commit_index {
            return Err(Error::Corruption);
        }
        if last_index > self.last_index() {
            return Err(Error::Corruption);
        }
        let expected_term = if last_index == self.base_index {
            self.base_term
        } else {
            self.get(last_index).ok_or(Error::Corruption)?.term
        };
        if expected_term != last_term {
            return Err(Error::Corruption);
        }
        if last_index == self.base_index {
            return Ok(());
        }
        let mut n = 0usize;
        while n < self.entries.len() && self.entries[n].index <= last_index {
            n += 1;
        }
        self.entries.drain(..n);
        self.base_index = last_index;
        self.base_term = last_term;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
