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
            if idx <= self.commit_index {
                // Committed entries must be identical, never replaced.
                let a = existing.command.as_deref().unwrap_or(&[]);
                let b = incoming.command.as_deref().unwrap_or(&[]);
                if a != b || existing.conf.is_some() != incoming.conf.is_some() {
                    return Err(Error::Corruption);
                }
                if existing.conf != incoming.conf {
                    return Err(Error::Corruption);
                }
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
        if last_index < self.base_index {
            return Err(Error::Corruption);
        }
        if last_index > self.last_index() {
            return Err(Error::Corruption);
        }
        let mut n = 0usize;
        while n < self.entries.len() && self.entries[n].index <= last_index {
            n += 1;
        }
        self.entries.drain(..n);
        self.base_index = last_index;
        self.base_term = last_term;
        if self.commit_index < last_index {
            self.commit_index = last_index;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ConfChange, ConfOp};

    #[test]
    fn log_append_get_has_basics() {
        let mut log = RaftLog::new();
        assert_eq!(log.last_index(), 0);
        assert!(log.has(0, 99), "Has(0, any) must be true");
        let idx1 = log.append(1, Some(b"a".to_vec())).unwrap();
        let idx2 = log.append(1, None).unwrap();
        assert_eq!((idx1, idx2), (1, 2));
        assert_eq!(log.last_term(), 1);
        assert!(log.has(1, 1));
        assert!(!log.has(1, 2));
        assert!(!log.has(9, 1));
        let e = log.get(1).unwrap();
        assert_eq!(e.command.as_deref(), Some(&b"a"[..]));
        log.commit(1).unwrap();
        assert_eq!(log.commit_index, 1);
        log.commit(1).unwrap(); // idempotent, never regresses
        assert_eq!(log.commit_index, 1);
        // Invalid internal operations fail closed rather than panic.
        assert_eq!(log.append(0, None), Err(Error::Corruption));
        assert_eq!(log.commit(0), Err(Error::Corruption));
        assert_eq!(log.commit(99), Err(Error::Corruption));
        let mut reg = RaftLog::new();
        reg.append(2, None).unwrap();
        assert_eq!(reg.append(1, None), Err(Error::Corruption));
        assert_eq!(reg.append(0, None), Err(Error::Corruption));
    }

    #[test]
    fn log_splice_replaces_divergent_tail() {
        let mut log = RaftLog::new();
        log.append(1, Some(b"a".to_vec())).unwrap();
        log.append(1, Some(b"b".to_vec())).unwrap();
        log.append(2, Some(b"c".to_vec())).unwrap();
        log.commit(1).unwrap();
        let incoming = vec![
            Entry {
                index: 2,
                term: 1,
                command: Some(b"b".to_vec()),
                conf: None,
            },
            Entry {
                index: 3,
                term: 3,
                command: Some(b"c2".to_vec()),
                conf: None,
            },
            Entry {
                index: 4,
                term: 3,
                command: None,
                conf: None,
            },
        ];
        let change = log.splice(2, &incoming).unwrap();
        assert_eq!(
            change,
            SpliceChange {
                changed: true,
                cut_at: 3,
                old_last: 3,
                new_last: 4
            }
        );
        assert_eq!((log.last_index(), log.last_term()), (4, 3));
        let got = log.get(3).unwrap();
        assert_eq!(got.command.as_deref(), Some(&b"c2"[..]));
        let got4 = log.get(4).unwrap();
        assert!(got4.command.is_none());
        let got1 = log.get(1).unwrap();
        assert_eq!(got1.command.as_deref(), Some(&b"a"[..]));
    }

    #[test]
    fn log_splice_deep_copies_conf_entries() {
        let mut log = RaftLog::new();
        log.append(1, None).unwrap();
        let mut incoming = vec![Entry {
            index: 2,
            term: 1,
            command: None,
            conf: Some(ConfChange {
                op: ConfOp::Add,
                node: 7,
                addr: b"10.0.0.7:1".to_vec(),
            }),
        }];
        let change = log.splice(2, &incoming).unwrap();
        assert!(change.changed);
        assert_eq!(change.cut_at, 2);
        // Mutating the source must not affect the stored entry.
        incoming[0].conf.as_mut().unwrap().addr[0] = b'X';
        let stored = log.get(2).unwrap();
        let conf = stored.conf.as_ref().unwrap();
        assert_eq!(conf.op, ConfOp::Add);
        assert_eq!(conf.node, 7);
        assert_eq!(conf.addr, b"10.0.0.7:1");
        assert!(stored.command.is_none());
        // Redundant re-splice is a no-op.
        let again = vec![Entry {
            index: 2,
            term: 1,
            command: None,
            conf: Some(ConfChange {
                op: ConfOp::Add,
                node: 7,
                addr: b"10.0.0.7:1".to_vec(),
            }),
        }];
        let change = log.splice(2, &again).unwrap();
        assert!(!change.changed);
        assert_eq!(log.last_index(), 2);
    }

    #[test]
    fn log_splice_tracks_rewritten_suffix_and_truncation() {
        let mut log = RaftLog::new();
        log.append(1, Some(b"a".to_vec())).unwrap();
        log.append(1, Some(b"b".to_vec())).unwrap();
        log.append(1, Some(b"c".to_vec())).unwrap();
        log.append(1, Some(b"d".to_vec())).unwrap();
        // Completely redundant suffix reports no change.
        let same = vec![
            Entry {
                index: 3,
                term: 1,
                command: Some(b"c".to_vec()),
                conf: None,
            },
            Entry {
                index: 4,
                term: 1,
                command: Some(b"d".to_vec()),
                conf: None,
            },
        ];
        assert_eq!(log.splice(3, &same).unwrap(), SpliceChange::default());
        // Truncating to a shorter suffix reports old/new last.
        let shorter = vec![Entry {
            index: 2,
            term: 2,
            command: Some(b"B".to_vec()),
            conf: None,
        }];
        let change = log.splice(2, &shorter).unwrap();
        assert_eq!(
            change,
            SpliceChange {
                changed: true,
                cut_at: 2,
                old_last: 4,
                new_last: 2
            }
        );
        assert_eq!(log.last_index(), 2);
        assert_eq!(log.get(2).unwrap().term, 2);
        assert!(log.get(3).is_none());
    }

    #[test]
    fn log_splice_rejects_invalid_and_committed_mutations() {
        let mut log = RaftLog::new();
        log.append(1, Some(b"a".to_vec())).unwrap();
        log.append(1, Some(b"b".to_vec())).unwrap();
        log.commit(2).unwrap();
        // Rewriting a committed command is rejected.
        let bad = vec![Entry {
            index: 1,
            term: 1,
            command: Some(b"X".to_vec()),
            conf: None,
        }];
        assert_eq!(log.splice(1, &bad), Err(Error::Corruption));
        // Cutting a committed prefix by using a higher term is rejected.
        let cut_committed = vec![Entry {
            index: 1,
            term: 2,
            command: Some(b"a".to_vec()),
            conf: None,
        }];
        assert_eq!(log.splice(1, &cut_committed), Err(Error::Corruption));
        // Index into compacted prefix is rejected.
        log.commit(2).unwrap();
        log.compact(2, 1).unwrap();
        let into_compacted = vec![Entry {
            index: 2,
            term: 1,
            command: Some(b"b".to_vec()),
            conf: None,
        }];
        assert_eq!(log.splice(2, &into_compacted), Err(Error::Corruption));
        // Mismatched entry index, zero term, and dual payload are rejected.
        assert_eq!(
            log.splice(
                3,
                &[Entry {
                    index: 4,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: None,
                }]
            ),
            Err(Error::Corruption)
        );
        assert_eq!(
            log.splice(
                3,
                &[Entry {
                    index: 3,
                    term: 0,
                    command: Some(b"x".to_vec()),
                    conf: None,
                }]
            ),
            Err(Error::Corruption)
        );
        assert_eq!(
            log.splice(
                3,
                &[Entry {
                    index: 3,
                    term: 1,
                    command: Some(b"x".to_vec()),
                    conf: Some(ConfChange {
                        op: ConfOp::Remove,
                        node: 2,
                        addr: Vec::new(),
                    }),
                }]
            ),
            Err(Error::Corruption)
        );
        // Term regression is rejected.
        log.append(2, Some(b"c".to_vec())).unwrap();
        assert_eq!(
            log.splice(
                4,
                &[Entry {
                    index: 4,
                    term: 1,
                    command: Some(b"d".to_vec()),
                    conf: None,
                }]
            ),
            Err(Error::Corruption)
        );
        assert_eq!(log.last_index(), 3);
    }

    #[test]
    fn log_compact_advances_base() {
        let mut log = RaftLog::new();
        log.append(1, Some(b"a".to_vec())).unwrap();
        log.append(2, Some(b"b".to_vec())).unwrap();
        log.append(2, Some(b"c".to_vec())).unwrap();
        log.commit(2).unwrap();
        log.compact(2, 2).unwrap();
        assert_eq!((log.base_index, log.base_term), (2, 2));
        assert!(log.get(1).is_none());
        assert!(log.get(2).is_none());
        assert!(log.has(2, 2));
        assert!(!log.has(2, 1));
        let got = log.get(3).unwrap();
        assert_eq!(got.command.as_deref(), Some(&b"c"[..]));
        assert_eq!(log.append(2, Some(b"d".to_vec())).unwrap(), 4);
        // Bounds are validated.
        assert_eq!(log.compact(1, 1), Err(Error::Corruption));
        assert_eq!(log.compact(9, 2), Err(Error::Corruption));
    }
}
