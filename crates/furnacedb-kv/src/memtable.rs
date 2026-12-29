//! Mutable in-memory sorted table (SkipList or RBTree backed).
//!
//! 对应 Zig: `src/kv/memtable.zig`；对应 Go: `kv/memtable.go`。

use crate::backend::MemtableBackend;
use crate::batch::Batch;
use crate::errors::{Error, Result};
use crate::keys::{
    encode_trailer, Chain, Kind, SequenceNum, VersionHit, MAX_SEQUENCE_NUM, TRAILER_LEN,
};
use crate::merger::assemble_default;
use crate::rbtree::{RBTree, RBTreeIterator};
use crate::skiplist::{SkipList, SkipListIterator};

/// Mutable in-memory ordered table; backend selected by
/// [`MemtableBackend`], both sharing identical semantics.
pub struct MemTable {
    pub log_num: u64,
    pub min_seq: SequenceNum,
    pub max_seq: SequenceNum,
    pub entry_count: usize,
    backend: MemtableBackend,
    skip: Option<SkipList>,
    rb: Option<RBTree>,
}

impl MemTable {
    /// Create an empty table bound to WAL identifier `log_num`.
    pub fn new(log_num: u64, backend: MemtableBackend) -> Self {
        let (skip, rb) = match backend {
            MemtableBackend::RbTree => (None, Some(RBTree::new())),
            MemtableBackend::SkipList => (Some(SkipList::new()), None),
        };
        MemTable {
            log_num,
            min_seq: MAX_SEQUENCE_NUM,
            max_seq: 0,
            entry_count: 0,
            backend,
            skip,
            rb,
        }
    }

    /// Backend used by this table.
    pub fn backend(&self) -> MemtableBackend {
        self.backend
    }

    /// Whether the table contains no versions.
    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    /// Number of stored versions (all keys and sequence numbers).
    pub fn count(&self) -> usize {
        match self.backend {
            MemtableBackend::RbTree => self.rb.as_ref().map(|t| t.len).unwrap_or(0),
            MemtableBackend::SkipList => self.skip.as_ref().map(|s| s.len).unwrap_or(0),
        }
    }

    /// Approximate memory use for flush rotation decisions.
    pub fn approx_size(&self) -> usize {
        match self.backend {
            MemtableBackend::RbTree => self.rb.as_ref().map(|t| t.approx_size).unwrap_or(0),
            MemtableBackend::SkipList => self.skip.as_ref().map(|s| s.approx_size).unwrap_or(0),
        }
    }

    fn track_seq(&mut self, seq: SequenceNum) {
        if seq < self.min_seq {
            self.min_seq = seq;
        }
        if seq > self.max_seq {
            self.max_seq = seq;
        }
    }

    /// Insert one version (tombstone kinds force an empty value).
    pub fn put(&mut self, seq: SequenceNum, kind: Kind, key: &[u8], value: &[u8]) {
        let mut enc = Vec::with_capacity(key.len() + TRAILER_LEN);
        enc.extend_from_slice(key);
        let mut tr = [0u8; TRAILER_LEN];
        encode_trailer(&mut tr, seq, kind);
        enc.extend_from_slice(&tr);
        let v: &[u8] = match kind {
            Kind::DEL | Kind::SINGLE_DEL | Kind::RANGE_DEL | Kind::DELETE_SIZED => &[],
            _ => value,
        };
        match self.backend {
            MemtableBackend::RbTree => {
                if let Some(t) = self.rb.as_mut() {
                    t.put(&enc, v);
                }
            }
            MemtableBackend::SkipList => {
                if let Some(s) = self.skip.as_mut() {
                    s.put(&enc, v);
                }
            }
        }
        self.track_seq(seq);
        self.entry_count = self.count();
    }

    /// Insert a SET record.
    pub fn set(&mut self, seq: SequenceNum, key: &[u8], value: &[u8]) {
        self.put(seq, Kind::SET, key, value);
    }

    /// Insert a DEL tombstone.
    pub fn delete(&mut self, seq: SequenceNum, key: &[u8]) {
        self.put(seq, Kind::DEL, key, &[]);
    }

    /// Insert a MERGE operand.
    pub fn merge(&mut self, seq: SequenceNum, key: &[u8], value: &[u8]) {
        self.put(seq, Kind::MERGE, key, value);
    }

    /// Apply batch point operations at `base_seq + i`, returning the next free
    /// sequence number.
    pub fn apply_batch(&mut self, b: &Batch, base_seq: SequenceNum) -> SequenceNum {
        let mut s = base_seq;
        for op in &b.ops {
            self.put(s, op.kind, &op.key, &op.value);
            s += 1;
        }
        s
    }

    fn get_hit(&self, key: &[u8], snapshot: SequenceNum) -> Option<VersionHit> {
        match self.backend {
            MemtableBackend::RbTree => self.rb.as_ref()?.get(key, snapshot),
            MemtableBackend::SkipList => self.skip.as_ref()?.get(key, snapshot),
        }
    }

    /// Version chain fragment for `key` visible at `snapshot`.
    ///
    /// `Ok(None)` when the table has no visible versions; merge-only chains
    /// are unterminated so callers continue into deeper levels.
    pub fn get_chain(&self, key: &[u8], snapshot: SequenceNum) -> Result<Option<Chain>> {
        let mut chain = Chain::default();
        let mut cur_seq = snapshot;
        while let Some(e) = self.get_hit(key, cur_seq) {
            match e.kind {
                Kind::SET => {
                    chain.base = e.value;
                    chain.base_seq = e.seq;
                    chain.has_base = true;
                    chain.terminated = true;
                    break;
                }
                Kind::MERGE => {
                    chain.merges.push(e.value);
                    chain.merge_seqs.push(e.seq);
                    if e.seq == 0 {
                        break;
                    }
                    cur_seq = e.seq - 1;
                }
                Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => {
                    chain.deleted = true;
                    chain.terminated = true;
                    break;
                }
                _ => {
                    if e.seq == 0 {
                        break;
                    }
                    cur_seq = e.seq - 1;
                }
            }
        }
        if !chain.terminated && chain.merges.is_empty() {
            Ok(None)
        } else {
            Ok(Some(chain))
        }
    }

    /// Point lookup using the default merger (`NotFound` when absent/deleted).
    pub fn get(&self, key: &[u8], snapshot: SequenceNum) -> Result<Vec<u8>> {
        let chain = self.get_chain(key, snapshot)?;
        let Some(chain) = chain else {
            return Err(Error::NotFound);
        };
        if chain.deleted {
            return Err(Error::NotFound);
        }
        let base = if chain.has_base {
            Some(chain.base.as_slice())
        } else {
            None
        };
        let out = assemble_default(base, &chain.merges)?;
        out.ok_or(Error::NotFound)
    }

    /// Whether the visible version chain ends in a tombstone (merges do not
    /// resurrect keys).
    pub fn is_shadowed(&self, key: &[u8], snapshot: SequenceNum) -> bool {
        match self.backend {
            MemtableBackend::RbTree => self
                .rb
                .as_ref()
                .map(|t| t.is_shadowed(key, snapshot))
                .unwrap_or(false),
            MemtableBackend::SkipList => self
                .skip
                .as_ref()
                .map(|s| s.is_shadowed(key, snapshot))
                .unwrap_or(false),
        }
    }

    /// Raw cursor over all versions (including tombstones).
    pub fn iterator(&self) -> MemTableIterator<'_> {
        match self.backend {
            MemtableBackend::RbTree => MemTableIterator {
                skip: None,
                rb: self.rb.as_ref().map(|t| t.iterator()),
            },
            MemtableBackend::SkipList => MemTableIterator {
                skip: self.skip.as_ref().map(|s| s.iterator()),
                rb: None,
            },
        }
    }

    /// Access the underlying RBTree (diagnostics/tests).
    pub fn rb_tree(&self) -> Option<&RBTree> {
        self.rb.as_ref()
    }
}

/// Unified cursor over a [`MemTable`].
pub struct MemTableIterator<'a> {
    skip: Option<SkipListIterator<'a>>,
    rb: Option<RBTreeIterator<'a>>,
}

impl<'a> MemTableIterator<'a> {
    pub fn valid(&self) -> bool {
        if let Some(rb) = &self.rb {
            return rb.valid();
        }
        self.skip.as_ref().map(|s| s.valid()).unwrap_or(false)
    }

    pub fn next(&mut self) {
        if let Some(rb) = &mut self.rb {
            rb.next();
        } else if let Some(skip) = &mut self.skip {
            skip.next();
        }
    }

    pub fn key(&self) -> &[u8] {
        if let Some(rb) = &self.rb {
            return rb.key();
        }
        self.skip.as_ref().map(|s| s.key()).unwrap_or(&[])
    }

    pub fn value(&self) -> &[u8] {
        if let Some(rb) = &self.rb {
            return rb.value();
        }
        self.skip.as_ref().map(|s| s.value()).unwrap_or(&[])
    }
}

/// Create an empty memtable.
pub fn new_memtable(log_num: u64, backend: MemtableBackend) -> MemTable {
    MemTable::new(log_num, backend)
}

#[cfg(test)]
mod tests;
