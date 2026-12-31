//! K-way merge iterator over owned entries and SST block cursors.
//!
//! 对应 Zig: `src/kv/merge_iter.zig`；对应 Go: `kv/merge_iter.go`。

use std::cmp::Ordering;
use std::sync::Arc;

use crate::errors::{Error, Result};
use crate::keys::{compare_encoded_strict, compare_user, decode_internal_parts};
use crate::table_reader::TableReader;

mod sources;
use sources::MergeSource;

/// Owned internal key/value entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OwnedEntry {
    pub enc_key: Vec<u8>,
    pub value: Vec<u8>,
}

/// K-way merge iterator: min-heap ordered by full internal key, with source
/// index as deterministic tie-breaker.
pub struct MergeIter {
    sources: Vec<MergeSource>,
    heap: Vec<usize>,
}

impl Default for MergeIter {
    fn default() -> Self {
        MergeIter::new()
    }
}

impl MergeIter {
    /// Create an empty merge iterator.
    pub fn new() -> Self {
        MergeIter {
            sources: Vec::new(),
            heap: Vec::new(),
        }
    }

    /// Drop all sources (table handles close via RAII).
    pub fn close(&mut self) {
        self.sources.clear();
        self.heap.clear();
    }

    /// Add a sorted owned source (takes ownership).
    pub fn add_owned_entries(&mut self, entries: Vec<OwnedEntry>) {
        self.sources.push(MergeSource::owned(entries));
    }

    /// Add an SST source (takes ownership; `Arc<TableReader>` accepted).
    pub fn add_table_reader<R: Into<TableReader>>(&mut self, reader: R) {
        self.sources
            .push(MergeSource::table(reader.into(), None, None));
    }

    /// Add an SST source with optional block filter and per-block properties.
    pub fn add_table_reader_with_properties(
        &mut self,
        reader: TableReader,
        block_filter: Option<crate::blockprop::BlockFilterFn>,
        properties: Option<Arc<Vec<Vec<crate::sst_stats::SstBlockProperty>>>>,
    ) {
        self.sources
            .push(MergeSource::table(reader, block_filter, properties));
    }

    fn less_source(&self, a: usize, b: usize) -> Result<bool> {
        let ord = compare_encoded_strict(self.sources[a].key(), self.sources[b].key())?;
        if ord == Ordering::Equal {
            return Ok(a < b);
        }
        Ok(ord == Ordering::Less)
    }

    fn sift_down(&mut self, start: usize) -> Result<()> {
        let mut i = start;
        loop {
            let l = i * 2 + 1;
            if l >= self.heap.len() {
                break;
            }
            let mut smallest = l;
            let r = l + 1;
            if r < self.heap.len() && self.less_source(self.heap[r], self.heap[l])? {
                smallest = r;
            }
            if self.less_source(self.heap[smallest], self.heap[i])? {
                self.heap.swap(i, smallest);
                i = smallest;
            } else {
                break;
            }
        }
        Ok(())
    }

    fn rebuild_heap(&mut self) -> Result<()> {
        self.heap.clear();
        for (idx, s) in self.sources.iter().enumerate() {
            if s.valid() {
                self.heap.push(idx);
            }
        }
        let half = self.heap.len() / 2;
        for i in (0..half).rev() {
            self.sift_down(i)?;
        }
        Ok(())
    }

    /// Position every source at its first entry and rebuild the heap.
    pub fn seek_to_first(&mut self) -> Result<()> {
        for s in &mut self.sources {
            s.seek_to_first()?;
        }
        self.rebuild_heap()
    }

    /// Position every source at the first key `>= target` and rebuild.
    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        for s in &mut self.sources {
            s.seek_ge(target)?;
        }
        self.rebuild_heap()
    }

    /// Whether the heap currently has a minimum entry.
    pub fn valid(&self) -> bool {
        !self.heap.is_empty()
    }

    /// Current smallest encoded key (empty when invalid).
    pub fn key(&self) -> &[u8] {
        if self.heap.is_empty() {
            return &[];
        }
        self.sources[self.heap[0]].key()
    }

    /// Current smallest value (empty when invalid).
    pub fn value(&self) -> &[u8] {
        if self.heap.is_empty() {
            return &[];
        }
        self.sources[self.heap[0]].value()
    }

    /// Advance the minimum source and repair the heap.
    pub fn advance(&mut self) -> Result<()> {
        if self.heap.is_empty() {
            return Ok(());
        }
        let si = self.heap[0];
        self.sources[si].next()?;
        if self.sources[si].valid() {
            return self.sift_down(0);
        }
        let Some(last) = self.heap.pop() else {
            return Ok(());
        };
        if !self.heap.is_empty() {
            self.heap[0] = last;
            return self.sift_down(0);
        }
        Ok(())
    }

    /// Alias for [`MergeIter::advance`].
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<()> {
        self.advance()
    }

    /// Position each source at its last entry strictly less than `bound`
    /// (reverse discovery mode; heap stays empty).
    pub fn seek_all_lt(&mut self, bound: &[u8]) -> Result<()> {
        self.heap.clear();
        for s in &mut self.sources {
            s.seek_lt(bound)?;
        }
        Ok(())
    }

    /// Position each source at its last entry (reverse start without bound).
    pub fn seek_all_last(&mut self) -> Result<()> {
        self.heap.clear();
        for s in &mut self.sources {
            s.seek_to_last()?;
        }
        Ok(())
    }

    /// Index of the source holding the greatest current key (ties: smallest
    /// index).
    pub fn max_current_index(&self) -> Result<Option<usize>> {
        let mut best: Option<usize> = None;
        for (idx, s) in self.sources.iter().enumerate() {
            if !s.valid() {
                continue;
            }
            let Some(b) = best else {
                best = Some(idx);
                continue;
            };
            let ord = compare_encoded_strict(s.key(), self.sources[b].key())?;
            if ord == Ordering::Greater || (ord == Ordering::Equal && idx < b) {
                best = Some(idx);
            }
        }
        Ok(best)
    }

    /// Current key of source `idx` (used by lazy reverse iteration).
    pub fn source_key(&self, idx: usize) -> &[u8] {
        self.sources.get(idx).map(|s| s.key()).unwrap_or(&[])
    }

    /// Current value of source `idx`.
    pub fn source_value(&self, idx: usize) -> &[u8] {
        self.sources.get(idx).map(|s| s.value()).unwrap_or(&[])
    }

    /// Decoded user key of source `idx`'s current entry.
    pub fn source_user_key(&self, idx: usize) -> Result<Vec<u8>> {
        let (u, _, _) =
            decode_internal_parts(self.source_key(idx)).map_err(|_| Error::Corruption)?;
        Ok(u.to_vec())
    }

    /// Move source `idx` one step backwards (used by lazy reverse iteration).
    pub fn source_prev(&mut self, idx: usize) -> Result<()> {
        match self.sources.get_mut(idx) {
            Some(s) => s.prev(),
            None => Err(Error::Corruption),
        }
    }

    /// Deep-clone sources and cursor positions, rebuilding the heap.
    pub fn try_clone(&self) -> Result<MergeIter> {
        let mut out = MergeIter::new();
        for s in &self.sources {
            match s.try_clone() {
                Ok(cs) => out.sources.push(cs),
                Err(e) => {
                    out.close();
                    return Err(e);
                }
            }
        }
        if let Err(e) = out.rebuild_heap() {
            out.close();
            return Err(e);
        }
        Ok(out)
    }

    /// Alias for [`MergeIter::try_clone`].
    pub fn clone_iter(&self) -> Result<MergeIter> {
        self.try_clone()
    }

    /// Deterministic tie helper used by tests: compare two user keys.
    pub fn compare_user_keys(a: &[u8], b: &[u8]) -> Ordering {
        compare_user(a, b)
    }
}

/// Create an empty merge iterator.
pub fn new_merge_iter() -> MergeIter {
    MergeIter::new()
}

#[cfg(test)]
mod tests;
