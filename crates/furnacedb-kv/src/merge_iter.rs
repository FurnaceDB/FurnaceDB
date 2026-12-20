//! K-way merge iterator over owned entries and SST block cursors.
//!
//! 对应 Zig: `src/kv/merge_iter.zig`；对应 Go: `kv/merge_iter.go`。

use std::cmp::Ordering;

use crate::errors::{Error, Result};
use crate::keys::{compare_encoded_strict, compare_user, decode_internal_parts};
use crate::table_reader::{BlockIterator, TableReader};

/// Owned internal key/value entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OwnedEntry {
    pub enc_key: Vec<u8>,
    pub value: Vec<u8>,
}

struct OwnedCursor {
    entries: Vec<OwnedEntry>,
    pos: usize,
    valid: bool,
}

impl OwnedCursor {
    fn new(entries: Vec<OwnedEntry>) -> Self {
        OwnedCursor {
            entries,
            pos: 0,
            valid: false,
        }
    }

    fn valid(&self) -> bool {
        self.valid
    }

    fn key(&self) -> &[u8] {
        if !self.valid {
            return &[];
        }
        &self.entries[self.pos].enc_key
    }

    fn value(&self) -> &[u8] {
        if !self.valid {
            return &[];
        }
        &self.entries[self.pos].value
    }

    fn lower_bound(&self, target: &[u8]) -> Result<usize> {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&self.entries[mid].enc_key, target)?;
            if ord == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.pos = 0;
        self.valid = !self.entries.is_empty();
        Ok(())
    }

    fn seek_to_last(&mut self) -> Result<()> {
        if self.entries.is_empty() {
            self.valid = false;
            return Ok(());
        }
        self.pos = self.entries.len() - 1;
        self.valid = true;
        Ok(())
    }

    fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        let lo = self.lower_bound(target)?;
        self.pos = lo;
        self.valid = lo < self.entries.len();
        Ok(())
    }

    fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        let lo = self.lower_bound(target)?;
        if lo == 0 {
            self.valid = false;
            return Ok(());
        }
        self.pos = lo - 1;
        self.valid = true;
        Ok(())
    }

    fn next(&mut self) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        self.pos += 1;
        if self.pos >= self.entries.len() {
            self.valid = false;
        }
        Ok(())
    }

    fn prev(&mut self) -> Result<()> {
        if !self.valid {
            return Ok(());
        }
        if self.pos == 0 {
            self.valid = false;
            return Ok(());
        }
        self.pos -= 1;
        Ok(())
    }

    fn try_clone(&self) -> Result<Self> {
        Ok(OwnedCursor {
            entries: self.entries.clone(),
            pos: self.pos,
            valid: self.valid,
        })
    }
}

struct TableCursor {
    reader: TableReader,
    iter: BlockIterator,
}

impl TableCursor {
    fn new(reader: TableReader) -> Self {
        let iter = reader.block_iterator();
        TableCursor { reader, iter }
    }

    fn valid(&self) -> bool {
        self.iter.valid()
    }

    fn key(&self) -> &[u8] {
        self.iter.key()
    }

    fn value(&self) -> &[u8] {
        self.iter.value()
    }

    fn seek_to_first(&mut self) -> Result<()> {
        self.iter.seek_to_first()
    }

    fn seek_to_last(&mut self) -> Result<()> {
        self.iter.seek_to_last()
    }

    fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        self.iter.seek_ge(target)
    }

    fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        self.iter.seek_lt(target)
    }

    fn next(&mut self) -> Result<()> {
        self.iter.next()
    }

    fn prev(&mut self) -> Result<()> {
        self.iter.prev()
    }

    fn try_clone(&self) -> Result<Self> {
        let reader = self.reader.reopen()?;
        let mut iter = reader.block_iterator();
        if self.iter.valid() {
            iter.seek_ge(self.iter.key())?;
        }
        Ok(TableCursor { reader, iter })
    }
}

enum MergeSource {
    Owned(OwnedCursor),
    Table(TableCursor),
}

impl MergeSource {
    fn valid(&self) -> bool {
        match self {
            MergeSource::Owned(c) => c.valid(),
            MergeSource::Table(c) => c.valid(),
        }
    }

    fn key(&self) -> &[u8] {
        match self {
            MergeSource::Owned(c) => c.key(),
            MergeSource::Table(c) => c.key(),
        }
    }

    fn value(&self) -> &[u8] {
        match self {
            MergeSource::Owned(c) => c.value(),
            MergeSource::Table(c) => c.value(),
        }
    }

    fn seek_to_first(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_to_first(),
            MergeSource::Table(c) => c.seek_to_first(),
        }
    }

    fn seek_to_last(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_to_last(),
            MergeSource::Table(c) => c.seek_to_last(),
        }
    }

    fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_ge(target),
            MergeSource::Table(c) => c.seek_ge(target),
        }
    }

    fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.seek_lt(target),
            MergeSource::Table(c) => c.seek_lt(target),
        }
    }

    fn next(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.next(),
            MergeSource::Table(c) => c.next(),
        }
    }

    fn prev(&mut self) -> Result<()> {
        match self {
            MergeSource::Owned(c) => c.prev(),
            MergeSource::Table(c) => c.prev(),
        }
    }

    fn try_clone(&self) -> Result<Self> {
        match self {
            MergeSource::Owned(c) => Ok(MergeSource::Owned(c.try_clone()?)),
            MergeSource::Table(c) => Ok(MergeSource::Table(c.try_clone()?)),
        }
    }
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
        self.sources
            .push(MergeSource::Owned(OwnedCursor::new(entries)));
    }

    /// Add an SST source (takes ownership; `Arc<TableReader>` accepted).
    pub fn add_table_reader<R: Into<TableReader>>(&mut self, reader: R) {
        self.sources
            .push(MergeSource::Table(TableCursor::new(reader.into())));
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
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind, MAX_SEQUENCE_NUM};
    use crate::sstable::TableBuilder;

    fn mk(items: &[(&str, u64, Kind, &str)]) -> Vec<OwnedEntry> {
        let mut v: Vec<OwnedEntry> = items
            .iter()
            .map(|(k, seq, kind, val)| OwnedEntry {
                enc_key: encode_key(k.as_bytes(), *seq, *kind),
                value: val.as_bytes().to_vec(),
            })
            .collect();
        v.sort_by(|a, b| compare_encoded_strict(&a.enc_key, &b.enc_key).unwrap());
        v
    }

    #[test]
    fn merge_iter_order_advance_and_clone() {
        let mut m = MergeIter::new();
        m.add_owned_entries(mk(&[("a", 5, Kind::SET, "a5"), ("c", 1, Kind::SET, "c1")]));
        m.add_owned_entries(mk(&[("a", 3, Kind::SET, "a3"), ("b", 2, Kind::SET, "b2")]));
        m.seek_to_first().unwrap();
        let mut got = Vec::new();
        while m.valid() {
            got.push((m.key().to_vec(), m.value().to_vec()));
            m.advance().unwrap();
        }
        let wanted = vec![
            (encode_key(b"a", 5, Kind::SET), b"a5".to_vec()),
            (encode_key(b"a", 3, Kind::SET), b"a3".to_vec()),
            (encode_key(b"b", 2, Kind::SET), b"b2".to_vec()),
            (encode_key(b"c", 1, Kind::SET), b"c1".to_vec()),
        ];
        assert_eq!(got, wanted);

        m.seek_ge(&encode_key(b"b", 99, Kind::SET)).unwrap();
        assert_eq!(m.value(), b"b2");
        let mut c = m.try_clone().unwrap();
        assert_eq!(c.value(), b"b2");
        m.advance().unwrap();
        c.advance().unwrap();
        assert_eq!(m.value(), b"c1");
        assert_eq!(c.value(), b"c1");
        m.advance().unwrap();
        assert!(!m.valid());
    }

    #[test]
    fn merge_iter_reverse_max_current_and_table_source() {
        let mut tb = TableBuilder::new(64);
        for (k, seq, val) in [("a", 5u64, "a5"), ("b", 4, "b4"), ("c", 3, "c3")] {
            tb.add(&encode_key(k.as_bytes(), seq, Kind::SET), val.as_bytes())
                .unwrap();
        }
        let data = tb.finish().unwrap();
        let tr = crate::table_reader::open_table_reader(data).unwrap();
        let mut m = MergeIter::new();
        m.add_table_reader(tr.clone());
        m.add_owned_entries(mk(&[("b", 6, Kind::SET, "b6"), ("d", 2, Kind::SET, "d2")]));
        m.seek_all_lt(&encode_key(b"c", MAX_SEQUENCE_NUM, Kind(0xff)))
            .unwrap();
        let idx = m.max_current_index().unwrap().unwrap();
        let user = m.source_user_key(idx).unwrap();
        assert_eq!(user, b"b");
        // Reverse iteration by max_current_index.
        m.seek_all_last().unwrap();
        let mut keys = Vec::new();
        while let Some(i) = m.max_current_index().unwrap() {
            keys.push(m.source_user_key(i).unwrap());
            m.source_prev(i).unwrap();
        }
        // Reverse max discovery returns raw encoded-key maxima; the two
        // versions of user key `b` (owned b@6 and table b@4) both appear.
        assert_eq!(
            keys,
            vec![
                b"d".to_vec(),
                b"c".to_vec(),
                b"b".to_vec(),
                b"b".to_vec(),
                b"a".to_vec()
            ]
        );
        // Cloned table source is independent.
        m.seek_to_first().unwrap();
        let mut c = m.try_clone().unwrap();
        m.advance().unwrap();
        c.advance().unwrap();
        assert_eq!(m.key(), c.key());
    }
}
