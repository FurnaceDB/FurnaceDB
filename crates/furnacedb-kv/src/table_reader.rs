//! SSTable reader, block iterator and table iterator.
//!
//! 对应 Zig: `src/kv/sstable.zig` 的 TableReader / BlockIterator 部分；
//! 对应 Go: `kv/table_reader.go`。
//!
//! A reader opens eagerly only for footer/filter/index metadata; data blocks
//! are decoded on demand. File-backed readers keep one shared file handle and
//! re-read blocks by offset with positional reads (`read_at` / `seek_read`),
//! so concurrent point/block reads neither seek a shared cursor nor serialize
//! on a file mutex; memory-backed readers own their image. `TableReader` itself
//! is a cheap cloneable handle around shared state.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::errors::{Error, Result};
use crate::keys::{compare_encoded_strict, compare_user, decode_internal_parts, SequenceNum};
use crate::merger::assemble_default;
use crate::sstable::{decode_block, verify_block, DecodedBlock, IndexEntry, TableEntry};
use crate::util::wyhash_with_seed;

mod header;
mod iter;
#[cfg(test)]
mod tests;

use header::{parse_header, range_in, read_range_copy};
pub use iter::{BlockIterator, Stats, TableIterator};

#[derive(Default)]
struct EntriesState {
    all_entries: Vec<TableEntry>,
    entries_loaded: bool,
    num_entries: usize,
    cached_data_bytes: usize,
    cached_smallest: Vec<u8>,
    cached_largest: Vec<u8>,
}

struct TableReaderInner {
    data: Option<Vec<u8>>,
    file: Option<File>,
    file_size: usize,
    path: Option<PathBuf>,
    entries: Mutex<EntriesState>,
    filter_bits: Vec<u8>,
    filter_probes: u8,
    index: Vec<IndexEntry>,
}

/// Prefix extractor callback used to widen bloom checks.
type PrefixExtractor<'a> = &'a dyn Fn(&[u8]) -> Vec<u8>;

/// SSTable reader. Cheap to clone; clones share the same immutable reader.
#[derive(Clone)]
pub struct TableReader {
    inner: Arc<TableReaderInner>,
}

impl From<Arc<TableReader>> for TableReader {
    fn from(reader: Arc<TableReader>) -> Self {
        (*reader).clone()
    }
}

impl From<&TableReader> for TableReader {
    fn from(reader: &TableReader) -> Self {
        reader.clone()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Open a memory-backed table reader, taking an owned copy of `data`.
pub fn open_table_reader(data: impl AsRef<[u8]>) -> Result<TableReader> {
    let data = data.as_ref().to_vec();
    let total = data.len();
    let parsed = parse_header(Some(&data), None, total)?;
    Ok(TableReader {
        inner: Arc::new(TableReaderInner {
            data: Some(data),
            file: None,
            file_size: total,
            path: None,
            entries: Mutex::new(EntriesState::default()),
            filter_bits: parsed.filter_bits,
            filter_probes: parsed.filter_probes,
            index: parsed.index,
        }),
    })
}

fn open_table_reader_handle(file: File, path: Option<PathBuf>) -> Result<TableReader> {
    let meta = file.metadata().map_err(|e| Error::from_io(&e))?;
    let size = meta.len();
    if size > usize::MAX as u64 {
        return Err(Error::Corruption);
    }
    let file_size = size as usize;
    let parsed = parse_header(None, Some(&file), file_size)?;
    Ok(TableReader {
        inner: Arc::new(TableReaderInner {
            data: None,
            file: Some(file),
            file_size,
            path,
            entries: Mutex::new(EntriesState::default()),
            filter_bits: parsed.filter_bits,
            filter_probes: parsed.filter_probes,
            index: parsed.index,
        }),
    })
}

/// Open a file-backed table reader (metadata-only until blocks are read).
pub fn open_table_reader_file(path: impl AsRef<Path>) -> Result<TableReader> {
    let path_ref = path.as_ref();
    let file = File::open(path_ref).map_err(|e| Error::from_io(&e))?;
    open_table_reader_handle(file, Some(path_ref.to_path_buf()))
}

impl TableReader {
    /// Open a memory-backed reader (associated-function form).
    pub fn open(data: impl AsRef<[u8]>) -> Result<Self> {
        open_table_reader(data)
    }

    /// Open a file-backed reader (associated-function form).
    pub fn open_file(path: impl AsRef<Path>) -> Result<Self> {
        open_table_reader_file(path)
    }

    /// Open an independent reader (used for iterator clones).
    ///
    /// A file-backed reader prefers its original path, but an iterator clone
    /// must still work after compaction has unlinked the old SST (a pinned
    /// snapshot iterator still points at that inode). On Linux we reopen the
    /// live descriptor through `/proc/self/fd/<fd>`, which creates an
    /// independent open file description even when the pathname is gone.
    pub fn reopen(&self) -> Result<TableReader> {
        if let Some(data) = &self.inner.data {
            return open_table_reader(data.clone());
        }
        if let Some(path) = &self.inner.path {
            if let Ok(reader) = open_table_reader_file(path) {
                return Ok(reader);
            }
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;
            if let Some(file) = &self.inner.file {
                let fd = file.as_raw_fd();
                let proc_path = format!("/proc/self/fd/{fd}");
                if let Ok(handle) = File::open(&proc_path) {
                    if let Ok(reader) = open_table_reader_handle(handle, None) {
                        return Ok(reader);
                    }
                }
            }
        }
        Err(Error::NotFound)
    }

    /// File image length in bytes.
    pub fn file_len(&self) -> usize {
        match &self.inner.data {
            Some(d) => d.len(),
            None => self.inner.file_size,
        }
    }

    fn read_range_copy(&self, off: usize, length: usize) -> Result<Vec<u8>> {
        read_range_copy(
            self.inner.data.as_deref(),
            self.inner.file.as_ref(),
            self.file_len(),
            off,
            length,
        )
    }

    fn decode_data_block(&self, block_idx: usize) -> Result<DecodedBlock> {
        if block_idx >= self.inner.index.len() {
            return Err(Error::Corruption);
        }
        let h = self.inner.index[block_idx].handle;
        let max_int = usize::MAX as u64;
        if h.offset > max_int || h.size > max_int {
            return Err(Error::Corruption);
        }
        let hoff = h.offset as usize;
        let hlen = h.size as usize;
        if !range_in(self.file_len(), hoff, hlen, 5) {
            return Err(Error::Corruption);
        }
        let bdata = if let Some(data) = &self.inner.data {
            let braw = &data[hoff..hoff + hlen + 5];
            verify_block(braw)?
        } else {
            let braw = self.read_range_copy(hoff, hlen + 5)?;
            verify_block(&braw)?
        };
        let blk = decode_block(&bdata)?;
        if blk.keys.last() != Some(&self.inner.index[block_idx].last_key) {
            return Err(Error::Corruption);
        }
        if block_idx > 0 {
            let prev_last = &self.inner.index[block_idx - 1].last_key;
            if compare_encoded_strict(&blk.keys[0], prev_last)?.is_lt() {
                return Err(Error::Corruption);
            }
        }
        Ok(blk)
    }

    /// Decode the whole table once (stats/check/legacy iterators).
    pub fn ensure_entries(&self) -> Result<()> {
        let mut st = lock(&self.inner.entries);
        if st.entries_loaded {
            return Ok(());
        }
        let start_len = st.all_entries.len();
        let start_bytes = st.cached_data_bytes;
        let rollback = |st: &mut EntriesState| {
            st.all_entries.truncate(start_len);
            st.cached_data_bytes = start_bytes;
            st.num_entries = 0;
        };
        for bi in 0..self.inner.index.len() {
            let blk = match self.decode_data_block(bi) {
                Ok(b) => b,
                Err(e) => {
                    rollback(&mut st);
                    return Err(e);
                }
            };
            for (i, key) in blk.keys.into_iter().enumerate() {
                if i >= blk.values.len() {
                    rollback(&mut st);
                    return Err(Error::Corruption);
                }
                let value = blk.values[i].clone();
                st.cached_data_bytes += key.len() + value.len();
                st.all_entries.push(TableEntry {
                    enc_key: key,
                    value,
                });
            }
        }
        st.num_entries = st.all_entries.len();
        if !st.all_entries.is_empty() {
            let first = match decode_internal_parts(&st.all_entries[0].enc_key) {
                Ok((u, _, _)) => u.to_vec(),
                Err(_) => {
                    rollback(&mut st);
                    return Err(Error::Corruption);
                }
            };
            let last =
                match decode_internal_parts(&st.all_entries[st.all_entries.len() - 1].enc_key) {
                    Ok((u, _, _)) => u.to_vec(),
                    Err(_) => {
                        rollback(&mut st);
                        return Err(Error::Corruption);
                    }
                };
            st.cached_smallest = first;
            st.cached_largest = last;
        }
        st.entries_loaded = true;
        Ok(())
    }

    /// Number of decoded entries (0 until [`TableReader::ensure_entries`]).
    pub fn num_entries(&self) -> usize {
        lock(&self.inner.entries).num_entries
    }

    /// Whether [`TableReader::ensure_entries`] has completed.
    pub fn entries_loaded(&self) -> bool {
        lock(&self.inner.entries).entries_loaded
    }

    /// Borrow-free snapshot of all decoded entries.
    pub fn entries(&self) -> Result<Vec<TableEntry>> {
        self.ensure_entries()?;
        let st = lock(&self.inner.entries);
        Ok(st.all_entries.clone())
    }

    /// Block index entries (metadata parsed at open).
    pub fn index(&self) -> &[IndexEntry] {
        &self.inner.index
    }

    fn find_start_block(&self, user_key: &[u8]) -> Result<Option<usize>> {
        let mut lo = 0usize;
        let mut hi = self.inner.index.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            let (u, _, _) = decode_internal_parts(&self.inner.index[mid].last_key)
                .map_err(|_| Error::Corruption)?;
            if compare_user(u, user_key).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo >= self.inner.index.len() {
            Ok(None)
        } else {
            Ok(Some(lo))
        }
    }

    /// Bloom pre-check (no false negatives; empty filter passes).
    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        if self.inner.filter_bits.is_empty() {
            return true;
        }
        let nbits = (self.inner.filter_bits.len().saturating_mul(8)) as u32;
        if nbits == 0 {
            return true;
        }
        let h64 = wyhash_with_seed(0, user_key);
        let mut h = (h64 as u32) ^ ((h64 >> 32) as u32);
        let delta = h.rotate_left(15);
        for _ in 0..self.inner.filter_probes {
            let bitpos = h % nbits;
            if (self.inner.filter_bits[(bitpos >> 3) as usize] >> (bitpos & 7)) & 1 == 0 {
                return false;
            }
            h = h.wrapping_add(delta);
        }
        true
    }

    /// Version chain fragment for `user_key` visible at `snapshot`.
    ///
    /// Returns `Ok(None)` when the table contributes nothing (callers should
    /// continue into deeper levels). Unterminated merge-only chains return
    /// `Ok(Some(chain))` with `terminated == false`.
    pub fn get_chain(
        &self,
        user_key: &[u8],
        snapshot: SequenceNum,
    ) -> Result<Option<crate::keys::Chain>> {
        use crate::keys::{Chain, Kind};
        if !self.may_contain(user_key) {
            return Ok(None);
        }
        let Some(start) = self.find_start_block(user_key)? else {
            return Ok(None);
        };
        let mut chain = Chain::default();
        let mut cur_seq = snapshot;
        for bi in start..self.inner.index.len() {
            let blk = self.decode_data_block(bi)?;
            let mut lo = 0usize;
            let mut hi = blk.keys.len();
            while lo < hi {
                let mid = (lo + hi) / 2;
                let (u, _, _) =
                    decode_internal_parts(&blk.keys[mid]).map_err(|_| Error::Corruption)?;
                if compare_user(u, user_key).is_lt() {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut idx = lo;
            let mut spill = false;
            while idx < blk.keys.len() {
                let (u, seq, kind) =
                    decode_internal_parts(&blk.keys[idx]).map_err(|_| Error::Corruption)?;
                if u != user_key {
                    break;
                }
                if idx == blk.keys.len() - 1 {
                    spill = true;
                }
                if idx >= blk.values.len() {
                    return Err(Error::Corruption);
                }
                if seq > cur_seq {
                    idx += 1;
                    continue;
                }
                match kind {
                    Kind::SET => {
                        chain.base = blk.values[idx].clone();
                        chain.base_seq = seq;
                        chain.has_base = true;
                        chain.terminated = true;
                        return Ok(Some(chain));
                    }
                    Kind::MERGE => {
                        chain.merges.push(blk.values[idx].clone());
                        chain.merge_seqs.push(seq);
                        if seq == 0 {
                            chain.terminated = true;
                            return Ok(Some(chain));
                        }
                        cur_seq = seq - 1;
                    }
                    Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => {
                        chain.deleted = true;
                        chain.terminated = true;
                        return Ok(Some(chain));
                    }
                    _ => {
                        if seq == 0 {
                            chain.terminated = true;
                            return Ok(Some(chain));
                        }
                        cur_seq = seq - 1;
                    }
                }
                idx += 1;
            }
            if !spill {
                break;
            }
        }
        if !chain.terminated && chain.merges.is_empty() {
            Ok(None)
        } else {
            Ok(Some(chain))
        }
    }

    /// Point lookup with the default merger (`NotFound` when absent/deleted).
    pub fn get(&self, user_key: &[u8], snapshot: SequenceNum) -> Result<Vec<u8>> {
        let chain = self.get_chain(user_key, snapshot)?;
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

    /// Chain-aware tombstone shadow check (dual of [`TableReader::get_chain`]).
    pub fn is_shadowed(&self, user_key: &[u8], snapshot: SequenceNum) -> Result<bool> {
        use crate::keys::Kind;
        if !self.may_contain(user_key) {
            return Ok(false);
        }
        let Some(start) = self.find_start_block(user_key)? else {
            return Ok(false);
        };
        for bi in start..self.inner.index.len() {
            let blk = self.decode_data_block(bi)?;
            let mut lo = 0usize;
            let mut hi = blk.keys.len();
            while lo < hi {
                let mid = (lo + hi) / 2;
                let (u, _, _) =
                    decode_internal_parts(&blk.keys[mid]).map_err(|_| Error::Corruption)?;
                if compare_user(u, user_key).is_lt() {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut idx = lo;
            let mut spill = false;
            while idx < blk.keys.len() {
                let (u, seq, kind) =
                    decode_internal_parts(&blk.keys[idx]).map_err(|_| Error::Corruption)?;
                if u != user_key {
                    break;
                }
                if idx == blk.keys.len() - 1 {
                    spill = true;
                }
                if seq > snapshot {
                    idx += 1;
                    continue;
                }
                match kind {
                    Kind::SET => return Ok(false),
                    Kind::MERGE => {
                        idx += 1;
                        continue;
                    }
                    Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => return Ok(true),
                    _ => {
                        idx += 1;
                        continue;
                    }
                }
            }
            if !spill {
                break;
            }
        }
        Ok(false)
    }

    /// Decode and cache all entries, returning aggregate stats.
    pub fn stats(&self) -> Result<Stats> {
        self.ensure_entries()?;
        let st = lock(&self.inner.entries);
        Ok(Stats {
            num_entries: st.num_entries,
            data_bytes: st.cached_data_bytes,
            file_bytes: self.file_len(),
            smallest_user: st.cached_smallest.clone(),
            largest_user: st.cached_largest.clone(),
        })
    }

    /// Bloom check, falling back to a decoded prefix scan when `prefix_extractor`
    /// is provided.
    pub fn may_contain_prefix(
        &self,
        user_key: &[u8],
        prefix_extractor: Option<PrefixExtractor<'_>>,
    ) -> Result<bool> {
        if self.may_contain(user_key) {
            return Ok(true);
        }
        let Some(extract) = prefix_extractor else {
            return Ok(false);
        };
        let pfx = extract(user_key);
        self.ensure_entries()?;
        let st = lock(&self.inner.entries);
        for e in &st.all_entries {
            let Ok((u, _, _)) = decode_internal_parts(&e.enc_key) else {
                continue;
            };
            if extract(u) == pfx {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Ensure entries are decoded and create a full-scan cursor.
    pub fn new_iterator(&self) -> Result<TableIterator> {
        self.ensure_entries()?;
        let entries = {
            let st = lock(&self.inner.entries);
            st.all_entries.clone()
        };
        Ok(TableIterator::new(entries))
    }

    /// Create a lazily decoded block-at-a-time cursor (initial invalid).
    pub fn block_iterator(&self) -> BlockIterator {
        BlockIterator::new(self.clone())
    }
}
