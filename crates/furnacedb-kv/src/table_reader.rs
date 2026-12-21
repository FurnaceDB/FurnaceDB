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

use std::collections::{HashMap, VecDeque};
use std::fs::File;
#[cfg(not(any(unix, windows)))]
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::errors::{Error, Result};
use crate::keys::{
    compare_encoded, compare_encoded_strict, compare_user, decode_internal_parts, SequenceNum,
};
use crate::merger::assemble_default;
use crate::sstable::{
    decode_block, decode_block_handle, verify_block, DecodedBlock, IndexEntry, TableEntry,
    FOOTER_LEN, SST_MAGIC,
};
use crate::util::{get_u32_le, get_u64_le, wyhash_with_seed};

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
    decoded_cache: Option<(DecodedBlockCache, u64)>,
}

/// Bounded cache of verified, decoded SST data blocks shared by DB readers.
///
/// Keys are `(file_num, block_index)`; values are immutable decoded blocks
/// behind an `Arc`, so a cache hit returns without file I/O, decompression,
/// CRC verification or block parsing. Capacity is measured in estimated
/// decoded bytes; blocks larger than the budget are decoded but not cached.
#[derive(Clone)]
pub(crate) struct DecodedBlockCache {
    inner: Arc<Mutex<DecodedBlockCacheInner>>,
}

struct DecodedBlockCacheInner {
    capacity_bytes: usize,
    used_bytes: usize,
    next_generation: u64,
    map: HashMap<(u64, usize), CachedDecodedBlock>,
    order: VecDeque<((u64, usize), u64)>,
    hits: u64,
    misses: u64,
}

struct CachedDecodedBlock {
    block: Arc<DecodedBlock>,
    size: usize,
    generation: u64,
}

fn decoded_block_size(block: &DecodedBlock) -> usize {
    // Include a conservative per-entry Vec/header allowance so the byte budget
    // tracks real heap usage instead of only payload bytes.
    let mut bytes = 32usize;
    for k in &block.keys {
        bytes = bytes.saturating_add(k.len().saturating_add(24));
    }
    for v in &block.values {
        bytes = bytes.saturating_add(v.len().saturating_add(24));
    }
    bytes
}

impl DecodedBlockCache {
    pub(crate) fn new(capacity_bytes: usize) -> Self {
        DecodedBlockCache {
            inner: Arc::new(Mutex::new(DecodedBlockCacheInner {
                capacity_bytes,
                used_bytes: 0,
                next_generation: 1,
                map: HashMap::new(),
                order: VecDeque::new(),
                hits: 0,
                misses: 0,
            })),
        }
    }

    pub(crate) fn lookup(&self, file_num: u64, block_idx: usize) -> Option<Arc<DecodedBlock>> {
        let mut inner = lock(&self.inner);
        if inner.capacity_bytes == 0 {
            return None;
        }
        let key = (file_num, block_idx);
        if let Some(block) = inner.map.get(&key).map(|entry| entry.block.clone()) {
            inner.hits += 1;
            return Some(block);
        }
        inner.misses += 1;
        None
    }

    pub(crate) fn insert(&self, file_num: u64, block_idx: usize, block: Arc<DecodedBlock>) {
        let size = decoded_block_size(&block);
        let mut inner = lock(&self.inner);
        if inner.capacity_bytes == 0 || size > inner.capacity_bytes {
            return;
        }
        let key = (file_num, block_idx);
        if inner.map.contains_key(&key) {
            return;
        }
        while inner.used_bytes.saturating_add(size) > inner.capacity_bytes {
            let Some((old_key, generation)) = inner.order.pop_front() else {
                break;
            };
            let evict = inner
                .map
                .get(&old_key)
                .is_some_and(|entry| entry.generation == generation);
            if evict {
                if let Some(removed) = inner.map.remove(&old_key) {
                    inner.used_bytes = inner.used_bytes.saturating_sub(removed.size);
                }
            }
        }
        if inner.used_bytes.saturating_add(size) > inner.capacity_bytes {
            return;
        }
        let generation = inner.next_generation;
        inner.next_generation = inner.next_generation.wrapping_add(1);
        inner.used_bytes += size;
        inner.order.push_back((key, generation));
        inner.map.insert(
            key,
            CachedDecodedBlock {
                block,
                size,
                generation,
            },
        );
    }

    pub(crate) fn invalidate_file(&self, file_num: u64) {
        let mut inner = lock(&self.inner);
        let keys: Vec<(u64, usize)> = inner
            .map
            .keys()
            .filter(|(file, _)| *file == file_num)
            .copied()
            .collect();
        for key in keys {
            if let Some(removed) = inner.map.remove(&key) {
                inner.used_bytes = inner.used_bytes.saturating_sub(removed.size);
            }
        }
    }

    pub(crate) fn clear(&self) {
        let mut inner = lock(&self.inner);
        inner.map.clear();
        inner.order.clear();
        inner.used_bytes = 0;
    }

    pub(crate) fn hits(&self) -> u64 {
        lock(&self.inner).hits
    }

    pub(crate) fn misses(&self) -> u64 {
        lock(&self.inner).misses
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        lock(&self.inner).map.len()
    }

    #[cfg(test)]
    pub(crate) fn used_bytes(&self) -> usize {
        lock(&self.inner).used_bytes
    }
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

fn range_in(total: usize, off: usize, size: usize, trailer: usize) -> bool {
    if off > total {
        return false;
    }
    let rem = total - off;
    if size > rem {
        return false;
    }
    trailer <= rem - size
}

#[cfg(unix)]
fn read_file_range(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let pos = off.checked_add(done as u64).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "file offset overflow")
        })?;
        match file.read_at(&mut buf[done..], pos) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "short positional read",
                ));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn read_file_range(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let pos = off.checked_add(done as u64).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "file offset overflow")
        })?;
        match file.seek_read(&mut buf[done..], pos) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "short positional read",
                ));
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn read_file_range(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<()> {
    let mut clone = file.try_clone()?;
    clone.seek(SeekFrom::Start(off))?;
    clone.read_exact(buf)
}

fn read_range_copy(
    data: Option<&[u8]>,
    file: Option<&File>,
    total: usize,
    off: usize,
    length: usize,
) -> Result<Vec<u8>> {
    if !range_in(total, off, length, 0) {
        return Err(Error::Corruption);
    }
    if length == 0 {
        return Ok(Vec::new());
    }
    if let Some(data) = data {
        return Ok(data[off..off + length].to_vec());
    }
    let Some(file) = file else {
        return Err(Error::Corruption);
    };
    let mut buf = vec![0u8; length];
    read_file_range(file, off as u64, &mut buf).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::Corruption
        } else {
            Error::from_io(&e)
        }
    })?;
    Ok(buf)
}

struct ParsedHeader {
    filter_bits: Vec<u8>,
    filter_probes: u8,
    index: Vec<IndexEntry>,
}

fn parse_header(data: Option<&[u8]>, file: Option<&File>, total: usize) -> Result<ParsedHeader> {
    if total < FOOTER_LEN {
        return Err(Error::Corruption);
    }
    let footer = read_range_copy(data, file, total, total - FOOTER_LEN, FOOTER_LEN)
        .map_err(|_| Error::Corruption)?;
    let ioff64 = get_u64_le(&footer, 0).ok_or(Error::Corruption)?;
    let ilen64 = get_u64_le(&footer, 8).ok_or(Error::Corruption)?;
    let foff64 = get_u64_le(&footer, 16).ok_or(Error::Corruption)?;
    let flen64 = get_u64_le(&footer, 24).ok_or(Error::Corruption)?;
    let mg = get_u64_le(&footer, 32).ok_or(Error::Corruption)?;
    if mg != SST_MAGIC {
        return Err(Error::Corruption);
    }
    let max_int = usize::MAX as u64;
    if ioff64 > max_int || ilen64 > max_int || foff64 > max_int || flen64 > max_int {
        return Err(Error::Corruption);
    }
    let (ioff, ilen) = (ioff64 as usize, ilen64 as usize);
    let (foff, flen) = (foff64 as usize, flen64 as usize);
    if !range_in(total, foff, flen, 5) {
        return Err(Error::Corruption);
    }
    let fraw = read_range_copy(data, file, total, foff, flen + 5).map_err(|_| Error::Corruption)?;
    let fdata = verify_block(&fraw)?;
    if fdata.len() < 5 {
        return Err(Error::Corruption);
    }
    let blen64 = u64::from(get_u32_le(&fdata, 0).ok_or(Error::Corruption)?);
    if blen64 > max_int {
        return Err(Error::Corruption);
    }
    let blen = blen64 as usize;
    if !range_in(fdata.len(), 4, blen, 1) {
        return Err(Error::Corruption);
    }
    let filter_bits = fdata[4..4 + blen].to_vec();
    let filter_probes = fdata[4 + blen];
    if !range_in(total, ioff, ilen, 5) {
        return Err(Error::Corruption);
    }
    let iraw = read_range_copy(data, file, total, ioff, ilen + 5).map_err(|_| Error::Corruption)?;
    let idata = verify_block(&iraw)?;
    let idx = decode_block(&idata).map_err(|_| Error::Corruption)?;
    let mut index = Vec::new();
    for (i, key) in idx.keys.iter().enumerate() {
        if i >= idx.values.len() {
            return Err(Error::Corruption);
        }
        let (dh, _) = decode_block_handle(&idx.values[i]).map_err(|_| Error::Corruption)?;
        index.push(IndexEntry {
            last_key: key.clone(),
            handle: dh,
        });
    }
    Ok(ParsedHeader {
        filter_bits,
        filter_probes,
        index,
    })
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
            decoded_cache: None,
        }),
    })
}

fn open_table_reader_handle(
    file: File,
    path: Option<PathBuf>,
    decoded_cache: Option<(DecodedBlockCache, u64)>,
) -> Result<TableReader> {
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
            decoded_cache,
        }),
    })
}

/// Open a file-backed table reader (metadata-only until blocks are read).
pub fn open_table_reader_file(path: impl AsRef<Path>) -> Result<TableReader> {
    let path_ref = path.as_ref();
    let file = File::open(path_ref).map_err(|e| Error::from_io(&e))?;
    open_table_reader_handle(file, Some(path_ref.to_path_buf()), None)
}

fn open_table_reader_file_cached(
    path: impl AsRef<Path>,
    file_num: u64,
    cache: DecodedBlockCache,
) -> Result<TableReader> {
    let path_ref = path.as_ref();
    let file = File::open(path_ref).map_err(|e| Error::from_io(&e))?;
    open_table_reader_handle(file, Some(path_ref.to_path_buf()), Some((cache, file_num)))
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

    /// Open a file-backed reader wired to a shared decoded-block cache.
    pub(crate) fn open_file_cached(
        path: impl AsRef<Path>,
        file_num: u64,
        cache: DecodedBlockCache,
    ) -> Result<Self> {
        open_table_reader_file_cached(path, file_num, cache)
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
            let reopened = match &self.inner.decoded_cache {
                Some((cache, file_num)) => {
                    open_table_reader_file_cached(path, *file_num, cache.clone())
                }
                None => open_table_reader_file(path),
            };
            if let Ok(reader) = reopened {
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
                    if let Ok(reader) =
                        open_table_reader_handle(handle, None, self.inner.decoded_cache.clone())
                    {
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

    fn decode_data_block(&self, block_idx: usize) -> Result<Arc<DecodedBlock>> {
        if block_idx >= self.inner.index.len() {
            return Err(Error::Corruption);
        }
        if let Some((cache, file_num)) = &self.inner.decoded_cache {
            if let Some(block) = cache.lookup(*file_num, block_idx) {
                return Ok(block);
            }
        }
        let block = Arc::new(self.decode_data_block_uncached(block_idx)?);
        if let Some((cache, file_num)) = &self.inner.decoded_cache {
            cache.insert(*file_num, block_idx, block.clone());
        }
        Ok(block)
    }

    fn decode_data_block_uncached(&self, block_idx: usize) -> Result<DecodedBlock> {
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
        if let Some(data) = &self.inner.data {
            let braw = &data[hoff..hoff + hlen + 5];
            let bdata = verify_block(braw)?;
            return decode_block(&bdata);
        }
        let braw = self.read_range_copy(hoff, hlen + 5)?;
        let bdata = verify_block(&braw)?;
        decode_block(&bdata)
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
            for (i, key) in blk.keys.iter().enumerate() {
                if i >= blk.values.len() {
                    rollback(&mut st);
                    return Err(Error::Corruption);
                }
                let value = blk.values[i].clone();
                st.cached_data_bytes += key.len() + value.len();
                st.all_entries.push(TableEntry {
                    enc_key: key.clone(),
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
                        chain.has_base = true;
                        chain.terminated = true;
                        return Ok(Some(chain));
                    }
                    Kind::MERGE => {
                        chain.merges.push(blk.values[idx].clone());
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
        let valid = !entries.is_empty();
        Ok(TableIterator {
            entries,
            pos: 0,
            valid,
        })
    }

    /// Create a lazily decoded block-at-a-time cursor (initial invalid).
    pub fn block_iterator(&self) -> BlockIterator {
        BlockIterator {
            reader: self.clone(),
            block_idx: 0,
            block: None,
            pos: 0,
            valid_flag: false,
        }
    }
}

/// Table statistics returned by [`TableReader::stats`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub num_entries: usize,
    pub data_bytes: usize,
    pub file_bytes: usize,
    pub smallest_user: Vec<u8>,
    pub largest_user: Vec<u8>,
}

/// Full-scan cursor over an eagerly decoded table.
pub struct TableIterator {
    entries: Vec<TableEntry>,
    pos: usize,
    valid: bool,
}

impl TableIterator {
    pub fn seek_to_first(&mut self) {
        self.pos = 0;
        self.valid = !self.entries.is_empty();
    }

    pub fn seek_to_last(&mut self) {
        if self.entries.is_empty() {
            self.valid = false;
            return;
        }
        self.pos = self.entries.len() - 1;
        self.valid = true;
    }

    pub fn seek_ge(&mut self, enc_key: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_encoded(&self.entries[mid].enc_key, enc_key).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        self.pos = lo;
        self.valid = lo < self.entries.len();
    }

    pub fn seek_lt(&mut self, enc_key: &[u8]) {
        let mut lo = 0usize;
        let mut hi = self.entries.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if compare_encoded(&self.entries[mid].enc_key, enc_key).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            self.valid = false;
            return;
        }
        self.pos = lo - 1;
        self.valid = true;
    }

    pub fn valid(&self) -> bool {
        self.valid
    }

    pub fn next(&mut self) {
        if !self.valid {
            return;
        }
        self.pos += 1;
        if self.pos >= self.entries.len() {
            self.valid = false;
        }
    }

    pub fn prev(&mut self) {
        if !self.valid {
            return;
        }
        if self.pos == 0 {
            self.valid = false;
            return;
        }
        self.pos -= 1;
    }

    pub fn key(&self) -> &[u8] {
        if !self.valid || self.pos >= self.entries.len() {
            return &[];
        }
        &self.entries[self.pos].enc_key
    }

    pub fn value(&self) -> &[u8] {
        if !self.valid || self.pos >= self.entries.len() {
            return &[];
        }
        &self.entries[self.pos].value
    }
}

/// Block-at-a-time cursor over a [`TableReader`] that decodes only visited
/// blocks; used by lazy merge iteration and streaming compaction.
pub struct BlockIterator {
    reader: TableReader,
    block_idx: usize,
    block: Option<Arc<DecodedBlock>>,
    pos: usize,
    valid_flag: bool,
}

impl BlockIterator {
    fn clear_block(&mut self) {
        self.block = None;
        self.valid_flag = false;
        self.pos = 0;
    }

    fn load_block(&mut self, idx: usize) -> Result<()> {
        self.block = None;
        self.valid_flag = false;
        self.pos = 0;
        let blk = self.reader.decode_data_block(idx)?;
        self.block = Some(blk);
        self.block_idx = idx;
        Ok(())
    }

    fn block_len(&self) -> usize {
        self.block.as_ref().map(|b| b.keys.len()).unwrap_or(0)
    }

    fn lower_bound_in_block(&self, target: &[u8]) -> Result<usize> {
        let Some(block) = &self.block else {
            return Err(Error::Corruption);
        };
        let mut lo = 0usize;
        let mut hi = block.keys.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&block.keys[mid], target)?;
            if ord.is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    /// Whether the cursor points at a valid entry.
    pub fn valid(&self) -> bool {
        self.valid_flag
    }

    /// Current encoded internal key (empty slice when invalid).
    pub fn key(&self) -> &[u8] {
        match &self.block {
            Some(b) if self.pos < b.keys.len() => &b.keys[self.pos],
            _ => &[],
        }
    }

    /// Current value (empty slice when invalid).
    pub fn value(&self) -> &[u8] {
        match &self.block {
            Some(b) if self.pos < b.values.len() => &b.values[self.pos],
            _ => &[],
        }
    }

    pub fn seek_to_first(&mut self) -> Result<()> {
        self.clear_block();
        for bi in 0..self.reader.inner.index.len() {
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = 0;
                self.valid_flag = true;
                return Ok(());
            }
        }
        Ok(())
    }

    pub fn seek_to_last(&mut self) -> Result<()> {
        self.clear_block();
        for bi in (0..self.reader.inner.index.len()).rev() {
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = self.block_len() - 1;
                self.valid_flag = true;
                return Ok(());
            }
        }
        Ok(())
    }

    pub fn seek_ge(&mut self, target: &[u8]) -> Result<()> {
        let n = self.reader.inner.index.len();
        if n == 0 {
            self.clear_block();
            return Ok(());
        }
        let mut lo = 0usize;
        let mut hi = n;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&self.reader.inner.index[mid].last_key, target)?;
            if ord.is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        for bi in lo..n {
            self.load_block(bi)?;
            let p = self.lower_bound_in_block(target)?;
            if p < self.block_len() {
                self.pos = p;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }

    pub fn seek_lt(&mut self, target: &[u8]) -> Result<()> {
        let n = self.reader.inner.index.len();
        if n == 0 {
            self.clear_block();
            return Ok(());
        }
        let mut lo = 0usize;
        let mut hi = n;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let ord = compare_encoded_strict(&self.reader.inner.index[mid].last_key, target)?;
            if ord.is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo >= n {
            return self.seek_to_last();
        }
        self.load_block(lo)?;
        let p = self.lower_bound_in_block(target)?;
        if p > 0 {
            self.pos = p - 1;
            self.valid_flag = true;
            return Ok(());
        }
        for bi in (0..lo).rev() {
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = self.block_len() - 1;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<()> {
        if !self.valid_flag {
            return Ok(());
        }
        if self.pos + 1 < self.block_len() {
            self.pos += 1;
            return Ok(());
        }
        for bi in self.block_idx + 1..self.reader.inner.index.len() {
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = 0;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }

    pub fn prev(&mut self) -> Result<()> {
        if !self.valid_flag {
            return Ok(());
        }
        if self.pos > 0 {
            self.pos -= 1;
            return Ok(());
        }
        for bi in (0..self.block_idx).rev() {
            self.load_block(bi)?;
            if self.block_len() > 0 {
                self.pos = self.block_len() - 1;
                self.valid_flag = true;
                return Ok(());
            }
        }
        self.valid_flag = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::Compression;
    use crate::keys::{encode_key, Kind};
    use crate::sstable::TableBuilder;

    fn build_sample_table(block_size: usize, comp: Compression) -> Vec<u8> {
        let mut b = TableBuilder::with_compression(block_size, comp);
        let entries = [
            ("a", 3u64, "va3"),
            ("a", 2, "va2"),
            ("b", 2, "vb2"),
            ("c", 1, "vc1"),
            ("d", 5, "vd5"),
            ("d", 4, "vd4"),
        ];
        for (k, s, v) in entries {
            b.add(&encode_key(k.as_bytes(), s, Kind::SET), v.as_bytes())
                .unwrap();
        }
        b.finish().unwrap()
    }

    fn temp_dir(name: &str) -> PathBuf {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "furnacedb-kv-{}-{}-{}",
            name,
            std::process::id(),
            n
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn sstable_builder_reader_all_codecs() {
        for comp in [
            Compression::None,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let data = build_sample_table(64, comp);
            let r = open_table_reader(&data).unwrap();
            assert!(!r.index().is_empty());
            assert_eq!(r.num_entries(), 0);
            r.ensure_entries().unwrap();
            assert_eq!(r.num_entries(), 6);
            assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"va3");
            assert_eq!(r.get(b"a", 2).unwrap(), b"va2");
            assert_eq!(r.get(b"zzz", u64::MAX), Err(Error::NotFound));
            let st = r.stats().unwrap();
            assert_eq!(st.num_entries, 6);
            assert!(st.data_bytes > 0);
            assert_eq!(st.file_bytes, data.len());
            assert_eq!(st.smallest_user, b"a");
            assert_eq!(st.largest_user, b"d");
        }
    }

    #[test]
    fn sstable_block_iterator_memory_and_file() {
        let data = build_sample_table(64, Compression::Snappy);
        let dir = temp_dir("tbl");
        let path = dir.join("t.sst");
        std::fs::write(&path, &data).unwrap();
        let mem_r = open_table_reader(&data).unwrap();
        let file_r = open_table_reader_file(&path).unwrap();
        let oracle = open_table_reader(&data).unwrap();
        oracle.ensure_entries().unwrap();
        let all = oracle.entries().unwrap();
        for (name, r) in [("mem", &mem_r), ("file", &file_r)] {
            let mut it = r.block_iterator();
            it.seek_to_first().unwrap();
            let mut i = 0usize;
            while it.valid() {
                assert!(i < all.len());
                assert_eq!(it.key(), all[i].enc_key.as_slice(), "{name} fwd {i}");
                i += 1;
                it.next().unwrap();
            }
            assert_eq!(i, all.len(), "{name}");
            it.seek_to_last().unwrap();
            let mut i = all.len() as isize - 1;
            while it.valid() {
                assert_eq!(it.key(), all[i as usize].enc_key.as_slice());
                i -= 1;
                it.prev().unwrap();
            }
            assert_eq!(i, -1);
            for (idx, e) in all.iter().enumerate() {
                it.seek_ge(&e.enc_key).unwrap();
                assert!(it.valid());
                assert_eq!(it.key(), e.enc_key.as_slice());
                it.seek_lt(&e.enc_key).unwrap();
                if idx == 0 {
                    assert!(!it.valid());
                } else {
                    assert!(it.valid());
                    assert_eq!(it.key(), all[idx - 1].enc_key.as_slice());
                }
            }
            assert!(
                !r.entries_loaded(),
                "{name}: block scan triggered eager decode"
            );
        }
        // Reopen clones both memory and file readers.
        assert_eq!(mem_r.reopen().unwrap().get(b"b", u64::MAX).unwrap(), b"vb2");
        assert_eq!(
            file_r.reopen().unwrap().get(b"b", u64::MAX).unwrap(),
            b"vb2"
        );
        // TableIterator full scan.
        let mut ti = mem_r.new_iterator().unwrap();
        ti.seek_to_first();
        assert!(ti.valid());
        assert_eq!(ti.key(), all[0].enc_key.as_slice());
        ti.seek_to_last();
        assert_eq!(ti.key(), all[all.len() - 1].enc_key.as_slice());
        ti.prev();
        assert!(ti.valid());
        ti.seek_ge(&all[2].enc_key);
        assert_eq!(ti.key(), all[2].enc_key.as_slice());
        ti.seek_lt(&all[2].enc_key);
        assert_eq!(ti.key(), all[1].enc_key.as_slice());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn file_reader_concurrent_positional_reads_are_independent() {
        let data = build_sample_table(64, Compression::Snappy);
        let dir = temp_dir("pread");
        let path = dir.join("t.sst");
        std::fs::write(&path, &data).unwrap();
        let reader = open_table_reader_file(&path).unwrap();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let r = reader.clone();
                scope.spawn(move || {
                    for _ in 0..25 {
                        assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"va3");
                        assert_eq!(r.get(b"a", 2).unwrap(), b"va2");
                        assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"vb2");
                        assert_eq!(r.get(b"d", 4).unwrap(), b"vd4");
                        assert_eq!(r.get(b"zzz", u64::MAX), Err(Error::NotFound));
                        let mut it = r.block_iterator();
                        it.seek_to_first().unwrap();
                        let mut n = 0usize;
                        while it.valid() {
                            n += 1;
                            it.next().unwrap();
                        }
                        assert_eq!(n, 6);
                    }
                });
            }
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn decoded_block_cache_shared_bounded_and_invalidated() {
        let data = build_sample_table(64, Compression::Snappy);
        let dir = temp_dir("decodedcache");
        let path = dir.join("t.sst");
        std::fs::write(&path, &data).unwrap();

        // Disabled capacity never stores or counts entries.
        let zero = DecodedBlockCache::new(0);
        let r0 = TableReader::open_file_cached(&path, 5, zero.clone()).unwrap();
        assert_eq!(r0.get(b"a", u64::MAX).unwrap(), b"va3");
        assert_eq!(zero.len(), 0);
        assert_eq!(zero.used_bytes(), 0);
        assert_eq!(zero.hits(), 0);
        assert_eq!(zero.misses(), 0);

        // Hits are shared between separately opened readers for the same file.
        let cache = DecodedBlockCache::new(1 << 20);
        let r1 = TableReader::open_file_cached(&path, 7, cache.clone()).unwrap();
        assert_eq!(r1.get(b"a", u64::MAX).unwrap(), b"va3");
        assert!(cache.misses() >= 1);
        let misses_after_first = cache.misses();
        let hits_after_first = cache.hits();
        let r2 = TableReader::open_file_cached(&path, 7, cache.clone()).unwrap();
        assert_eq!(r2.get(b"a", u64::MAX).unwrap(), b"va3");
        assert!(
            cache.hits() > hits_after_first,
            "second reader should hit shared decoded block cache"
        );
        assert_eq!(
            cache.misses(),
            misses_after_first,
            "cached key must not miss again"
        );
        assert!(cache.len() >= 1 && cache.used_bytes() > 0);

        // Invalidating one file drops all of its blocks while preserving stats.
        let hits_before = cache.hits();
        cache.invalidate_file(7);
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.used_bytes(), 0);
        assert_eq!(cache.hits(), hits_before);
        assert_eq!(r1.get(b"a", u64::MAX).unwrap(), b"va3");
        assert!(cache.misses() > misses_after_first);
        cache.clear();
        assert_eq!(cache.len(), 0);

        // A budget equal to one decoded block stays bounded while decoding all.
        let probe = DecodedBlockCache::new(1 << 20);
        let rp = TableReader::open_file_cached(&path, 9, probe.clone()).unwrap();
        rp.get(b"a", u64::MAX).unwrap();
        let one_block = probe.used_bytes();
        assert!(one_block > 0);
        let bounded = DecodedBlockCache::new(one_block);
        let rb = TableReader::open_file_cached(&path, 10, bounded.clone()).unwrap();
        rb.ensure_entries().unwrap();
        assert!(
            bounded.used_bytes() <= one_block,
            "used={} budget={}",
            bounded.used_bytes(),
            one_block
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn decoded_block_cache_concurrent_readers_are_consistent() {
        let data = build_sample_table(64, Compression::Snappy);
        let dir = temp_dir("decodedcachemt");
        let path = dir.join("t.sst");
        std::fs::write(&path, &data).unwrap();
        let cache = DecodedBlockCache::new(64 * 1024);
        let reader = TableReader::open_file_cached(&path, 77, cache.clone()).unwrap();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let r = reader.clone();
                scope.spawn(move || {
                    for _ in 0..25 {
                        assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"va3");
                        assert_eq!(r.get(b"a", 2).unwrap(), b"va2");
                        assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"vb2");
                        assert_eq!(r.get(b"d", 4).unwrap(), b"vd4");
                        assert_eq!(r.get(b"zzz", u64::MAX), Err(Error::NotFound));
                    }
                });
            }
        });
        assert!(cache.len() > 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn table_reader_reopen_survives_unlink_on_linux() {
        let data = build_sample_table(64, Compression::Snappy);
        let dir = temp_dir("reopenunlink");
        let path = dir.join("gone.sst");
        std::fs::write(&path, &data).unwrap();
        let reader = open_table_reader_file(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        // Existing handle remains readable, and clones can reopen through the
        // live fd even with no pathname left on disk.
        assert_eq!(reader.get(b"b", u64::MAX).unwrap(), b"vb2");
        let reopened = reader.reopen().unwrap();
        assert_eq!(reopened.get(b"b", u64::MAX).unwrap(), b"vb2");
        let mut it = reopened.reopen().unwrap().block_iterator();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert!(it.key().starts_with(b"a"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sstable_chain_merge_and_shadow() {
        let mut tb = TableBuilder::new(64);
        for (k, seq, kind, v) in [
            ("b", 3u64, Kind::MERGE, "m3"),
            ("b", 2, Kind::SET, "b2"),
            ("c", 4, Kind::DEL, ""),
            ("c", 1, Kind::SET, "c1"),
            ("m", 3, Kind::MERGE, "m2"),
            ("m", 2, Kind::MERGE, "m1"),
            ("r", 1, Kind::SET, ""),
        ] {
            tb.add(&encode_key(k.as_bytes(), seq, kind), v.as_bytes())
                .unwrap();
        }
        let data = tb.finish().unwrap();
        let r = open_table_reader(data).unwrap();
        assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"b2,m3");
        assert_eq!(r.get(b"b", 2).unwrap(), b"b2");
        assert_eq!(r.get(b"c", u64::MAX), Err(Error::NotFound));
        assert!(r.is_shadowed(b"c", u64::MAX).unwrap());
        assert!(!r.is_shadowed(b"b", u64::MAX).unwrap());
        // Unterminated merge-only chain.
        let chain = r.get_chain(b"m", u64::MAX).unwrap().unwrap();
        assert!(!chain.terminated);
        assert_eq!(chain.merges, vec![b"m2".to_vec(), b"m1".to_vec()]);
        assert_eq!(r.get(b"m", u64::MAX).unwrap(), b"m1,m2");
        // Empty SET is visible as empty.
        assert!(r.may_contain(b"r"));
        assert_eq!(r.get(b"r", u64::MAX).unwrap(), b"");
    }

    #[test]
    fn sstable_hostile_inputs_never_panic() {
        let data = build_sample_table(64, Compression::None);
        for cut in (0..data.len()).step_by(7) {
            if let Ok(r) = open_table_reader(&data[..cut]) {
                let _ = r.ensure_entries();
                let _ = r.get(b"a", u64::MAX);
            }
        }
        assert!(open_table_reader([0u8; 40]).is_err());

        struct HostileMut {
            s: u64,
        }
        impl HostileMut {
            fn next(&mut self) -> u64 {
                let mut x = self.s;
                x ^= x >> 12;
                x ^= x << 25;
                x ^= x >> 27;
                self.s = x;
                x.wrapping_mul(2685821657736338717)
            }
            fn below(&mut self, n: usize) -> usize {
                if n == 0 {
                    return 0;
                }
                (self.next() % n as u64) as usize
            }
            fn flip(&mut self, buf: &[u8]) -> Vec<u8> {
                let mut out = buf.to_vec();
                if out.is_empty() {
                    return out;
                }
                let n = 1 + self.below(3);
                for _ in 0..n {
                    let at = self.below(out.len());
                    out[at] ^= (1 + self.below(255)) as u8;
                }
                out
            }
            fn garbage(&mut self, max_len: usize) -> Vec<u8> {
                let n = self.below(max_len + 1);
                (0..n).map(|_| self.next() as u8).collect()
            }
        }
        let mut valid = TableBuilder::new(256);
        for i in 0..10u64 {
            let uk = format!("hk0{i}");
            valid
                .add(
                    &encode_key(uk.as_bytes(), i + 1, Kind::SET),
                    format!("hv{i}").as_bytes(),
                )
                .unwrap();
        }
        let valid = valid.finish().unwrap();
        let ctx = open_table_reader(&valid).unwrap();
        ctx.ensure_entries().unwrap();
        assert_eq!(ctx.num_entries(), 10);

        let seed_base = crate::util::test_seed();
        let seed = if seed_base == 0 {
            0x4057113u64
        } else {
            seed_base.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        };
        let mut m = HostileMut { s: seed };
        for _ in 0..200 {
            let img: Vec<u8> = match m.below(4) {
                0 => {
                    let cut = m.below(valid.len() + 1);
                    valid[..cut].to_vec()
                }
                1 => m.flip(&valid),
                2 => m.garbage(128),
                _ => {
                    let cut = m.below(valid.len() + 1);
                    let mut v = valid[..cut].to_vec();
                    v.extend_from_slice(&m.garbage(32));
                    v
                }
            };
            if let Ok(rr) = open_table_reader(&img) {
                let _ = rr.ensure_entries();
                let _ = rr.get(b"hk01", u64::MAX);
                let _ = rr.block_iterator().seek_to_first();
            }
        }
    }

    #[test]
    fn zig_vector_sstables_readable() {
        for name in ["sst_none.bin", "sst_snappy.bin", "sst_lz4.bin"] {
            let path = format!(
                "{}/../../testdata/zigvec/{}",
                env!("CARGO_MANIFEST_DIR"),
                name
            );
            let want = std::fs::read(&path).unwrap();
            let r = open_table_reader(&want).unwrap();
            let v = r.get(b"d", u64::MAX).unwrap();
            assert_eq!(
                v,
                b"d9-long-value-for-compression-compressible-compressible"
            );
            assert_eq!(r.get(b"a", u64::MAX).unwrap(), b"a5");
            assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"b2,m3");
            assert_eq!(r.get(b"c", u64::MAX), Err(Error::NotFound));
        }
    }
}
