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

mod reader;
