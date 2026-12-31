//! Low-level DB helpers: internal-key decoding, path layout, blob/cache keys,
//! table filters and small conversion adapters.
//!
//! Helpers here are pure (or filesystem-local) and never lock the database.

use crate::blockprop::{Filter, PrefixFilter, TableProperties};
use crate::compaction::BuildOptions;
use crate::errors::{Error, Result};
use crate::keys::{compare_user, Kind, SequenceNum, TRAILER_LEN};
use crate::lazy_iter::LazyIterator;
use crate::locks::LockError;
use crate::manifest::FileMeta;
use crate::memtable::MemTable;
use crate::merge_iter::OwnedEntry;
use crate::options::Options;
use crate::table_reader::TableReader;
use std::cmp::Ordering;
use std::fs;

pub(super) fn decode_internal_borrowed(enc: &[u8]) -> Result<(&[u8], SequenceNum, Kind)> {
    if enc.len() < TRAILER_LEN {
        return Err(Error::Corruption);
    }
    let ulen = enc.len() - TRAILER_LEN;
    let mut t = [0u8; 8];
    t.copy_from_slice(&enc[ulen..]);
    let trailer = u64::from_le_bytes(t);
    Ok((&enc[..ulen], trailer >> 8, Kind((trailer & 0xff) as u8)))
}

pub(super) fn io_error(e: &std::io::Error) -> Error {
    Error::from_io(e)
}

pub(super) fn map_lock_err(err: LockError) -> Error {
    match err {
        LockError::Conflict => Error::LockConflict,
        LockError::Deadlock => Error::Deadlock,
    }
}

pub(super) fn is_missing_error(e: &Error) -> bool {
    match e {
        Error::NotFound => true,
        Error::Io { kind, .. } => *kind == std::io::ErrorKind::NotFound,
        _ => false,
    }
}

pub(super) fn join_path(dir: &str, file: &str) -> String {
    if dir.is_empty() {
        return file.to_string();
    }
    if dir.ends_with('/') {
        format!("{}{}", dir, file)
    } else {
        format!("{}/{}", dir, file)
    }
}

pub(super) fn sst_path(dir: &str, file_num: u64) -> String {
    join_path(dir, &format!("{}.sst", file_num))
}

pub(super) fn sst_stats_path(dir: &str, file_num: u64) -> String {
    join_path(dir, &crate::filenames::format_sst_stats(file_num))
}

/// Removes both the SST and its optional sidecar (missing files ignored).
#[allow(dead_code)]
pub(super) fn remove_table_artifacts(dir: &str, file_num: u64) {
    let _ = fs::remove_file(sst_path(dir, file_num));
    let _ = fs::remove_file(sst_stats_path(dir, file_num));
}

pub(super) fn wal_path(dir: &str, file_num: u64) -> String {
    join_path(dir, &format!("{}.log", file_num))
}

pub(super) fn blob_path(dir: &str, file_num: u64) -> String {
    join_path(dir, &format!("BLOB-{}.blob", file_num))
}

pub(super) fn fsync_path(path: &str) -> Result<()> {
    let f = fs::OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|e| io_error(&e))?;
    f.sync_all().map_err(|e| io_error(&e))?;
    Ok(())
}

pub(super) fn sst_cache_key(file_num: u64) -> Vec<u8> {
    format!("sst-{}", file_num).into_bytes()
}

pub(super) fn blob_cache_key(file_num: u64) -> Vec<u8> {
    format!("blob-{}", file_num).into_bytes()
}

pub(super) fn write_file(path: &str, data: &[u8]) -> Result<()> {
    fs::write(path, data).map_err(|e| io_error(&e))
}

pub(super) fn finish_found(v: Option<Vec<u8>>) -> Result<Vec<u8>> {
    match v {
        Some(out) => Ok(out),
        None => Err(Error::NotFound),
    }
}

/// Read all entries from a table reader, ensuring decode.
pub(super) fn read_all_entries(r: &TableReader) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let entries = r.entries()?;
    Ok(entries.into_iter().map(|e| (e.enc_key, e.value)).collect())
}

pub(super) fn add_memtable_snapshot(lazy: &mut LazyIterator, m: Option<&MemTable>) {
    let Some(m) = m else { return };
    if m.count() == 0 {
        return;
    }
    let mut it = m.iterator();
    let mut list = Vec::new();
    while it.valid() {
        list.push(OwnedEntry {
            enc_key: it.key().to_vec(),
            value: it.value().to_vec(),
        });
        it.next();
    }
    if !list.is_empty() {
        lazy.add_owned_entries(list);
    }
}

pub(super) fn table_passes_filter(r: &TableReader, flt: &Filter) -> Result<bool> {
    let mut it = r.block_iterator();
    it.seek_to_first()?;
    let mut first: Option<Vec<u8>> = None;
    let mut last: Option<Vec<u8>> = None;
    let mut count: usize = 0;
    let mut data_bytes: u64 = 0;
    while it.valid() {
        let enc = it.key();
        let val = it.value();
        let (uk, _s, _k) = decode_internal_borrowed(enc).map_err(|_| Error::Corruption)?;
        count += 1;
        data_bytes += (enc.len() + val.len()) as u64;
        if first.is_none() {
            first = Some(uk.to_vec());
        }
        last = Some(uk.to_vec());
        it.next()?;
    }
    let props = TableProperties {
        num_entries: count,
        data_bytes,
        smallest_user: first,
        largest_user: last,
    };
    Ok(flt.intersects(&props))
}

pub(super) fn file_relevant_for_iter(
    fm: &FileMeta,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
    prefix: Option<&[u8]>,
) -> bool {
    let (sm, _, _) = match decode_internal_borrowed(&fm.smallest_enc) {
        Ok(v) => v,
        Err(_) => return true,
    };
    let (lg, _, _) = match decode_internal_borrowed(&fm.largest_enc) {
        Ok(v) => v,
        Err(_) => return true,
    };
    if let Some(lo) = lower {
        if compare_user(lg, lo) == Ordering::Less {
            return false;
        }
    }
    if let Some(up) = upper {
        if compare_user(sm, up) != Ordering::Less {
            return false;
        }
    }
    if let Some(pfx) = prefix {
        let pf = PrefixFilter::new(pfx);
        let flt = pf.filter();
        let props = TableProperties {
            num_entries: 0,
            data_bytes: 0,
            smallest_user: Some(sm.to_vec()),
            largest_user: Some(lg.to_vec()),
        };
        if !flt.intersects(&props) {
            return false;
        }
    }
    true
}

pub(super) fn file_in_range(fm: &FileMeta, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
    if start.is_none() && end.is_none() {
        return true;
    }
    let (sm, _, _) = match decode_internal_borrowed(&fm.smallest_enc) {
        Ok(v) => v,
        Err(_) => return true,
    };
    let (lg, _, _) = match decode_internal_borrowed(&fm.largest_enc) {
        Ok(v) => v,
        Err(_) => return true,
    };
    if let Some(st) = start {
        if compare_user(lg, st) == Ordering::Less {
            return false;
        }
    }
    if let Some(en) = end {
        if compare_user(sm, en) != Ordering::Less {
            return false;
        }
    }
    true
}

pub(super) fn build_opts(opts: &Options) -> BuildOptions {
    BuildOptions {
        block_size: opts.block_size,
        compression: opts.compression,
        zstd_level: opts.zstd_level,
        target_file_size: opts.target_file_size,
    }
}

pub(super) fn verify_table_if_paranoid(opts: &Options, dirname: &str, file_num: u64) -> Result<()> {
    if !opts.paranoid_checks {
        return Ok(());
    }
    let sp = sst_path(dirname, file_num);
    let r = TableReader::open_file(&sp)?;
    drop(r);
    Ok(())
}
