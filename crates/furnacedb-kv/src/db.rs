//! Storage engine orchestrator: memtable + WAL + SSTables + manifest +
//! compaction + snapshots + iterators + transactions hooks.
//!
//! 对应 Go: `kv/db.go`；对应 Zig: `src/kv/db.zig`。

use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::batch::Batch;
use crate::blob::{
    append_blob_record, decode_blob_handle, read_blob_record, read_blob_record_from_data,
    BlobHandle, BlobRecord,
};
use crate::blockprop::{Filter, PrefixFilter, TableProperties};
use crate::compaction::{
    build_chunk_files, chunk_bounds, gc_group_no_snaps, gc_group_with_snap, BuildOptions,
    BuiltFile, Entry, FileRoller,
};
use crate::errors::{Error, Result};
use crate::events::{CompactionInfo, FlushInfo, WalInfo};
use crate::filecache::FileCache;
use crate::iterator::{BorrowedEntry, DbIterator, IterOptions};
use crate::keys::{
    compare_encoded, compare_user, Kind, SequenceNum, MAX_SEQUENCE_NUM, TRAILER_LEN,
};
use crate::keyspan::{RangeDelStore, RangeKey, RangeKeyStore};
use crate::lazy_iter::{LazyIterOptions, LazyIterator};
use crate::manifest::{load_version, FileMeta, FormatMajorVersion, Version, NUM_LEVELS};
use crate::memtable::MemTable;
use crate::merge_iter::{MergeIter, OwnedEntry};
use crate::merger::Merger;
pub use crate::options::Snapshot;
use crate::options::{
    CheckLevelsStats, CompactionStyle, ExciseSpan, IngestStats, Metrics, Options, SstableInfo,
    WriteOptions,
};
use crate::sstable::TableBuilder;
use crate::table_reader::{DecodedBlockCache, TableReader};
use crate::util::{append_uvarint, checked_slice, decode_uvarint, BlockCache};
use crate::wal::{read_file_records, WalWriter};

/// Resolver callback used by lazy iterators for blob-handle values.
type ResolveFn = Arc<dyn Fn(&[u8], &[u8]) -> Result<Vec<u8>> + Send + Sync>;

/// 活跃事务登记（first-committer-wins 与行锁归属）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveTxn {
    pub id: u64,
    pub begin_seq: SequenceNum,
}

/// 待提交唯一索引前缀占用登记。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingUnique {
    pub owner: u64,
    pub cursor: usize,
}

/// 表统计聚合结果。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableStats {
    pub num_files: usize,
    pub num_entries: usize,
    pub total_bytes: u64,
}

/// 一个事务提交时钉住的一项已提交目录键观察值。
/// `value == None` 表示键应不存在；`Some`（包括空）表示精确字节匹配。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnSchemaCheck {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

/// 原子事务提交请求：冲突校验与 batch 应用在同一 DB 锁内完成。
pub struct TxnCommitRequest {
    pub begin_seq: SequenceNum,
    pub batch: Batch,
    pub write_keys: Vec<Vec<u8>>,
    pub read_keys: Vec<Vec<u8>>,
    pub fence_prefixes: Vec<Vec<u8>>,
    pub schemas: Vec<TxnSchemaCheck>,
    pub check_range: bool,
}

struct ReplaySpan {
    start: Vec<u8>,
    end: Vec<u8>,
    seq: SequenceNum,
}

struct DbInner {
    dirname: String,
    opts: Options,

    mem: Option<MemTable>,
    immutables: Vec<MemTable>,

    version: Version,
    next_file: u64,
    last_seq: SequenceNum,
    format_ver: FormatMajorVersion,
    wal_num: u64,
    log: WalWriter,
    snapshots: Vec<SequenceNum>,
    range_dels: RangeDelStore,
    range_keys: RangeKeyStore,
    file_cache: FileCache,
    block_cache: Option<BlockCache>,
    decoded_block_cache: DecodedBlockCache,
    closed: bool,
    dirty: bool,
    metrics: Metrics,

    recent_writes: HashMap<Vec<u8>, SequenceNum>,
    active_txns: Vec<ActiveTxn>,
    next_txn_id: u64,
    row_locks: HashMap<Vec<u8>, u64>,
    pending_unique: HashMap<Vec<u8>, PendingUnique>,
    last_range_seq: SequenceNum,

    // WAL files whose records fed the active memtable at Open; removed once
    // that memtable is flushed.
    replayed_wals: Vec<u64>,
    replay_mem_log: u64,

    // Callbacks queued under the lock and dispatched after releasing it.
    pending_events: Vec<Box<dyn FnOnce() + Send>>,
}

/// LSM 存储编排器（线程安全，Clone 廉价）。
#[derive(Clone)]
pub struct DB {
    inner: Arc<Mutex<DbInner>>,
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

fn decode_internal_borrowed(enc: &[u8]) -> Result<(&[u8], SequenceNum, Kind)> {
    if enc.len() < TRAILER_LEN {
        return Err(Error::Corruption);
    }
    let ulen = enc.len() - TRAILER_LEN;
    let mut t = [0u8; 8];
    t.copy_from_slice(&enc[ulen..]);
    let trailer = u64::from_le_bytes(t);
    Ok((&enc[..ulen], trailer >> 8, Kind((trailer & 0xff) as u8)))
}

fn io_error(e: &std::io::Error) -> Error {
    Error::from_io(e)
}

fn is_missing_error(e: &Error) -> bool {
    match e {
        Error::NotFound => true,
        Error::Io { kind, .. } => *kind == std::io::ErrorKind::NotFound,
        _ => false,
    }
}

fn join_path(dir: &str, file: &str) -> String {
    if dir.is_empty() {
        return file.to_string();
    }
    if dir.ends_with('/') {
        format!("{}{}", dir, file)
    } else {
        format!("{}/{}", dir, file)
    }
}

fn sst_path(dir: &str, file_num: u64) -> String {
    join_path(dir, &format!("{}.sst", file_num))
}

fn wal_path(dir: &str, file_num: u64) -> String {
    join_path(dir, &format!("{}.log", file_num))
}

fn blob_path(dir: &str, file_num: u64) -> String {
    join_path(dir, &format!("BLOB-{}.blob", file_num))
}

fn fsync_path(path: &str) -> Result<()> {
    let f = fs::OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|e| io_error(&e))?;
    f.sync_all().map_err(|e| io_error(&e))?;
    Ok(())
}

fn blob_cache_key(file_num: u64) -> Vec<u8> {
    format!("blob-{}", file_num).into_bytes()
}

/// Remove output files left behind by a crash between staging an SST and
/// publishing the next MANIFEST. Compaction/flush allocate `<n>.sst` names at
/// or above the manifest's `next_file`; any such unreferenced file observed at
/// open can never be part of the committed version. Best-effort so a stray
/// undeletable file cannot prevent database startup.
fn cleanup_orphan_staged_files(dirname: &str, manifest_next_file: u64, version: &Version) {
    let mut live: HashSet<u64> = HashSet::new();
    for level in version.levels.iter() {
        for fm in level.iter() {
            live.insert(fm.file_num);
        }
    }
    let Ok(entries) = fs::read_dir(dirname) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name == "MANIFEST.tmp" {
            let _ = fs::remove_file(entry.path());
            continue;
        }
        let Some(stem) = name.strip_suffix(".sst") else {
            continue;
        };
        let Ok(num) = stem.parse::<u64>() else {
            continue;
        };
        if num >= manifest_next_file && !live.contains(&num) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

fn write_file(path: &str, data: &[u8]) -> Result<()> {
    fs::write(path, data).map_err(|e| io_error(&e))
}

fn finish_found(v: Option<Vec<u8>>) -> Result<Vec<u8>> {
    match v {
        Some(out) => Ok(out),
        None => Err(Error::NotFound),
    }
}

/// Read all entries from a table reader, ensuring decode.
fn read_all_entries(r: &TableReader) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let entries = r.entries()?;
    Ok(entries.into_iter().map(|e| (e.enc_key, e.value)).collect())
}

fn add_memtable_snapshot(lazy: &mut LazyIterator, m: Option<&MemTable>) {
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

fn table_passes_filter(r: &TableReader, flt: &Filter) -> Result<bool> {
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

fn file_relevant_for_iter(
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

fn file_in_range(fm: &FileMeta, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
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

fn build_opts(opts: &Options) -> BuildOptions {
    BuildOptions {
        block_size: opts.block_size,
        compression: opts.compression,
        zstd_level: opts.zstd_level,
        target_file_size: opts.target_file_size,
    }
}

fn verify_table_if_paranoid(opts: &Options, dirname: &str, file_num: u64) -> Result<()> {
    if !opts.paranoid_checks {
        return Ok(());
    }
    let sp = sst_path(dirname, file_num);
    let r = TableReader::open_file(&sp)?;
    drop(r);
    Ok(())
}

type EmitCallback<'a> = &'a mut dyn FnMut(&[u8], &[u8]) -> Result<()>;

fn emit_compaction_group(
    entries: &[Entry],
    has_snaps: bool,
    oldest: SequenceNum,
    kept_idx: &mut Vec<usize>,
    emit: EmitCallback<'_>,
) -> Result<()> {
    if entries.is_empty() {
        return Ok(());
    }
    kept_idx.clear();
    if has_snaps {
        gc_group_with_snap(entries, kept_idx, 0, entries.len(), oldest)?;
    } else {
        gc_group_no_snaps(entries, kept_idx, 0, entries.len())?;
    }
    for &idx in kept_idx.iter() {
        let e = &entries[idx];
        emit(&e.enc, &e.val)?;
    }
    Ok(())
}

/// Shared streaming compaction scan: select inputs, merge blocks, GC by
/// user-key group with snapshot awareness, and emit survivors.
#[allow(clippy::too_many_arguments)]
fn scan_compaction_survivors(
    version: &Version,
    snapshots: &[SequenceNum],
    dirname: &str,
    level: usize,
    target: usize,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    input_nums: &mut Vec<u64>,
    input_levels: &mut Vec<usize>,
    emit: EmitCallback<'_>,
) -> Result<bool> {
    let mut range_small: Option<Vec<u8>> = None;
    let mut range_large: Option<Vec<u8>> = None;
    let mut has_source = false;
    for fm in version.levels[level].iter() {
        if !file_in_range(fm, start, end) {
            continue;
        }
        has_source = true;
        let (sm_user, _, _) =
            decode_internal_borrowed(&fm.smallest_enc).map_err(|_| Error::Corruption)?;
        let (lg_user, _, _) =
            decode_internal_borrowed(&fm.largest_enc).map_err(|_| Error::Corruption)?;
        match (&range_small, &range_large) {
            (None, _) => {
                range_small = Some(fm.smallest_enc.clone());
                range_large = Some(fm.largest_enc.clone());
            }
            (Some(rs), Some(rl)) => {
                let (s0, _, _) = decode_internal_borrowed(rs).map_err(|_| Error::Corruption)?;
                let (l0, _, _) = decode_internal_borrowed(rl).map_err(|_| Error::Corruption)?;
                if compare_user(sm_user, s0) == Ordering::Less {
                    range_small = Some(fm.smallest_enc.clone());
                }
                if compare_user(lg_user, l0) == Ordering::Greater {
                    range_large = Some(fm.largest_enc.clone());
                }
            }
            _ => {}
        }
    }
    if !has_source {
        return Ok(false);
    }
    let range_small = range_small.unwrap_or_default();
    let range_large = range_large.unwrap_or_default();

    let mut merger_iter = MergeIter::new();
    for fm in version.levels[level].iter() {
        if file_in_range(fm, start, end) {
            let sp = sst_path(dirname, fm.file_num);
            let r = TableReader::open_file(&sp)?;
            merger_iter.add_table_reader(r);
            input_nums.push(fm.file_num);
            input_levels.push(level);
        }
    }
    for fm in version.levels[target].iter() {
        if fm.overlaps(&range_small, &range_large) {
            let sp = sst_path(dirname, fm.file_num);
            let r = TableReader::open_file(&sp)?;
            merger_iter.add_table_reader(r);
            input_nums.push(fm.file_num);
            input_levels.push(target);
        }
    }

    let has_snaps = !snapshots.is_empty();
    let oldest = if has_snaps {
        snapshots.iter().copied().min().unwrap_or(0)
    } else {
        0
    };
    let mut group_entries: Vec<Entry> = Vec::new();
    let mut kept_idx: Vec<usize> = Vec::new();
    let mut cur_user: Vec<u8> = Vec::new();
    let mut saw_entry = false;

    merger_iter.seek_to_first()?;
    while merger_iter.valid() {
        saw_entry = true;
        let enc = merger_iter.key();
        let raw = merger_iter.value();
        let (uk, _s, _k) = decode_internal_borrowed(enc).map_err(|_| Error::Corruption)?;
        let uk_owned = uk.to_vec();
        if !group_entries.is_empty() && uk_owned != cur_user {
            emit_compaction_group(&group_entries, has_snaps, oldest, &mut kept_idx, emit)?;
            group_entries.clear();
            cur_user.clear();
        }
        if group_entries.is_empty() {
            cur_user = uk_owned;
        }
        group_entries.push(Entry {
            enc: enc.to_vec(),
            val: raw.to_vec(),
        });
        merger_iter.advance()?;
    }
    if !group_entries.is_empty() {
        emit_compaction_group(&group_entries, has_snaps, oldest, &mut kept_idx, emit)?;
    }
    Ok(saw_entry)
}

// ---------------------------------------------------------------------------
// DbInner: event queuing, persistence and core logic
// ---------------------------------------------------------------------------

impl DbInner {
    fn queue_flush_begin(&mut self, info: FlushInfo) {
        if let Some(f) = self.opts.listener.on_flush_begin.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    fn queue_flush_end(&mut self, info: FlushInfo) {
        if let Some(f) = self.opts.listener.on_flush_end.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    fn queue_compaction_begin(&mut self, info: CompactionInfo) {
        if let Some(f) = self.opts.listener.on_compaction_begin.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    fn queue_compaction_end(&mut self, info: CompactionInfo) {
        if let Some(f) = self.opts.listener.on_compaction_end.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    fn queue_wal_created(&mut self, info: WalInfo) {
        if let Some(f) = self.opts.listener.on_wal_created.clone() {
            self.pending_events.push(Box::new(move || f(&info)));
        }
    }

    fn queue_manifest_created(&mut self, next_file: u64) {
        if let Some(f) = self.opts.listener.on_manifest_created.clone() {
            self.pending_events.push(Box::new(move || f(next_file)));
        }
    }

    fn check_open(&self) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        Ok(())
    }

    fn check_writable(&self) -> Result<()> {
        self.check_open()?;
        if self.opts.read_only {
            return Err(Error::ReadOnly);
        }
        Ok(())
    }

    fn wal_dir(&self) -> String {
        match self.opts.wal_dir.as_deref() {
            Some(s) if !s.is_empty() => s.to_string(),
            _ => self.dirname.clone(),
        }
    }

    fn alloc_file_num(&mut self) -> u64 {
        let n = self.next_file;
        self.next_file = self.next_file.wrapping_add(1);
        n
    }

    fn persist_manifest_locked(&mut self) -> Result<()> {
        let buf = self
            .version
            .encode_with_format(self.next_file, self.last_seq, self.format_ver);
        let mpath = join_path(&self.dirname, "MANIFEST");
        let tpath = join_path(&self.dirname, "MANIFEST.tmp");
        write_file(&tpath, &buf)?;
        fsync_path(&tpath)?;
        fs::rename(&tpath, &mpath).map_err(|e| io_error(&e))?;
        let cpath = join_path(&self.dirname, "CURRENT");
        write_file(&cpath, b"MANIFEST\n")?;
        let nf = self.next_file;
        self.queue_manifest_created(nf);
        if self.opts.paranoid_checks {
            self.verify_manifest_locked()?;
        }
        Ok(())
    }

    fn verify_manifest_locked(&self) -> Result<()> {
        let check = load_version(self.dirname.as_str())?;
        let Some(check) = check else {
            return Err(Error::Corruption);
        };
        if check.next_file != self.next_file {
            return Err(Error::Corruption);
        }
        if check.last_seq != self.last_seq {
            return Err(Error::Corruption);
        }
        if check.version.num_files() != self.version.num_files() {
            return Err(Error::Corruption);
        }
        Ok(())
    }

    fn paranoid_verify_table_locked(&self, file_num: u64) -> Result<()> {
        verify_table_if_paranoid(&self.opts, &self.dirname, file_num)
    }

    fn persist_keyspans_locked(&mut self) -> Result<()> {
        let mut rd: Vec<u8> = Vec::new();
        rd.extend_from_slice(&(self.range_dels.spans.len() as u32).to_le_bytes());
        for s in self.range_dels.spans.iter() {
            append_uvarint(&mut rd, s.start.len() as u64);
            rd.extend_from_slice(&s.start);
            append_uvarint(&mut rd, s.end.len() as u64);
            rd.extend_from_slice(&s.end);
            rd.extend_from_slice(&s.seq.to_le_bytes());
        }
        let rd_path = join_path(&self.dirname, "RANGEDELS");
        write_file(&rd_path, &rd)?;

        let mut kb: Vec<u8> = Vec::new();
        kb.extend_from_slice(&(self.range_keys.spans.len() as u32).to_le_bytes());
        for s in self.range_keys.spans.iter() {
            kb.push(s.kind.0);
            append_uvarint(&mut kb, s.start.len() as u64);
            kb.extend_from_slice(&s.start);
            append_uvarint(&mut kb, s.end.len() as u64);
            kb.extend_from_slice(&s.end);
            append_uvarint(&mut kb, s.suffix.len() as u64);
            kb.extend_from_slice(&s.suffix);
            if s.kind.0 == 1 {
                append_uvarint(&mut kb, s.value.len() as u64);
                kb.extend_from_slice(&s.value);
            }
            kb.extend_from_slice(&s.seq.to_le_bytes());
        }
        let rk_path = join_path(&self.dirname, "RANGEKEYS");
        write_file(&rk_path, &kb)?;
        Ok(())
    }

    fn load_keyspans(&mut self) -> Result<()> {
        let rd_path = join_path(&self.dirname, "RANGEDELS");
        if let Ok(data) = fs::read(&rd_path) {
            if data.len() >= 4 {
                let n = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                let mut pos = 4usize;
                for _ in 0..n {
                    if pos > data.len() {
                        break;
                    }
                    let (sl64, sln) = match decode_uvarint(&data[pos..]) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += sln;
                    let sl = match usize::try_from(sl64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    let st = match checked_slice(&data, pos, sl as u64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += st.len();
                    if pos > data.len() {
                        break;
                    }
                    let (el64, eln) = match decode_uvarint(&data[pos..]) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += eln;
                    let el = match usize::try_from(el64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    let en = match checked_slice(&data, pos, el as u64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += en.len();
                    if pos + 8 > data.len() {
                        break;
                    }
                    let mut sqb = [0u8; 8];
                    sqb.copy_from_slice(&data[pos..pos + 8]);
                    pos += 8;
                    let sq = u64::from_le_bytes(sqb) as SequenceNum;
                    self.range_dels.add(st, en, sq)?;
                }
            }
        }

        let rk_path = join_path(&self.dirname, "RANGEKEYS");
        if let Ok(data) = fs::read(&rk_path) {
            if data.len() >= 4 {
                let n = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                let mut pos = 4usize;
                for _ in 0..n {
                    if pos + 1 > data.len() {
                        break;
                    }
                    let kind = data[pos];
                    pos += 1;
                    if pos > data.len() {
                        break;
                    }
                    let (sl64, sln) = match decode_uvarint(&data[pos..]) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += sln;
                    let sl = match usize::try_from(sl64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    let st = match checked_slice(&data, pos, sl as u64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += st.len();
                    if pos > data.len() {
                        break;
                    }
                    let (el64, eln) = match decode_uvarint(&data[pos..]) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += eln;
                    let el = match usize::try_from(el64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    let en = match checked_slice(&data, pos, el as u64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += en.len();
                    if pos > data.len() {
                        break;
                    }
                    let (xl64, xln) = match decode_uvarint(&data[pos..]) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += xln;
                    let xl = match usize::try_from(xl64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    let xs = match checked_slice(&data, pos, xl as u64) {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    pos += xs.len();
                    let mut vv: Vec<u8> = Vec::new();
                    if kind == 1 {
                        if pos > data.len() {
                            break;
                        }
                        let (vl64, vln) = match decode_uvarint(&data[pos..]) {
                            Ok(v) => v,
                            Err(_) => break,
                        };
                        pos += vln;
                        let vl = match usize::try_from(vl64) {
                            Ok(v) => v,
                            Err(_) => break,
                        };
                        let vs = match checked_slice(&data, pos, vl as u64) {
                            Ok(v) => v,
                            Err(_) => break,
                        };
                        pos += vs.len();
                        vv = vs.to_vec();
                    }
                    if pos + 8 > data.len() {
                        break;
                    }
                    let mut sqb = [0u8; 8];
                    sqb.copy_from_slice(&data[pos..pos + 8]);
                    pos += 8;
                    let sq = u64::from_le_bytes(sqb) as SequenceNum;
                    let res = match kind {
                        1 => self.range_keys.range_key_set(st, en, xs, &vv, sq),
                        2 => self.range_keys.range_key_unset(st, en, xs, sq),
                        3 => self.range_keys.range_key_delete(st, en, sq),
                        _ => Ok(()),
                    };
                    res?;
                }
            }
        }
        Ok(())
    }

    fn sync_wal_locked(&mut self) -> Result<()> {
        if self.opts.disable_wal {
            return Ok(());
        }
        let lp = wal_path(&self.wal_dir(), self.wal_num);
        self.log.sync(lp.as_str())
    }

    // -- write path ---------------------------------------------------------

    fn apply_locked(&mut self, b: &mut Batch, wopts: WriteOptions) -> Result<()> {
        self.check_writable()?;
        if b.is_empty() {
            return Ok(());
        }
        // Validate range-key ops before touching WAL/memtable.
        for rk in b.range_keys.iter() {
            if rk.kind < 1 || rk.kind > 3 {
                return Err(Error::Corruption);
            }
            if compare_user(&rk.start, &rk.end) != Ordering::Less {
                return Err(Error::EmptyRange);
            }
        }
        self.dirty = true;
        let base = self.last_seq.wrapping_add(1);
        let new_last = self.last_seq.wrapping_add(b.len() as SequenceNum);
        b.seq = base;
        let enc = b.encode();
        if !self.opts.disable_wal {
            self.log.add_record(&enc);
            if wopts.sync {
                self.sync_wal_locked()?;
            }
        }
        self.metrics.wal_bytes += enc.len() as u64;
        for d in b.log_datas.iter() {
            self.metrics.log_data_bytes += d.len() as u64;
        }
        if let Some(mem) = self.mem.as_mut() {
            mem.apply_batch(b, base);
        }
        let mut rseq = base.wrapping_add(b.point_len() as SequenceNum);
        for i in 0..b.range_dels.len() {
            let (start, end) = {
                let rd = &b.range_dels[i];
                (rd.start.clone(), rd.end.clone())
            };
            self.range_dels.add(&start, &end, rseq)?;
            self.materialize_range_del(&start, &end, rseq, new_last)?;
            rseq = rseq.wrapping_add(1);
            self.metrics.range_dels += 1;
        }
        for i in 0..b.range_keys.len() {
            let (kind, start, end, suffix, value) = {
                let rk = &b.range_keys[i];
                (
                    rk.kind,
                    rk.start.clone(),
                    rk.end.clone(),
                    rk.suffix.clone(),
                    rk.value.clone(),
                )
            };
            let res = match kind {
                1 => self
                    .range_keys
                    .range_key_set(&start, &end, &suffix, &value, rseq),
                2 => self.range_keys.range_key_unset(&start, &end, &suffix, rseq),
                3 => self.range_keys.range_key_delete(&start, &end, rseq),
                _ => Ok(()),
            };
            res?;
            rseq = rseq.wrapping_add(1);
            self.metrics.range_keys += 1;
        }
        self.last_seq = new_last;
        self.metrics.keys_written += b.point_len() as u64;
        self.record_commit_locked(b, base);
        self.prune_recent_writes_locked();
        self.maybe_rotate_and_flush_locked()
    }

    fn materialize_range_del(
        &mut self,
        start: &[u8],
        end: &[u8],
        seq: SequenceNum,
        snapshot: SequenceNum,
    ) -> Result<()> {
        if compare_user(start, end) != Ordering::Less {
            return Ok(());
        }
        let opts = IterOptions {
            lower: Some(start.to_vec()),
            upper: Some(end.to_vec()),
            prefix: None,
            table_filter: None,
            snapshot: Some(snapshot),
            merger: None,
        };
        let dir = self.dirname.clone();
        let resolver: ResolveFn = Arc::new(move |key: &[u8], raw: &[u8]| -> Result<Vec<u8>> {
            let Some(h) = decode_blob_handle(raw) else {
                return Ok(raw.to_vec());
            };
            let rec = match read_blob_record(&dir, h.file_num, h.offset) {
                Ok(r) => r,
                Err(Error::Io {
                    kind: std::io::ErrorKind::NotFound,
                    ..
                }) => return Err(Error::Corruption),
                Err(e) => return Err(e),
            };
            if rec.value.len() as u64 != h.len {
                return Err(Error::Corruption);
            }
            if rec.key.as_slice() != key {
                return Err(Error::Corruption);
            }
            Ok(rec.value)
        });
        let mut it = self.build_lazy_iter_locked(opts, None, Some(resolver))?;
        it.seek_to_first()?;
        let mut to_del: Vec<Vec<u8>> = Vec::new();
        while it.valid() {
            let k = it.key().to_vec();
            if compare_user(&k, start) != Ordering::Less && compare_user(&k, end) == Ordering::Less
            {
                to_del.push(k);
            }
            it.next()?;
        }
        if let Some(err) = it.err() {
            return Err(err.clone());
        }
        if let Some(mem) = self.mem.as_mut() {
            for k in to_del {
                mem.put(seq, Kind::DEL, &k, &[]);
            }
        }
        Ok(())
    }

    fn maybe_rotate_and_flush_locked(&mut self) -> Result<()> {
        let mem_size = self.mem.as_ref().map_or(0, |m| m.approx_size());
        if mem_size < self.opts.memtable_size_bytes {
            return Ok(());
        }
        if self.immutables.len() + 1 >= self.opts.l0_stop_writes_threshold {
            self.rotate_memtable_locked()?;
            return self.flush_immutables_locked();
        }
        self.rotate_memtable_locked()?;
        self.flush_immutables_locked()?;
        self.maybe_auto_compact_locked()
    }

    fn rotate_memtable_locked(&mut self) -> Result<()> {
        let new_log = self.alloc_file_num();
        let m = MemTable::new(new_log, self.opts.memtable_backend);
        let old = self.mem.replace(m);
        if let Some(old_m) = old {
            self.immutables.push(old_m);
        }
        self.log.reset();
        self.wal_num = new_log;
        self.dirty = true;
        self.queue_wal_created(WalInfo {
            file_num: new_log,
            bytes: 0,
        });
        self.sync_wal_locked()?;
        self.persist_manifest_locked()
    }

    // -- read path ----------------------------------------------------------

    fn fold_level_chain_locked(
        &mut self,
        key: &[u8],
        acc: &mut Vec<Vec<u8>>,
        chain: Option<&crate::keys::Chain>,
    ) -> Result<(bool, Option<Vec<u8>>)> {
        let Some(chain) = chain else {
            return Ok((false, None));
        };
        for m in chain.merges.iter() {
            let v = self.resolve_value_locked(key, m)?;
            acc.push(v);
        }
        if chain.deleted {
            return Ok((true, None));
        }
        if chain.has_base {
            let base = self.resolve_value_locked(key, &chain.base)?;
            let merger = self.opts.merger();
            let out = (merger.assemble)(Some(base.as_slice()), acc)?;
            return Ok((true, out));
        }
        Ok((false, None))
    }

    fn get_at_locked(&mut self, key: &[u8], snapshot: SequenceNum) -> Result<Vec<u8>> {
        self.check_open()?;
        self.metrics.keys_read += 1;
        let mut acc: Vec<Vec<u8>> = Vec::new();
        let chain = match self.mem.as_ref() {
            Some(m) => m.get_chain(key, snapshot)?,
            None => None,
        };
        let (found, val) = self.fold_level_chain_locked(key, &mut acc, chain.as_ref())?;
        if found {
            self.metrics.memtable_hits += 1;
            return finish_found(val);
        }
        for i in (0..self.immutables.len()).rev() {
            let chain = { self.immutables[i].get_chain(key, snapshot)? };
            let (found, val) = self.fold_level_chain_locked(key, &mut acc, chain.as_ref())?;
            if found {
                self.metrics.memtable_hits += 1;
                return finish_found(val);
            }
        }
        self.metrics.memtable_misses += 1;
        let l0_len = self.version.levels[0].len();
        for i in (0..l0_len).rev() {
            let fm = self.version.levels[0][i].clone();
            let chain = self.sst_get_chain_locked(&fm, key, snapshot)?;
            let (found, val) = self.fold_level_chain_locked(key, &mut acc, chain.as_ref())?;
            if found {
                return finish_found(val);
            }
        }
        for lvl in 1..NUM_LEVELS {
            let nfiles = self.version.levels[lvl].len();
            for i in 0..nfiles {
                let fm = self.version.levels[lvl][i].clone();
                let (sm, _, _) = match decode_internal_borrowed(&fm.smallest_enc) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                let (lg, _, _) = match decode_internal_borrowed(&fm.largest_enc) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                if compare_user(key, sm) == Ordering::Less {
                    continue;
                }
                if compare_user(key, lg) == Ordering::Greater {
                    continue;
                }
                let chain = self.sst_get_chain_locked(&fm, key, snapshot)?;
                let (found, val) = self.fold_level_chain_locked(key, &mut acc, chain.as_ref())?;
                if found {
                    return finish_found(val);
                }
            }
        }
        let merger = self.opts.merger();
        let out = (merger.assemble)(None, &acc)?;
        finish_found(out)
    }

    fn get_cached_reader_locked(&mut self, file_num: u64) -> Result<Arc<TableReader>> {
        if let Some(r) = self.file_cache.lookup(file_num).cloned() {
            self.metrics.file_cache_hits += 1;
            return Ok(r);
        }
        self.metrics.file_cache_misses += 1;
        let p = sst_path(&self.dirname, file_num);
        let r = Arc::new(TableReader::open_file_cached(
            &p,
            file_num,
            self.decoded_block_cache.clone(),
        )?);
        self.file_cache.insert(file_num, r.clone());
        Ok(r)
    }

    fn evict_caches_locked(&mut self, file_num: u64) {
        self.file_cache.evict(file_num);
        self.decoded_block_cache.invalidate_file(file_num);
    }

    fn resolve_value_locked(&mut self, key: &[u8], value: &[u8]) -> Result<Vec<u8>> {
        let Some(h) = decode_blob_handle(value) else {
            return Ok(value.to_vec());
        };
        let use_cache = self.opts.block_cache_capacity > 0;
        let ck = blob_cache_key(h.file_num);
        if use_cache {
            if let Some(bc) = self.block_cache.as_mut() {
                if let Some(cached) = bc.lookup(&ck) {
                    self.metrics.block_cache_hits += 1;
                    let cached = cached.to_vec();
                    return self.resolve_from_blob_image_locked(key, &cached, &h);
                }
                self.metrics.block_cache_misses += 1;
            }
        }
        let p = blob_path(&self.dirname, h.file_num);
        let file_len = match fs::metadata(&p) {
            Ok(meta) => meta.len(),
            Err(e) => {
                if e.kind() == std::io::ErrorKind::NotFound {
                    return Err(Error::Corruption);
                }
                return Err(io_error(&e));
            }
        };
        let cache_whole = use_cache && file_len <= self.opts.block_cache_capacity as u64;
        if cache_whole {
            let data = fs::read(&p).map_err(|e| io_error(&e))?;
            if let Some(bc) = self.block_cache.as_mut() {
                bc.insert(&ck, &data);
            }
            return self.resolve_from_blob_image_locked(key, &data, &h);
        }
        let rec = match read_blob_record(&self.dirname, h.file_num, h.offset) {
            Ok(r) => r,
            Err(Error::Io {
                kind: std::io::ErrorKind::NotFound,
                ..
            }) => return Err(Error::Corruption),
            Err(e) => return Err(e),
        };
        self.resolve_from_blob_record_locked(key, &h, rec)
    }

    fn resolve_from_blob_record_locked(
        &self,
        key: &[u8],
        h: &BlobHandle,
        rec: BlobRecord,
    ) -> Result<Vec<u8>> {
        if rec.value.len() as u64 != h.len {
            return Err(Error::Corruption);
        }
        if rec.key.as_slice() != key {
            return Err(Error::Corruption);
        }
        Ok(rec.value)
    }

    fn resolve_from_blob_image_locked(
        &self,
        key: &[u8],
        image: &[u8],
        h: &BlobHandle,
    ) -> Result<Vec<u8>> {
        let rec = read_blob_record_from_data(image, h.offset)?;
        self.resolve_from_blob_record_locked(key, h, rec)
    }

    fn sst_get_chain_locked(
        &mut self,
        fm: &FileMeta,
        key: &[u8],
        snapshot: SequenceNum,
    ) -> Result<Option<crate::keys::Chain>> {
        let r = match self.get_cached_reader_locked(fm.file_num) {
            Ok(r) => r,
            Err(e) => {
                if is_missing_error(&e) {
                    return Ok(None);
                }
                return Err(e);
            }
        };
        self.metrics.sst_reads += 1;
        r.get_chain(key, snapshot)
    }

    // -- iterators ----------------------------------------------------------

    fn open_file_table_for_iter_locked(&mut self, file_num: u64) -> Result<TableReader> {
        // Reuse the bounded reader pool instead of opening a fresh descriptor
        // per iterator/table; the returned clone keeps its handle alive even if
        // the cache later evicts the pool entry.
        Ok(self.get_cached_reader_locked(file_num)?.as_ref().clone())
    }

    fn build_lazy_iter_locked(
        &mut self,
        opts: IterOptions,
        prop_filter: Option<&Filter>,
        resolver: Option<ResolveFn>,
    ) -> Result<DbIterator> {
        self.check_open()?;
        let merger = self.opts.merger();
        let snapshot = opts.snapshot.unwrap_or(self.last_seq);
        let lower = opts.lower.clone();
        let upper = opts.upper.clone();
        let prefix = opts.prefix.clone();
        let table_filter = opts.table_filter.clone();
        let lazy_opts = LazyIterOptions {
            snapshot,
            merger: Some(merger),
            lower: lower.clone(),
            upper: upper.clone(),
            prefix: prefix.clone(),
            table_filter,
        };
        let mut lazy = LazyIterator::new(lazy_opts, resolver);
        add_memtable_snapshot(&mut lazy, self.mem.as_ref());
        for m in self.immutables.iter() {
            add_memtable_snapshot(&mut lazy, Some(m));
        }
        for lvl in 0..NUM_LEVELS {
            let files = self.version.levels[lvl].clone();
            for fm in files.iter() {
                if !file_relevant_for_iter(
                    fm,
                    lower.as_deref(),
                    upper.as_deref(),
                    prefix.as_deref(),
                ) {
                    continue;
                }
                let r = self.open_file_table_for_iter_locked(fm.file_num)?;
                if let Some(flt) = prop_filter {
                    let keep = table_passes_filter(&r, flt)?;
                    if !keep {
                        continue;
                    }
                }
                lazy.add_table_reader(r);
            }
        }
        Ok(DbIterator::new_lazy(lazy))
    }

    fn new_external_iter_locked(
        &mut self,
        paths: &[String],
        opts: IterOptions,
    ) -> Result<DbIterator> {
        self.check_open()?;
        let mut borrowed: Vec<BorrowedEntry> = Vec::new();
        for p in paths.iter() {
            let data = match fs::read(p) {
                Ok(d) => d,
                Err(_) => continue,
            };
            let r = match TableReader::open(data) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let entries = match read_all_entries(&r) {
                Ok(e) => e,
                Err(_) => continue,
            };
            for (enc_key, value) in entries.into_iter() {
                if decode_blob_handle(&value).is_some() {
                    let (uk, _s, _k) =
                        decode_internal_borrowed(&enc_key).map_err(|_| Error::Corruption)?;
                    let uk = uk.to_vec();
                    let inl = self.resolve_value_locked(&uk, &value)?;
                    borrowed.push(BorrowedEntry {
                        enc_key,
                        value: inl,
                    });
                } else {
                    borrowed.push(BorrowedEntry { enc_key, value });
                }
            }
        }
        let mut o = opts;
        o.merger = Some(self.opts.merger());
        if o.snapshot.is_none() {
            o.snapshot = Some(MAX_SEQUENCE_NUM);
        }
        DbIterator::new_eager(borrowed, o)
    }

    // -- snapshots ----------------------------------------------------------

    // -- transactions -------------------------------------------------------

    fn txn_live_locked(&self, id: u64) -> bool {
        self.active_txns.iter().any(|t| t.id == id)
    }

    fn check_unique_pending_locked(&self, prefix: &[u8], me: u64) -> Result<()> {
        if self.pending_unique.is_empty() {
            return Ok(());
        }
        let Some(pend) = self.pending_unique.get(prefix) else {
            return Ok(());
        };
        if pend.owner == me {
            return Ok(());
        }
        if self.txn_live_locked(pend.owner) {
            return Err(Error::LockConflict);
        }
        Ok(())
    }

    fn prune_recent_writes_locked(&mut self) {
        if self.recent_writes.is_empty() {
            return;
        }
        let mut floor = self.last_seq.wrapping_add(1);
        for t in self.active_txns.iter() {
            if t.begin_seq < floor {
                floor = t.begin_seq;
            }
        }
        self.recent_writes.retain(|_, s| *s > floor);
    }

    fn record_commit_locked(&mut self, b: &Batch, base: SequenceNum) {
        if self.active_txns.is_empty() {
            return;
        }
        for (i, op) in b.ops.iter().enumerate() {
            self.recent_writes
                .insert(op.key.clone(), base.wrapping_add(i as SequenceNum));
        }
        if b.range_dels.len() + b.range_keys.len() > 0 {
            self.last_range_seq = base.wrapping_add(b.len() as SequenceNum).wrapping_sub(1);
        }
    }

    fn remove_pends_of_locked(&mut self, id: u64) {
        self.pending_unique.retain(|_, p| p.owner != id);
    }

    fn commit_txn_locked(&mut self, req: TxnCommitRequest) -> Result<()> {
        let conflict = |metrics: &mut Metrics| -> Result<()> {
            metrics.write_conflicts += 1;
            Err(Error::TxnConflict)
        };
        for k in req.write_keys.iter() {
            if let Some(s) = self.recent_writes.get(k.as_slice()) {
                if *s > req.begin_seq {
                    return conflict(&mut self.metrics);
                }
            }
        }
        if req.check_range && !req.write_keys.is_empty() && self.last_range_seq > req.begin_seq {
            return conflict(&mut self.metrics);
        }
        for k in req.read_keys.iter() {
            if let Some(s) = self.recent_writes.get(k.as_slice()) {
                if *s > req.begin_seq {
                    return conflict(&mut self.metrics);
                }
            }
        }
        for pfx in req.fence_prefixes.iter() {
            let mut found = false;
            for (k, s) in self.recent_writes.iter() {
                if *s > req.begin_seq && k.starts_with(pfx.as_slice()) {
                    found = true;
                    break;
                }
            }
            if found {
                return conflict(&mut self.metrics);
            }
        }
        for sc in req.schemas.iter() {
            let cur = self.get_at_locked(&sc.key, self.last_seq);
            let (has, cur_val) = match cur {
                Ok(v) => (true, Some(v)),
                Err(Error::NotFound) => (false, None),
                Err(e) => return Err(e),
            };
            let same = match &sc.value {
                Some(v) => has && cur_val.as_deref() == Some(v.as_slice()),
                None => !has,
            };
            if !same {
                return conflict(&mut self.metrics);
            }
        }
        let mut req = req;
        self.apply_locked(&mut req.batch, WriteOptions::default())
    }

    // -- compaction ---------------------------------------------------------

    fn maybe_auto_compact_locked(&mut self) -> Result<()> {
        if self.opts.read_only {
            return Ok(());
        }
        match self.opts.compaction_style {
            CompactionStyle::Fifo => self.maybe_fifo_compact_locked(),
            CompactionStyle::Universal => self.maybe_universal_compact_locked(),
            CompactionStyle::Leveled => {
                if self.version.levels[0].len() >= self.opts.l0_compaction_threshold {
                    let mut parts = self.opts.subcompaction_concurrency;
                    if parts < 1 {
                        parts = 1;
                    }
                    self.compact_level_inner_locked(0, None, None, parts)?;
                }
                for lvl in 1..NUM_LEVELS - 1 {
                    let sz = self.version.level_size(lvl);
                    let exp = lvl.min(6) as u32;
                    let trigger = (self.opts.target_file_size as u64) << exp;
                    if sz > trigger && !self.version.levels[lvl].is_empty() {
                        self.compact_level_inner_locked(lvl, None, None, 1)?;
                    }
                }
                Ok(())
            }
        }
    }

    fn maybe_fifo_compact_locked(&mut self) -> Result<()> {
        let mut total_files = 0usize;
        let mut total_bytes: u64 = 0;
        let mut removed_any = false;
        for lvl in 0..NUM_LEVELS {
            total_files += self.version.levels[lvl].len();
            total_bytes += self.version.level_size(lvl);
        }
        while total_files > self.opts.fifo_max_files || total_bytes > self.opts.fifo_max_bytes {
            let mut oldest_lv: Option<usize> = None;
            let mut oldest_num = u64::MAX;
            for lvl in 0..NUM_LEVELS {
                for fm in self.version.levels[lvl].iter() {
                    if fm.file_num < oldest_num {
                        oldest_num = fm.file_num;
                        oldest_lv = Some(lvl);
                    }
                }
            }
            let Some(oldest_lv) = oldest_lv else {
                break;
            };
            let sz = self.version.levels[oldest_lv]
                .iter()
                .find(|fm| fm.file_num == oldest_num)
                .map(|fm| fm.size)
                .unwrap_or(0);
            self.version.remove_file(oldest_lv, oldest_num);
            self.evict_caches_locked(oldest_num);
            let _ = fs::remove_file(sst_path(&self.dirname, oldest_num));
            total_files = total_files.saturating_sub(1);
            if sz >= total_bytes {
                total_bytes = 0;
            } else {
                total_bytes -= sz;
            }
            self.metrics.compactions += 1;
            removed_any = true;
            if total_files == 0 {
                break;
            }
        }
        if removed_any {
            self.dirty = true;
            return self.persist_manifest_locked();
        }
        Ok(())
    }

    fn maybe_universal_compact_locked(&mut self) -> Result<()> {
        let mut total = 0usize;
        for lvl in 0..NUM_LEVELS {
            total += self.version.levels[lvl].len();
        }
        if total < 2 {
            return Ok(());
        }
        if self.version.levels[0].len() < self.opts.l0_compaction_threshold && total < 4 {
            return Ok(());
        }
        self.compact_universal_locked()
    }

    fn compact_universal_locked(&mut self) -> Result<()> {
        let mut n_inputs = 0usize;
        for lvl in 0..NUM_LEVELS {
            n_inputs += self.version.levels[lvl].len();
        }
        if n_inputs < 2 {
            return Ok(());
        }
        for lvl in 0..NUM_LEVELS - 1 {
            if self.version.levels[lvl].is_empty() {
                continue;
            }
            self.compact_level_inner_locked(lvl, None, None, 1)?;
        }
        Ok(())
    }

    fn publish_built_files_locked(&mut self, target: usize, built: &[BuiltFile]) -> Result<usize> {
        let mut n_out = 0usize;
        for f in built.iter() {
            let fn_ = self.alloc_file_num();
            let sp = sst_path(&self.dirname, fn_);
            let res: Result<()> = (|| {
                write_file(&sp, &f.bytes)?;
                fsync_path(&sp)?;
                self.paranoid_verify_table_locked(fn_)?;
                Ok(())
            })();
            if let Err(e) = res {
                let _ = fs::remove_file(&sp);
                return Err(e);
            }
            let fm = FileMeta::new(
                fn_,
                f.bytes.len() as u64,
                &f.smallest,
                &f.largest,
                f.sseq,
                f.lseq,
            );
            if let Err(e) = self.version.add_file(target, fm) {
                let _ = fs::remove_file(&sp);
                return Err(e);
            }
            n_out += 1;
        }
        Ok(n_out)
    }

    fn emit_compaction_outputs_locked(
        &mut self,
        target: usize,
        owned: &[Entry],
        kept: &[usize],
    ) -> Result<usize> {
        if kept.is_empty() {
            return Ok(0);
        }
        let opts = build_opts(&self.opts);
        let built = build_chunk_files(opts, owned, kept)?;
        self.publish_built_files_locked(target, &built)
    }

    fn emit_partitioned_locked(
        &mut self,
        target: usize,
        owned: &[Entry],
        kept: &[usize],
        parts: usize,
    ) -> Result<usize> {
        if kept.is_empty() {
            return Ok(0);
        }
        if parts <= 1 {
            return self.emit_compaction_outputs_locked(target, owned, kept);
        }
        self.emit_parallel_locked(target, owned, kept, parts)
    }

    fn emit_parallel_locked(
        &mut self,
        target: usize,
        owned: &[Entry],
        kept: &[usize],
        parts: usize,
    ) -> Result<usize> {
        let bounds = chunk_bounds(owned, kept, parts);
        let mut chunks: Vec<Vec<usize>> = Vec::new();
        for b in 0..bounds.len().saturating_sub(1) {
            let s = bounds[b];
            let e = bounds[b + 1];
            if s < e {
                chunks.push(kept[s..e].to_vec());
            }
        }
        if chunks.is_empty() {
            return Ok(0);
        }
        let opts = build_opts(&self.opts);
        let results: Vec<Result<Vec<BuiltFile>>> = std::thread::scope(|scope| {
            let handles: Vec<_> = chunks
                .iter()
                .map(|chunk| {
                    let chunk = chunk.clone();
                    scope.spawn(move || build_chunk_files(opts, owned, &chunk))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join().unwrap_or_else(|_| {
                        Err(Error::Io {
                            kind: std::io::ErrorKind::Other,
                            message: "compaction worker panicked".to_string(),
                        })
                    })
                })
                .collect()
        });
        let mut all: Vec<Vec<BuiltFile>> = Vec::new();
        for r in results {
            {
                let v = r?;
                all.push(v)
            }
        }
        let mut n_out = 0usize;
        for out in all.iter() {
            n_out += self.publish_built_files_locked(target, out)?;
        }
        Ok(n_out)
    }

    fn compact_level_streaming_locked(
        &mut self,
        level: usize,
        target: usize,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        begin_info: &CompactionInfo,
    ) -> Result<bool> {
        let dirname = self.dirname.clone();
        let opts = self.opts.clone();
        let shared_next = Rc::new(Cell::new(self.next_file));
        let shared_pending: Rc<RefCell<Vec<FileMeta>>> = Rc::new(RefCell::new(Vec::new()));
        let mut input_nums: Vec<u64> = Vec::new();
        let mut input_levels: Vec<usize> = Vec::new();
        let mut committed = false;
        let mut transferred = 0usize;

        let scan_res: Result<bool> = (|| {
            let build_opts = build_opts(&opts);
            let saw = {
                let dirname_c = dirname.clone();
                let opts_c = opts.clone();
                let next_c = shared_next.clone();
                let pending_c = shared_pending.clone();
                let emit_file = move |file: BuiltFile| -> Result<()> {
                    let fn_ = next_c.get();
                    next_c.set(next_c.get().wrapping_add(1));
                    let sp = sst_path(&dirname_c, fn_);
                    let res: Result<()> = (|| {
                        write_file(&sp, &file.bytes)?;
                        fsync_path(&sp)?;
                        if opts_c.paranoid_checks {
                            let r = TableReader::open_file(&sp)?;
                            drop(r);
                        }
                        Ok(())
                    })();
                    if let Err(e) = res {
                        let _ = fs::remove_file(&sp);
                        return Err(e);
                    }
                    let fm = FileMeta::new(
                        fn_,
                        file.bytes.len() as u64,
                        &file.smallest,
                        &file.largest,
                        file.sseq,
                        file.lseq,
                    );
                    pending_c.borrow_mut().push(fm);
                    Ok(())
                };
                let mut roller = FileRoller::new(build_opts, emit_file);
                let mut emit = |enc: &[u8], val: &[u8]| -> Result<()> { roller.add(enc, val) };
                let scan = scan_compaction_survivors(
                    &self.version,
                    &self.snapshots,
                    &dirname,
                    level,
                    target,
                    start,
                    end,
                    &mut input_nums,
                    &mut input_levels,
                    &mut emit,
                );
                drop(emit);
                let saw = scan?;
                if !saw {
                    false
                } else {
                    roller.finish()?;
                    true
                }
            };
            if !saw {
                return Ok(false);
            }
            let next_file = shared_next.get();
            let pending: Vec<FileMeta> = shared_pending.borrow().clone();
            self.next_file = next_file;
            self.dirty = true;
            for fm in pending.iter() {
                self.version.add_file(target, fm.clone())?;
                transferred += 1;
            }
            committed = true;
            for i in 0..input_nums.len() {
                let fn_ = input_nums[i];
                let lv = input_levels[i];
                self.version.remove_file(lv, fn_);
                self.evict_caches_locked(fn_);
                let _ = fs::remove_file(sst_path(&self.dirname, fn_));
            }
            self.persist_manifest_locked()?;
            self.metrics.compactions += 1;
            let end_info = CompactionInfo {
                level_from: begin_info.level_from,
                level_to: begin_info.level_to,
                num_inputs: input_nums.len(),
                num_outputs: pending.len(),
                input_bytes: begin_info.input_bytes,
                output_bytes: 0,
            };
            self.queue_compaction_end(end_info);
            Ok(true)
        })();

        let next_file = shared_next.get();
        if next_file > self.next_file {
            self.next_file = next_file;
        }
        let pending: Vec<FileMeta> = shared_pending.borrow().clone();
        match scan_res {
            Ok(v) => Ok(v),
            Err(e) => {
                if !committed {
                    for fm in pending.iter().skip(transferred) {
                        let _ = fs::remove_file(sst_path(&self.dirname, fm.file_num));
                    }
                }
                Err(e)
            }
        }
    }

    fn compact_level_inner_locked(
        &mut self,
        level: usize,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        parts: usize,
    ) -> Result<()> {
        if level >= NUM_LEVELS - 1 {
            return Err(Error::InvalidOptions);
        }
        if self.version.levels[level].is_empty() {
            return Ok(());
        }
        if !self.opts.compression.is_supported() {
            return Err(Error::UnsupportedCompression);
        }
        let target = level + 1;
        let begin_info = CompactionInfo {
            level_from: level,
            level_to: target,
            num_inputs: self.version.levels[level].len(),
            num_outputs: 0,
            input_bytes: self.version.level_size(level),
            output_bytes: 0,
        };
        self.queue_compaction_begin(begin_info.clone());
        if parts <= 1 {
            self.compact_level_streaming_locked(level, target, start, end, &begin_info)?;
            return Ok(());
        }
        let mut input_nums: Vec<u64> = Vec::new();
        let mut input_levels: Vec<usize> = Vec::new();
        let mut owned: Vec<Entry> = Vec::new();
        let saw = {
            let mut emit = |enc: &[u8], val: &[u8]| -> Result<()> {
                owned.push(Entry {
                    enc: enc.to_vec(),
                    val: val.to_vec(),
                });
                Ok(())
            };
            scan_compaction_survivors(
                &self.version,
                &self.snapshots,
                &self.dirname,
                level,
                target,
                start,
                end,
                &mut input_nums,
                &mut input_levels,
                &mut emit,
            )?
        };
        if !saw {
            return Ok(());
        }
        self.dirty = true;
        let kept: Vec<usize> = (0..owned.len()).collect();
        let n_out = self.emit_partitioned_locked(target, &owned, &kept, parts)?;
        for i in 0..input_nums.len() {
            let fn_ = input_nums[i];
            let lv = input_levels[i];
            self.version.remove_file(lv, fn_);
            self.evict_caches_locked(fn_);
            let _ = fs::remove_file(sst_path(&self.dirname, fn_));
        }
        self.persist_manifest_locked()?;
        self.metrics.compactions += 1;
        let end_info = CompactionInfo {
            level_from: begin_info.level_from,
            level_to: begin_info.level_to,
            num_inputs: input_nums.len(),
            num_outputs: n_out,
            input_bytes: begin_info.input_bytes,
            output_bytes: 0,
        };
        self.queue_compaction_end(end_info);
        Ok(())
    }

    // -- flush --------------------------------------------------------------

    fn flush_locked(&mut self) -> Result<()> {
        let mem_empty = self.mem.as_ref().is_none_or(|m| m.is_empty());
        if !mem_empty {
            self.rotate_memtable_locked()?;
        }
        self.flush_immutables_locked()
    }

    fn remove_flushed_wals_locked(&mut self, log_num: u64) {
        let wd = self.wal_dir();
        let _ = fs::remove_file(wal_path(&wd, log_num));
        if self.replay_mem_log != 0 && log_num == self.replay_mem_log {
            let nums = std::mem::take(&mut self.replayed_wals);
            for n in nums.iter() {
                if *n != log_num {
                    let _ = fs::remove_file(wal_path(&wd, *n));
                }
            }
            self.replay_mem_log = 0;
        }
    }

    fn flush_immutables_locked(&mut self) -> Result<()> {
        while !self.immutables.is_empty() {
            let m = self.immutables.remove(0);
            if m.is_empty() {
                self.remove_flushed_wals_locked(m.log_num);
                continue;
            }
            let file_num = self.alloc_file_num();
            let mut builder = TableBuilder::with_level(
                self.opts.block_size,
                self.opts.compression,
                self.opts.zstd_level,
            );
            let mut smallest: Option<Vec<u8>> = None;
            let mut largest: Option<Vec<u8>> = None;
            let mut sseq = MAX_SEQUENCE_NUM;
            let mut lseq: SequenceNum = 0;
            let mut blob_allocated = false;
            let mut blob_file: u64 = 0;
            let blob_threshold = self.opts.blob_threshold_bytes;
            let blob_comp = self.opts.blob_compression;
            let zstd_level = self.opts.zstd_level;
            let dirname = self.dirname.clone();
            let mut it = m.iterator();
            while it.valid() {
                let key = it.key();
                let v = it.value();
                let (uk, dseq, dkind) =
                    decode_internal_borrowed(key).map_err(|_| Error::Corruption)?;
                let mut store_owned: Option<Vec<u8>> = None;
                if blob_threshold > 0 && v.len() >= blob_threshold && dkind == Kind::SET {
                    if !blob_allocated {
                        blob_file = self.alloc_file_num();
                        blob_allocated = true;
                    }
                    let off = append_blob_record(
                        dirname.as_str(),
                        blob_file,
                        uk,
                        dseq,
                        v,
                        blob_comp,
                        zstd_level,
                    )?;
                    let h = BlobHandle {
                        file_num: blob_file,
                        offset: off,
                        len: v.len() as u64,
                    };
                    store_owned = Some(h.encode_bytes());
                }
                let store_val: &[u8] = store_owned.as_deref().unwrap_or(v);
                builder.add(key, store_val)?;
                if smallest.is_none() {
                    smallest = Some(key.to_vec());
                }
                largest = Some(key.to_vec());
                if dseq < sseq {
                    sseq = dseq;
                }
                if dseq > lseq {
                    lseq = dseq;
                }
                it.next();
            }
            if !self.opts.compression.is_supported() {
                return Err(Error::UnsupportedCompression);
            }
            let file_bytes = builder.finish()?;
            let num_entries = m.count();
            let info_begin = FlushInfo {
                file_num,
                num_entries,
                size_bytes: file_bytes.len(),
            };
            self.queue_flush_begin(info_begin);
            let sp = sst_path(&self.dirname, file_num);
            write_file(&sp, &file_bytes)?;
            fsync_path(&sp)?;
            self.paranoid_verify_table_locked(file_num)?;
            let fm = FileMeta::new(
                file_num,
                file_bytes.len() as u64,
                &smallest.unwrap_or_default(),
                &largest.unwrap_or_default(),
                sseq,
                lseq,
            );
            self.version.add_file(0, fm)?;
            self.metrics.flushes += 1;
            self.queue_flush_end(FlushInfo {
                file_num,
                num_entries,
                size_bytes: file_bytes.len(),
            });
            self.remove_flushed_wals_locked(m.log_num);
            self.persist_manifest_locked()?;
        }
        self.maybe_auto_compact_locked()
    }

    // -- blob GC / checkpoint ----------------------------------------------

    fn gc_blobs_locked(&mut self) -> Result<usize> {
        self.check_writable()?;
        let mut live: HashSet<u64> = HashSet::new();
        for lvl in 0..NUM_LEVELS {
            let nums: Vec<u64> = self.version.levels[lvl]
                .iter()
                .map(|fm| fm.file_num)
                .collect();
            for fn_ in nums {
                let r = self.get_cached_reader_locked(fn_)?;
                let entries = read_all_entries(&r)?;
                for (_k, v) in entries {
                    if let Some(h) = decode_blob_handle(&v) {
                        live.insert(h.file_num);
                    }
                }
            }
        }
        let mut candidates: HashSet<u64> = HashSet::new();
        if let Ok(entries) = fs::read_dir(&self.dirname) {
            for ent in entries.flatten() {
                let name = match ent.file_name().into_string() {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                if name.len() <= 10 || !name.starts_with("BLOB-") || !name.ends_with(".blob") {
                    continue;
                }
                if let Ok(n) = name[5..name.len() - 5].parse::<u64>() {
                    candidates.insert(n);
                }
            }
        }
        let upper = self.next_file.wrapping_add(4);
        for n in 1..upper {
            candidates.insert(n);
        }
        let mut nums: Vec<u64> = candidates.into_iter().collect();
        nums.sort_unstable();
        let mut removed = 0usize;
        for n in nums {
            if live.contains(&n) {
                continue;
            }
            let p = blob_path(&self.dirname, n);
            if fs::File::open(&p).is_ok() {
                let _ = fs::remove_file(&p);
                if self.opts.block_cache_capacity > 0 {
                    if let Some(bc) = self.block_cache.as_mut() {
                        let ck = blob_cache_key(n);
                        bc.remove(&ck);
                    }
                }
                self.dirty = true;
                removed += 1;
            }
        }
        Ok(removed)
    }

    fn checkpoint_locked(&mut self, dst_path: &Path) -> Result<()> {
        self.check_open()?;
        if !self.opts.read_only {
            self.flush_locked()?;
        }
        fs::create_dir_all(dst_path).map_err(|e| io_error(&e))?;
        for lvl in 0..NUM_LEVELS {
            let files = self.version.levels[lvl].clone();
            for fm in files.iter() {
                let src = sst_path(&self.dirname, fm.file_num);
                let data = fs::read(&src).map_err(|e| io_error(&e))?;
                let dst = dst_path.join(format!("{}.sst", fm.file_num));
                fs::write(&dst, &data).map_err(|e| io_error(&e))?;
            }
        }
        let mut live: HashSet<u64> = HashSet::new();
        for lvl in 0..NUM_LEVELS {
            let nums: Vec<u64> = self.version.levels[lvl]
                .iter()
                .map(|fm| fm.file_num)
                .collect();
            for fn_ in nums {
                let r = match self.get_cached_reader_locked(fn_) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let entries = match read_all_entries(&r) {
                    Ok(e) => e,
                    Err(_) => continue,
                };
                for (_k, v) in entries {
                    if let Some(h) = decode_blob_handle(&v) {
                        live.insert(h.file_num);
                    }
                }
            }
        }
        for fn_ in live.iter() {
            let src = blob_path(&self.dirname, *fn_);
            let data = match fs::read(&src) {
                Ok(d) => d,
                Err(_) => continue,
            };
            let dst = dst_path.join(format!("BLOB-{}.blob", fn_));
            fs::write(&dst, &data).map_err(|e| io_error(&e))?;
        }
        for side in ["RANGEDELS", "RANGEKEYS"] {
            let src = join_path(&self.dirname, side);
            let data = match fs::read(&src) {
                Ok(d) => d,
                Err(_) => continue,
            };
            let dst = dst_path.join(side);
            fs::write(&dst, &data).map_err(|e| io_error(&e))?;
        }
        let buf = self
            .version
            .encode_with_format(self.next_file, self.last_seq, self.format_ver);
        fs::write(dst_path.join("MANIFEST"), &buf).map_err(|e| io_error(&e))?;
        fs::write(dst_path.join("CURRENT"), b"MANIFEST\n").map_err(|e| io_error(&e))?;
        Ok(())
    }

    // -- ingest / excise ----------------------------------------------------

    fn ingest_locked(&mut self, paths: &[String]) -> Result<()> {
        self.check_writable()?;
        if !paths.is_empty() {
            self.dirty = true;
        }
        for src in paths.iter() {
            let data = fs::read(src).map_err(|e| io_error(&e))?;
            let r = TableReader::open(data.clone())?;
            let entries = read_all_entries(&r)?;
            if entries.is_empty() {
                continue;
            }
            let smallest_enc = entries[0].0.clone();
            let largest_enc = entries[entries.len() - 1].0.clone();
            let mut sseq = MAX_SEQUENCE_NUM;
            let mut lseq: SequenceNum = 0;
            for (enc, _v) in entries.iter() {
                let (_uk, dseq, _dk) =
                    decode_internal_borrowed(enc).map_err(|_| Error::Corruption)?;
                if dseq < sseq {
                    sseq = dseq;
                }
                if dseq > lseq {
                    lseq = dseq;
                }
            }
            let fn_ = self.alloc_file_num();
            let dst = sst_path(&self.dirname, fn_);
            write_file(&dst, &data)?;
            let mut level = NUM_LEVELS - 1;
            while level > 1 {
                if !self
                    .version
                    .overlaps_level(level, &smallest_enc, &largest_enc)
                {
                    break;
                }
                level -= 1;
            }
            if level == 1 && self.version.overlaps_level(1, &smallest_enc, &largest_enc) {
                let mut fits = false;
                for lv in 2..NUM_LEVELS {
                    if !self.version.overlaps_level(lv, &smallest_enc, &largest_enc) {
                        level = lv;
                        fits = true;
                        break;
                    }
                }
                if !fits {
                    level = 0;
                }
            }
            let fm = FileMeta::new(
                fn_,
                data.len() as u64,
                &smallest_enc,
                &largest_enc,
                sseq,
                lseq,
            );
            self.version.add_file(level, fm)?;
            if lseq > self.last_seq {
                self.last_seq = lseq;
            }
            self.metrics.ingests += 1;
        }
        self.persist_manifest_locked()
    }

    fn excise_locked(&mut self, span: ExciseSpan) -> Result<usize> {
        self.check_writable()?;
        let cmp = self.opts.comparer();
        let mut removed = 0usize;
        for lvl in 0..NUM_LEVELS {
            let mut i = 0usize;
            while i < self.version.levels[lvl].len() {
                let fm = self.version.levels[lvl][i].clone();
                let (sm, _, _) = match decode_internal_borrowed(&fm.smallest_enc) {
                    Ok(v) => v,
                    Err(_) => {
                        i += 1;
                        continue;
                    }
                };
                let (lg, _, _) = match decode_internal_borrowed(&fm.largest_enc) {
                    Ok(v) => v,
                    Err(_) => {
                        i += 1;
                        continue;
                    }
                };
                let fully_inside = cmp.compare(sm, &span.start) != Ordering::Less
                    && cmp.compare(lg, &span.end) == Ordering::Less;
                if fully_inside {
                    let fn_ = fm.file_num;
                    self.version.remove_file(lvl, fn_);
                    self.evict_caches_locked(fn_);
                    let _ = fs::remove_file(sst_path(&self.dirname, fn_));
                    removed += 1;
                    self.metrics.excises += 1;
                } else {
                    i += 1;
                }
            }
        }
        let mut b = Batch::new();
        b.delete_range(&span.start, &span.end);
        self.apply_locked(&mut b, WriteOptions::default())?;
        self.persist_manifest_locked()?;
        Ok(removed)
    }

    // -- admin / stats ------------------------------------------------------

    fn close_locked(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let mut err: Option<Error> = None;
        if !self.opts.read_only && self.dirty {
            if let Err(e) = self.sync_wal_locked() {
                err = Some(e);
            } else if let Err(e) = self.persist_manifest_locked() {
                err = Some(e);
            } else if let Err(e) = self.persist_keyspans_locked() {
                err = Some(e);
            }
        }
        self.free_resources_locked();
        match err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn sync_all_locked(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        if self.opts.read_only || !self.dirty {
            return Ok(());
        }
        self.sync_wal_locked()?;
        self.persist_manifest_locked()?;
        self.persist_keyspans_locked()?;
        self.dirty = false;
        Ok(())
    }

    fn free_resources_locked(&mut self) {
        self.mem = None;
        self.immutables.clear();
        self.log.reset();
        self.snapshots.clear();
        self.recent_writes.clear();
        self.active_txns.clear();
        self.row_locks.clear();
        self.pending_unique.clear();
        self.range_dels = RangeDelStore::default();
        self.range_keys = RangeKeyStore::default();
        self.file_cache = FileCache::new(self.opts.file_cache_capacity);
        self.block_cache = None;
        self.decoded_block_cache.clear();
    }

    fn get_metrics_locked(&self) -> Metrics {
        let mut m = self.metrics.clone();
        m.block_cache_hits = m
            .block_cache_hits
            .wrapping_add(self.decoded_block_cache.hits());
        m.block_cache_misses = m
            .block_cache_misses
            .wrapping_add(self.decoded_block_cache.misses());
        m.live_sst_files = self.version.num_files() as u64;
        m.live_memtable_bytes = self.mem.as_ref().map_or(0, |mem| mem.approx_size() as u64);
        m.pinned_snapshots = self.snapshots.len() as u64;
        m
    }

    fn table_stats_locked(&mut self) -> TableStats {
        if self.closed {
            return TableStats::default();
        }
        let mut st = TableStats::default();
        for lvl in 0..NUM_LEVELS {
            let files = self.version.levels[lvl].clone();
            for fm in files.iter() {
                st.num_files += 1;
                st.total_bytes += fm.size;
                if let Some(r) = self.file_cache.lookup(fm.file_num) {
                    if r.ensure_entries().is_ok() {
                        st.num_entries += r.num_entries();
                    }
                }
            }
        }
        st
    }

    fn check_levels_locked(&mut self) -> Result<CheckLevelsStats> {
        let mut st = CheckLevelsStats::default();
        self.check_open()?;
        for lvl in 0..NUM_LEVELS {
            let files = self.version.levels[lvl].clone();
            if files.is_empty() {
                continue;
            }
            st.levels_checked += 1;
            let mut prev_largest: Option<Vec<u8>> = None;
            for fm in files.iter() {
                let r = match self.get_cached_reader_locked(fm.file_num) {
                    Ok(r) => r,
                    Err(e) => {
                        if is_missing_error(&e) {
                            return Err(Error::Corruption);
                        }
                        return Err(e);
                    }
                };
                let entries = read_all_entries(&r)?;
                let mut prev_enc: Option<Vec<u8>> = None;
                for (enc, _v) in entries.iter() {
                    if let Some(prev) = prev_enc.as_ref() {
                        if compare_encoded(prev, enc) == Ordering::Greater {
                            return Err(Error::Corruption);
                        }
                    }
                    prev_enc = Some(enc.clone());
                    st.entries_checked += 1;
                }
                if !entries.is_empty() {
                    if entries[0].0 != fm.smallest_enc {
                        return Err(Error::Corruption);
                    }
                    if entries[entries.len() - 1].0 != fm.largest_enc {
                        return Err(Error::Corruption);
                    }
                }
                st.files_checked += 1;
                if lvl > 0 {
                    let (sm, _, _) = decode_internal_borrowed(&fm.smallest_enc)
                        .map_err(|_| Error::Corruption)?;
                    let (lg, _, _) =
                        decode_internal_borrowed(&fm.largest_enc).map_err(|_| Error::Corruption)?;
                    if let Some(prev) = prev_largest.as_ref() {
                        if compare_user(sm, prev) != Ordering::Greater {
                            return Err(Error::Corruption);
                        }
                    }
                    prev_largest = Some(lg.to_vec());
                }
            }
        }
        Ok(st)
    }

    fn estimate_disk_usage_locked(&self, start: &[u8], end: &[u8]) -> Result<u64> {
        self.check_open()?;
        let mut total: u64 = 0;
        for lvl in 0..NUM_LEVELS {
            for fm in self.version.levels[lvl].iter() {
                let (sm, _, _) =
                    decode_internal_borrowed(&fm.smallest_enc).map_err(|_| Error::Corruption)?;
                let (lg, _, _) =
                    decode_internal_borrowed(&fm.largest_enc).map_err(|_| Error::Corruption)?;
                if compare_user(lg, start) == Ordering::Less {
                    continue;
                }
                if compare_user(sm, end) != Ordering::Less {
                    continue;
                }
                total += fm.size;
            }
        }
        Ok(total)
    }

    fn disk_space_usage_locked(&self) -> Result<u64> {
        self.check_open()?;
        let mut total: u64 = 0;
        for lvl in 0..NUM_LEVELS {
            for fm in self.version.levels[lvl].iter() {
                total += fm.size;
            }
        }
        if let Some(mem) = self.mem.as_ref() {
            total += mem.approx_size() as u64;
        }
        Ok(total)
    }

    fn sstables_locked(&mut self) -> Result<Vec<SstableInfo>> {
        self.check_open()?;
        let mut out: Vec<SstableInfo> = Vec::new();
        for lvl in 0..NUM_LEVELS {
            let files = self.version.levels[lvl].clone();
            for fm in files.iter() {
                let r = match self.get_cached_reader_locked(fm.file_num) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let st = match r.stats() {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                let sm = st.smallest_user.clone();
                let lg = st.largest_user.clone();
                out.push(SstableInfo {
                    file_num: fm.file_num,
                    level: lvl,
                    size_bytes: fm.size,
                    num_entries: st.num_entries,
                    smallest_user: sm,
                    largest_user: lg,
                });
            }
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// DB public API
// ---------------------------------------------------------------------------

impl DB {
    fn lock_inner(&self) -> MutexGuard<'_, DbInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn run<T>(&self, f: impl FnOnce(&mut DbInner) -> Result<T>) -> Result<T> {
        let (res, events) = {
            let mut g = self.lock_inner();
            let res = f(&mut g);
            let events = std::mem::take(&mut g.pending_events);
            (res, events)
        };
        for ev in events {
            ev();
        }
        res
    }

    fn run_plain<T>(&self, f: impl FnOnce(&mut DbInner) -> T) -> T {
        let (res, events) = {
            let mut g = self.lock_inner();
            let res = f(&mut g);
            let events = std::mem::take(&mut g.pending_events);
            (res, events)
        };
        for ev in events {
            ev();
        }
        res
    }

    fn make_external_resolver(&self) -> ResolveFn {
        let db = self.clone();
        Arc::new(move |key: &[u8], raw: &[u8]| -> Result<Vec<u8>> {
            let (res, events) = {
                let mut g = db.lock_inner();
                let r = if g.closed {
                    Err(Error::Closed)
                } else {
                    g.resolve_value_locked(key, raw)
                };
                let ev = std::mem::take(&mut g.pending_events);
                (r, ev)
            };
            for e in events {
                e();
            }
            res
        })
    }

    /// 打开或创建数据库并重放 WAL 到活跃 memtable。
    pub fn open(dirname: impl AsRef<Path>, opts: Options) -> Result<DB> {
        opts.validate()?;
        let dirname = dirname.as_ref().to_string_lossy().into_owned();
        if !opts.read_only {
            fs::create_dir_all(&dirname).map_err(|e| io_error(&e))?;
        }
        let existing = load_version(dirname.as_str())?;
        if existing.is_none() && (!opts.create_if_missing || opts.read_only) {
            return Err(Error::NotFound);
        }
        if existing.is_some() && opts.error_if_exists {
            return Err(Error::AlreadyExists);
        }
        if !opts.read_only && existing.is_some() {
            if let Some(existing) = &existing {
                cleanup_orphan_staged_files(&dirname, existing.next_file, &existing.version);
            }
        }

        let mut inner = DbInner {
            dirname: dirname.clone(),
            opts: opts.clone(),
            mem: None,
            immutables: Vec::new(),
            version: Version::new(),
            next_file: 1,
            last_seq: 0,
            format_ver: opts.format_major_version,
            wal_num: 0,
            log: WalWriter::new(),
            snapshots: Vec::new(),
            range_dels: RangeDelStore::default(),
            range_keys: RangeKeyStore::default(),
            file_cache: FileCache::new(opts.file_cache_capacity),
            block_cache: Some(BlockCache::new(opts.block_cache_capacity)),
            decoded_block_cache: DecodedBlockCache::new(opts.block_cache_capacity),
            closed: false,
            dirty: false,
            metrics: Metrics::default(),
            recent_writes: HashMap::new(),
            active_txns: Vec::new(),
            next_txn_id: 1,
            row_locks: HashMap::new(),
            pending_unique: HashMap::new(),
            last_range_seq: 0,
            replayed_wals: Vec::new(),
            replay_mem_log: 0,
            pending_events: Vec::new(),
        };
        if let Some(existing) = existing {
            inner.version = existing.version;
            inner.next_file = existing.next_file;
            inner.last_seq = existing.last_seq;
            if existing.format.as_u64() > inner.format_ver.as_u64() {
                inner.format_ver = existing.format;
            }
        }
        if let Some(wd) = opts.wal_dir.as_ref() {
            if !wd.is_empty() && !opts.read_only {
                fs::create_dir_all(wd).map_err(|e| io_error(&e))?;
            }
        }
        let wal_dir = inner.wal_dir();
        let mut replay_mem = MemTable::new(0, opts.memtable_backend);
        let mut spans: Vec<ReplaySpan> = Vec::new();
        let mut replayed_wals: Vec<u64> = Vec::new();
        let mut replayed_max = inner.last_seq;
        let mut has_live_logs = false;
        let mut upper = inner.next_file.wrapping_add(4);
        if inner.next_file < 4 {
            upper = 8;
        }
        for n in 1..upper {
            let lp = wal_path(&wal_dir, n);
            let recs = match read_file_records(lp.as_str()) {
                Ok(r) => r,
                Err(_) => continue,
            };
            if recs.is_empty() {
                continue;
            }
            has_live_logs = true;
            replayed_wals.push(n);
            for payload in recs.iter() {
                let b = match Batch::decode(payload) {
                    Ok(b) => b,
                    Err(_) => continue,
                };
                let mut base = b.seq;
                if base == 0 {
                    base = replayed_max.wrapping_add(1);
                }
                for (idx, op) in b.ops.iter().enumerate() {
                    let s = base.wrapping_add(idx as SequenceNum);
                    replay_mem.put(s, op.kind, &op.key, &op.value);
                    if s > replayed_max {
                        replayed_max = s;
                    }
                }
                let mut rseq = base.wrapping_add(b.point_len() as SequenceNum);
                for rd in b.range_dels.iter() {
                    inner.range_dels.add(&rd.start, &rd.end, rseq)?;
                    if rseq > replayed_max {
                        replayed_max = rseq;
                    }
                    spans.push(ReplaySpan {
                        start: rd.start.clone(),
                        end: rd.end.clone(),
                        seq: rseq,
                    });
                    rseq = rseq.wrapping_add(1);
                }
                for rk in b.range_keys.iter() {
                    let kerr = match rk.kind {
                        1 => inner
                            .range_keys
                            .range_key_set(&rk.start, &rk.end, &rk.suffix, &rk.value, rseq),
                        2 => inner
                            .range_keys
                            .range_key_unset(&rk.start, &rk.end, &rk.suffix, rseq),
                        3 => inner.range_keys.range_key_delete(&rk.start, &rk.end, rseq),
                        _ => Ok(()),
                    };
                    if let Err(e) = kerr {
                        if e != Error::EmptyRange {
                            return Err(e);
                        }
                    }
                    if rseq > replayed_max {
                        replayed_max = rseq;
                    }
                    rseq = rseq.wrapping_add(1);
                }
            }
        }
        for n in replayed_wals.iter() {
            if *n >= inner.next_file {
                inner.next_file = n.wrapping_add(1);
            }
        }
        inner.last_seq = replayed_max;
        inner.load_keyspans()?;

        if has_live_logs {
            replay_mem.log_num = inner.next_file;
            inner.mem = Some(replay_mem);
            inner.wal_num = inner.next_file;
            inner.replay_mem_log = inner.wal_num;
            inner.replayed_wals = replayed_wals.clone();
            inner.next_file = inner.next_file.wrapping_add(1);
            let last_seq = inner.last_seq;
            for sp in spans.iter() {
                inner.materialize_range_del(&sp.start, &sp.end, sp.seq, last_seq)?;
            }
            if !opts.read_only {
                inner.persist_manifest_locked()?;
            }
        } else {
            inner.mem = Some(MemTable::new(inner.next_file, opts.memtable_backend));
            inner.wal_num = inner.next_file;
            inner.next_file = inner.next_file.wrapping_add(1);
            if !opts.read_only {
                inner.persist_manifest_locked()?;
            }
        }
        // Drain events queued during Open without holding a lock.
        let events = std::mem::take(&mut inner.pending_events);
        for ev in events {
            ev();
        }
        Ok(DB {
            inner: Arc::new(Mutex::new(inner)),
        })
    }

    /// 持久化脏状态并释放资源；幂等。
    pub fn close(&self) -> Result<()> {
        self.run(|g| g.close_locked())
    }

    /// 与 [`DB::close`] 相同，并把持久化失败暴露给调用方。
    pub fn close_with_error(&self) -> Result<()> {
        self.run(|g| g.close_locked())
    }

    /// 持久化所有脏状态但不关闭数据库。
    pub fn sync_all(&self) -> Result<()> {
        self.run(|g| g.sync_all_locked())
    }

    fn release_snapshot_seq(&self, seq: SequenceNum) {
        self.run_plain(|g| {
            if let Some(pos) = g.snapshots.iter().position(|s| *s == seq) {
                g.snapshots.remove(pos);
            }
        });
    }

    // -- writes -------------------------------------------------------------

    /// 以默认写选项（sync=true）原子提交 batch。
    pub fn apply(&self, batch: &mut Batch) -> Result<()> {
        self.apply_with_options(batch, WriteOptions::default())
    }

    /// 按 wopts 原子提交 batch。
    pub fn apply_with_options(&self, batch: &mut Batch, wopts: WriteOptions) -> Result<()> {
        self.run(|g| g.apply_locked(batch, wopts))
    }

    /// 写入一个键值对。
    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.set_with_options(key, value, WriteOptions::default())
    }

    /// 按 wopts 写入一个键值对。
    pub fn set_with_options(&self, key: &[u8], value: &[u8], wopts: WriteOptions) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.set(key, value);
            g.apply_locked(&mut b, wopts)
        })
    }

    /// 写入点删除墓碑。
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.delete(key);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 写入 single-delete 墓碑。
    pub fn single_delete(&self, key: &[u8]) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.single_delete(key);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 写入带值大小提示的墓碑。
    pub fn delete_sized(&self, key: &[u8], value_size: u64) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.delete_sized(key, value_size);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 追加一个 merge 操作数。
    pub fn merge(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.merge(key, value);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 追加只进 WAL 的负载（不进入键空间）。
    pub fn log_data(&self, data: &[u8]) -> Result<()> {
        self.log_data_with_options(data, WriteOptions::default())
    }

    /// 按 wopts 追加只进 WAL 的负载。
    pub fn log_data_with_options(&self, data: &[u8], wopts: WriteOptions) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.log_data(data);
            g.apply_locked(&mut b, wopts)
        })
    }

    /// 写入 [start,end) 范围墓碑并立即物化点 DEL。
    pub fn delete_range(&self, start: &[u8], end: &[u8]) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.delete_range(start, end);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 在 [start,end) 上设置带 suffix 的 range key。
    pub fn range_key_set(
        &self,
        start: &[u8],
        end: &[u8],
        suffix: &[u8],
        value: &[u8],
    ) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.range_key_set(start, end, suffix, value);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 清除 [start,end) 上指定 suffix 的 range key。
    pub fn range_key_unset(&self, start: &[u8], end: &[u8], suffix: &[u8]) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.range_key_unset(start, end, suffix);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 删除 [start,end) 上全部 range key。
    pub fn range_key_delete(&self, start: &[u8], end: &[u8]) -> Result<()> {
        self.run(|g| {
            let mut b = Batch::new();
            b.range_key_delete(start, end);
            g.apply_locked(&mut b, WriteOptions::default())
        })
    }

    /// 返回覆盖 key 的最新可见 range-key SET；`snapshot == None` 表示最新。
    pub fn range_key_lookup(&self, key: &[u8], snapshot: Option<SequenceNum>) -> Option<RangeKey> {
        self.run_plain(|g| {
            let snap = snapshot.unwrap_or(g.last_seq);
            g.range_keys.lookup(key, snap)
        })
    }

    /// 返回空非索引 batch。
    pub fn new_batch(&self) -> Batch {
        Batch::new()
    }

    /// 返回空非索引 batch（大小提示）。
    pub fn new_batch_with_size(&self, _size_hint: usize) -> Batch {
        Batch::new()
    }

    /// 返回可读/可迭代的空 indexed batch。
    pub fn new_indexed_batch(&self) -> Batch {
        Batch::new_indexed()
    }

    /// 返回可读/可迭代的空 indexed batch（大小提示）。
    pub fn new_indexed_batch_with_size(&self, size_hint: usize) -> Batch {
        Batch::new_indexed_with_size(size_hint)
    }

    // -- reads --------------------------------------------------------------

    /// 返回 key 最新值的 owned 副本；不存在/已删除返回 `Error::NotFound`。
    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.run(|g| {
            let last = g.last_seq;
            g.get_at_locked(key, last)
        })
    }

    /// 返回 key 在 snapshot 下的值的 owned 副本。
    pub fn get_at(&self, key: &[u8], snapshot: SequenceNum) -> Result<Vec<u8>> {
        self.run(|g| g.get_at_locked(key, snapshot))
    }

    /// 在同一把数据库锁下批量读取多个 key，返回与输入等长、顺序一致的结果。
    ///
    /// 每个 key 独立返回 `Result`（缺失/错误只影响对应项）；批量读取共享同一
    /// 最新快照并复用 reader 池与解码块缓存，减少逐行点查的锁与 I/O 开销。
    pub fn get_many(&self, keys: &[Vec<u8>]) -> Vec<Result<Vec<u8>>> {
        self.run_plain(|g| {
            let snapshot = g.last_seq;
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                out.push(g.get_at_locked(key, snapshot));
            }
            out
        })
    }

    /// [`DB::get_many`] 的快照版本。
    pub fn get_many_at(&self, keys: &[Vec<u8>], snapshot: SequenceNum) -> Vec<Result<Vec<u8>>> {
        self.run_plain(|g| {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                out.push(g.get_at_locked(key, snapshot));
            }
            out
        })
    }

    /// 返回缓存的表 reader（Arc 与缓存共享）。
    pub fn get_cached_reader(&self, file_num: u64) -> Result<Arc<TableReader>> {
        self.run(|g| {
            g.check_open()?;
            g.get_cached_reader_locked(file_num)
        })
    }

    // -- iterators ----------------------------------------------------------

    /// 返回覆盖整个键空间的 detached 懒合并迭代器。
    pub fn new_iter(&self, opts: IterOptions) -> Result<DbIterator> {
        let resolver = self.make_external_resolver();
        self.run(|g| g.build_lazy_iter_locked(opts, None, Some(resolver)))
    }

    /// 返回带表级属性预过滤的懒迭代器。
    pub fn new_iter_with_property_filter(
        &self,
        opts: IterOptions,
        filter: &Filter,
    ) -> Result<DbIterator> {
        let resolver = self.make_external_resolver();
        self.run(|g| g.build_lazy_iter_locked(opts, Some(filter), Some(resolver)))
    }

    /// 直接对调用方提供的外部 SST 文件做只读迭代。
    pub fn new_external_iter(&self, paths: &[String], opts: IterOptions) -> Result<DbIterator> {
        self.run(|g| g.new_external_iter_locked(paths, opts))
    }

    /// 返回当前配置的合并运算符。
    pub fn merger(&self) -> Merger {
        self.lock_inner().opts.merger()
    }

    // -- snapshots ----------------------------------------------------------

    /// 固定当前序列号用于一致读取。
    pub fn new_snapshot(&self) -> Result<Snapshot> {
        let db = self.clone();
        self.run(move |g| {
            g.check_open()?;
            let seq = g.last_seq;
            g.snapshots.push(seq);
            let db2 = db.clone();
            let hook: Arc<dyn Fn(SequenceNum) + Send + Sync> = Arc::new(move |s| {
                db2.release_snapshot_seq(s);
            });
            Ok(Snapshot::with_release(seq, hook))
        })
    }

    /// 释放快照（幂等；一般由 Snapshot Drop 自动完成）。
    pub fn release_snapshot(&self, mut snap: Snapshot) {
        snap.release_early();
    }

    // -- transaction hooks --------------------------------------------------

    /// 分配新的唯一事务 id。
    pub fn next_txn_id(&self) -> u64 {
        self.run_plain(|g| {
            if g.closed {
                return 0;
            }
            let id = g.next_txn_id;
            g.next_txn_id += 1;
            id
        })
    }

    /// 登记活跃事务用于 first-committer-wins 跟踪。
    pub fn register_txn(&self, id: u64, begin_seq: SequenceNum) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.active_txns.push(ActiveTxn { id, begin_seq });
            Ok(())
        })
    }

    /// 移除事务，释放其行锁与 pending unique 登记并裁剪冲突索引。
    pub fn unregister_txn(&self, id: u64) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            if let Some(pos) = g.active_txns.iter().position(|t| t.id == id) {
                g.active_txns.remove(pos);
            }
            g.row_locks.retain(|_, holder| *holder != id);
            g.remove_pends_of_locked(id);
            g.prune_recent_writes_locked();
        });
    }

    /// 为 id 获取行锁（fail-fast NOWAIT）。
    pub fn try_lock(&self, key: &[u8], id: u64) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            if let Some(holder) = g.row_locks.get(key).copied() {
                if holder != id && g.txn_live_locked(holder) {
                    return Err(Error::LockConflict);
                }
            }
            g.row_locks.insert(key.to_vec(), id);
            Ok(())
        })
    }

    /// 返回 key 是否被除 id 之外的活跃事务锁定。
    pub fn locked_by_other(&self, key: &[u8], id: u64) -> bool {
        self.run_plain(|g| {
            if g.closed || g.row_locks.is_empty() {
                return false;
            }
            let Some(holder) = g.row_locks.get(key).copied() else {
                return false;
            };
            if holder == id {
                return false;
            }
            g.txn_live_locked(holder)
        })
    }

    /// 在相同唯一前缀被其他活跃事务占用时返回 `Error::LockConflict`。
    pub fn check_unique_pending(&self, prefix: &[u8], me: u64) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.check_unique_pending_locked(prefix, me)
        })
    }

    /// 为 owner 占用唯一前缀；重复占用保留最早 cursor。
    pub fn claim_unique(&self, prefix: &[u8], owner: u64, cursor: usize) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.check_unique_pending_locked(prefix, owner)?;
            if g.pending_unique.contains_key(prefix) {
                return Ok(());
            }
            g.pending_unique
                .insert(prefix.to_vec(), PendingUnique { owner, cursor });
            Ok(())
        })
    }

    /// 丢弃 owner 在 cursor 及之后登记的前缀（savepoint 回滚）。
    pub fn truncate_unique_pending(&self, owner: u64, cursor: usize) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            g.pending_unique
                .retain(|_, p| !(p.owner == owner && p.cursor >= cursor));
        });
    }

    /// 返回 key 是否在 begin_seq 之后被点提交过。
    pub fn has_conflict(&self, begin_seq: SequenceNum, key: &[u8]) -> bool {
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.recent_writes.get(key).is_some_and(|s| *s > begin_seq)
        })
    }

    /// 返回 begin_seq 之后是否提交过任何范围操作。
    pub fn range_conflicted(&self, begin_seq: SequenceNum) -> bool {
        self.run_plain(|g| {
            if g.closed {
                return false;
            }
            g.last_range_seq > begin_seq
        })
    }

    /// 记录一次写冲突计数。
    pub fn note_write_conflict(&self) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            g.metrics.write_conflicts += 1;
        });
    }

    /// 原子校验并提交事务批次。
    pub fn commit_txn(&self, req: TxnCommitRequest) -> Result<()> {
        self.run(|g| g.commit_txn_locked(req))
    }

    // -- flush / compaction -------------------------------------------------

    /// 冻结活跃 memtable 并把所有 immutable 落成 L0 表。
    pub fn flush(&self) -> Result<()> {
        self.run(|g| {
            g.check_writable()?;
            g.flush_locked()
        })
    }

    /// 手动压缩；`start`/`end` 为 `None` 表示该侧无界。
    pub fn compact(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<()> {
        self.run(|g| {
            g.check_writable()?;
            let mut parts = g.opts.subcompaction_concurrency;
            if parts < 1 {
                parts = 1;
            }
            for lvl in 0..NUM_LEVELS - 1 {
                if g.version.levels[lvl].is_empty() {
                    continue;
                }
                g.compact_level_inner_locked(lvl, start, end, parts)?;
            }
            Ok(())
        })
    }

    /// 把所有层逐层合并到 L6。
    pub fn compact_universal(&self) -> Result<()> {
        self.run(|g| {
            g.check_writable()?;
            g.compact_universal_locked()
        })
    }

    /// 对指定层做按键分块的并行子压缩。
    pub fn compact_level_subcompacted(&self, level: usize, parts: usize) -> Result<()> {
        self.run(|g| {
            g.check_writable()?;
            let parts = if parts < 1 { 1 } else { parts };
            g.compact_level_inner_locked(level, None, None, parts)
        })
    }

    /// 只压缩与 [start,end) 重叠的表。
    pub fn compact_level_range(&self, level: usize, start: &[u8], end: &[u8]) -> Result<()> {
        self.run(|g| {
            g.check_writable()?;
            let mut parts = g.opts.subcompaction_concurrency;
            if parts < 1 {
                parts = 1;
            }
            g.compact_level_inner_locked(level, Some(start), Some(end), parts)
        })
    }

    // -- blob GC / checkpoint / ingest / excise -----------------------------

    /// 标记并清扫未被任何 SST 引用的 BLOB 文件，返回删除数。
    pub fn gc_blobs(&self) -> Result<usize> {
        self.run(|g| g.gc_blobs_locked())
    }

    /// 复制一致快照（表、blob、keyspan 文件、manifest）到新目录。
    pub fn checkpoint(&self, dst: impl AsRef<Path>) -> Result<()> {
        let dst = dst.as_ref().to_path_buf();
        self.run(|g| g.checkpoint_locked(&dst))
    }

    /// 把外部 SST 文件复制入库并放到最低不重叠层。
    pub fn ingest(&self, paths: &[String]) -> Result<()> {
        self.run(|g| g.ingest_locked(paths))
    }

    /// 执行 ingest 并返回新增文件数与字节数。
    pub fn ingest_with_stats(&self, paths: &[String]) -> Result<IngestStats> {
        self.run(|g| {
            let mut before_files = 0usize;
            let mut before_bytes: u64 = 0;
            for lvl in 0..NUM_LEVELS {
                before_files += g.version.levels[lvl].len();
                before_bytes += g.version.level_size(lvl);
            }
            g.ingest_locked(paths)?;
            let mut after_files = 0usize;
            let mut after_bytes: u64 = 0;
            for lvl in 0..NUM_LEVELS {
                after_files += g.version.levels[lvl].len();
                after_bytes += g.version.level_size(lvl);
            }
            Ok(IngestStats {
                files: after_files - before_files,
                bytes: after_bytes - before_bytes,
            })
        })
    }

    /// 删除 [span.start,span.end) 内的全部数据，返回整表删除的文件数。
    pub fn excise(&self, span: ExciseSpan) -> Result<usize> {
        self.run(|g| g.excise_locked(span))
    }

    /// 先（可选）excise 再 ingest。
    pub fn ingest_and_excise(&self, paths: &[String], span: Option<ExciseSpan>) -> Result<()> {
        self.run(|g| {
            if let Some(sp) = span {
                g.excise_locked(sp)?;
            }
            g.ingest_locked(paths)
        })
    }

    // -- admin / stats ------------------------------------------------------

    /// 校验 LSM 不变量。
    pub fn check_levels(&self) -> Result<CheckLevelsStats> {
        self.run(|g| g.check_levels_locked())
    }

    /// 返回计数器快照并填充实时 gauge。
    pub fn get_metrics(&self) -> Metrics {
        self.run_plain(|g| g.get_metrics_locked())
    }

    /// 返回当前格式主版本。
    pub fn format_major_version(&self) -> FormatMajorVersion {
        self.run_plain(|g| g.format_ver)
    }

    /// 只向前提升格式主版本并持久化 manifest。
    pub fn ratchet_format_major_version(&self, v: FormatMajorVersion) -> Result<()> {
        self.run(|g| {
            g.check_writable()?;
            if v.as_u64() < g.format_ver.as_u64() {
                return Err(Error::InvalidDowngrade);
            }
            if v.as_u64() == g.format_ver.as_u64() {
                return Ok(());
            }
            g.format_ver = v;
            g.dirty = true;
            g.persist_manifest_locked()
        })
    }

    /// 返回所有层的表摘要。
    pub fn sstables(&self) -> Result<Vec<SstableInfo>> {
        self.run(|g| g.sstables_locked())
    }

    /// 聚合所有层表统计；条目数仅覆盖当前常驻文件缓存的表。
    pub fn table_stats(&self) -> TableStats {
        self.run_plain(|g| g.table_stats_locked())
    }

    /// 返回每层文件数量视图。
    pub fn levels(&self) -> [usize; NUM_LEVELS] {
        self.run_plain(|g| {
            let mut out = [0usize; NUM_LEVELS];
            for (i, level) in g.version.levels.iter().enumerate() {
                out[i] = level.len();
            }
            out
        })
    }

    /// 返回表字节总和加活跃 memtable 近似大小。
    pub fn disk_space_usage(&self) -> Result<u64> {
        self.run(|g| g.disk_space_usage_locked())
    }

    /// 返回与 [start,end) 重叠的表字节总和。
    pub fn estimate_disk_usage(&self, start: &[u8], end: &[u8]) -> Result<u64> {
        self.run(|g| g.estimate_disk_usage_locked(start, end))
    }

    /// 按存储后端分类估算磁盘占用（当前与 `estimate_disk_usage` 相同）。
    pub fn estimate_disk_usage_by_backing_type(&self, start: &[u8], end: &[u8]) -> Result<u64> {
        self.run(|g| g.estimate_disk_usage_locked(start, end))
    }

    /// 记录一次向量索引扫描的候选行数。
    pub fn note_vector_scan(&self, candidates: usize) {
        self.run_plain(|g| {
            g.metrics.vec_index_scans += 1;
            g.metrics.vec_candidates += candidates as u64;
        });
    }

    /// 返回当前墙钟纳秒时间。
    pub fn now_ns(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0)
    }
}

/// 把 [`DB`] 包装为窄 [`crate::kvstore::KvStore`] 接口的适配器（对应 Go `dbKVStore`）。
#[derive(Clone)]
pub struct DbStore {
    db: DB,
}

/// 兼容别名（对应 Go `FromDB` 构造入口）。
pub type FromDb = DbStore;

impl DbStore {
    /// 从共享的 [`DB`] 句柄构造适配器。
    pub fn from_db(db: &DB) -> DbStore {
        DbStore { db: db.clone() }
    }

    /// 同 [`DbStore::from_db`]。
    pub fn new(db: &DB) -> DbStore {
        DbStore::from_db(db)
    }

    /// 底层 DB 句柄引用。
    pub fn db(&self) -> &DB {
        &self.db
    }
}

/// 把 `DB` 句柄包装为窄 `KvStore` 接口。
pub fn from_db(db: &DB) -> DbStore {
    DbStore::from_db(db)
}

impl crate::kvstore::KvStore for DbStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.db.get(key) {
            Ok(v) => Ok(Some(v)),
            Err(Error::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn apply(&self, writes: &[crate::kvstore::Write]) -> Result<()> {
        let mut b = Batch::new();
        for w in writes {
            if let Some(v) = &w.value {
                b.set(&w.key, v);
            } else {
                b.delete(&w.key);
            }
        }
        self.db.apply(&mut b)
    }

    fn scan(&self, prefix: &[u8]) -> Result<Vec<crate::kvstore::Kv>> {
        let mut it = self.db.new_iter(IterOptions {
            prefix: Some(prefix.to_vec()),
            ..Default::default()
        })?;
        it.seek_to_first()?;
        let mut out = Vec::new();
        while it.valid() {
            out.push(crate::kvstore::Kv {
                key: it.key().to_vec(),
                value: it.value().to_vec(),
            });
            it.next()?;
        }
        if let Some(e) = it.err() {
            return Err(e.clone());
        }
        Ok(out)
    }

    fn scan_page(
        &self,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<crate::kvstore::Kv>> {
        if limit == 0 {
            return Err(Error::BadLimit);
        }
        let mut it = self.db.new_iter(IterOptions {
            prefix: Some(prefix.to_vec()),
            ..Default::default()
        })?;
        if let Some(after) = start_after {
            it.seek_ge(after)?;
            if it.valid() && it.key() == after {
                it.next()?;
            }
        } else {
            it.seek_to_first()?;
        }
        let mut out = Vec::new();
        while it.valid() && out.len() < limit {
            out.push(crate::kvstore::Kv {
                key: it.key().to_vec(),
                value: it.value().to_vec(),
            });
            it.next()?;
        }
        if let Some(e) = it.err() {
            return Err(e.clone());
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::MemtableBackend;
    use crate::compression::Compression;
    use crate::options::CompactionStyle;
    use std::io::Write as _;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::{Arc, Mutex};

    static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> TempDir {
            let pid = std::process::id();
            let n = TEMP_COUNTER.fetch_add(1, AtomicOrdering::SeqCst);
            let path = std::env::temp_dir().join(format!("furnacedb-rs-{}-{}-{}", tag, pid, n));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            TempDir { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }

        fn child(&self, name: &str) -> PathBuf {
            self.path.join(name)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn open_in(dir: &TempDir, opts: Options) -> DB {
        DB::open(dir.path(), opts).unwrap()
    }

    fn get_str(db: &DB, key: &str) -> (String, bool) {
        match db.get(key.as_bytes()) {
            Ok(v) => (String::from_utf8_lossy(&v).into_owned(), true),
            Err(Error::NotFound) => (String::new(), false),
            Err(e) => panic!("get({}): {:?}", key, e),
        }
    }

    fn enc_key(user: &[u8], seq: SequenceNum, kind: Kind) -> Vec<u8> {
        let mut out = user.to_vec();
        let trailer = (seq << 8) | (kind.to_u8() as u64);
        out.extend_from_slice(&trailer.to_le_bytes());
        out
    }

    fn collect_iter_fwd(it: &mut DbIterator) -> Vec<String> {
        let mut out = Vec::new();
        it.seek_to_first().unwrap();
        while it.valid() {
            out.push(format!(
                "{}={}",
                String::from_utf8_lossy(it.key()),
                String::from_utf8_lossy(it.value())
            ));
            it.next().unwrap();
        }
        if let Some(e) = it.err() {
            panic!("iterator err: {:?}", e);
        }
        out
    }

    type IterKv = (Vec<u8>, Vec<u8>);

    fn iter_expected(
        db: &DB,
        snapshot: SequenceNum,
        candidates: &[&str],
        lower: Option<&str>,
        upper: Option<&str>,
        prefix: Option<&str>,
    ) -> Vec<IterKv> {
        let mut out = Vec::new();
        for &k in candidates {
            let kb = k.as_bytes();
            if lower.is_some_and(|lo| compare_user(kb, lo.as_bytes()) == Ordering::Less) {
                continue;
            }
            if upper.is_some_and(|hi| compare_user(kb, hi.as_bytes()) != Ordering::Less) {
                continue;
            }
            if prefix.is_some_and(|pfx| !kb.starts_with(pfx.as_bytes())) {
                continue;
            }
            match db.get_at(kb, snapshot) {
                Ok(v) => out.push((kb.to_vec(), v)),
                Err(Error::NotFound) => {}
                Err(e) => panic!("get_at({k}): {e}"),
            }
        }
        out.sort_by(|a, b| compare_user(&a.0, &b.0));
        out
    }

    fn iter_collect_forward(it: &mut DbIterator) -> Vec<IterKv> {
        let mut out = Vec::new();
        it.seek_to_first().unwrap();
        while it.valid() {
            out.push((it.key().to_vec(), it.value().to_vec()));
            it.next().unwrap();
        }
        assert!(it.err().is_none(), "iterator err: {:?}", it.err());
        out
    }

    fn iter_collect_backward(it: &mut DbIterator) -> Vec<IterKv> {
        let mut out = Vec::new();
        it.seek_to_last().unwrap();
        while it.valid() {
            out.push((it.key().to_vec(), it.value().to_vec()));
            it.prev().unwrap();
        }
        assert!(it.err().is_none(), "iterator err: {:?}", it.err());
        out.reverse();
        out
    }

    fn copy_tree(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).unwrap();
        for ent in fs::read_dir(src).unwrap() {
            let ent = ent.unwrap();
            let p = ent.path();
            let d = dst.join(ent.file_name());
            if p.is_dir() {
                copy_tree(&p, &d);
            } else {
                fs::copy(&p, &d).unwrap();
            }
        }
    }

    fn sst_files(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        if let Ok(ents) = fs::read_dir(dir) {
            for e in ents.flatten() {
                let p = e.path();
                if p.extension().and_then(|s| s.to_str()) == Some("sst") {
                    out.push(p);
                }
            }
        }
        out.sort();
        out
    }

    fn find_single_sst(dir: &Path) -> (u64, PathBuf) {
        let files = sst_files(dir);
        assert_eq!(files.len(), 1, "expected one sst, got {:?}", files);
        let p = files.into_iter().next().unwrap();
        let num = p
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap();
        (num, p)
    }

    fn corrupt_last_data_block(path: &Path) {
        let mut data = fs::read(path).unwrap();
        let n = data.len();
        assert!(n >= 40, "sst too short");
        let foff = u64::from_le_bytes(data[n - 40 + 16..n - 40 + 24].try_into().unwrap()) as usize;
        let at = if foff > 0 && foff < n {
            foff - 1
        } else {
            n / 2
        };
        data[at] ^= 0xff;
        fs::write(path, data).unwrap();
    }

    #[test]
    fn db_basic_put_get_delete_reopen_wal() {
        let dir = TempDir::new("basic");
        let db = open_in(&dir, Options::default());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.set(b"a", b"3").unwrap();
        db.delete(b"b").unwrap();
        assert_eq!(get_str(&db, "a"), ("3".to_string(), true));
        assert_eq!(get_str(&db, "b"), (String::new(), false));
        db.sync_all().unwrap();
        db.sync_all().unwrap();
        db.close().unwrap();
        let db2 = DB::open(dir.path(), Options::default()).unwrap();
        assert_eq!(get_str(&db2, "a"), ("3".to_string(), true));
        assert_eq!(get_str(&db2, "b"), (String::new(), false));
        db2.close().unwrap();
    }

    #[test]
    fn db_batch_atomic_and_flush_sst() {
        let dir = TempDir::new("batch");
        let db = open_in(&dir, Options::for_tests());
        let mut b = Batch::new();
        b.set(b"a", b"1");
        b.set(b"b", b"2");
        b.merge(b"c", b"m1");
        b.merge(b"c", b"m2");
        b.delete(b"a");
        db.apply(&mut b).unwrap();
        assert_eq!(get_str(&db, "a"), (String::new(), false));
        assert_eq!(get_str(&db, "b"), ("2".to_string(), true));
        assert_eq!(get_str(&db, "c"), ("m1,m2".to_string(), true));
        db.flush().unwrap();
        let levels = db.levels();
        assert!(levels[0] != 0 || levels[1] != 0);
        db.compact(None, None).unwrap();
        db.close().unwrap();
        let db2 = DB::open(dir.path(), Options::for_tests()).unwrap();
        assert_eq!(get_str(&db2, "c"), ("m1,m2".to_string(), true));
        assert_eq!(get_str(&db2, "a"), (String::new(), false));
        db2.close().unwrap();
    }

    #[test]
    fn db_iterator_scans_bounds_prefix_filter() {
        let dir = TempDir::new("iter");
        let db = open_in(&dir, Options::for_tests());
        for k in ["a", "b", "c", "d", "e"] {
            db.set(k.as_bytes(), k.to_uppercase().as_bytes()).unwrap();
        }
        let collect = |opts: IterOptions| -> Vec<String> {
            let mut it = db.new_iter(opts).unwrap();
            collect_iter_fwd(&mut it)
        };
        let full = collect(IterOptions::default());
        assert_eq!(full.len(), 5);
        assert_eq!(full[0], "a=A");
        assert_eq!(full[4], "e=E");
        let bounds = collect(IterOptions {
            lower: Some(b"b".to_vec()),
            upper: Some(b"d".to_vec()),
            ..Default::default()
        });
        assert_eq!(bounds, vec!["b=B".to_string(), "c=C".to_string()]);
        let pref = collect(IterOptions {
            prefix: Some(b"c".to_vec()),
            ..Default::default()
        });
        assert_eq!(pref, vec!["c=C".to_string()]);
        let filtered = collect(IterOptions {
            table_filter: Some(Arc::new(|k: &[u8]| k != b"b")),
            ..Default::default()
        });
        assert_eq!(filtered.len(), 4);

        let mut it = db.new_iter(IterOptions::default()).unwrap();
        it.seek_to_last().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"e");
        it.seek_lt(b"c").unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"b");
        it.seek_ge(b"c").unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"c");
        it.prev().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"b");
        db.close().unwrap();
    }

    #[test]
    fn db_snapshot_isolation_and_compaction_gc() {
        let dir = TempDir::new("snap");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"k", b"base").unwrap();
        db.merge(b"k", b"m1").unwrap();
        db.set(b"old", b"v1").unwrap();
        db.set(b"old", b"v2").unwrap();
        let snap = db.new_snapshot().unwrap();
        let snap_seq = snap.seq;
        db.merge(b"k", b"m2").unwrap();
        db.set(b"old", b"v3").unwrap();
        db.delete(b"gone").unwrap();
        db.set(b"gone", b"x").unwrap();
        db.delete(b"gone").unwrap();
        db.flush().unwrap();
        db.compact(None, None).unwrap();
        assert_eq!(db.get_at(b"k", snap_seq).unwrap(), b"base,m1");
        assert_eq!(db.get_at(b"old", snap_seq).unwrap(), b"v2");
        assert_eq!(db.get(b"k").unwrap(), b"base,m1,m2");
        assert_eq!(db.get_metrics().pinned_snapshots, 1);
        drop(snap);
        assert_eq!(db.get_metrics().pinned_snapshots, 0);
        db.close().unwrap();
    }

    #[test]
    fn db_delete_range_and_range_keys() {
        let dir = TempDir::new("rangedel");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.set(b"c", b"3").unwrap();
        db.set(b"d", b"4").unwrap();
        db.flush().unwrap();
        let snap = db.new_snapshot().unwrap();
        let snap_seq = snap.seq;
        db.delete_range(b"b", b"d").unwrap();
        assert_eq!(get_str(&db, "b"), (String::new(), false));
        assert_eq!(get_str(&db, "c"), (String::new(), false));
        assert_eq!(get_str(&db, "d"), ("4".to_string(), true));
        assert_eq!(db.get_at(b"b", snap_seq).unwrap(), b"2");
        db.range_key_set(b"a", b"d", b"@1", b"rv").unwrap();
        let rk = db.range_key_lookup(b"b", None).unwrap();
        assert_eq!(rk.value, b"rv");
        db.close().unwrap();
        let db2 = DB::open(dir.path(), Options::for_tests()).unwrap();
        assert_eq!(get_str(&db2, "c"), (String::new(), false));
        let rk = db2.range_key_lookup(b"b", None).unwrap();
        assert_eq!(rk.value, b"rv");
        db2.close().unwrap();
    }

    #[test]
    fn db_excise_and_ingest_external() {
        let dir = TempDir::new("ingest");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.set(b"c", b"3").unwrap();
        db.flush().unwrap();
        let _removed = db
            .excise(ExciseSpan {
                start: b"a".to_vec(),
                end: b"c".to_vec(),
            })
            .unwrap();
        assert_eq!(get_str(&db, "b"), (String::new(), false));
        assert_eq!(get_str(&db, "c"), ("3".to_string(), true));

        let mut tb = TableBuilder::new(256);
        tb.add(&enc_key(b"ext", 1, Kind::SET), b"ernal").unwrap();
        let bytes_img = tb.finish().unwrap();
        let ext = dir.child("external.sst");
        fs::write(&ext, &bytes_img).unwrap();
        db.ingest(&[ext.to_string_lossy().into_owned()]).unwrap();
        assert_eq!(get_str(&db, "ext"), ("ernal".to_string(), true));

        let mut it = db
            .new_external_iter(
                &[ext.to_string_lossy().into_owned()],
                IterOptions::default(),
            )
            .unwrap();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"ext");
        assert_eq!(it.value(), b"ernal");
        db.close().unwrap();
    }

    #[test]
    fn db_blob_separation_roundtrip_and_gc() {
        let dir = TempDir::new("blob");
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 16;
        opts.blob_compression = Compression::Snappy;
        let db = open_in(&dir, opts.clone());
        let big: Vec<u8> = b"large-value-".repeat(10).to_vec();
        db.set(b"big", &big).unwrap();
        db.set(b"small", b"tiny").unwrap();
        db.flush().unwrap();
        assert_eq!(db.get(b"big").unwrap(), big);
        let orphan = dir.child("BLOB-999999.blob");
        fs::write(&orphan, b"orphan").unwrap();
        let removed = db.gc_blobs().unwrap();
        assert!(removed >= 1);
        assert!(!orphan.exists());
        assert_eq!(db.get(b"big").unwrap(), big);

        let mut tb = TableBuilder::new(256);
        let h = BlobHandle {
            file_num: 9999,
            offset: 0,
            len: 5,
        };
        tb.add(&enc_key(b"planted", 1, Kind::SET), &h.encode_bytes())
            .unwrap();
        let img = tb.finish().unwrap();
        let ext = dir.child("planted.sst");
        fs::write(&ext, img).unwrap();
        db.ingest(&[ext.to_string_lossy().into_owned()]).unwrap();
        assert_eq!(db.get(b"planted"), Err(Error::Corruption));
        db.close().unwrap();
    }

    #[test]
    fn db_read_only_disable_wal_and_wal_dir() {
        let dir = TempDir::new("ro");
        let wal_dir = dir.child("wal");
        let mut opts = Options::for_tests();
        opts.wal_dir = Some(wal_dir.to_string_lossy().into_owned());
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"v").unwrap();
        db.close().unwrap();
        let entries = fs::read_dir(&wal_dir).unwrap().count();
        assert!(entries > 0);
        let mut ro_opts = Options::for_tests();
        ro_opts.read_only = true;
        ro_opts.wal_dir = Some(wal_dir.to_string_lossy().into_owned());
        let ro = DB::open(dir.path(), ro_opts).unwrap();
        assert_eq!(get_str(&ro, "k"), ("v".to_string(), true));
        assert_eq!(ro.set(b"k", b"x"), Err(Error::ReadOnly));
        ro.close().unwrap();

        let d2 = TempDir::new("nowal");
        let mut no_wal = Options::for_tests();
        no_wal.disable_wal = true;
        let dw = open_in(&d2, no_wal.clone());
        dw.set(b"x", b"y").unwrap();
        assert_eq!(get_str(&dw, "x"), ("y".to_string(), true));
        dw.close().unwrap();
        let dw2 = DB::open(d2.path(), no_wal).unwrap();
        assert_eq!(get_str(&dw2, "x"), (String::new(), false));
        dw2.close().unwrap();
    }

    #[test]
    fn db_iterator_survives_cache_eviction() {
        let dir = TempDir::new("evict");
        let mut opts = Options::for_tests();
        opts.file_cache_capacity = 2;
        opts.l0_compaction_threshold = 100;
        opts.target_file_size = 512;
        let db = open_in(&dir, opts);
        for i in 0..10u8 {
            let k = vec![b'k', b'0' + i];
            db.set(&k, &k).unwrap();
            db.flush().unwrap();
        }
        assert_eq!(db.levels()[0], 10);
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        it.seek_to_first().unwrap();
        let mut n = 0;
        while it.valid() {
            assert_eq!(it.key(), it.value());
            n += 1;
            it.next().unwrap();
        }
        assert!(it.err().is_none());
        assert_eq!(n, 10);
        db.close().unwrap();
    }

    #[test]
    fn db_universal_and_fifo_compaction() {
        let dir = TempDir::new("universal");
        let mut opts = Options::for_tests();
        opts.compaction_style = CompactionStyle::Universal;
        let db = open_in(&dir, opts);
        for i in 0..20u8 {
            let k = vec![b'k', b'a' + (i % 5)];
            db.set(&k, &k).unwrap();
            if i % 4 == 3 {
                db.flush().unwrap();
            }
        }
        db.compact_universal().unwrap();
        for i in 0..5u8 {
            let k = String::from_utf8(vec![b'k', b'a' + i]).unwrap();
            let (v, ok) = get_str(&db, &k);
            assert!(ok);
            assert_eq!(v, k);
        }
        db.close().unwrap();

        let dir2 = TempDir::new("fifo");
        let mut fopts = Options::for_tests();
        fopts.compaction_style = CompactionStyle::Fifo;
        fopts.fifo_max_files = 2;
        let fdb = open_in(&dir2, fopts);
        for i in 0..6u8 {
            let k = vec![b'k', b'0' + i];
            fdb.set(&k, b"v").unwrap();
            fdb.flush().unwrap();
        }
        let total: usize = fdb.levels().iter().sum();
        assert!(total <= 2, "fifo files={} levels={:?}", total, fdb.levels());
        fdb.close().unwrap();
    }

    #[test]
    fn db_subcompacted_matches_leveled() {
        let build = |tag: &str| -> (DB, TempDir) {
            let dir = TempDir::new(tag);
            let db = open_in(&dir, Options::for_tests());
            for i in 0..60 {
                let k = format!("k{:03}", i);
                db.set(k.as_bytes(), b"v").unwrap();
                if i % 20 == 19 {
                    db.flush().unwrap();
                }
            }
            db.delete(b"k005").unwrap();
            db.merge(b"k010", b"m").unwrap();
            db.flush().unwrap();
            (db, dir)
        };
        let (a, _da) = build("sub_a");
        let (b, _db) = build("sub_b");
        a.compact(None, None).unwrap();
        b.compact_level_subcompacted(0, 4).unwrap();
        b.compact_level_subcompacted(1, 4).unwrap();
        b.compact_level_subcompacted(2, 4).unwrap();
        let mut ia = a.new_iter(IterOptions::default()).unwrap();
        let mut ib = b.new_iter(IterOptions::default()).unwrap();
        let ka = collect_iter_fwd(&mut ia);
        let kb = collect_iter_fwd(&mut ib);
        assert_eq!(ka.len(), 59);
        assert_eq!(kb.len(), 59);
        assert_eq!(ka, kb);
        a.close().unwrap();
        b.close().unwrap();
    }

    #[test]
    fn db_snapshot_pin_and_blob_gc() {
        let dir = TempDir::new("snapblob");
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 24;
        let db = open_in(&dir, opts);
        let big = vec![b'z'; 100];
        db.set(b"b", &big).unwrap();
        db.flush().unwrap();
        let snap = db.new_snapshot().unwrap();
        let snap_seq = snap.seq;
        db.delete(b"b").unwrap();
        db.flush().unwrap();
        db.compact(None, None).unwrap();
        db.gc_blobs().unwrap();
        assert_eq!(db.get_at(b"b", snap_seq).unwrap(), big);
        db.release_snapshot(snap);
        db.close().unwrap();
    }

    #[test]
    fn db_sstables_check_levels_checkpoint() {
        let dir = TempDir::new("admin");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        db.check_levels().unwrap();
        let infos = db.sstables().unwrap();
        assert!(!infos.is_empty());
        for s in infos.iter() {
            assert!(s.num_entries != 0 && s.file_num != 0);
        }
        let dst = dir.child("ckpt");
        db.checkpoint(&dst).unwrap();
        let db2 = DB::open(&dst, Options::for_tests()).unwrap();
        assert_eq!(get_str(&db2, "b"), ("2".to_string(), true));
        db2.close().unwrap();
        db.close().unwrap();
    }

    #[test]
    fn db_delete_sized_hides_and_survives_flush() {
        let dir = TempDir::new("delsized");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"k", b"v").unwrap();
        db.delete_sized(b"k", 1).unwrap();
        assert_eq!(get_str(&db, "k"), (String::new(), false));
        db.flush().unwrap();
        assert_eq!(get_str(&db, "k"), (String::new(), false));
        db.compact(None, None).unwrap();
        assert_eq!(get_str(&db, "k"), (String::new(), false));
        db.set(b"m", b"base").unwrap();
        db.delete_sized(b"m", 4).unwrap();
        db.merge(b"m", b"late").unwrap();
        assert_eq!(get_str(&db, "m"), (String::new(), false));
        db.close().unwrap();
    }

    #[test]
    fn db_range_compact_touches_only_overlap() {
        let dir = TempDir::new("rangecompact");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        db.set(b"m", b"3").unwrap();
        db.set(b"n", b"4").unwrap();
        db.flush().unwrap();
        assert_eq!(db.levels()[0], 2);
        db.compact(Some(b"a"), Some(b"c")).unwrap();
        assert_eq!(db.levels()[0], 1, "levels={:?}", db.levels());
        for (k, want) in [("a", "1"), ("b", "2"), ("m", "3"), ("n", "4")] {
            assert_eq!(get_str(&db, k), (want.to_string(), true));
        }
        db.compact_level_range(0, b"z", b"zz").unwrap();
        assert_eq!(db.levels()[0], 1);
        db.close().unwrap();
    }

    #[test]
    fn db_property_filtered_iterator() {
        let dir = TempDir::new("propfilter");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"app/1", b"a").unwrap();
        db.flush().unwrap();
        let pf = PrefixFilter::new(b"zzz-no-match/");
        let mut it = db
            .new_iter_with_property_filter(IterOptions::default(), &pf.filter())
            .unwrap();
        it.seek_to_first().unwrap();
        assert!(!it.valid());
        let pf2 = PrefixFilter::new(b"app/");
        let mut it2 = db
            .new_iter_with_property_filter(IterOptions::default(), &pf2.filter())
            .unwrap();
        it2.seek_to_first().unwrap();
        assert!(it2.valid());
        assert_eq!(it2.key(), b"app/1");
        db.close().unwrap();
    }

    #[test]
    fn db_format_ratchet_forward_only() {
        let dir = TempDir::new("ratchet");
        let mut opts = Options::for_tests();
        opts.format_major_version = FormatMajorVersion::MostCompatible;
        let db = open_in(&dir, opts);
        db.ratchet_format_major_version(FormatMajorVersion::FlushableIngest)
            .unwrap();
        assert_eq!(
            db.format_major_version(),
            FormatMajorVersion::FlushableIngest
        );
        assert_eq!(
            db.ratchet_format_major_version(FormatMajorVersion::MostCompatible),
            Err(Error::InvalidDowngrade)
        );
        db.close().unwrap();
        let db2 = DB::open(dir.path(), Options::for_tests()).unwrap();
        assert!(
            db2.format_major_version().as_u64() >= FormatMajorVersion::FlushableIngest.as_u64()
        );
        db2.close().unwrap();
    }

    #[test]
    fn db_log_data_wal_only() {
        let dir = TempDir::new("logdata");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"k", b"v").unwrap();
        db.log_data(b"only-in-wal").unwrap();
        assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
        assert!(db.get_metrics().log_data_bytes > 0);
        db.close().unwrap();
    }

    #[test]
    fn db_no_sync_write_option() {
        let dir = TempDir::new("nosync");
        let db = open_in(&dir, Options::for_tests());
        db.set_with_options(b"k", b"v", WriteOptions { sync: false })
            .unwrap();
        assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
        db.sync_all().unwrap();
        db.close().unwrap();
    }

    #[test]
    fn db_custom_merger_semicolon() {
        let dir = TempDir::new("merger");
        let mut opts = Options::for_tests();
        opts.merger_name = "test.SemicolonAppend".to_string();
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"base").unwrap();
        db.merge(b"k", b"m1").unwrap();
        db.merge(b"k", b"m2").unwrap();
        assert_eq!(get_str(&db, "k"), ("base;m1;m2".to_string(), true));
        db.flush().unwrap();
        db.compact(None, None).unwrap();
        assert_eq!(get_str(&db, "k"), ("base;m1;m2".to_string(), true));
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        it.seek_ge(b"k").unwrap();
        assert!(it.valid());
        assert_eq!(it.value(), b"base;m1;m2");
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "k"), ("base;m1;m2".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn db_read_only_leaves_directory_untouched() {
        let base = TempDir::new("romissing");
        let target = base.child("missing");
        let mut opts = Options::for_tests();
        opts.read_only = true;
        assert!(DB::open(&target, opts).is_err());
        assert!(!target.exists());
    }

    #[test]
    fn db_block_cache_repeat_reads() {
        let dir = TempDir::new("blockcache");
        let mut opts = Options::for_tests();
        opts.file_cache_capacity = 1;
        let db = open_in(&dir, opts);
        db.set(b"a", b"1").unwrap();
        db.flush().unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        for _ in 0..4 {
            assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
            assert_eq!(get_str(&db, "b"), ("2".to_string(), true));
        }
        let m = db.get_metrics();
        assert!(
            m.block_cache_hits >= 1 && m.block_cache_misses >= 1,
            "hits={} misses={}",
            m.block_cache_hits,
            m.block_cache_misses
        );
        db.close().unwrap();
    }

    #[test]
    fn db_get_many_preserves_order_errors_and_snapshot() {
        let dir = TempDir::new("getmany");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        db.set(b"b", b"22").unwrap();
        let keys = vec![
            b"b".to_vec(),
            b"missing".to_vec(),
            b"a".to_vec(),
            b"b".to_vec(),
        ];
        let got = db.get_many(&keys);
        assert_eq!(got.len(), keys.len());
        assert_eq!(got[0], Ok(b"22".to_vec()));
        assert_eq!(got[1], Err(Error::NotFound));
        assert_eq!(got[2], Ok(b"1".to_vec()));
        assert_eq!(got[3], Ok(b"22".to_vec()));
        assert!(db.get_many(&[]).is_empty());

        let snap = db.new_snapshot().unwrap();
        let snapshot_seq = snap.seq;
        db.release_snapshot(snap);
        db.set(b"b", b"333").unwrap();
        let pinned = db.get_many_at(&keys, snapshot_seq);
        assert_eq!(pinned[0], Ok(b"22".to_vec()));
        assert_eq!(pinned[1], Err(Error::NotFound));
        assert_eq!(pinned[2], Ok(b"1".to_vec()));
        assert_eq!(pinned[3], Ok(b"22".to_vec()));
        db.close().unwrap();
        let closed = db.get_many_at(&keys, snapshot_seq);
        assert!(closed.iter().all(|r| matches!(r, Err(Error::Closed))));
    }

    #[test]
    fn db_sst_table_stats() {
        let dir = TempDir::new("tabstats");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
        let st = db.table_stats();
        assert!(st.num_files != 0 && st.num_entries != 0 && st.total_bytes != 0);
        db.close().unwrap();
    }

    #[test]
    fn db_delete_range_reopen_after_flush() {
        let dir = TempDir::new("rdreopen");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.set(b"c", b"3").unwrap();
        db.delete_range(b"a", b"c").unwrap();
        db.flush().unwrap();
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "a"), (String::new(), false));
        assert_eq!(get_str(&db2, "b"), (String::new(), false));
        assert_eq!(get_str(&db2, "c"), ("3".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn db_indexed_batch_read_own_writes() {
        let dir = TempDir::new("ibatch");
        let db = open_in(&dir, Options::for_tests());
        let mut ib = db.new_indexed_batch();
        ib.set(b"a", b"1");
        ib.set(b"b", b"2");
        ib.set(b"a", b"3");
        ib.delete(b"b");
        let mut it = ib.iter(IterOptions::default()).unwrap();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"a");
        assert_eq!(it.value(), b"3");
        it.next().unwrap();
        assert!(!it.valid());
        db.apply(&mut ib).unwrap();
        assert_eq!(get_str(&db, "a"), ("3".to_string(), true));
        assert_eq!(get_str(&db, "b"), (String::new(), false));
        db.close().unwrap();
    }

    #[test]
    fn db_close_persists_and_idempotent() {
        let dir = TempDir::new("close");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"v").unwrap();
        db.close_with_error().unwrap();
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn db_gc_blobs_converges() {
        let dir = TempDir::new("gcconv");
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 16;
        let db = open_in(&dir, opts);
        db.set(b"big", &[b'x'; 64]).unwrap();
        db.flush().unwrap();
        for _ in 0..2 {
            db.gc_blobs().unwrap();
        }
        assert_eq!(db.get(b"big").unwrap().len(), 64);
        db.close().unwrap();
    }

    #[test]
    fn db_rbtree_memtable_backend() {
        let dir = TempDir::new("rbtree");
        let mut opts = Options::for_tests();
        opts.memtable_backend = MemtableBackend::RbTree;
        let db = open_in(&dir, opts);
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.set(b"c", b"3").unwrap();
        db.delete(b"b").unwrap();
        db.flush().unwrap();
        db.set(b"d", b"4").unwrap();
        db.compact(None, None).unwrap();
        assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
        assert_eq!(get_str(&db, "b"), (String::new(), false));
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        let got = collect_iter_fwd(&mut it);
        assert_eq!(got, vec!["a=1", "c=3", "d=4"]);
        db.close().unwrap();
    }

    #[test]
    fn db_compression_and_blob_compression_roundtrip() {
        for comp in [
            Compression::None,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let dir = TempDir::new("comp");
            let mut opts = Options::for_tests();
            opts.compression = comp;
            let db = open_in(&dir, opts);
            let ka = "compressible-key-aaaaaaaa";
            let va = "value-aaaaaaaa-repetitive-value-aaaaaaaa";
            let kb = "compressible-key-bbbbbbbb";
            let vb = "value-bbbbbbbb-repetitive-value-bbbbbbbb";
            db.set(ka.as_bytes(), va.as_bytes()).unwrap();
            db.set(kb.as_bytes(), vb.as_bytes()).unwrap();
            db.flush().unwrap();
            assert_eq!(get_str(&db, ka), (va.to_string(), true));
            db.compact(None, None).unwrap();
            assert_eq!(get_str(&db, kb), (vb.to_string(), true));
            db.close().unwrap();

            let dir2 = TempDir::new("blobcomp");
            let mut bopts = Options::for_tests();
            bopts.blob_threshold_bytes = 32;
            bopts.blob_compression = comp;
            let bdb = open_in(&dir2, bopts);
            let big = vec![b'y'; 256];
            bdb.set(b"big", &big).unwrap();
            bdb.flush().unwrap();
            assert_eq!(bdb.get(b"big").unwrap(), big);
            bdb.close().unwrap();
        }
    }

    #[test]
    fn db_blob_large_values_roundtrip_across_reopen() {
        let dir = TempDir::new("blobreopen");
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 64;
        let db = open_in(&dir, opts.clone());
        let big = vec![b'x'; 256];
        db.set(b"bigkey", &big).unwrap();
        db.set(b"small", b"s").unwrap();
        db.flush().unwrap();
        assert_eq!(db.get(b"bigkey").unwrap(), big);
        assert_eq!(get_str(&db, "small"), ("s".to_string(), true));
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        it.seek_ge(b"bigkey").unwrap();
        assert!(it.valid());
        assert_eq!(it.value(), big.as_slice());
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(db2.get(b"bigkey").unwrap(), big);
        db2.close().unwrap();
    }

    #[test]
    fn db_large_blob_reads_stream_when_larger_than_block_cache() {
        let dir = TempDir::new("blobstreamdb");
        let mut opts = Options::for_tests();
        opts.block_cache_capacity = 64;
        opts.blob_threshold_bytes = 32;
        let db = open_in(&dir, opts);
        let big: Vec<u8> = (0..512u32).map(|i| (i % 251) as u8).collect();
        db.set(b"big", &big).unwrap();
        db.flush().unwrap();
        assert_eq!(db.get(b"big").unwrap(), big);
        db.delete(b"big").unwrap();
        db.flush().unwrap();
        assert_eq!(db.get(b"big"), Err(Error::NotFound));

        let a = vec![b'a'; 200];
        let b = vec![b'b'; 300];
        db.set(b"a", &a).unwrap();
        db.set(b"b", &b).unwrap();
        db.flush().unwrap();
        assert_eq!(db.get(b"a").unwrap(), a);
        assert_eq!(db.get(b"b").unwrap(), b);
        db.close().unwrap();
    }

    #[test]
    fn db_blob_gc_removes_orphans_keeps_live() {
        let dir = TempDir::new("blobgclive");
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 32;
        let db = open_in(&dir, opts);
        let big = vec![b'z'; 128];
        db.set(b"gone", &big).unwrap();
        db.flush().unwrap();
        db.delete(b"gone").unwrap();
        db.flush().unwrap();
        db.compact(None, None).unwrap();
        let removed = db.gc_blobs().unwrap();
        assert!(removed >= 1);
        db.set(b"stays", &big).unwrap();
        db.flush().unwrap();
        assert!(get_str(&db, "stays").1);
        db.gc_blobs().unwrap();
        assert_eq!(db.get(b"stays").unwrap(), big);
        db.close().unwrap();
    }

    #[test]
    fn db_subcompaction_edge_cases() {
        let dir = TempDir::new("subedge");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.compact_level_subcompacted(0, 4).unwrap();
        db.set(b"only", b"one").unwrap();
        db.flush().unwrap();
        db.compact_level_subcompacted(0, 16).unwrap();
        assert_eq!(get_str(&db, "only"), ("one".to_string(), true));
        db.close().unwrap();
        let mut opts2 = Options::for_tests();
        opts2.subcompaction_concurrency = 3;
        let db2 = DB::open(dir.path(), opts2).unwrap();
        db2.set(b"k2", b"v2").unwrap();
        db2.flush().unwrap();
        db2.compact(None, None).unwrap();
        assert_eq!(get_str(&db2, "k2"), ("v2".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn db_parallel_subcompaction_at_scale() {
        let dir = TempDir::new("subscale");
        let mut opts = Options::for_tests();
        opts.target_file_size = 2048;
        let db = open_in(&dir, opts);
        for i in 0..2000 {
            let k = format!("k{:04}", i);
            match i % 10 {
                9 => db.delete(k.as_bytes()).unwrap(),
                8 => db.merge(k.as_bytes(), b"m").unwrap(),
                _ => db.set(k.as_bytes(), k.as_bytes()).unwrap(),
            }
            if i % 500 == 499 {
                db.flush().unwrap();
            }
        }
        db.compact_level_subcompacted(0, 4).unwrap();
        db.compact_level_subcompacted(1, 4).unwrap();
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        it.seek_to_first().unwrap();
        let mut n = 0;
        while it.valid() {
            n += 1;
            it.next().unwrap();
        }
        assert!(it.err().is_none());
        assert_eq!(n, 1800);
        let st = db.check_levels().unwrap();
        assert!(st.files_checked >= 2);
        let total: usize = db.levels().iter().sum();
        assert!(total >= 2);
        db.close().unwrap();
    }

    #[test]
    fn db_paranoid_checks_disabled() {
        let dir = TempDir::new("noparanoid");
        let mut opts = Options::for_tests();
        opts.paranoid_checks = false;
        let db = open_in(&dir, opts);
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        db.compact(None, None).unwrap();
        assert_eq!(get_str(&db, "a"), ("1".to_string(), true));
        let st = db.check_levels().unwrap();
        assert!(st.files_checked >= 1);
        db.close().unwrap();
    }

    #[test]
    fn db_listener_events_fire() {
        let dir = TempDir::new("events");
        let flush_begin = Arc::new(AtomicUsize::new(0));
        let flush_end = Arc::new(AtomicUsize::new(0));
        let comp_begin = Arc::new(AtomicUsize::new(0));
        let comp_end = Arc::new(AtomicUsize::new(0));
        let wal_created = Arc::new(AtomicUsize::new(0));
        let manifest_created = Arc::new(AtomicUsize::new(0));
        let mut opts = Options::for_tests();
        opts.l0_compaction_threshold = 2;
        opts.listener.on_flush_begin = Some({
            let c = flush_begin.clone();
            Arc::new(move |_i: &FlushInfo| {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        });
        opts.listener.on_flush_end = Some({
            let c = flush_end.clone();
            Arc::new(move |_i: &FlushInfo| {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        });
        opts.listener.on_compaction_begin = Some({
            let c = comp_begin.clone();
            Arc::new(move |_i: &CompactionInfo| {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        });
        opts.listener.on_compaction_end = Some({
            let c = comp_end.clone();
            Arc::new(move |_i: &CompactionInfo| {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        });
        opts.listener.on_wal_created = Some({
            let c = wal_created.clone();
            Arc::new(move |_i: &WalInfo| {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        });
        opts.listener.on_manifest_created = Some({
            let c = manifest_created.clone();
            Arc::new(move |_n: u64| {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        });
        let db = open_in(&dir, opts);
        for i in 0..4 {
            db.set(format!("k{}", i).as_bytes(), b"v").unwrap();
            db.flush().unwrap();
        }
        db.compact(None, None).unwrap();
        assert!(flush_begin.load(AtomicOrdering::SeqCst) > 0);
        assert!(flush_end.load(AtomicOrdering::SeqCst) > 0);
        assert!(comp_begin.load(AtomicOrdering::SeqCst) > 0);
        assert!(comp_end.load(AtomicOrdering::SeqCst) > 0);
        assert!(wal_created.load(AtomicOrdering::SeqCst) > 0);
        assert!(manifest_created.load(AtomicOrdering::SeqCst) > 0);
        db.close().unwrap();
    }

    #[test]
    fn db_listener_can_reenter_without_deadlock() {
        let dir = TempDir::new("reevent");
        let slot: Arc<Mutex<Option<DB>>> = Arc::new(Mutex::new(None));
        let slot_cb = slot.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = calls.clone();
        let mut opts = Options::for_tests();
        opts.listener.on_flush_end = Some(Arc::new(move |_i: &FlushInfo| {
            if let Some(db) = slot_cb.lock().unwrap().clone() {
                let _ = db.get(b"k");
                calls_cb.fetch_add(1, AtomicOrdering::SeqCst);
            }
        }));
        let db = open_in(&dir, opts);
        *slot.lock().unwrap() = Some(db.clone());
        db.set(b"k", b"v").unwrap();
        db.flush().unwrap();
        assert!(calls.load(AtomicOrdering::SeqCst) > 0);
        db.close().unwrap();
    }

    #[test]
    fn db_delete_range_survives_reopen_without_flush() {
        let dir = TempDir::new("rdnoflush");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.delete_range(b"a", b"z").unwrap();
        assert_eq!(get_str(&db, "a"), (String::new(), false));
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "a"), (String::new(), false));
        assert_eq!(get_str(&db2, "b"), (String::new(), false));
        db2.close().unwrap();
    }

    #[test]
    fn db_format_upgrades_on_open_never_downgrades() {
        let dir = TempDir::new("fmtup");
        let db = open_in(&dir, Options::for_tests());
        assert_eq!(
            db.format_major_version(),
            FormatMajorVersion::FlushableIngest
        );
        db.close().unwrap();
        let mut opts = Options::for_tests();
        opts.format_major_version = FormatMajorVersion::ColumnarBlocks;
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(
            db2.format_major_version(),
            FormatMajorVersion::ColumnarBlocks
        );
        db2.close().unwrap();
        let db3 = DB::open(dir.path(), Options::for_tests()).unwrap();
        assert_eq!(
            db3.format_major_version(),
            FormatMajorVersion::ColumnarBlocks
        );
        db3.close().unwrap();
    }

    #[test]
    fn db_check_levels_reports_corruption() {
        let dir = TempDir::new("corruptlevels");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.flush().unwrap();
        let infos = db.sstables().unwrap();
        assert!(!infos.is_empty());
        let file_num = infos[0].file_num;
        db.close().unwrap();
        let sp = dir.child(&format!("{}.sst", file_num));
        let mut data = fs::read(&sp).unwrap();
        assert!(data.len() >= 8);
        let mid = data.len() / 2;
        data[mid] ^= 0xff;
        fs::write(&sp, data).unwrap();
        let db2 = match DB::open(dir.path(), opts) {
            Ok(d) => d,
            Err(Error::Corruption) => return,
            Err(e) => panic!("unexpected open error: {:?}", e),
        };
        assert!(matches!(db2.check_levels(), Err(Error::Corruption)));
        let _ = db2.close();
    }

    #[test]
    fn db_single_delete_and_batch_constructors() {
        let dir = TempDir::new("singledel");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"v").unwrap();
        db.single_delete(b"k").unwrap();
        assert_eq!(get_str(&db, "k"), (String::new(), false));
        let mut b = db.new_batch();
        b.set(b"x", b"1");
        db.apply(&mut b).unwrap();
        let mut b2 = db.new_batch_with_size(64);
        b2.set(b"y", b"2");
        db.apply_with_options(&mut b2, WriteOptions::default())
            .unwrap();
        let mut ib = db.new_indexed_batch_with_size(64);
        ib.set(b"x", b"3");
        let mut it = ib.iter(IterOptions::default()).unwrap();
        it.seek_ge(b"x").unwrap();
        assert!(it.valid());
        assert_eq!(it.value(), b"3");
        db.apply(&mut ib).unwrap();
        assert_eq!(get_str(&db, "x"), ("3".to_string(), true));
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "k"), (String::new(), false));
        assert_eq!(get_str(&db2, "y"), ("2".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn open_cleans_orphan_staged_ssts_and_manifest_tmp() {
        let dir = TempDir::new("orphanclean");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"live", b"value").unwrap();
        db.flush().unwrap();
        db.close().unwrap();
        let live_files = sst_files(dir.path());
        assert_eq!(live_files.len(), 1);
        let live_name = live_files[0]
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();

        // Simulate staged outputs written before a crash, a leftover temp
        // manifest, and an unrelated lower-numbered file that must be kept.
        let orphan = dir.child("900000001.sst");
        let stale_tmp = dir.child("MANIFEST.tmp");
        let lower = dir.child("1.sst");
        let non_numeric = dir.child("keep.sst");
        fs::write(&orphan, b"staged").unwrap();
        fs::write(&stale_tmp, b"tmp").unwrap();
        fs::write(&lower, b"old").unwrap();
        fs::write(&non_numeric, b"keep").unwrap();

        // Read-only open must leave the directory untouched.
        let mut ro_opts = opts.clone();
        ro_opts.read_only = true;
        let ro = DB::open(dir.path(), ro_opts).unwrap();
        assert!(orphan.exists());
        assert!(stale_tmp.exists());
        ro.close().unwrap();

        let db = open_in(&dir, opts);
        assert!(!orphan.exists(), "orphan staged SST was not cleaned");
        assert!(!stale_tmp.exists(), "MANIFEST.tmp was not cleaned");
        assert!(lower.exists(), "lower-numbered file must be preserved");
        assert!(non_numeric.exists(), "non-numeric file must be preserved");
        assert!(dir.child(&live_name).exists(), "live SST must be preserved");
        assert_eq!(get_str(&db, "live"), ("value".to_string(), true));
        db.close().unwrap();
    }

    #[test]
    fn iter_reuses_reader_pool_and_shared_block_cache() {
        let dir = TempDir::new("readerpool");
        let mut opts = Options::for_tests();
        opts.l0_compaction_threshold = 100;
        opts.file_cache_capacity = 2;
        let db = open_in(&dir, opts);
        db.set(b"a", b"va").unwrap();
        db.set(b"b", b"vb").unwrap();
        db.flush().unwrap();

        let first_hits = db.get_metrics().file_cache_hits;
        {
            let mut it = db.new_iter(IterOptions::default()).unwrap();
            it.seek_to_first().unwrap();
            assert!(it.valid());
        }
        {
            let mut it = db.new_iter(IterOptions::default()).unwrap();
            it.seek_to_first().unwrap();
            assert!(it.valid());
        }
        let m = db.get_metrics();
        assert!(
            m.file_cache_hits > first_hits,
            "second iterator should reuse pooled reader: hits={}",
            m.file_cache_hits
        );

        for _ in 0..3 {
            assert_eq!(get_str(&db, "a"), ("va".to_string(), true));
            assert_eq!(get_str(&db, "b"), ("vb".to_string(), true));
        }
        let m = db.get_metrics();
        assert!(
            m.block_cache_hits >= 1 && m.block_cache_misses >= 1,
            "decoded block cache counters: hits={} misses={}",
            m.block_cache_hits,
            m.block_cache_misses
        );
        db.close().unwrap();
    }

    #[test]
    fn streaming_compaction_failure_leaves_version_and_disk_clean() {
        let dir = TempDir::new("streamfail");
        let mut opts = Options::for_tests();
        opts.block_size = 64;
        opts.target_file_size = 150;
        opts.l0_compaction_threshold = 100;
        let db = open_in(&dir, opts);
        let v = vec![b'v'; 90];
        for i in 0..24 {
            db.set(format!("k{:03}", i).as_bytes(), &v).unwrap();
        }
        db.flush().unwrap();
        let before_levels = db.levels();
        let (file_num, sp) = find_single_sst(dir.path());
        corrupt_last_data_block(&sp);
        assert_eq!(db.compact(None, None), Err(Error::Corruption));
        assert_eq!(db.levels(), before_levels);
        let files = sst_files(dir.path());
        assert_eq!(files.len(), 1, "orphan staged SST left: {:?}", files);
        assert_eq!(
            files[0].file_name().and_then(|s| s.to_str()),
            Some(format!("{}.sst", file_num).as_str())
        );
        let _ = db.close();
    }

    #[test]
    fn lazy_iter_surfaces_data_block_corruption_via_err() {
        let dir = TempDir::new("itercorrupt");
        let mut opts = Options::for_tests();
        opts.block_size = 64;
        opts.l0_compaction_threshold = 100;
        let db = open_in(&dir, opts);
        let v = vec![b'z'; 64];
        for i in 0..20 {
            db.set(format!("k{:03}", i).as_bytes(), &v).unwrap();
        }
        db.flush().unwrap();
        let (_num, sp) = find_single_sst(dir.path());
        corrupt_last_data_block(&sp);
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        let mut seen = 0;
        it.seek_to_first().unwrap();
        while it.valid() {
            seen += 1;
            if it.next().is_err() {
                break;
            }
        }
        assert!(seen > 0, "expected earlier good blocks to emit rows");
        assert_eq!(it.err(), Some(&Error::Corruption));
        let _ = db.close();
    }

    #[test]
    fn lazy_iterator_forward_backward_seek_clone_parity() {
        let dir = TempDir::new("lazyparity");
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 16;
        opts.l0_compaction_threshold = 100;
        opts.target_file_size = 512;
        opts.block_size = 96;
        let db = open_in(&dir, opts);

        // Phase 1: overwritten/deleted/merged/prefix/blob rows, flushed.
        db.set(b"a", b"1").unwrap();
        db.set(b"b", b"2").unwrap();
        db.merge(b"b", b"m1").unwrap();
        db.set(b"c", b"3").unwrap();
        db.set(b"d", b"4").unwrap();
        db.set(b"e", b"e0").unwrap();
        db.merge(b"e", b"e1").unwrap();
        db.set(b"p/1", b"p1").unwrap();
        db.set(b"p/2", b"p2-long-value-for-blob").unwrap();
        db.set(b"p/3", b"p3").unwrap();
        db.set(b"q/1", b"q1").unwrap();
        db.set(b"long", b"abcdefghijklmnopqrstuvwxyz").unwrap();
        db.flush().unwrap();

        // Phase 2 + pinned snapshot.
        db.set(b"a", b"newa").unwrap();
        db.merge(b"b", b"m2").unwrap();
        db.delete(b"c").unwrap();
        db.set(b"f", b"6").unwrap();
        db.set(b"g", b"7").unwrap();
        db.set(b"p/1", b"p1b").unwrap();
        db.delete(b"p/3").unwrap();
        db.flush().unwrap();
        let snap = db.new_snapshot().unwrap();
        db.compact(None, None).unwrap();

        // Phase 3: another flushed table + active memtable rows.
        db.set(b"b", b"breset").unwrap();
        db.delete(b"d").unwrap();
        db.merge(b"e", b"e2").unwrap();
        db.set(b"h", b"8").unwrap();
        db.set(b"p/2", b"p2-short").unwrap();
        db.flush().unwrap();
        db.set(b"a", b"latest").unwrap();
        db.set(b"i", b"9").unwrap();
        db.merge(b"long", b"tail").unwrap();
        let latest = db.new_snapshot().unwrap();

        let candidates = [
            "a", "b", "c", "d", "e", "f", "g", "h", "i", "long", "p/1", "p/2", "p/3", "q/1",
        ];

        for sn in [snap.seq(), latest.seq()] {
            let want = iter_expected(&db, sn, &candidates, None, None, None);

            // Forward + backward full walks.
            let mut it = db
                .new_iter(IterOptions {
                    snapshot: Some(sn),
                    ..IterOptions::default()
                })
                .unwrap();
            assert_eq!(iter_collect_forward(&mut it), want);
            assert!(it.err().is_none());
            assert_eq!(iter_collect_backward(&mut it), want);

            // seekGE from several targets + forward continuation.
            for target in ["a", "c", "e", "long", "p/2", "zzz"] {
                let mut it = db
                    .new_iter(IterOptions {
                        snapshot: Some(sn),
                        ..IterOptions::default()
                    })
                    .unwrap();
                it.seek_ge(target.as_bytes()).unwrap();
                assert!(it.err().is_none());
                let mut idx = want
                    .iter()
                    .position(|(k, _)| compare_user(k, target.as_bytes()) != Ordering::Less)
                    .unwrap_or(want.len());
                while it.valid() {
                    assert!(idx < want.len());
                    assert_eq!(it.key(), want[idx].0.as_slice());
                    assert_eq!(it.value(), want[idx].1.as_slice());
                    idx += 1;
                    it.next().unwrap();
                }
                assert_eq!(idx, want.len());
            }

            // seekLT lands strictly below target; prev/next cross user groups.
            for target in ["a", "c", "e", "long", "p/2", "zzz"] {
                let mut it = db
                    .new_iter(IterOptions {
                        snapshot: Some(sn),
                        ..IterOptions::default()
                    })
                    .unwrap();
                it.seek_lt(target.as_bytes()).unwrap();
                let idx = want
                    .iter()
                    .position(|(k, _)| compare_user(k, target.as_bytes()) != Ordering::Less)
                    .unwrap_or(want.len());
                if idx == 0 {
                    assert!(!it.valid());
                    continue;
                }
                assert!(it.valid());
                assert_eq!(it.key(), want[idx - 1].0.as_slice());
                assert_eq!(it.value(), want[idx - 1].1.as_slice());
                it.prev().unwrap();
                if idx >= 2 {
                    assert!(it.valid());
                    assert_eq!(it.key(), want[idx - 2].0.as_slice());
                    it.next().unwrap();
                    assert!(it.valid());
                    assert_eq!(it.key(), want[idx - 1].0.as_slice());
                } else {
                    assert!(!it.valid());
                }
            }

            // Clone at a positioned key; both copies walk identically.
            let mut it = db
                .new_iter(IterOptions {
                    snapshot: Some(sn),
                    ..IterOptions::default()
                })
                .unwrap();
            it.seek_ge(b"c").unwrap();
            let mut cloned = it.clone_iter().unwrap();
            assert_eq!(it.valid(), cloned.valid());
            while it.valid() {
                assert!(cloned.valid());
                assert_eq!(cloned.key(), it.key());
                assert_eq!(cloned.value(), it.value());
                it.next().unwrap();
                cloned.next().unwrap();
            }
            assert!(!cloned.valid());
        }

        // Bounds.
        {
            let want = iter_expected(&db, latest.seq(), &candidates, Some("c"), Some("p/2"), None);
            let mut it = db
                .new_iter(IterOptions {
                    lower: Some(b"c".to_vec()),
                    upper: Some(b"p/2".to_vec()),
                    ..IterOptions::default()
                })
                .unwrap();
            assert_eq!(iter_collect_forward(&mut it), want);
            assert_eq!(iter_collect_backward(&mut it), want);
        }

        // Prefix filter + seeking inside prefix.
        {
            let want = iter_expected(&db, latest.seq(), &candidates, None, None, Some("p/"));
            let mut it = db
                .new_iter(IterOptions {
                    prefix: Some(b"p/".to_vec()),
                    ..IterOptions::default()
                })
                .unwrap();
            assert_eq!(iter_collect_forward(&mut it), want);
            assert_eq!(iter_collect_backward(&mut it), want);
            it.seek_ge(b"p/2").unwrap();
            assert!(it.valid());
            assert_eq!(it.key(), b"p/2");
        }

        // Table filter + clone a reversed-positioned iterator.
        {
            use crate::iterator::TableFilterFn;
            let want = iter_expected(&db, latest.seq(), &candidates, Some("c"), Some("p/2"), None);
            let flt: TableFilterFn = Arc::new(|k: &[u8]| {
                compare_user(k, b"c") != Ordering::Less && compare_user(k, b"p/2") == Ordering::Less
            });
            let mut it = db
                .new_iter(IterOptions {
                    table_filter: Some(flt),
                    ..IterOptions::default()
                })
                .unwrap();
            assert_eq!(iter_collect_forward(&mut it), want);
            assert_eq!(iter_collect_backward(&mut it), want);
            it.seek_to_last().unwrap();
            let mut cl = it.clone_iter().unwrap();
            assert_eq!(it.valid(), cl.valid());
            while cl.valid() {
                assert!(it.valid());
                assert_eq!(it.key(), cl.key());
                assert_eq!(it.value(), cl.value());
                cl.prev().unwrap();
                it.prev().unwrap();
            }
            assert!(!it.valid());
        }

        // setBounds tightens only; attempted widening is ignored.
        {
            let want = iter_expected(&db, latest.seq(), &candidates, Some("d"), Some("p/2"), None);
            let mut it = db
                .new_iter(IterOptions {
                    lower: Some(b"a".to_vec()),
                    upper: Some(b"z".to_vec()),
                    ..IterOptions::default()
                })
                .unwrap();
            it.set_bounds(Some(b"d"), Some(b"p/2"));
            assert!(!it.valid());
            it.set_bounds(Some(b"a"), Some(b"zzz"));
            assert_eq!(iter_collect_forward(&mut it), want);
            assert_eq!(iter_collect_backward(&mut it), want);
        }

        // Detached snapshot: iterator created before more writes/flush/compact
        // still sees its construction-time world; clones survive unlinked SSTs.
        {
            let want = iter_expected(&db, latest.seq(), &candidates, None, None, None);
            let mut it = db.new_iter(IterOptions::default()).unwrap();
            db.set(b"newkey", b"newval").unwrap();
            db.delete(b"a").unwrap();
            db.flush().unwrap();
            db.compact(None, None).unwrap();
            assert_eq!(iter_collect_forward(&mut it), want);
            assert!(it.err().is_none());
            let mut cloned = it.clone_iter().unwrap();
            assert_eq!(iter_collect_forward(&mut cloned), want);
            assert_eq!(iter_collect_backward(&mut cloned), want);
        }

        drop(snap);
        drop(latest);
        db.close().unwrap();
    }

    #[test]
    fn delete_range_empty_end_is_noop_and_survives_reopen() {
        let dir = TempDir::new("rdempty");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"v").unwrap();
        db.delete_range(b"a", b"").unwrap();
        db.delete_range(b"b", b"a").unwrap();
        assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
        db.set(b"z", b"ok").unwrap();
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
        assert_eq!(get_str(&db2, "z"), ("ok".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn db_closed_methods_return_err_closed_or_safe_zero() {
        let dir = TempDir::new("closed");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts);
        db.set(b"k", b"v").unwrap();
        db.flush().unwrap();
        let mut file_num = 1u64;
        if let Ok(infos) = db.sstables() {
            if !infos.is_empty() {
                file_num = infos[0].file_num;
            }
        }
        db.close().unwrap();
        assert!(matches!(db.get_cached_reader(file_num), Err(Error::Closed)));
        assert!(matches!(db.sstables(), Err(Error::Closed)));
        assert!(matches!(
            db.estimate_disk_usage(b"", b""),
            Err(Error::Closed)
        ));
        assert!(matches!(db.disk_space_usage(), Err(Error::Closed)));
        assert!(matches!(db.try_lock(b"k", 1), Err(Error::Closed)));
        assert!(matches!(db.register_txn(1, 0), Err(Error::Closed)));
        assert!(matches!(
            db.check_unique_pending(b"u", 0),
            Err(Error::Closed)
        ));
        assert!(matches!(db.claim_unique(b"u", 1, 0), Err(Error::Closed)));
        assert!(!db.locked_by_other(b"k", 1));
        assert!(!db.has_conflict(0, b"k"));
        assert!(!db.range_conflicted(0));
        db.unregister_txn(1);
        db.truncate_unique_pending(1, 0);
        db.note_write_conflict();
        let st = db.table_stats();
        assert!(st.num_files == 0 && st.num_entries == 0 && st.total_bytes == 0);
        let _ = db.get_metrics();
        assert_eq!(db.next_txn_id(), 0);
    }

    #[test]
    fn invalid_range_key_does_not_poison_wal() {
        let dir = TempDir::new("badrk");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"v").unwrap();
        assert_eq!(
            db.range_key_set(b"z", b"a", b"@1", b"rv"),
            Err(Error::EmptyRange)
        );
        let mut b = Batch::new();
        b.range_key_unset(b"b", b"a", b"@1");
        assert_eq!(db.apply(&mut b), Err(Error::EmptyRange));
        let mut b2 = Batch::new();
        b2.range_key_delete(b"a", b"a");
        assert_eq!(db.apply(&mut b2), Err(Error::EmptyRange));
        assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn stale_wal_replay_does_not_resurrect_merge_operands() {
        let dir = TempDir::new("stalewal");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"base").unwrap();
        db.flush().unwrap();
        db.merge(b"k", b"m").unwrap();
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts.clone()).unwrap();
        assert_eq!(get_str(&db2, "k"), ("base,m".to_string(), true));
        db2.flush().unwrap();
        db2.close().unwrap();
        for ent in fs::read_dir(dir.path()).unwrap().flatten() {
            let name = ent.file_name();
            let name = name.to_string_lossy();
            assert!(
                !name.ends_with(".log"),
                "stale WAL left after flush: {}",
                name
            );
        }
        let db3 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db3, "k"), ("base,m".to_string(), true));
        let mut it = db3.new_iter(IterOptions::default()).unwrap();
        it.seek_ge(b"k").unwrap();
        assert!(it.valid());
        assert_eq!(it.value(), b"base,m");
        db3.close().unwrap();
    }

    #[test]
    fn batch_set_and_delete_range_hides_same_batch_set() {
        let dir = TempDir::new("batchrd");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"old", b"1").unwrap();
        db.flush().unwrap();
        let mut b = Batch::new();
        b.set(b"new", b"2");
        b.set(b"old", b"3");
        b.delete_range(b"a", b"z");
        db.apply(&mut b).unwrap();
        assert_eq!(get_str(&db, "new"), (String::new(), false));
        assert_eq!(get_str(&db, "old"), (String::new(), false));
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        it.seek_to_first().unwrap();
        assert!(!it.valid());
        db.flush().unwrap();
        db.compact(None, None).unwrap();
        assert_eq!(get_str(&db, "new"), (String::new(), false));
        assert_eq!(get_str(&db, "old"), (String::new(), false));
        db.close().unwrap();
    }

    #[test]
    fn db_empty_key_iterator_and_seek_lt_nil() {
        let dir = TempDir::new("emptykey");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"", b"empty").unwrap();
        db.set(b"a", b"a").unwrap();
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"");
        assert_eq!(it.value(), b"empty");
        it.prev().unwrap();
        assert!(!it.valid());
        it.seek_to_first().unwrap();
        it.next().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"a");
        it.prev().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"");
        // empty upper bound yields no keys
        let mut it2 = db
            .new_iter(IterOptions {
                upper: Some(Vec::new()),
                ..Default::default()
            })
            .unwrap();
        it2.seek_to_first().unwrap();
        assert!(!it2.valid());
        db.close().unwrap();
    }

    #[test]
    fn wal_replay_collision_and_old_wal_cleanup() {
        let dir = TempDir::new("walcollide");
        // Manifest says next_file = 3 while WAL 5.log exists.
        let v = Version::new();
        let buf = v.encode_with_format(3, 0, FormatMajorVersion::FlushableIngest);
        fs::write(dir.child("MANIFEST"), &buf).unwrap();
        fs::write(dir.child("CURRENT"), b"MANIFEST\n").unwrap();
        let mut b = Batch::new();
        b.set(b"k", b"v");
        b.seq = 1;
        let enc = b.encode();
        let wal_path_5 = dir.child("5.log");
        {
            let mut w = WalWriter::new();
            w.add_record(&enc);
            w.sync(wal_path_5.to_str().unwrap()).unwrap();
        }
        let opts = Options::for_tests();
        let db = DB::open(dir.path(), opts.clone()).unwrap();
        assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
        // Fresh WAL number must not collide with replayed 5.log.
        let manifest_state = {
            let g = db.lock_inner();
            (g.next_file, g.wal_num)
        };
        assert!(manifest_state.0 > 5);
        assert!(
            manifest_state.1 > 5,
            "fresh wal_num collided: {:?}",
            manifest_state
        );
        db.set(b"n", b"2").unwrap();
        assert!(dir.child(&format!("{}.log", manifest_state.1)).exists());
        assert!(wal_path_5.exists());
        db.flush().unwrap();
        db.close().unwrap();
        for ent in fs::read_dir(dir.path()).unwrap().flatten() {
            let name = ent.file_name();
            assert!(!name.to_string_lossy().ends_with(".log"));
        }
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
        assert_eq!(get_str(&db2, "n"), ("2".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn wal_replay_tolerates_invalid_empty_range_key() {
        let dir = TempDir::new("waltolerate");
        let v = Version::new();
        let buf = v.encode_with_format(2, 0, FormatMajorVersion::FlushableIngest);
        fs::write(dir.child("MANIFEST"), &buf).unwrap();
        fs::write(dir.child("CURRENT"), b"MANIFEST\n").unwrap();
        let mut b = Batch::new();
        b.set(b"k", b"v");
        b.range_key_set(b"z", b"a", b"@1", b"rv");
        b.seq = 1;
        let enc = b.encode();
        let lp = dir.child("1.log");
        let mut w = WalWriter::new();
        w.add_record(&enc);
        w.sync(lp.to_str().unwrap()).unwrap();
        let opts = Options::for_tests();
        let db = DB::open(dir.path(), opts.clone()).unwrap();
        assert_eq!(get_str(&db, "k"), ("v".to_string(), true));
        assert!(db.range_key_lookup(b"z", None).is_none());
        db.close().unwrap();
        let db2 = DB::open(dir.path(), opts).unwrap();
        assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
        db2.close().unwrap();
    }

    #[test]
    fn db_transaction_hooks_and_atomic_commit() {
        let dir = TempDir::new("txnhooks");
        let db = open_in(&dir, Options::for_tests());
        assert_eq!(db.next_txn_id(), 1);
        assert_eq!(db.next_txn_id(), 2);
        db.set(b"a", b"0").unwrap();
        db.register_txn(3, 1).unwrap();
        db.set(b"a", b"new").unwrap();
        assert!(db.has_conflict(1, b"a"));
        assert!(!db.has_conflict(2, b"a"));
        db.try_lock(b"k", 3).unwrap();
        assert!(db.locked_by_other(b"k", 4));
        assert!(!db.locked_by_other(b"k", 3));
        assert_eq!(db.try_lock(b"k", 4), Err(Error::LockConflict));
        db.claim_unique(b"u", 3, 0).unwrap();
        assert_eq!(db.check_unique_pending(b"u", 4), Err(Error::LockConflict));
        db.unregister_txn(3);
        assert!(!db.locked_by_other(b"k", 4));
        db.check_unique_pending(b"u", 4).unwrap();
        db.claim_unique(b"u", 4, 7).unwrap();
        db.truncate_unique_pending(4, 7);
        db.check_unique_pending(b"u", 5).unwrap();

        // Recent writes / range conflicts / commit_txn atomicity.
        db.register_txn(10, 2).unwrap();
        db.delete_range(b"x", b"z").unwrap();
        assert!(db.range_conflicted(2));
        let before_conflicts = db.get_metrics().write_conflicts;
        let mut cb = Batch::new();
        cb.set(b"w", b"1");
        let req = TxnCommitRequest {
            begin_seq: 2,
            batch: cb,
            write_keys: vec![b"w".to_vec()],
            read_keys: Vec::new(),
            fence_prefixes: Vec::new(),
            schemas: Vec::new(),
            check_range: true,
        };
        assert_eq!(db.commit_txn(req), Err(Error::TxnConflict));
        assert_eq!(get_metrics_conflicts(&db), before_conflicts + 1);
        assert_eq!(get_str(&db, "w"), (String::new(), false));

        // Success path with schema check.
        db.set(b"cat", b"v1").unwrap();
        let snap = db.new_snapshot().unwrap();
        let begin = snap.seq;
        let mut sb = Batch::new();
        sb.set(b"committed", b"yes");
        let req = TxnCommitRequest {
            begin_seq: begin,
            batch: sb,
            write_keys: vec![b"committed".to_vec()],
            read_keys: Vec::new(),
            fence_prefixes: Vec::new(),
            schemas: vec![TxnSchemaCheck {
                key: b"cat".to_vec(),
                value: Some(b"v1".to_vec()),
            }],
            check_range: true,
        };
        db.commit_txn(req).unwrap();
        assert_eq!(get_str(&db, "committed"), ("yes".to_string(), true));
        // Stale schema value conflicts.
        let mut sb2 = Batch::new();
        sb2.set(b"committed2", b"no");
        let req2 = TxnCommitRequest {
            begin_seq: begin,
            batch: sb2,
            write_keys: vec![b"committed2".to_vec()],
            read_keys: Vec::new(),
            fence_prefixes: Vec::new(),
            schemas: vec![TxnSchemaCheck {
                key: b"cat".to_vec(),
                value: Some(b"stale".to_vec()),
            }],
            check_range: false,
        };
        assert_eq!(db.commit_txn(req2), Err(Error::TxnConflict));
        assert_eq!(get_str(&db, "committed2"), (String::new(), false));

        // Read-key and fence-prefix conflict checks.
        db.register_txn(11, 0).unwrap();
        db.set(b"tbl/1", b"row").unwrap();
        let mut rb = Batch::new();
        rb.set(b"other", b"x");
        let req3 = TxnCommitRequest {
            begin_seq: 0,
            batch: rb,
            write_keys: vec![b"other".to_vec()],
            read_keys: vec![b"tbl/1".to_vec()],
            fence_prefixes: Vec::new(),
            schemas: Vec::new(),
            check_range: false,
        };
        assert_eq!(db.commit_txn(req3), Err(Error::TxnConflict));
        let mut fb = Batch::new();
        fb.set(b"other2", b"x");
        let req4 = TxnCommitRequest {
            begin_seq: 0,
            batch: fb,
            write_keys: vec![b"other2".to_vec()],
            read_keys: Vec::new(),
            fence_prefixes: vec![b"tbl/".to_vec()],
            schemas: Vec::new(),
            check_range: false,
        };
        assert_eq!(db.commit_txn(req4), Err(Error::TxnConflict));
        db.unregister_txn(10);
        db.unregister_txn(11);

        let c0 = db.get_metrics().write_conflicts;
        db.note_write_conflict();
        assert_eq!(db.get_metrics().write_conflicts, c0 + 1);
        let vm0 = db.get_metrics().vec_index_scans;
        db.note_vector_scan(5);
        let m = db.get_metrics();
        assert_eq!(m.vec_index_scans, vm0 + 1);
        assert!(m.vec_candidates >= 5);
        assert!(db.now_ns() > 0);
        drop(snap);
        db.close().unwrap();
    }

    fn get_metrics_conflicts(db: &DB) -> u64 {
        db.get_metrics().write_conflicts
    }

    #[test]
    fn zig_db_fixture_opens_and_reads() {
        let dir = TempDir::new("zigdb");
        let dst = dir.child("zigdb");
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/zigdb");
        copy_tree(&src, &dst);
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 24;
        let db = DB::open(&dst, opts).unwrap();
        for (k, want) in [
            ("alpha", "later"),
            ("beta", "two,m1,m2"),
            ("gamma", "three"),
            ("zeta", "six"),
            ("long", "abcdefghijklmnopqrstuvwxyz-0123456789"),
        ] {
            assert_eq!(get_str(&db, k), (want.to_string(), true), "key {}", k);
        }
        for k in ["delta", "epsilon"] {
            assert_eq!(db.get(k.as_bytes()), Err(Error::NotFound));
        }
        db.check_levels().unwrap();
        let mut it = db.new_iter(IterOptions::default()).unwrap();
        let mut keys = Vec::new();
        it.seek_to_first().unwrap();
        while it.valid() {
            keys.push(String::from_utf8_lossy(it.key()).into_owned());
            it.next().unwrap();
        }
        assert!(it.err().is_none());
        assert_eq!(keys.first().map(|s| s.as_str()), Some("alpha"));
        db.close().unwrap();
    }

    #[test]
    fn db_corrupt_wal_tail_and_corrupt_sst_do_not_panic() {
        let dir = TempDir::new("hostile");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"k", b"v").unwrap();
        db.close().unwrap();
        // Append garbage to WAL tail; replay must stop cleanly.
        let wal = dir.child("1.log");
        assert!(wal.exists());
        let mut f = fs::OpenOptions::new().append(true).open(&wal).unwrap();
        let _ = f.write_all(&[0xffu8; 64]);
        drop(f);
        let db2 = DB::open(dir.path(), opts.clone()).unwrap();
        assert_eq!(get_str(&db2, "k"), ("v".to_string(), true));
        db2.flush().unwrap();
        let sp = sst_files(dir.path()).pop().unwrap();
        let num: u64 = sp.file_stem().unwrap().to_str().unwrap().parse().unwrap();
        db2.close().unwrap();
        // Corrupt the SST data region; Get must return an error (no panic).
        let mut data = fs::read(&sp).unwrap();
        let n = data.len();
        if n > 40 {
            data[n / 2] ^= 0xff;
            fs::write(dir.child(&format!("{}.sst", num)), &data).unwrap();
        }
        let db3 = DB::open(dir.path(), opts).unwrap();
        match db3.get(b"k") {
            Ok(v) => {
                // Corrupting may still land in unused/padding; check levels catches it.
                assert_eq!(v, b"v");
            }
            Err(Error::Corruption) => {}
            Err(e) => panic!("unexpected error: {:?}", e),
        }
        let _ = db3.close();
    }

    #[test]
    fn db_corrupt_manifest_rejected() {
        let dir = TempDir::new("badmanifest");
        fs::write(dir.child("MANIFEST"), b"not-a-valid-manifest").unwrap();
        fs::write(dir.child("CURRENT"), b"MANIFEST\n").unwrap();
        assert!(matches!(
            DB::open(dir.path(), Options::for_tests()),
            Err(Error::Corruption)
        ));
    }

    #[test]
    fn db_ingest_stats_disk_usage_and_ingest_and_excise() {
        let dir = TempDir::new("adminmore");
        let opts = Options::for_tests();
        let db = open_in(&dir, opts.clone());
        db.set(b"local", b"1").unwrap();
        db.flush().unwrap();
        assert_eq!(get_str(&db, "local"), ("1".to_string(), true));
        let infos = db.sstables().unwrap();
        assert!(!infos.is_empty());
        let cached = db.get_cached_reader(infos[0].file_num).unwrap();
        assert!(cached.num_entries() > 0);
        let disk = db.disk_space_usage().unwrap();
        assert!(disk > 0);
        let est = db.estimate_disk_usage(b"a", b"z").unwrap();
        assert!(est > 0);
        assert_eq!(
            est,
            db.estimate_disk_usage_by_backing_type(b"a", b"z").unwrap()
        );
        let metrics = db.get_metrics();
        assert!(metrics.keys_written >= 1 && metrics.keys_read >= 1);
        assert!(metrics.flushes >= 1);
        assert!(metrics.live_sst_files >= 1);

        let mut tb = TableBuilder::new(256);
        tb.add(&enc_key(b"ext", 1, Kind::SET), b"ernal").unwrap();
        let img = tb.finish().unwrap();
        let ext = dir.child("external.sst");
        fs::write(&ext, &img).unwrap();
        let path1 = ext.to_string_lossy().into_owned();
        let stats = db.ingest_with_stats(std::slice::from_ref(&path1)).unwrap();
        assert_eq!(stats.files, 1);
        assert!(stats.bytes > 0);
        assert_eq!(get_str(&db, "ext"), ("ernal".to_string(), true));
        assert!(matches!(
            db.ingest(&[dir
                .child("does-not-exist.sst")
                .to_string_lossy()
                .into_owned()]),
            Err(Error::Io { .. })
        ));

        let mut tb2 = TableBuilder::new(256);
        tb2.add(&enc_key(b"k9", 1, Kind::SET), b"nine").unwrap();
        let img2 = tb2.finish().unwrap();
        let ext2 = dir.child("external2.sst");
        fs::write(&ext2, &img2).unwrap();
        db.ingest_and_excise(
            &[ext2.to_string_lossy().into_owned()],
            Some(ExciseSpan {
                start: b"ext".to_vec(),
                end: b"f".to_vec(),
            }),
        )
        .unwrap();
        assert_eq!(get_str(&db, "ext"), (String::new(), false));
        assert_eq!(get_str(&db, "k9"), ("nine".to_string(), true));
        assert_eq!(get_str(&db, "local"), ("1".to_string(), true));
        let m2 = db.get_metrics();
        assert!(m2.ingests >= 2);
        assert!(m2.excises >= 1);
        db.close().unwrap();
    }

    #[test]
    fn db_commit_txn_concurrent_atomic() {
        let dir = TempDir::new("txnrace");
        let db = open_in(&dir, Options::for_tests());
        db.set(b"init", b"0").unwrap();
        let snap = db.new_snapshot().unwrap();
        let begin = snap.seq;
        drop(snap);
        db.register_txn(100, begin).unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let mut handles = Vec::new();
        for val in [b"one".as_slice(), b"two".as_slice()] {
            let db = db.clone();
            let barrier = barrier.clone();
            let val = val.to_vec();
            handles.push(std::thread::spawn(move || {
                let mut b = Batch::new();
                b.set(b"race", &val);
                let req = TxnCommitRequest {
                    begin_seq: begin,
                    batch: b,
                    write_keys: vec![b"race".to_vec()],
                    read_keys: Vec::new(),
                    fence_prefixes: Vec::new(),
                    schemas: Vec::new(),
                    check_range: false,
                };
                barrier.wait();
                db.commit_txn(req)
            }));
        }
        let before_conflicts = db.get_metrics().write_conflicts;
        barrier.wait();
        let results: Vec<Result<()>> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let ok_count = results.iter().filter(|r| r.is_ok()).count();
        let conflict_count = results
            .iter()
            .filter(|r| matches!(r, Err(Error::TxnConflict)))
            .count();
        assert_eq!(ok_count, 1, "results={:?}", results);
        assert_eq!(conflict_count, 1);
        assert_eq!(db.get_metrics().write_conflicts, before_conflicts + 1);
        let (v, ok) = get_str(&db, "race");
        assert!(ok && (v == "one" || v == "two"));
        db.unregister_txn(100);
        db.close().unwrap();
    }

    #[test]
    fn db_external_iter_resolves_blobs() {
        let dir = TempDir::new("extblob");
        let mut opts = Options::for_tests();
        opts.blob_threshold_bytes = 16;
        let db = open_in(&dir, opts);
        let big = vec![b'q'; 96];
        db.set(b"big", &big).unwrap();
        db.flush().unwrap();
        let files = sst_files(dir.path());
        assert_eq!(files.len(), 1);
        let paths = vec![files[0].to_string_lossy().into_owned()];
        let mut it = db
            .new_external_iter(&paths, IterOptions::default())
            .unwrap();
        it.seek_to_first().unwrap();
        assert!(it.valid());
        assert_eq!(it.key(), b"big");
        assert_eq!(it.value(), big.as_slice());
        db.close().unwrap();
    }

    #[test]
    fn db_store_adapter_roundtrip() {
        use crate::kvstore::{store_del, store_put, KvStore, Write};
        let dir = TempDir::new("dbstore");
        let db = open_in(&dir, Options::for_tests());
        let store = DbStore::from_db(&db);
        let store_trait: &dyn KvStore = &store;
        store_put(store_trait, b"a", b"1").unwrap();
        store_put(store_trait, b"b", b"").unwrap();
        store_put(store_trait, b"ab", b"2").unwrap();
        assert_eq!(store_trait.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(store_trait.get(b"b").unwrap(), Some(Vec::new()));
        assert_eq!(store.get(b"missing").unwrap(), None);
        store
            .apply(&[
                Write {
                    key: b"a".to_vec(),
                    value: None,
                },
                Write {
                    key: b"c".to_vec(),
                    value: Some(Vec::new()),
                },
            ])
            .unwrap();
        assert_eq!(store.get(b"a").unwrap(), None);
        assert_eq!(store.get(b"c").unwrap(), Some(Vec::new()));
        let all = store.scan(&[]).unwrap();
        let keys: Vec<Vec<u8>> = all.iter().map(|k| k.key.clone()).collect();
        assert_eq!(keys, vec![b"ab".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        let pref = store.scan(b"a").unwrap();
        assert_eq!(pref.len(), 1);
        assert_eq!(pref[0].key, b"ab");
        let page = store.scan_page(&[], Some(b"a"), 2).unwrap();
        assert_eq!(page.len(), 2);
        assert_eq!(page[0].key, b"ab");
        assert_eq!(page[1].key, b"b");
        assert!(matches!(
            store.scan_page(&[], None, 0),
            Err(Error::BadLimit)
        ));
        store_del(store_trait, b"ab").unwrap();
        assert_eq!(store.get(b"ab").unwrap(), None);
        let from_fn = from_db(&db);
        assert_eq!(from_fn.get(b"b").unwrap(), Some(Vec::new()));
        assert_eq!(FromDb::from_db(&db).get(b"c").unwrap(), Some(Vec::new()));
        db.close().unwrap();
    }
}
