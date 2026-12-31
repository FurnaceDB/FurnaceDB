//! Administrative operations: blob GC, checkpoint, ingest/excise, close,
//! metrics, level checks and storage statistics.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::batch::Batch;
use crate::blob::decode_blob_handle_strict;
use crate::errors::{Error, Result};
use crate::filecache::FileCache;
use crate::keys::{compare_encoded, compare_user, SequenceNum, MAX_SEQUENCE_NUM};
use crate::keyspan::{RangeDelStore, RangeKeyStore};
use crate::manifest::{FileMeta, FormatMajorVersion, NUM_LEVELS};
use crate::options::{
    CheckLevelsStats, ExciseSpan, IngestStats, Metrics, SstableInfo, WriteOptions,
};
use crate::table_reader::TableReader;

use super::helpers::{
    blob_cache_key, blob_path, decode_internal_borrowed, io_error, is_missing_error, join_path,
    read_all_entries, remove_table_artifacts, sst_path, sst_stats_path, write_file,
};
use super::stats::load_sst_stats;
use super::txn::TxnTracker;
use super::{DbInner, TableStats, DB};

impl DbInner {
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
                    if let Some(h) = decode_blob_handle_strict(&v)? {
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
            self.persist_keyspans_if_dirty_locked()?;
        }
        fs::create_dir_all(dst_path).map_err(|e| io_error(&e))?;
        for lvl in 0..NUM_LEVELS {
            let files = self.version.levels[lvl].clone();
            for fm in files.iter() {
                let src = sst_path(&self.dirname, fm.file_num);
                let data = fs::read(&src).map_err(|e| io_error(&e))?;
                let dst = dst_path.join(format!("{}.sst", fm.file_num));
                fs::write(&dst, &data).map_err(|e| io_error(&e))?;
                let side_src = sst_stats_path(&self.dirname, fm.file_num);
                match fs::read(&side_src) {
                    Ok(side) => {
                        let side_dst =
                            dst_path.join(crate::filenames::format_sst_stats(fm.file_num));
                        fs::write(&side_dst, &side).map_err(|e| io_error(&e))?;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(io_error(&e)),
                }
            }
        }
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
                    if let Some(h) = decode_blob_handle_strict(&v)? {
                        live.insert(h.file_num);
                    }
                }
            }
        }
        for fn_ in live.iter() {
            let src = blob_path(&self.dirname, *fn_);
            let data = match fs::read(&src) {
                Ok(d) => d,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(Error::Corruption);
                }
                Err(e) => return Err(io_error(&e)),
            };
            let dst = dst_path.join(format!("BLOB-{}.blob", fn_));
            fs::write(&dst, &data).map_err(|e| io_error(&e))?;
        }
        for side in ["RANGEDELS", "RANGEKEYS"] {
            let src = join_path(&self.dirname, side);
            let data = match fs::read(&src) {
                Ok(d) => d,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(io_error(&e)),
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
                    remove_table_artifacts(&self.dirname, fn_);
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
        self.txns = TxnTracker::new();
        self.keyspans_dirty = false;
        self.range_dels = RangeDelStore::default();
        self.range_keys = RangeKeyStore::default();
        self.file_cache = FileCache::new(self.opts.file_cache_capacity);
        self.block_cache = None;
    }

    fn get_metrics_locked(&self) -> Metrics {
        let mut m = self.metrics.clone();
        m.live_sst_files = self.version.num_files() as u64;
        m.live_memtable_bytes = self.mem.as_ref().map_or(0, |mem| mem.approx_size() as u64);
        m.pinned_snapshots = self.snapshots.len() as u64;
        let ls = self.txns.lock_stats();
        m.lock_waits = ls.waits;
        m.lock_timeouts = ls.timeouts;
        m.lock_deadlocks = ls.deadlocks;
        m.lock_upgrades = ls.upgrades;
        m.lock_conflict_rejects = ls.conflict_rejects;
        m.active_locks = ls.active_locks as u64;
        m.lock_waiters = ls.waiting_transactions as u64;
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
                if let Some(stats) = load_sst_stats(&self.dirname, fm) {
                    st.num_entries +=
                        usize::try_from(stats.summary.num_entries).unwrap_or(usize::MAX);
                    continue;
                }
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
                if let Some(stats) = load_sst_stats(&self.dirname, fm) {
                    out.push(SstableInfo {
                        file_num: fm.file_num,
                        level: lvl,
                        size_bytes: fm.size,
                        num_entries: usize::try_from(stats.summary.num_entries)
                            .unwrap_or(usize::MAX),
                        smallest_user: stats.summary.smallest_user.unwrap_or_default(),
                        largest_user: stats.summary.largest_user.unwrap_or_default(),
                    });
                    continue;
                }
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

impl DB {
    /// Registers (or replaces by name) a persistent block-property factory.
    ///
    /// Collectors run inside SST builders for subsequent flushes/compactions;
    /// duplicate names are replaced idempotently.
    pub fn register_block_property_factory(
        &self,
        factory: std::sync::Arc<dyn crate::blockprop::BlockPropertyFactory>,
    ) -> Result<()> {
        let name = factory.name();
        if name.is_empty() || name.len() > 128 {
            return Err(Error::InvalidOptions);
        }
        self.run(|g| {
            g.check_open()?;
            if let Some(pos) = g.property_factories.iter().position(|f| f.name() == name) {
                g.property_factories[pos] = factory;
            } else {
                if g.property_factories.len() >= 32 {
                    return Err(Error::TooLarge);
                }
                g.property_factories.push(factory);
            }
            Ok(())
        })
    }

    /// 持久化脏状态并释放资源；幂等。
    pub fn close(&self) -> Result<()> {
        let res = self.run(|g| g.close_locked());
        self.lock_cv.notify_all();
        res
    }

    /// 与 [`DB::close`] 相同，并把持久化失败暴露给调用方。
    pub fn close_with_error(&self) -> Result<()> {
        let res = self.run(|g| g.close_locked());
        self.lock_cv.notify_all();
        res
    }

    /// 持久化所有脏状态但不关闭数据库。
    pub fn sync_all(&self) -> Result<()> {
        self.run(|g| g.sync_all_locked())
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
