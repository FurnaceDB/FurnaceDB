//! Compaction policies and execution for the LSM tree.
//!
//! Leveled, universal and FIFO triggers live alongside the streaming merge
//! loop, parallel chunk publishing and the public `DB::compact*` entry points.

use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::rc::Rc;

use crate::compaction::{
    build_chunk_files_with_properties, chunk_bounds, gc_group_no_snaps, gc_group_with_snap,
    BuiltFile, Entry, FileRoller,
};
use crate::errors::{Error, Result};
use crate::events::CompactionInfo;
use crate::keys::{compare_user, SequenceNum};
use crate::manifest::{FileMeta, Version, NUM_LEVELS};
use crate::merge_iter::MergeIter;
use crate::options::CompactionStyle;
use crate::table_reader::TableReader;

use super::helpers::{
    build_opts, decode_internal_borrowed, file_in_range, fsync_path, remove_table_artifacts,
    sst_path, write_file,
};
use super::{DbInner, DB};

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

impl DbInner {
    pub(super) fn maybe_auto_compact_locked(&mut self) -> Result<()> {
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
            remove_table_artifacts(&self.dirname, oldest_num);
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

    pub(super) fn compact_universal_locked(&mut self) -> Result<()> {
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
                remove_table_artifacts(&self.dirname, fn_);
                return Err(e);
            }
            if self.opts.persist_sst_metadata {
                let _ = super::stats::write_summary(
                    &self.dirname,
                    fn_,
                    f.bytes.len() as u64,
                    &f.summary,
                );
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
                remove_table_artifacts(&self.dirname, fn_);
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
        let built = build_chunk_files_with_properties(
            opts,
            self.property_factories_snapshot(),
            owned,
            kept,
        )?;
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
        let factories = self.property_factories_snapshot();
        let results: Vec<Result<Vec<BuiltFile>>> = std::thread::scope(|scope| {
            let handles: Vec<_> = chunks
                .iter()
                .map(|chunk| {
                    let chunk = chunk.clone();
                    let factories = factories.clone();
                    scope.spawn(move || {
                        build_chunk_files_with_properties(opts, factories, owned, &chunk)
                    })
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
        let property_factories = self.property_factories_snapshot();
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
                        remove_table_artifacts(&dirname_c, fn_);
                        return Err(e);
                    }
                    if opts_c.persist_sst_metadata {
                        let _ = super::stats::write_summary(
                            &dirname_c,
                            fn_,
                            file.bytes.len() as u64,
                            &file.summary,
                        );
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
                let mut roller = FileRoller::new_with_properties(
                    build_opts,
                    property_factories.clone(),
                    emit_file,
                );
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
                remove_table_artifacts(&self.dirname, fn_);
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
                        remove_table_artifacts(&self.dirname, fm.file_num);
                    }
                }
                Err(e)
            }
        }
    }

    pub(super) fn compact_level_inner_locked(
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
            remove_table_artifacts(&self.dirname, fn_);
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
}

impl DB {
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
}
