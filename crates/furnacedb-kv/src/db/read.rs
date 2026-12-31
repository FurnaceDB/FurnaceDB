//! Read path: point lookups, blob resolution, table-reader caches,
//! iterators and snapshot handles.

use std::cmp::Ordering;
use std::fs;
use std::sync::Arc;

use crate::blob::{
    decode_blob_handle_strict, read_blob_record, read_blob_record_from_data, BlobHandle, BlobRecord,
};
use crate::blockprop::Filter;
use crate::errors::{Error, Result};
use crate::iterator::{BorrowedEntry, DbIterator, IterOptions};
use crate::keys::{compare_user, SequenceNum, MAX_SEQUENCE_NUM};
use crate::lazy_iter::{LazyIterOptions, LazyIterator};
use crate::manifest::{FileMeta, NUM_LEVELS};
use crate::merger::Merger;
use crate::options::Snapshot;
use crate::table_reader::TableReader;

use super::helpers::{
    add_memtable_snapshot, blob_cache_key, blob_path, decode_internal_borrowed,
    file_relevant_for_iter, finish_found, io_error, is_missing_error, read_all_entries,
    sst_cache_key, sst_path, table_passes_filter,
};
use super::{DbInner, ResolveFn, DB};

fn verify_blob_record(
    key: &[u8],
    rec: &BlobRecord,
    h: &BlobHandle,
    expected_seq: SequenceNum,
) -> Result<Vec<u8>> {
    if rec.value.len() as u64 != h.len {
        return Err(Error::Corruption);
    }
    if rec.key.as_slice() != key || rec.seq != expected_seq {
        return Err(Error::Corruption);
    }
    Ok(rec.value.clone())
}

impl DbInner {
    fn fold_level_chain_locked(
        &mut self,
        key: &[u8],
        acc: &mut Vec<Vec<u8>>,
        chain: Option<&crate::keys::Chain>,
    ) -> Result<(bool, Option<Vec<u8>>)> {
        let Some(chain) = chain else {
            return Ok((false, None));
        };
        if chain.merges.len() != chain.merge_seqs.len() {
            return Err(Error::Corruption);
        }
        for (m, &seq) in chain.merges.iter().zip(chain.merge_seqs.iter()) {
            let v = self.resolve_value_locked(key, m, seq)?;
            acc.push(v);
        }
        if chain.deleted {
            return Ok((true, None));
        }
        if chain.has_base {
            let base = self.resolve_value_locked(key, &chain.base, chain.base_seq)?;
            let merger = self.opts.merger();
            let out = (merger.assemble)(Some(base.as_slice()), acc)?;
            return Ok((true, out));
        }
        Ok((false, None))
    }

    pub(super) fn get_at_locked(&mut self, key: &[u8], snapshot: SequenceNum) -> Result<Vec<u8>> {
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

    pub(super) fn get_cached_reader_locked(&mut self, file_num: u64) -> Result<Arc<TableReader>> {
        if let Some(r) = self.file_cache.lookup(file_num).cloned() {
            self.metrics.file_cache_hits += 1;
            return Ok(r);
        }
        self.metrics.file_cache_misses += 1;
        let p = sst_path(&self.dirname, file_num);
        let ck = sst_cache_key(file_num);
        let mut data: Vec<u8> = Vec::new();
        let mut from_cache = false;
        if self.opts.block_cache_capacity > 0 {
            if let Some(bc) = self.block_cache.as_mut() {
                if let Some(cached) = bc.lookup(&ck) {
                    self.metrics.block_cache_hits += 1;
                    data = cached.to_vec();
                    from_cache = true;
                } else {
                    self.metrics.block_cache_misses += 1;
                }
            }
        }
        if !from_cache {
            data = fs::read(&p).map_err(|e| io_error(&e))?;
            if self.opts.block_cache_capacity > 0 {
                if let Some(bc) = self.block_cache.as_mut() {
                    bc.insert(&ck, &data);
                }
            }
        }
        let r = Arc::new(TableReader::open(data)?);
        self.file_cache.insert(file_num, r.clone());
        Ok(r)
    }

    pub(super) fn evict_caches_locked(&mut self, file_num: u64) {
        self.file_cache.evict(file_num);
        if self.opts.block_cache_capacity == 0 {
            return;
        }
        if let Some(bc) = self.block_cache.as_mut() {
            let ck = sst_cache_key(file_num);
            bc.remove(&ck);
        }
    }

    pub(super) fn resolve_value_locked(
        &mut self,
        key: &[u8],
        value: &[u8],
        expected_seq: SequenceNum,
    ) -> Result<Vec<u8>> {
        let Some(h) = decode_blob_handle_strict(value)? else {
            return Ok(value.to_vec());
        };
        let use_cache = self.opts.block_cache_capacity > 0;
        let ck = blob_cache_key(h.file_num);
        if use_cache {
            if let Some(bc) = self.block_cache.as_mut() {
                if let Some(cached) = bc.lookup(&ck) {
                    self.metrics.block_cache_hits += 1;
                    let cached = cached.to_vec();
                    return self.resolve_from_blob_image_locked(key, &cached, &h, expected_seq);
                }
                self.metrics.block_cache_misses += 1;
            }
            let p = blob_path(&self.dirname, h.file_num);
            let data = match fs::read(&p) {
                Ok(d) => d,
                Err(e) => {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        return Err(Error::Corruption);
                    }
                    return Err(io_error(&e));
                }
            };
            if let Some(bc) = self.block_cache.as_mut() {
                bc.insert(&ck, &data);
            }
            return self.resolve_from_blob_image_locked(key, &data, &h, expected_seq);
        }
        let rec = match read_blob_record(&self.dirname, h.file_num, h.offset) {
            Ok(rec) => rec,
            Err(Error::Io {
                kind: std::io::ErrorKind::NotFound,
                ..
            }) => {
                return Err(Error::Corruption);
            }
            Err(e) => return Err(e),
        };
        verify_blob_record(key, &rec, &h, expected_seq)
    }

    fn resolve_from_blob_image_locked(
        &self,
        key: &[u8],
        image: &[u8],
        h: &BlobHandle,
        expected_seq: SequenceNum,
    ) -> Result<Vec<u8>> {
        let rec = read_blob_record_from_data(image, h.offset)?;
        verify_blob_record(key, &rec, h, expected_seq)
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

    fn open_file_table_for_iter_locked(&self, file_num: u64) -> Result<TableReader> {
        let sp = sst_path(&self.dirname, file_num);
        TableReader::open_file(&sp)
    }

    pub(super) fn build_lazy_iter_locked(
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
        let block_filter = opts.block_filter.clone();
        let has_block_filter = block_filter.is_some();
        let lazy_opts = LazyIterOptions {
            snapshot,
            merger: Some(merger),
            lower: lower.clone(),
            upper: upper.clone(),
            prefix: prefix.clone(),
            table_filter,
            block_filter,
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
                let mut sidecar_checked = false;
                let mut loaded_stats = None;
                if let Some(flt) = prop_filter {
                    if let Some(stats) = super::stats::load_sst_stats(&self.dirname, fm) {
                        sidecar_checked = true;
                        if !flt.intersects(&stats.table_properties()) {
                            continue;
                        }
                        loaded_stats = Some(stats);
                    }
                }
                let r = self.open_file_table_for_iter_locked(fm.file_num)?;
                if let Some(flt) = prop_filter {
                    if !sidecar_checked {
                        let keep = table_passes_filter(&r, flt)?;
                        if !keep {
                            continue;
                        }
                    }
                }
                if has_block_filter {
                    let stats = match loaded_stats {
                        Some(s) => Some(s),
                        None => super::stats::load_sst_stats(&self.dirname, fm),
                    };
                    let props = stats.map(|s| std::sync::Arc::new(s.summary.block_properties));
                    lazy.add_table_reader_with_properties(r, props);
                } else {
                    lazy.add_table_reader(r);
                }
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
                if decode_blob_handle_strict(&value)?.is_some() {
                    let (uk, seq, _k) =
                        decode_internal_borrowed(&enc_key).map_err(|_| Error::Corruption)?;
                    let uk = uk.to_vec();
                    let inl = self.resolve_value_locked(&uk, &value, seq)?;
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
}

impl DB {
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

    /// 固定指定序列号用于一致读取。
    ///
    /// Used by owned transaction scan iterators so the pinned `begin_seq`
    /// remains protected from compaction GC even after the owning [`Txn`]
    /// handle is dropped. `seq` should be an already-observed sequence
    /// (normally a transaction's `begin_seq`); this method does not validate
    /// future sequences, matching `get_at`'s read semantics.
    pub fn pin_snapshot_at(&self, seq: SequenceNum) -> Result<Snapshot> {
        let db = self.clone();
        self.run(move |g| {
            g.check_open()?;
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

    pub(super) fn release_snapshot_seq(&self, seq: SequenceNum) {
        self.run_plain(|g| {
            if let Some(pos) = g.snapshots.iter().position(|s| *s == seq) {
                g.snapshots.remove(pos);
            }
        });
    }
}

#[cfg(test)]
mod tests;
