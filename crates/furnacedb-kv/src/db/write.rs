//! Write path: batch validation, WAL append, memtable apply and range
//! tombstones materialization.

use std::cmp::Ordering;
use std::sync::Arc;

use crate::batch::Batch;
use crate::blob::{decode_blob_handle_strict, read_blob_record};
use crate::errors::{Error, Result};
use crate::events::WalInfo;
use crate::iterator::IterOptions;
use crate::keys::{compare_user, Kind, SequenceNum};
use crate::keyspan::RangeKey;
use crate::memtable::MemTable;
use crate::options::WriteOptions;

use super::helpers::wal_path;
use super::{DbInner, ResolveFn, DB};

impl DbInner {
    pub(super) fn sync_wal_locked(&mut self) -> Result<()> {
        if self.opts.disable_wal {
            return Ok(());
        }
        let lp = wal_path(&self.wal_dir(), self.wal_num);
        self.log.sync(lp.as_str())
    }

    // -- write path ---------------------------------------------------------

    pub(super) fn apply_locked(&mut self, b: &mut Batch, wopts: WriteOptions) -> Result<()> {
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
        if !b.range_dels.is_empty() || !b.range_keys.is_empty() {
            self.keyspans_dirty = true;
        }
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
        let last_seq = self.last_seq;
        self.txns.record_commit(b, base);
        self.txns.prune_recent_writes(last_seq);
        self.maybe_rotate_and_flush_locked()
    }

    pub(super) fn materialize_range_del(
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
            block_filter: None,
            snapshot: Some(snapshot),
            merger: None,
        };
        let dir = self.dirname.clone();
        let resolver: ResolveFn = Arc::new(
            move |key: &[u8], raw: &[u8], expected_seq: SequenceNum| -> Result<Vec<u8>> {
                let Some(h) = decode_blob_handle_strict(raw)? else {
                    return Ok(raw.to_vec());
                };
                let rec = match read_blob_record(&dir, h.file_num, h.offset) {
                    Ok(rec) => rec,
                    Err(Error::Io {
                        kind: std::io::ErrorKind::NotFound,
                        ..
                    }) => {
                        return Err(Error::Corruption);
                    }
                    Err(e) => return Err(e),
                };
                if rec.value.len() as u64 != h.len
                    || rec.key.as_slice() != key
                    || rec.seq != expected_seq
                {
                    return Err(Error::Corruption);
                }
                Ok(rec.value)
            },
        );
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

    pub(super) fn rotate_memtable_locked(&mut self) -> Result<()> {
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
}

impl DB {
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
}
