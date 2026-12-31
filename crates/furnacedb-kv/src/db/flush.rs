//! Memtable rotation and flush to L0 SSTables.

use std::fs;

use crate::blob::{append_blob_record, BlobHandle};
use crate::errors::{Error, Result};
use crate::events::FlushInfo;
use crate::keys::{Kind, SequenceNum, MAX_SEQUENCE_NUM};
use crate::manifest::FileMeta;
use crate::sstable::TableBuilder;

use super::helpers::{decode_internal_borrowed, fsync_path, sst_path, wal_path, write_file};
use super::{DbInner, DB};

impl DbInner {
    pub(super) fn flush_locked(&mut self) -> Result<()> {
        let mem_empty = self.mem.as_ref().is_none_or(|m| m.is_empty());
        if !mem_empty {
            self.rotate_memtable_locked()?;
        }
        self.flush_immutables_locked()
    }

    /// Delete WAL files whose records are already represented by flushed
    /// SSTs. Range metadata must reach its own crash-safe sidecar before the
    /// WAL copy disappears, otherwise a crash between flush and close would
    /// lose `RANGEKEYS` records that never enter an SSTable.
    fn remove_flushed_wals_locked(&mut self, log_num: u64) -> Result<()> {
        self.persist_keyspans_if_dirty_locked()?;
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
        Ok(())
    }

    pub(super) fn flush_immutables_locked(&mut self) -> Result<()> {
        while !self.immutables.is_empty() {
            let m = self.immutables.remove(0);
            if m.is_empty() {
                self.remove_flushed_wals_locked(m.log_num)?;
                continue;
            }
            let file_num = self.alloc_file_num();
            let mut builder = TableBuilder::with_level_properties(
                self.opts.block_size,
                self.opts.compression,
                self.opts.zstd_level,
                self.property_factories_snapshot(),
            )?;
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
            let built = builder.finish_with_meta()?;
            let file_bytes = built.bytes;
            let summary = built.summary;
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
            if self.opts.persist_sst_metadata {
                let _ = super::stats::write_summary(
                    &self.dirname,
                    file_num,
                    file_bytes.len() as u64,
                    &summary,
                );
            }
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
            self.remove_flushed_wals_locked(m.log_num)?;
            self.persist_manifest_locked()?;
        }
        self.maybe_auto_compact_locked()
    }

    // -- blob GC / checkpoint ----------------------------------------------
}

impl DB {
    // -- flush / compaction -------------------------------------------------

    /// 冻结活跃 memtable 并把所有 immutable 落成 L0 表。
    pub fn flush(&self) -> Result<()> {
        self.run(|g| {
            g.check_writable()?;
            g.flush_locked()
        })
    }
}
