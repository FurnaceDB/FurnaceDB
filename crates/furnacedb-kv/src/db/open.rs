//! Database construction and durable metadata persistence: manifest
//! loading/writing and WAL replay into the active memtable.

use std::fs;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};

use crate::batch::Batch;
use crate::errors::{Error, Result};
use crate::filecache::FileCache;
use crate::keys::SequenceNum;
use crate::keyspan::{RangeDelStore, RangeKeyStore};
use crate::manifest::{load_version, Version};
use crate::memtable::MemTable;
use crate::options::{Metrics, Options};
use crate::util::BlockCache;
use crate::wal::{read_file_records, WalWriter};

use super::helpers::{
    fsync_path, io_error, join_path, verify_table_if_paranoid, wal_path, write_file,
};
use super::txn::TxnTracker;
use super::{DbInner, DB};

struct ReplaySpan {
    start: Vec<u8>,
    end: Vec<u8>,
    seq: SequenceNum,
}

impl DbInner {
    pub(super) fn check_open(&self) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        Ok(())
    }

    pub(super) fn check_writable(&self) -> Result<()> {
        self.check_open()?;
        if self.opts.read_only {
            return Err(Error::ReadOnly);
        }
        Ok(())
    }

    pub(super) fn wal_dir(&self) -> String {
        match self.opts.wal_dir.as_deref() {
            Some(s) if !s.is_empty() => s.to_string(),
            _ => self.dirname.clone(),
        }
    }

    pub(super) fn alloc_file_num(&mut self) -> u64 {
        let n = self.next_file;
        self.next_file = self.next_file.wrapping_add(1);
        n
    }

    pub(super) fn persist_manifest_locked(&mut self) -> Result<()> {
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

    pub(super) fn verify_manifest_locked(&self) -> Result<()> {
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

    pub(super) fn paranoid_verify_table_locked(&self, file_num: u64) -> Result<()> {
        verify_table_if_paranoid(&self.opts, &self.dirname, file_num)
    }
}

impl DB {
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
            closed: false,
            dirty: false,
            keyspans_dirty: false,
            metrics: Metrics::default(),
            txns: TxnTracker::new(),
            replayed_wals: Vec::new(),
            replay_mem_log: 0,
            pending_events: Vec::new(),
            property_factories: Vec::new(),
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
        let mut replayed_keyspans = false;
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
                if !b.range_dels.is_empty() || !b.range_keys.is_empty() {
                    replayed_keyspans = true;
                }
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
        inner.keyspans_dirty = replayed_keyspans;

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
            lock_cv: Arc::new(Condvar::new()),
        })
    }
}
