//! Database configuration, write options, metrics and stats types.
//!
//! 对应 Zig: `src/kv/options.zig`；对应 Go: `kv/options.go`。

use std::sync::Arc;

use crate::backend::MemtableBackend;
use crate::comparer::{resolve_comparer, try_resolve_comparer, Comparer};
use crate::compression::Compression;
use crate::errors::{Error, Result};
use crate::events::EventListener;
use crate::keys::SequenceNum;
use crate::manifest::FormatMajorVersion;
use crate::merger::{resolve_merger, try_resolve_merger, Merger};

/// Per-write durability options.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteOptions {
    /// `true` means fsync the WAL before returning.
    pub sync: bool,
}

impl Default for WriteOptions {
    fn default() -> Self {
        WriteOptions { sync: true }
    }
}

/// Default synchronous write options.
pub const DEFAULT_WRITE_OPTIONS: WriteOptions = WriteOptions { sync: true };

/// Half-open excise span `[start, end)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExciseSpan {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
}

/// Compaction strategy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum CompactionStyle {
    #[default]
    Leveled,
    Universal,
    Fifo,
}

/// Memtable projection of [`Options`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemtableOptions {
    pub backend: MemtableBackend,
    pub size_bytes: usize,
}

/// Compaction projection of [`Options`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionOptions {
    pub style: CompactionStyle,
    pub l0_compaction_threshold: usize,
    pub l0_stop_writes_threshold: usize,
    pub target_file_size: usize,
    pub subcompaction_concurrency: usize,
    pub fifo_max_files: usize,
    pub fifo_max_bytes: u64,
}

/// Blob projection of [`Options`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobOptions {
    pub threshold_bytes: usize,
    pub compression: Compression,
}

/// WAL projection of [`Options`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WalOptions {
    pub disabled: bool,
    pub dir: Option<String>,
}

/// Cache projection of [`Options`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct CacheOptions {
    pub block_cache_capacity: usize,
    pub file_cache_capacity: usize,
}

/// Database configuration (Pebble `Options` analogue).
#[derive(Clone)]
pub struct Options {
    pub memtable_size_bytes: usize,
    pub block_size: usize,
    pub l0_compaction_threshold: usize,
    pub l0_stop_writes_threshold: usize,
    pub target_file_size: usize,
    pub create_if_missing: bool,
    pub error_if_exists: bool,
    pub paranoid_checks: bool,
    pub block_cache_capacity: usize,
    pub file_cache_capacity: usize,
    pub format_major_version: FormatMajorVersion,
    pub comparer_name: String,
    pub merger_name: String,
    pub compression: Compression,
    pub listener: EventListener,
    pub compaction_style: CompactionStyle,
    pub memtable_backend: MemtableBackend,
    pub fifo_max_files: usize,
    pub fifo_max_bytes: u64,
    pub disable_wal: bool,
    pub wal_dir: Option<String>,
    pub read_only: bool,
    pub subcompaction_concurrency: usize,
    pub blob_threshold_bytes: usize,
    pub blob_compression: Compression,
    pub zstd_level: i32,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            memtable_size_bytes: 4 * 1024 * 1024,
            block_size: 4096,
            l0_compaction_threshold: 4,
            l0_stop_writes_threshold: 12,
            target_file_size: 2 * 1024 * 1024,
            create_if_missing: true,
            error_if_exists: false,
            paranoid_checks: true,
            block_cache_capacity: 8 * 1024 * 1024,
            file_cache_capacity: 32,
            format_major_version: FormatMajorVersion::FlushableIngest,
            comparer_name: "leveldb.BytewiseComparator".to_string(),
            merger_name: "furnace.DefaultAppend".to_string(),
            compression: Compression::None,
            listener: EventListener::default(),
            compaction_style: CompactionStyle::Leveled,
            memtable_backend: MemtableBackend::SkipList,
            fifo_max_files: 8,
            fifo_max_bytes: 64 * 1024 * 1024,
            disable_wal: false,
            wal_dir: None,
            read_only: false,
            subcompaction_concurrency: 1,
            blob_threshold_bytes: 0,
            blob_compression: Compression::None,
            zstd_level: 3,
        }
    }
}

impl Options {
    /// Production defaults (mirrors Go `DefaultOptions()`).
    pub fn new() -> Self {
        Options::default()
    }

    /// Fast deterministic test configuration (mirrors Go `TestOptions()`).
    pub fn for_tests() -> Self {
        Options {
            memtable_size_bytes: 32 * 1024,
            block_size: 1024,
            l0_compaction_threshold: 4,
            target_file_size: 16 * 1024,
            ..Options::default()
        }
    }

    /// Resolve the configured comparer (fail-open to default).
    pub fn comparer(&self) -> Comparer {
        resolve_comparer(&self.comparer_name)
    }

    /// Resolve the configured merger (fail-open to default).
    pub fn merger(&self) -> Merger {
        resolve_merger(&self.merger_name)
    }

    /// Memtable projection.
    pub fn memtable_options(&self) -> MemtableOptions {
        MemtableOptions {
            backend: self.memtable_backend,
            size_bytes: self.memtable_size_bytes,
        }
    }

    /// Compaction projection.
    pub fn compaction_options(&self) -> CompactionOptions {
        CompactionOptions {
            style: self.compaction_style,
            l0_compaction_threshold: self.l0_compaction_threshold,
            l0_stop_writes_threshold: self.l0_stop_writes_threshold,
            target_file_size: self.target_file_size,
            subcompaction_concurrency: self.subcompaction_concurrency,
            fifo_max_files: self.fifo_max_files,
            fifo_max_bytes: self.fifo_max_bytes,
        }
    }

    /// Blob projection.
    pub fn blob_options(&self) -> BlobOptions {
        BlobOptions {
            threshold_bytes: self.blob_threshold_bytes,
            compression: self.blob_compression,
        }
    }

    /// WAL projection.
    pub fn wal_options(&self) -> WalOptions {
        WalOptions {
            disabled: self.disable_wal,
            dir: self.wal_dir.clone(),
        }
    }

    /// Cache projection.
    pub fn cache_options(&self) -> CacheOptions {
        CacheOptions {
            block_cache_capacity: self.block_cache_capacity,
            file_cache_capacity: self.file_cache_capacity,
        }
    }

    /// Fail-loud configuration validation.
    pub fn validate(&self) -> Result<()> {
        if try_resolve_merger(&self.merger_name).is_none() {
            return Err(Error::UnknownMerger);
        }
        if try_resolve_comparer(&self.comparer_name).is_none() {
            return Err(Error::UnknownComparer);
        }
        if !self.compression.is_supported() {
            return Err(Error::UnsupportedCompression);
        }
        if !self.blob_compression.is_supported() {
            return Err(Error::UnsupportedCompression);
        }
        if self.memtable_size_bytes == 0
            || self.block_size == 0
            || self.target_file_size == 0
            || self.subcompaction_concurrency == 0
            || self.l0_compaction_threshold == 0
            || self.l0_stop_writes_threshold == 0
            || self.l0_compaction_threshold > self.l0_stop_writes_threshold
            || self.fifo_max_files == 0
            || self.fifo_max_bytes == 0
        {
            return Err(Error::InvalidOptions);
        }
        Ok(())
    }
}

/// Cumulative metrics counters; gauges are filled live by `DB::get_metrics`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Metrics {
    pub memtable_hits: u64,
    pub memtable_misses: u64,
    pub sst_reads: u64,
    pub file_cache_hits: u64,
    pub file_cache_misses: u64,
    pub block_cache_hits: u64,
    pub block_cache_misses: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub wal_bytes: u64,
    pub live_sst_files: u64,
    pub live_memtable_bytes: u64,
    pub keys_written: u64,
    pub keys_read: u64,
    pub ingests: u64,
    pub excises: u64,
    pub range_dels: u64,
    pub range_keys: u64,
    pub log_data_bytes: u64,
    pub write_conflicts: u64,
    pub pinned_snapshots: u64,
    pub vec_index_scans: u64,
    pub vec_candidates: u64,
    pub lock_waits: u64,
    pub lock_timeouts: u64,
    pub lock_deadlocks: u64,
    pub lock_upgrades: u64,
    pub lock_conflict_rejects: u64,
    pub active_locks: u64,
    pub lock_waiters: u64,
}

/// Pinned read timestamp; releases automatically on drop if a hook was
/// attached, or explicitly via `DB::release_snapshot`.
pub struct Snapshot {
    pub seq: SequenceNum,
    closed: bool,
    release_hook: Option<Arc<dyn Fn(SequenceNum) + Send + Sync>>,
}

impl Snapshot {
    /// Create a snapshot without a release hook (caller manages release).
    pub fn new(seq: SequenceNum) -> Self {
        Snapshot {
            seq,
            closed: false,
            release_hook: None,
        }
    }

    /// Create a snapshot whose hook runs on drop / early release.
    pub fn with_release(seq: SequenceNum, hook: Arc<dyn Fn(SequenceNum) + Send + Sync>) -> Self {
        Snapshot {
            seq,
            closed: false,
            release_hook: Some(hook),
        }
    }

    /// Sequence number pinned by this snapshot.
    pub fn seq(&self) -> SequenceNum {
        self.seq
    }

    /// Whether the release hook has already run.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Release early (idempotent): marks closed and invokes the hook once.
    pub fn release_early(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Some(hook) = self.release_hook.take() {
            hook(self.seq);
        }
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        if !self.closed {
            self.closed = true;
            if let Some(hook) = self.release_hook.take() {
                hook(self.seq);
            }
        }
    }
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("seq", &self.seq)
            .field("closed", &self.closed)
            .finish()
    }
}

/// Per-table summary returned by `DB::sstables`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SstableInfo {
    pub file_num: u64,
    pub level: usize,
    pub size_bytes: u64,
    pub num_entries: usize,
    pub smallest_user: Vec<u8>,
    pub largest_user: Vec<u8>,
}

/// Result counters for `DB::check_levels`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckLevelsStats {
    pub levels_checked: usize,
    pub files_checked: usize,
    pub entries_checked: usize,
}

/// Result counters for `DB::ingest_with_stats`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IngestStats {
    pub files: usize,
    pub bytes: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_test_options() {
        let o = Options::default();
        assert_eq!(o.memtable_size_bytes, 4 * 1024 * 1024);
        assert_eq!(o.block_size, 4096);
        assert_eq!(o.l0_compaction_threshold, 4);
        assert_eq!(o.l0_stop_writes_threshold, 12);
        assert_eq!(o.target_file_size, 2 * 1024 * 1024);
        assert!(o.create_if_missing);
        assert!(!o.error_if_exists);
        assert!(o.paranoid_checks);
        assert_eq!(o.block_cache_capacity, 8 * 1024 * 1024);
        assert_eq!(o.file_cache_capacity, 32);
        assert_eq!(o.format_major_version, FormatMajorVersion::FlushableIngest);
        assert_eq!(o.comparer().name, "leveldb.BytewiseComparator");
        assert_eq!(o.merger().name, "furnace.DefaultAppend");
        assert_eq!(o.subcompaction_concurrency, 1);
        assert_eq!(o.zstd_level, 3);
        o.validate().unwrap();

        let t = Options::for_tests();
        assert_eq!(t.memtable_size_bytes, 32 * 1024);
        assert_eq!(t.block_size, 1024);
        assert_eq!(t.target_file_size, 16 * 1024);
        assert_eq!(t.l0_compaction_threshold, 4);
        assert_eq!(t.comparer_name, o.comparer_name);
    }

    #[test]
    fn validate_rejects_bad_config() {
        let o = Options {
            merger_name: "nope".into(),
            ..Options::default()
        };
        assert_eq!(o.validate(), Err(Error::UnknownMerger));
        let o = Options {
            comparer_name: "nope".into(),
            ..Options::default()
        };
        assert_eq!(o.validate(), Err(Error::UnknownComparer));
        let o = Options {
            block_size: 0,
            ..Options::default()
        };
        assert_eq!(o.validate(), Err(Error::InvalidOptions));
        let o = Options {
            subcompaction_concurrency: 0,
            ..Options::default()
        };
        assert_eq!(o.validate(), Err(Error::InvalidOptions));
        let o = Options {
            memtable_size_bytes: 0,
            ..Options::default()
        };
        assert_eq!(o.validate(), Err(Error::InvalidOptions));
        let o = Options {
            target_file_size: 0,
            ..Options::default()
        };
        assert_eq!(o.validate(), Err(Error::InvalidOptions));
        for o in [
            Options {
                l0_compaction_threshold: 0,
                ..Options::default()
            },
            Options {
                l0_compaction_threshold: 12,
                l0_stop_writes_threshold: 4,
                ..Options::default()
            },
            Options {
                fifo_max_files: 0,
                ..Options::default()
            },
            Options {
                fifo_max_bytes: 0,
                ..Options::default()
            },
        ] {
            assert_eq!(o.validate(), Err(Error::InvalidOptions));
        }
    }

    #[test]
    fn projections_and_write_options() {
        let o = Options::for_tests();
        let m = o.memtable_options();
        assert_eq!(m.size_bytes, 32 * 1024);
        assert_eq!(m.backend, MemtableBackend::SkipList);
        let c = o.compaction_options();
        assert_eq!(c.style, CompactionStyle::Leveled);
        assert_eq!(c.fifo_max_files, 8);
        let b = o.blob_options();
        assert_eq!(b.threshold_bytes, 0);
        let w = o.wal_options();
        assert!(!w.disabled);
        assert!(w.dir.is_none());
        let ca = o.cache_options();
        assert_eq!(ca.file_cache_capacity, 32);
        assert!(WriteOptions::default().sync);
        // FormatMajorVersion default is FlushableIngest.
        assert_eq!(
            FormatMajorVersion::default(),
            FormatMajorVersion::FlushableIngest
        );
    }

    #[test]
    fn snapshot_hook_runs_once_on_early_release_and_drop() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let c2 = calls.clone();
        let mut s = Snapshot::with_release(
            7,
            Arc::new(move |seq| {
                assert_eq!(seq, 7);
                c2.fetch_add(1, Ordering::SeqCst);
            }),
        );
        assert_eq!(s.seq(), 7);
        s.release_early();
        s.release_early();
        drop(s);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
