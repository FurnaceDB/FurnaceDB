//! Read-only admin/statistics result types.

use super::Metrics;

/// Metric class exposed by `sql_metrics`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
}

impl MetricKind {
    /// Stable lowercase SQL label.
    pub fn as_str(self) -> &'static str {
        match self {
            MetricKind::Counter => "counter",
            MetricKind::Gauge => "gauge",
        }
    }
}

/// One stable metric sample from [`Metrics::snapshot_pairs`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricSample {
    pub name: &'static str,
    pub value: u64,
    pub kind: MetricKind,
}

/// Metadata-only description of one live SST (manifest + optional sidecar).
///
/// Deliberately contains no decoded table blocks; building a `PartInfo` never
/// opens/decodes the SST file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartInfo {
    pub file_num: u64,
    pub level: usize,
    pub size_bytes: u64,
    pub num_entries: Option<u64>,
    pub num_blocks: Option<u32>,
    pub stats_bytes: Option<u64>,
    pub smallest_user: Option<Vec<u8>>,
    pub largest_user: Option<Vec<u8>>,
    pub smallest_seq: Option<u64>,
    pub largest_seq: Option<u64>,
}

/// Per-level file count and byte total.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LevelInfo {
    pub level: usize,
    pub num_files: u64,
    pub size_bytes: u64,
}

impl Metrics {
    /// Stable, alphabetically sorted view of every metric field.
    ///
    /// Exhaustively destructures `Metrics` so adding a field causes a compile
    /// error until its stable name and kind are listed here.
    pub fn snapshot_pairs(&self) -> Vec<MetricSample> {
        let Metrics {
            memtable_hits,
            memtable_misses,
            sst_reads,
            file_cache_hits,
            file_cache_misses,
            block_cache_hits,
            block_cache_misses,
            flushes,
            compactions,
            wal_bytes,
            live_sst_files,
            live_memtable_bytes,
            keys_written,
            keys_read,
            ingests,
            excises,
            range_dels,
            range_keys,
            log_data_bytes,
            write_conflicts,
            pinned_snapshots,
            vec_index_scans,
            vec_candidates,
            lock_waits,
            lock_timeouts,
            lock_deadlocks,
            lock_upgrades,
            lock_conflict_rejects,
            active_locks,
            lock_waiters,
        } = self;
        let mut out = vec![
            MetricSample {
                name: "memtable_hits",
                value: *memtable_hits,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "memtable_misses",
                value: *memtable_misses,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "sst_reads",
                value: *sst_reads,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "file_cache_hits",
                value: *file_cache_hits,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "file_cache_misses",
                value: *file_cache_misses,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "block_cache_hits",
                value: *block_cache_hits,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "block_cache_misses",
                value: *block_cache_misses,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "flushes",
                value: *flushes,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "compactions",
                value: *compactions,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "wal_bytes",
                value: *wal_bytes,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "live_sst_files",
                value: *live_sst_files,
                kind: MetricKind::Gauge,
            },
            MetricSample {
                name: "live_memtable_bytes",
                value: *live_memtable_bytes,
                kind: MetricKind::Gauge,
            },
            MetricSample {
                name: "keys_written",
                value: *keys_written,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "keys_read",
                value: *keys_read,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "ingests",
                value: *ingests,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "excises",
                value: *excises,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "range_dels",
                value: *range_dels,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "range_keys",
                value: *range_keys,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "log_data_bytes",
                value: *log_data_bytes,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "write_conflicts",
                value: *write_conflicts,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "pinned_snapshots",
                value: *pinned_snapshots,
                kind: MetricKind::Gauge,
            },
            MetricSample {
                name: "vec_index_scans",
                value: *vec_index_scans,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "vec_candidates",
                value: *vec_candidates,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "lock_waits",
                value: *lock_waits,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "lock_timeouts",
                value: *lock_timeouts,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "lock_deadlocks",
                value: *lock_deadlocks,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "lock_upgrades",
                value: *lock_upgrades,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "lock_conflict_rejects",
                value: *lock_conflict_rejects,
                kind: MetricKind::Counter,
            },
            MetricSample {
                name: "active_locks",
                value: *active_locks,
                kind: MetricKind::Gauge,
            },
            MetricSample {
                name: "lock_waiters",
                value: *lock_waiters,
                kind: MetricKind::Gauge,
            },
        ];
        out.sort_by(|a, b| a.name.cmp(b.name));
        out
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
