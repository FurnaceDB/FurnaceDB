use super::*;
use std::sync::Arc;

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

#[test]
fn metrics_snapshot_pairs_is_exhaustive_sorted_and_classified() {
    let snap = Metrics::default().snapshot_pairs();
    assert!(snap.len() >= 30);
    assert!(snap.windows(2).all(|w| w[0].name < w[1].name));
    assert!(snap.iter().all(|s| s.value == 0));
    for name in [
        "memtable_hits",
        "sst_reads",
        "flushes",
        "compactions",
        "keys_read",
    ] {
        let s = snap.iter().find(|s| s.name == name).unwrap();
        assert_eq!(s.kind, MetricKind::Counter, "{name}");
    }
    for name in [
        "live_sst_files",
        "live_memtable_bytes",
        "pinned_snapshots",
        "active_locks",
        "lock_waiters",
    ] {
        let s = snap.iter().find(|s| s.name == name).unwrap();
        assert_eq!(s.kind, MetricKind::Gauge, "{name}");
    }
    let m = Metrics {
        memtable_hits: 7,
        live_sst_files: 3,
        ..Metrics::default()
    };
    let snap = m.snapshot_pairs();
    assert_eq!(
        snap.iter()
            .find(|s| s.name == "memtable_hits")
            .unwrap()
            .value,
        7
    );
    assert_eq!(
        snap.iter()
            .find(|s| s.name == "live_sst_files")
            .unwrap()
            .value,
        3
    );
}
