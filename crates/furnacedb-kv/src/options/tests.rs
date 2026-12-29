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
