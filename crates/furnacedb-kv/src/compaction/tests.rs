use super::*;
use crate::keys::{encode_key, Kind};

fn mk(kind: Kind, seq: SequenceNum) -> Entry {
    Entry {
        enc: encode_key(b"k", seq, kind),
        val: b"v".to_vec(),
    }
}

#[test]
fn compaction_gc_functions() {
    let entries = vec![mk(Kind::SET, 12), mk(Kind::SET, 8), mk(Kind::SET, 5)];
    let mut kept = Vec::new();
    gc_group_with_snap(&entries, &mut kept, 0, entries.len(), 10).unwrap();
    assert_eq!(kept, vec![0, 1]);

    let entries = vec![mk(Kind::DEL, 9), mk(Kind::SET, 5)];
    let mut kept = Vec::new();
    gc_group_with_snap(&entries, &mut kept, 0, entries.len(), 10).unwrap();
    assert_eq!(kept, vec![0]);

    let entries = vec![mk(Kind::MERGE, 8), mk(Kind::MERGE, 7)];
    let mut kept = Vec::new();
    gc_group_no_snaps(&entries, &mut kept, 0, entries.len()).unwrap();
    assert_eq!(kept, vec![0, 1]);

    // Unknown kinds are non-terminating.
    let entries = vec![mk(Kind(99), 9), mk(Kind::SET, 8), mk(Kind::SET, 7)];
    let mut kept = Vec::new();
    gc_group_no_snaps(&entries, &mut kept, 0, entries.len()).unwrap();
    assert_eq!(kept, vec![0, 1]);
    assert!(gc_group_no_snaps(&entries, &mut Vec::new(), 0, 99).is_err());
}

#[test]
fn build_chunk_files_and_chunk_bounds() {
    let mut owned = Vec::new();
    for i in 0..8u64 {
        owned.push(Entry {
            enc: encode_key(&[b'a' + (i / 2) as u8], 100 - i, Kind::SET),
            val: b"vvvvvv".to_vec(),
        });
    }
    let kept: Vec<usize> = (0..8).collect();
    let opts = BuildOptions {
        block_size: 64,
        compression: Compression::None,
        target_file_size: 16,
        zstd_level: 3,
    };
    let files = build_chunk_files(opts, &owned, &kept).unwrap();
    assert!(files.len() > 1, "expected rolling multiple files");
    for f in &files {
        assert!(!f.bytes.is_empty());
        let (sm, _, _) = decode_internal_parts(&f.smallest).unwrap();
        let (lg, _, _) = decode_internal_parts(&f.largest).unwrap();
        assert!(!compare_user(sm, lg).is_gt());
    }
    let bounds = chunk_bounds(&owned, &kept, 2);
    assert!(bounds.len() >= 2);
    assert_eq!(bounds[0], 0);
    assert_eq!(*bounds.last().unwrap(), kept.len());
    for &p in &bounds[1..bounds.len() - 1] {
        if p == 0 || p >= kept.len() {
            continue;
        }
        let (cu, _, _) = decode_internal_parts(&owned[kept[p]].enc).unwrap();
        let (pu, _, _) = decode_internal_parts(&owned[kept[p - 1]].enc).unwrap();
        assert_ne!(cu, pu, "split inside user group at {p}");
    }
    // Empty kept produces no files.
    assert!(build_chunk_files(opts, &owned, &[]).unwrap().is_empty());
}

#[test]
fn zstd_level_zero_projection_is_raw() {
    let (_, lvl) = (BuildOptions {
        zstd_level: 0,
        ..Default::default()
    })
    .to_builder_options();
    assert_eq!(lvl, 0);
    let data = b"compressible".repeat(100);
    let a = crate::zstd::zstd_encode_level(&data, 0).unwrap();
    let b = crate::zstd::zstd_encode_level(&data, 1).unwrap();
    assert_eq!(a, b);
}

#[test]
fn chunk_bounds_never_duplicates_after_snap() {
    let mut owned = Vec::new();
    for (k, seq) in [("a", 6), ("a", 5), ("a", 4), ("a", 3), ("b", 2), ("c", 1)] {
        owned.push(Entry {
            enc: encode_key(k.as_bytes(), seq, Kind::SET),
            val: vec![1],
        });
    }
    let kept: Vec<usize> = (0..owned.len()).collect();
    let bounds = chunk_bounds(&owned, &kept, 3);
    assert_eq!(bounds, vec![0, 4, 6]);
    for pair in bounds.windows(2) {
        assert!(pair[0] < pair[1], "empty/duplicate chunk: {bounds:?}");
    }
}
