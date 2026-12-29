use super::*;
use crate::keys::{encode_key, Kind};

fn test_dir(name: &str) -> std::path::PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "furnacedb-kv-{}-{}-{}",
        name,
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn manifest_encode_decode_and_persist() {
    let mut v = Version::new();
    let k1 = encode_key(b"a", 5, Kind::SET);
    let k2 = encode_key(b"z", 9, Kind::SET);
    v.add_file(0, FileMeta::new(7, 1234, &k1, &k2, 5, 9))
        .unwrap();
    let buf = v.encode(42, 99);
    let d = decode_version(&buf).unwrap();
    assert_eq!(d.next_file, 42);
    assert_eq!(d.last_seq, 99);
    assert_eq!(d.version.num_files(), 1);
    assert_eq!(d.version.levels[0][0].file_num, 7);
    assert_eq!(d.format, FormatMajorVersion::FlushableIngest);

    // L1+ sorted insert & remove
    let mut v1 = Version::new();
    let k3 = encode_key(b"m", 1, Kind::SET);
    v1.add_file(1, FileMeta::new(2, 10, &k3, &k3, 1, 1))
        .unwrap();
    v1.add_file(1, FileMeta::new(1, 10, &k1, &k1, 1, 1))
        .unwrap();
    v1.add_file(1, FileMeta::new(3, 10, &k2, &k2, 1, 1))
        .unwrap();
    assert_eq!(v1.levels[1][0].file_num, 1);
    assert_eq!(v1.levels[1][1].file_num, 2);
    assert_eq!(v1.levels[1][2].file_num, 3);
    assert!(v1.remove_file(1, 2));
    assert_eq!(v1.levels[1].len(), 2);
    assert!(!v1.remove_file(1, 2));

    let dir = test_dir("manifest");
    v.persist(&dir, 10, 20).unwrap();
    let loaded = load_version(&dir).unwrap().unwrap();
    assert_eq!(loaded.next_file, 10);
    assert_eq!(loaded.last_seq, 20);
    assert_eq!(loaded.version, v);
    assert_eq!(
        std::fs::read_to_string(dir.join("CURRENT")).unwrap(),
        "MANIFEST\n"
    );
    // corrupt CRC rejected
    let mut bad = buf.clone();
    let last = bad.len() - 1;
    bad[last] ^= 0xff;
    assert!(decode_version(&bad).is_err());
    // missing manifest => Ok(None)
    let missing = dir.join("missing");
    assert!(load_version(&missing).unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn zig_vector_manifest() {
    let path = format!(
        "{}/../../testdata/zigvec/manifest.bin",
        env!("CARGO_MANIFEST_DIR")
    );
    let want = std::fs::read(&path).unwrap();
    let mut v = Version::new();
    v.add_file(
        0,
        FileMeta::new(
            7,
            1234,
            &encode_key(b"a", 5, Kind::SET),
            &encode_key(b"z", 9, Kind::SET),
            5,
            9,
        ),
    )
    .unwrap();
    let got = v.encode_with_format(42, 99, FormatMajorVersion::FlushableIngest);
    assert_eq!(got, want, "manifest mismatch");
    let d = decode_version(&want).unwrap();
    assert_eq!(d.next_file, 42);
    assert_eq!(d.last_seq, 99);
    assert_eq!(d.version.levels[0][0].file_num, 7);
}

#[test]
fn manifest_hostile_inputs() {
    assert!(decode_version(&[]).is_err());
    assert!(decode_version(&[0u8; 28]).is_err());
    let mut v = Version::new();
    let k = encode_key(b"a", 1, Kind::SET);
    v.add_file(0, FileMeta::new(1, 1, &k, &k, 1, 1)).unwrap();
    let buf = v.encode(2, 3);
    for cut in 0..buf.len() {
        assert!(decode_version(&buf[..cut]).is_err(), "cut={cut}");
    }
    // Trailing bytes after CRC/record rejected.
    let mut extra = buf.clone();
    extra.extend_from_slice(b"x");
    assert!(decode_version(&extra).is_err());
    // encode_into CRC covers only the appended snapshot.
    let mut prefixed = b"prefix".to_vec();
    v.encode_into(&mut prefixed, 2, 3, FormatMajorVersion::FlushableIngest);
    assert_eq!(decode_version(&prefixed[6..]).unwrap().next_file, 2);
    // CURRENT points to MANIFEST; missing manifest with CURRENT is corrupt.
    let dir = test_dir("manifest-current");
    std::fs::write(dir.join("CURRENT"), b"MANIFEST\n").unwrap();
    assert_eq!(load_version(&dir), Err(Error::Corruption));
    std::fs::write(dir.join("CURRENT"), b"OTHER\n").unwrap();
    assert_eq!(load_version(&dir), Err(Error::Corruption));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn format_version_names_and_numbers() {
    assert_eq!(FormatMajorVersion::MostCompatible.as_u64(), 1);
    assert_eq!(FormatMajorVersion::Versioned.as_u64(), 3);
    assert_eq!(FormatMajorVersion::SetWithDelete.as_u64(), 4);
    assert_eq!(FormatMajorVersion::RangeKeys.as_u64(), 8);
    assert_eq!(FormatMajorVersion::ValueBlocks.as_u64(), 12);
    assert_eq!(FormatMajorVersion::FlushableIngest.as_u64(), 13);
    assert_eq!(FormatMajorVersion::VirtualSStables.as_u64(), 16);
    assert_eq!(FormatMajorVersion::ColumnarBlocks.as_u64(), 19);
    assert_eq!(
        FormatMajorVersion::ValueBlocks.name(),
        "FormatSSTableValueBlocks"
    );
    assert_eq!(
        FormatMajorVersion::from_u64(13),
        FormatMajorVersion::FlushableIngest
    );
    assert_eq!(
        FormatMajorVersion::from_u64(999),
        FormatMajorVersion::Unknown(999)
    );
    assert_eq!(FormatMajorVersion::Unknown(999).name(), "Unknown");
    assert_eq!(FormatMajorVersion::Unknown(999).as_u64(), 999);
}

#[test]
fn overlaps_semantics() {
    let a0 = encode_key(b"a", 1, Kind::SET);
    let a5 = encode_key(b"c", 1, Kind::SET);
    let b0 = encode_key(b"b", 1, Kind::SET);
    let b5 = encode_key(b"d", 1, Kind::SET);
    assert!(overlaps_user(&a0, &a5, &b0, &b5));
    let c0 = encode_key(b"x", 1, Kind::SET);
    let c5 = encode_key(b"z", 1, Kind::SET);
    assert!(!overlaps_user(&a0, &a5, &c0, &c5));
    assert!(overlaps_user(b"bad", &a5, &b0, &b5));
}
