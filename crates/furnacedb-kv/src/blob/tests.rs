use super::*;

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
fn blob_record_roundtrip_all_codecs() {
    let dir = test_dir("blob");
    for comp in [
        Compression::None,
        Compression::Snappy,
        Compression::Zstd,
        Compression::Lz4,
    ] {
        if !comp.is_supported() {
            continue;
        }
        let val = b"blob-value-".repeat(20);
        let filenum = comp.to_u8() as u64 + 1;
        let off = append_blob_record(&dir, filenum, b"key", 42, &val, comp, 3).unwrap();
        let rec = read_blob_record(&dir, filenum, off).unwrap();
        assert_eq!(rec.key, b"key");
        assert_eq!(rec.seq, 42);
        assert_eq!(rec.value, val);
        // corrupt payload byte -> corruption
        let p = blob_path(&dir, filenum);
        let mut data = std::fs::read(&p).unwrap();
        let n = data.len();
        data[n - 5] ^= 0xff;
        assert!(read_blob_record_from_data(&data, off).is_err());
    }
    let h = BlobHandle {
        file_num: 7,
        offset: 1234,
        len: 56,
    };
    let enc = h.encode_bytes();
    assert_eq!(enc.len(), BLOB_HANDLE_LEN);
    assert_eq!(decode_blob_handle(&enc), Some(h));
    assert_eq!(decode_blob_handle(b"hello"), None);
    // Flip handle magic/CRC.
    let mut bad = enc.clone();
    bad[0] ^= 1;
    assert_eq!(decode_blob_handle(&bad), None);
    let mut bad = enc.clone();
    bad[43] ^= 1;
    assert_eq!(decode_blob_handle(&bad), None);
    assert_eq!(decode_blob_handle_strict(&bad), Err(Error::Corruption));
    assert_eq!(
        decode_blob_handle_strict(&enc[..40]),
        Err(Error::Corruption)
    );
    assert_eq!(decode_blob_handle_strict(b"plain-inline"), Ok(None));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn blob_streaming_read_offsets_and_append_order() {
    let dir = test_dir("blob-stream");
    let off1 = append_blob_record(&dir, 1, b"k1", 11, b"v1", Compression::None, 3).unwrap();
    let second = b"second-value".repeat(10);
    let off2 = append_blob_record(&dir, 1, b"k2", 22, &second, Compression::Snappy, 3).unwrap();
    assert_eq!(off1, 0);
    assert!(off2 > 0);
    let r1 = read_blob_record(&dir, 1, off1).unwrap();
    assert_eq!((r1.key.as_slice(), r1.seq), (&b"k1"[..], 11));
    assert_eq!(r1.value, b"v1");
    let r2 = read_blob_record(&dir, 1, off2).unwrap();
    assert_eq!((r2.key.as_slice(), r2.seq), (&b"k2"[..], 22));
    assert_eq!(r2.value, second);
    // Trailing junk does not affect earlier records.
    let path = blob_path(&dir, 1);
    let mut data = std::fs::read(&path).unwrap();
    let off2_len = data.len() - off2 as usize;
    data.extend_from_slice(b"trailing-garbage");
    std::fs::write(&path, data).unwrap();
    assert_eq!(read_blob_record(&dir, 1, off2).unwrap().value, second);
    assert_eq!(
        read_blob_record(&dir, 1, off2 + off2_len as u64 + 99),
        Err(Error::Corruption)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn blob_hostile_offsets() {
    assert_eq!(read_blob_record_from_data(&[], 0), Err(Error::Corruption));
    let data = [0u8; 1];
    assert_eq!(read_blob_record_from_data(&data, 0), Err(Error::Corruption));
    assert_eq!(read_blob_record_from_data(&data, 1), Err(Error::Corruption));
    assert_eq!(
        read_blob_record_from_data(&data, u64::MAX),
        Err(Error::Corruption)
    );
}
