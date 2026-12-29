use super::*;

#[test]
fn batch_encode_decode_and_iter() {
    let mut b = Batch::new_indexed();
    b.set(b"k1", b"v1")
        .delete(b"k2")
        .merge(b"k3", b"m")
        .delete_sized(b"k4", 12345)
        .log_data(b"log-blob")
        .delete_range(b"a", b"m")
        .range_key_set(b"a", b"z", b"@1", b"rv")
        .range_key_unset(b"a", b"z", b"@2")
        .range_key_delete(b"x", b"y");
    b.seq = 100;
    assert_eq!(b.len(), 9);
    assert_eq!(b.point_len(), 4);
    assert!(!b.is_empty());
    let enc = b.encode();
    assert_eq!(enc.len(), b.encoded_len());
    let b2 = Batch::decode(&enc).unwrap();
    assert_eq!(b2.seq, 100);
    assert_eq!(b2.ops.len(), 4);
    assert_eq!(b2.log_datas, vec![b"log-blob".to_vec()]);
    assert_eq!(b2.range_dels.len(), 1);
    assert_eq!(b2.range_keys.len(), 3);
    assert_eq!(b2.ops[3].kind, Kind::DELETE_SIZED);
    assert_eq!(b2.ops[3].extra, 12345);
    assert_eq!(b2.range_keys[0].value, b"rv");

    // hostile inputs
    let bad = [1u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 99];
    assert!(Batch::decode(&bad).is_err());
    assert!(Batch::decode(&enc[..enc.len() / 2]).is_err());
    assert!(Batch::decode(&[]).is_err());
    // Truncated varint in batch count.
    assert!(Batch::decode(&enc[..14]).is_err());

    // Iter own ops: later ops shadow earlier ones.
    let mut ib = Batch::new_indexed();
    ib.set(b"a", b"1")
        .set(b"b", b"2")
        .set(b"a", b"3")
        .delete(b"b");
    let mut it = ib.iter(IterOptions::default()).unwrap();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"a");
    assert_eq!(it.value(), b"3");
    it.next().unwrap();
    assert!(!it.valid());

    let mut plain = Batch::new();
    plain.set(b"a", b"1");
    assert_eq!(
        plain.iter(IterOptions::default()).err(),
        Some(Error::NotIndexed)
    );

    // reset keeps indexed flag? Go Reset does not clear Indexed.
    b.reset();
    assert!(b.is_empty());
    assert_eq!(b.seq, 0);
}

#[test]
fn batch_matches_zig_vector() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testdata/zigvec/batch.bin"
    );
    let want = std::fs::read(fixture).unwrap();
    let mut b = Batch::new();
    b.set(b"k1", b"v1");
    b.delete(b"k2");
    b.merge(b"k3", b"m");
    b.delete_sized(b"k4", 12345);
    b.log_data(b"log-blob");
    b.delete_range(b"a", b"m");
    b.range_key_set(b"a", b"z", b"@1", b"rv");
    b.range_key_unset(b"a", b"z", b"@2");
    b.range_key_delete(b"x", b"y");
    b.seq = 100;
    let got = b.encode();
    assert_eq!(got, want, "batch encoding mismatch");
    let decoded = Batch::decode(&want).unwrap();
    assert_eq!(decoded.ops.len(), 4);
    assert_eq!(decoded.range_keys.len(), 3);
}

#[test]
fn batch_hostile_u32_counts_fail_fast() {
    let mut data = Vec::new();
    data.extend_from_slice(&u32::MAX.to_le_bytes());
    data.extend_from_slice(&0u64.to_le_bytes());
    assert!(Batch::decode(&data).is_err());
    let mut data = Vec::new();
    data.extend_from_slice(&0u32.to_le_bytes());
    data.extend_from_slice(&0u64.to_le_bytes());
    // log count huge with no payload
    data.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0x0f]);
    assert!(Batch::decode(&data).is_err());
    // Valid empty batch re-encode.
    let mut empty = Batch::new();
    empty.seq = 5;
    let enc = empty.encode();
    assert_eq!(Batch::decode(&enc).unwrap().seq, 5);
}
