use super::*;
use crate::keys::{encode_key, Kind, SequenceNum};

fn build_zig_vector_table(comp: Compression) -> Vec<u8> {
    let mut tb = TableBuilder::with_compression(64, comp);
    let defs: [(&str, SequenceNum, Kind, &str); 7] = [
        ("a", 5, Kind::SET, "a5"),
        ("a", 3, Kind::SET, "a3"),
        ("b", 3, Kind::MERGE, "m3"),
        ("b", 2, Kind::SET, "b2"),
        ("c", 4, Kind::DEL, ""),
        ("c", 1, Kind::SET, "c1"),
        (
            "d",
            9,
            Kind::SET,
            "d9-long-value-for-compression-compressible-compressible",
        ),
    ];
    for (k, seq, kind, v) in defs {
        tb.add(&encode_key(k.as_bytes(), seq, kind), v.as_bytes())
            .unwrap();
    }
    tb.finish().unwrap()
}

#[test]
fn sst_matches_zig_vectors() {
    for (name, comp) in [
        ("sst_none.bin", Compression::None),
        ("sst_snappy.bin", Compression::Snappy),
        ("sst_lz4.bin", Compression::Lz4),
    ] {
        let got = build_zig_vector_table(comp);
        let fixture = format!(
            "{}/../../testdata/zigvec/{}",
            env!("CARGO_MANIFEST_DIR"),
            name
        );
        let want = std::fs::read(&fixture).unwrap();
        assert_eq!(got, want, "{name} mismatch");
    }
}

#[test]
fn hostile_restart_count_and_order() {
    let mut bad = [0u8; 16];
    bad[12..16].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    assert_eq!(decode_block(&bad), Err(Error::Corruption));
    let mut b = TableBuilder::new(64);
    b.add(&encode_key(b"b", 1, Kind::SET), b"1").unwrap();
    assert_eq!(
        b.add(&encode_key(b"a", 1, Kind::SET), b"1"),
        Err(Error::InvalidOrder)
    );
    let _ = b.finish().unwrap();
    assert_eq!(b.finish(), Err(Error::Corruption));
    assert_eq!(
        b.add(&encode_key(b"c", 1, Kind::SET), b"1"),
        Err(Error::Corruption)
    );
    // Short/unknown compression blocks fail cleanly.
    assert_eq!(verify_block(&[]), Err(Error::Corruption));
    let mut raw = vec![0u8; 5];
    raw[0] = 9;
    raw[4] = 9;
    // Fix CRC for ctype 9 so we reach codec validation.
    let mut c = crc32c(&raw[..0], 0);
    c = crc32c(&[9u8], c);
    raw[1..5].copy_from_slice(&mask_crc(c).to_le_bytes());
    assert_eq!(verify_block(&raw), Err(Error::UnsupportedCompression));
}

#[test]
fn failed_add_does_not_poison_builder() {
    let mut b = TableBuilder::new(128);
    b.add(&encode_key(b"b", 1, Kind::SET), b"vb").unwrap();
    assert_eq!(b.add(b"bad", b"v"), Err(Error::Corruption));
    b.add(&encode_key(b"c", 1, Kind::SET), b"vc").unwrap();
    let img = b.finish().unwrap();
    let r = crate::table_reader::open_table_reader(&img).unwrap();
    assert_eq!(r.get(b"b", u64::MAX).unwrap(), b"vb");
    assert_eq!(r.get(b"c", u64::MAX).unwrap(), b"vc");
    assert_eq!(r.get(b"bad", u64::MAX), Err(Error::NotFound));
}

#[test]
fn block_handle_roundtrip() {
    let h = BlockHandle {
        offset: 300,
        size: 4096,
    };
    let enc = h.encode();
    let (got, n) = decode_block_handle(&enc).unwrap();
    assert_eq!(got, h);
    assert_eq!(n, enc.len());
    assert!(decode_block_handle(&[]).is_err());
}
