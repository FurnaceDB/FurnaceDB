use super::*;
use crate::errors::Error;
use crate::util::decode_uvarint;

#[test]
fn zstd_roundtrip_and_empty() {
    let payloads: Vec<Vec<u8>> = vec![
        vec![],
        b"a".to_vec(),
        b"hello world, hello world".to_vec(),
        b"compressible".repeat(100),
        (0..3000usize).map(|i| (i * 31 + 7) as u8).collect(),
    ];
    for p in payloads {
        let enc = zstd_encode(&p).unwrap();
        let dec = zstd_decode(&enc).unwrap();
        assert_eq!(dec, p);
    }
    // Empty input encodes to just varint(0); decode ignores trailing data.
    assert_eq!(zstd_encode(&[]).unwrap(), vec![0]);
    assert_eq!(zstd_decode(&[0]).unwrap(), Vec::<u8>::new());
}

#[test]
fn zstd_level_zero_clamps_to_one() {
    let data = b"compressible".repeat(100);
    let a = zstd_encode_level(&data, 0).unwrap();
    let b = zstd_encode_level(&data, 1).unwrap();
    assert_eq!(a, b);
}

#[test]
fn zstd_decode_rejects_output_beyond_declared_length() {
    let payload = vec![b'a'; 2 << 20];
    let comp = zstd_encode(&payload).unwrap();
    let (n, vlen) = decode_uvarint(&comp).unwrap();
    assert_eq!(n as usize, payload.len());
    let mut evil = Vec::with_capacity(1 + comp.len() - vlen);
    evil.push(1);
    evil.extend_from_slice(&comp[vlen..]);
    assert_eq!(zstd_decode(&evil), Err(Error::Corruption));
}

#[test]
fn zstd_rejects_truncated_and_overflow_prefixes() {
    assert_eq!(zstd_decode(&[]), Err(Error::Corruption));
    assert_eq!(zstd_decode(&[0x80]), Err(Error::Corruption));
    assert_eq!(
        zstd_decode(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 1]),
        Err(Error::Corruption)
    );
    assert_eq!(zstd_decode(&[1]), Err(Error::Corruption));
    assert_eq!(
        zstd_decode(&[0xFF, 0xFF, 0xFF, 0xFF, 0x04]),
        Err(Error::Corruption)
    );
}
