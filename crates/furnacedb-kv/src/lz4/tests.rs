use super::*;

#[test]
fn lz4_hostile() {
    assert_eq!(
        lz4_decode(&[0x80, 0x80, 0x80, 0x80, 0x08]),
        Err(Error::Corruption)
    );
    assert_eq!(lz4_decode(&[0x05, 0xF0]), Err(Error::Corruption));
    assert_eq!(lz4_decode(&[]), Err(Error::Corruption));
}

#[test]
fn zig_vector_lz4_text() {
    const TEXT: &str = "hello world, hello world hello world 1234567890 abcdef abcdef abcdef";
    let path = format!(
        "{}/../../testdata/zigvec/lz4_text.bin",
        env!("CARGO_MANIFEST_DIR")
    );
    let want = std::fs::read(&path).unwrap();
    assert_eq!(lz4_encode(TEXT.as_bytes()), want, "lz4 encode mismatch");
    let dec = lz4_decode(&want).unwrap();
    assert_eq!(dec, TEXT.as_bytes());
}

#[test]
fn lz4_roundtrip_various_inputs() {
    let inputs: Vec<Vec<u8>> = vec![
        vec![],
        b"a".to_vec(),
        b"hello world, hello world".to_vec(),
        b"abcdefgh".repeat(500),
        b"0123456789abcdef".repeat(800),
        (0..5000usize)
            .map(|i| ((i as u32).wrapping_mul(2246822519) >> 11) as u8)
            .collect(),
    ];
    for input in inputs {
        let enc = lz4_encode(&input);
        let dec = lz4_decode(&enc).unwrap();
        assert_eq!(dec, input);
    }
}
