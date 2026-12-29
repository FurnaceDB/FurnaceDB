use super::*;

#[test]
fn snappy_known_literal_vector_and_hostile() {
    let raw = [0x03, 0x08, b'f', b'o', b'o'];
    assert_eq!(snappy_decode(&raw).unwrap(), b"foo");
    assert_eq!(
        snappy_decode(&[0x80, 0x80, 0x80, 0x80, 0x08]),
        Err(Error::TooLarge)
    );
    assert_eq!(snappy_decode(&[0x05, 0x08, b'a']), Err(Error::Corruption));
    assert_eq!(snappy_decode(&[]), Err(Error::Corruption));
}

#[test]
fn zig_vector_snappy_text() {
    const TEXT: &str = "hello world, hello world hello world 1234567890 abcdef abcdef abcdef";
    let path = format!(
        "{}/../../testdata/zigvec/snappy_text.bin",
        env!("CARGO_MANIFEST_DIR")
    );
    let want = std::fs::read(&path).unwrap();
    assert_eq!(
        snappy_encode(TEXT.as_bytes()),
        want,
        "snappy encode mismatch"
    );
    let dec = snappy_decode(&want).unwrap();
    assert_eq!(dec, TEXT.as_bytes());
}

#[test]
fn snappy_roundtrip_various_inputs() {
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
        let enc = snappy_encode(&input);
        let dec = snappy_decode(&enc).unwrap();
        assert_eq!(dec, input);
    }
}
