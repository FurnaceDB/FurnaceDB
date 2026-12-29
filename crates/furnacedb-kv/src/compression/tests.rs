use super::*;
use crate::errors::Error;

#[test]
fn all_codecs_roundtrip() {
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
    for c in [
        Compression::None,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ] {
        if !c.is_supported() {
            continue;
        }
        for input in &inputs {
            let enc = compress(c, input).unwrap();
            let dec = decompress(c, &enc).unwrap();
            assert_eq!(&dec, input, "{} roundtrip len={}", c.name(), input.len());
        }
    }
}

#[test]
fn codec_tags_and_names() {
    assert_eq!(Compression::None.to_u8(), 0);
    assert_eq!(Compression::Snappy.to_u8(), 1);
    assert_eq!(Compression::Zstd.to_u8(), 2);
    assert_eq!(Compression::Lz4.to_u8(), 3);
    for c in [
        Compression::None,
        Compression::Snappy,
        Compression::Zstd,
        Compression::Lz4,
    ] {
        assert_eq!(Compression::from_u8(c.to_u8()), c);
        assert!(c.is_supported());
    }
    assert_eq!(Compression::from_u8(200), Compression::None);
    assert_eq!(Compression::None.name(), "NoCompression");
    assert_eq!(Compression::Lz4.name(), "LZ4");
    assert_eq!(decompress(Compression::None, b"x").unwrap(), b"x");
    assert_eq!(compress(Compression::None, b"").unwrap(), Vec::<u8>::new());
    // Unknown tag mapping is only for callers that already validated.
    let _ = Error::UnsupportedCompression;
}
