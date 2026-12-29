use crate::errors::Error;

use super::*;

#[test]
fn wyhash_vectors() {
    let cases: &[(u64, &str, u64)] = &[
        (0, "", 0x0409_638e_e2bd_e459),
        (1, "a", 0xa841_2d09_1b5f_e0a9),
        (2, "abc", 0x32dd_92e4_b291_5153),
        (3, "message digest", 0x8619_1240_89a3_a16b),
        (4, "abcdefghijklmnopqrstuvwxyz", 0x7a43_afb6_1d7f_5f40),
        (
            5,
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
            0xff42_329b_90e5_0d58,
        ),
        (
            6,
            "12345678901234567890123456789012345678901234567890123456789012345678901234567890",
            0xc39c_ab13_b115_aad3,
        ),
    ];
    for &(seed, input, want) in cases {
        assert_eq!(
            wyhash_with_seed(seed, input.as_bytes()),
            want,
            "wyhash({seed}, {input:?})"
        );
    }
}

#[test]
fn varint_roundtrip() {
    let vals = [
        0u64,
        1,
        127,
        128,
        255,
        300,
        16384,
        u32::MAX as u64,
        u64::MAX,
    ];
    for v in vals {
        let mut enc = Vec::new();
        append_uvarint(&mut enc, v);
        let (got, n) = decode_uvarint(&enc).unwrap();
        assert_eq!(got, v);
        assert_eq!(n, enc.len());
        assert_eq!(varint_len(v), enc.len());
    }
    assert_eq!(decode_uvarint(&[0x80]), Err(Error::Truncated));
    assert_eq!(
        decode_uvarint(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80]),
        Err(Error::Overflow)
    );
}

#[test]
fn crc32c_known_vector_and_mask() {
    assert_eq!(crc32c(b"123456789", 0), 0xE306_9283);
    let c = crc32c(b"check", 0);
    assert_eq!(unmask_crc(mask_crc(c)), c);
}

#[test]
fn bloom_basic() {
    let mut f = BloomFilter::for_keys(100, 10);
    f.add(b"hello");
    f.add(b"world");
    assert!(f.may_contain(b"hello"));
    assert!(f.may_contain(b"world"));
    assert!(!f.may_contain(b"xyz-not-inserted-qwerty-12345"));
}

#[test]
fn block_cache_basic() {
    let mut c = BlockCache::new(128);
    c.insert(b"k1", b"v1-value");
    assert_eq!(c.lookup(b"k1"), Some(&b"v1-value"[..]));
    assert_eq!(c.lookup(b"missing"), None);
    for i in 0..20 {
        let key = format!("key-{}", (b'a' + i as u8) as char);
        c.insert(key.as_bytes(), b"some-long-value-padding-1234567890");
    }
    c.insert(b"k", b"11111111");
    c.insert(b"k", b"22");
    assert_eq!(c.lookup(b"k"), Some(&b"22"[..]));
    c.remove(b"k");
    assert_eq!(c.lookup(b"k"), None);
}

#[test]
fn block_cache_zero_capacity_stays_bounded() {
    let mut c = BlockCache::new(0);
    c.insert(b"k1", b"v1");
    c.insert(b"k2", b"v2");
    assert_eq!(c.len(), 1);
    assert!(c.lookup(b"k2").is_some());
}

#[test]
fn block_cache_enforces_key_plus_value_capacity() {
    let mut c = BlockCache::new(10);
    // key(3)+value(8) > 10 must not be inserted.
    c.insert(b"key", b"12345678");
    assert!(c.is_empty());
    assert_eq!(c.used_bytes(), 0);
    c.insert(b"key", b"1234"); // 7 bytes fits
    assert_eq!(c.len(), 1);
    assert_eq!(c.used_bytes(), 7);
    // Replacing with an oversized value evicts the entry.
    c.insert(b"key", b"1234567890");
    assert!(c.is_empty());
    assert_eq!(c.used_bytes(), 0);
}

fn ref_bytes(name: &str) -> Vec<u8> {
    let path = format!(
        "{}/../../testdata/zigvec/{}",
        env!("CARGO_MANIFEST_DIR"),
        name
    );
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

#[test]
fn zig_vector_wyhash() {
    let data = ref_bytes("wyhash.bin");
    let inputs = ["", "a", "hello", "world", "furnace-db"];
    assert_eq!(data.len(), inputs.len() * 8);
    for (i, s) in inputs.iter().enumerate() {
        let want = u64::from_le_bytes(data[i * 8..i * 8 + 8].try_into().unwrap());
        assert_eq!(wyhash(s.as_bytes()), want, "wyhash({s:?})");
    }
}

#[test]
fn zig_vector_bloom() {
    let want = ref_bytes("bloom.bin");
    let mut bf = BloomFilter::for_keys(100, 10);
    bf.add(b"hello");
    bf.add(b"world");
    bf.add(b"furnace");
    assert_eq!(bf.bits, want, "bloom bits mismatch");
    for k in ["hello", "world", "furnace"] {
        assert!(bf.may_contain(k.as_bytes()), "false negative {k}");
    }
    assert!(!bf.may_contain(b"absent-key-xyz"));
}

#[test]
fn checked_slice_bounds() {
    let data = [1u8, 2, 3, 4];
    assert_eq!(checked_slice(&data, 1, 2).unwrap(), &[2, 3]);
    assert_eq!(checked_slice(&data, 4, 0).unwrap(), &[] as &[u8]);
    assert_eq!(checked_slice(&data, 5, 0), Err(Error::Corruption));
    assert_eq!(checked_slice(&data, 0, 5), Err(Error::Corruption));
}
