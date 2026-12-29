//! Shared low-level utilities: varints, CRC32C, Wyhash, Bloom filters,
//! bounded block cache, path helpers and test seeds.
//!
//! 对应 Zig: `src/kv/util.zig`；对应 Go: `kv/util.go`。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::errors::{Error, Result};

/// Read a little-endian `u16` at `off`, returning `None` when out of bounds.
pub fn get_u16_le(data: &[u8], off: usize) -> Option<u16> {
    let end = off.checked_add(2)?;
    let bytes: [u8; 2] = data.get(off..end)?.try_into().ok()?;
    Some(u16::from_le_bytes(bytes))
}

/// Read a little-endian `u32` at `off`, returning `None` when out of bounds.
pub fn get_u32_le(data: &[u8], off: usize) -> Option<u32> {
    let end = off.checked_add(4)?;
    let bytes: [u8; 4] = data.get(off..end)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

/// Read a little-endian `u64` at `off`, returning `None` when out of bounds.
pub fn get_u64_le(data: &[u8], off: usize) -> Option<u64> {
    let end = off.checked_add(8)?;
    let bytes: [u8; 8] = data.get(off..end)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

/// Append an unsigned LEB128 varint to `dst`.
pub fn append_uvarint(dst: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        dst.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

/// Number of bytes needed to encode `v` as an unsigned LEB128 varint.
pub fn varint_len(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

/// Decode an unsigned LEB128 varint from the start of `buf`.
///
/// Fail-closed against hostile input: at most 10 bytes, and the 10th byte may
/// only carry bit 0. Returns `(value, consumed)`.
pub fn decode_uvarint(buf: &[u8]) -> Result<(u64, usize)> {
    let mut x: u64 = 0;
    let mut s: u32 = 0;
    for (i, &b) in buf.iter().enumerate() {
        if i >= 10 {
            return Err(Error::Overflow);
        }
        if b < 0x80 {
            if i == 9 && b > 1 {
                return Err(Error::Overflow);
            }
            x |= u64::from(b) << s;
            return Ok((x, i + 1));
        }
        if i == 9 {
            return Err(Error::Overflow);
        }
        x |= u64::from(b & 0x7f) << s;
        s += 7;
    }
    Err(Error::Truncated)
}

/// Bounds/overflow-checked slice returning `data[pos..pos+length]`.
///
/// `pos` is a byte offset. Returns [`Error::Corruption`] when out of range or
/// when `length` does not fit the remaining bytes.
pub fn checked_slice(data: &[u8], pos: usize, length: u64) -> Result<&[u8]> {
    if pos > data.len() {
        return Err(Error::Corruption);
    }
    let rem = (data.len() - pos) as u64;
    if length > rem {
        return Err(Error::Corruption);
    }
    let end = pos + length as usize;
    Ok(&data[pos..end])
}

const CRC32C_POLY: u32 = 0x82F6_3B78;

const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut j = 0;
        while j < 8 {
            if c & 1 != 0 {
                c = CRC32C_POLY ^ (c >> 1);
            } else {
                c >>= 1;
            }
            j += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

/// CRC32C (Castagnoli), chained from `prev`.
pub fn crc32c(data: &[u8], prev: u32) -> u32 {
    let mut c = !prev;
    for &b in data {
        c = CRC32C_TABLE[((c as u8) ^ b) as usize] ^ (c >> 8);
    }
    !c
}

/// LevelDB-style CRC mask.
pub fn mask_crc(c: u32) -> u32 {
    c.rotate_right(15).wrapping_add(0xa282_ead8)
}

/// Inverse of [`mask_crc`].
pub fn unmask_crc(m: u32) -> u32 {
    let rot = m.wrapping_sub(0xa282_ead8);
    rot.rotate_left(15)
}

const WYHASH_SECRET: [u64; 4] = [
    0xa076_1d64_78bd_642f,
    0xe703_7ed1_a0b4_28db,
    0x8ebc_6af0_9c88_c6e3,
    0x5899_65cc_7537_4cc3,
];

#[inline]
fn wy_mum(a: u64, b: u64) -> (u64, u64) {
    let prod = (a as u128) * (b as u128);
    (prod as u64, (prod >> 64) as u64)
}

#[inline]
fn wy_mix(a: u64, b: u64) -> u64 {
    let (lo, hi) = wy_mum(a, b);
    lo ^ hi
}

#[inline]
fn wy_read8(b: &[u8]) -> u64 {
    u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

#[inline]
fn wy_read4(b: &[u8]) -> u64 {
    u64::from(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

/// Zig `std.hash.Wyhash.hash(seed, input)` compatible 64-bit hash.
pub fn wyhash_with_seed(seed: u64, input: &[u8]) -> u64 {
    let mut st = [0u64; 3];
    st[0] = seed ^ wy_mix(seed ^ WYHASH_SECRET[0], WYHASH_SECRET[1]);
    st[1] = st[0];
    st[2] = st[0];

    let mut a: u64 = 0;
    let mut b: u64 = 0;
    let n = input.len();
    if n <= 16 {
        if n >= 4 {
            let end = n - 4;
            let quarter = (n >> 3) << 2;
            a = (wy_read4(&input[0..]) << 32) | wy_read4(&input[quarter..]);
            b = (wy_read4(&input[end..]) << 32) | wy_read4(&input[end - quarter..]);
        } else if n > 0 {
            a = (u64::from(input[0]) << 16)
                | (u64::from(input[n >> 1]) << 8)
                | u64::from(input[n - 1]);
        }
    } else {
        let mut i = 0usize;
        if n >= 48 {
            while i + 48 < n {
                for k in 0..3 {
                    let ra = wy_read8(&input[i + 16 * k..]);
                    let rb = wy_read8(&input[i + 16 * k + 8..]);
                    st[k] = wy_mix(ra ^ WYHASH_SECRET[k + 1], rb ^ st[k]);
                }
                i += 48;
            }
            st[0] ^= st[1] ^ st[2];
        }
        let leftover = &input[i..];
        let mut j = 0usize;
        while j + 16 < leftover.len() {
            st[0] = wy_mix(
                wy_read8(&leftover[j..]) ^ WYHASH_SECRET[1],
                wy_read8(&leftover[j + 8..]) ^ st[0],
            );
            j += 16;
        }
        a = wy_read8(&input[n - 16..]);
        b = wy_read8(&input[n - 8..]);
    }
    a ^= WYHASH_SECRET[1];
    b ^= st[0];
    let (lo, hi) = wy_mum(a, b);
    wy_mix(lo ^ WYHASH_SECRET[0] ^ (n as u64), hi ^ WYHASH_SECRET[1])
}

/// Unseeded (seed = 0) Wyhash convenience matching the contract signature.
pub fn wyhash(data: &[u8]) -> u64 {
    wyhash_with_seed(0, data)
}

/// Compute optimal probe count `k ≈ bits_per_key * ln2`, clamped to `[1, 30]`.
pub fn bits_per_key_to_probes(bits_per_key: u32) -> u8 {
    let k = (bits_per_key.saturating_mul(69)) / 100;
    if k < 1 {
        1
    } else if k > 30 {
        30
    } else {
        k as u8
    }
}

/// Double-hashed Bloom filter compatible with the Zig/Go reference vectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BloomFilter {
    pub bits: Vec<u8>,
    pub num_probes: u8,
}

impl BloomFilter {
    /// Create a filter sized for `num_keys` at `bits_per_key` (min 10, 64 bits).
    pub fn for_keys(num_keys: usize, bits_per_key: u32) -> Self {
        let mut bpk = bits_per_key as usize;
        if bpk < 1 {
            bpk = 10;
        }
        let mut nbits = num_keys.saturating_mul(bpk);
        if nbits < 64 {
            nbits = 64;
        }
        let nbytes = nbits.div_ceil(8);
        BloomFilter {
            bits: vec![0u8; nbytes],
            num_probes: bits_per_key_to_probes(bpk as u32),
        }
    }

    /// Create a filter with explicit byte length and probe count.
    pub fn with_bytes(nbytes: usize, num_probes: u8) -> Self {
        BloomFilter {
            bits: vec![0u8; nbytes],
            num_probes,
        }
    }

    /// Insert all probe bits for `key`.
    pub fn add(&mut self, key: &[u8]) {
        let nbits = (self.bits.len().saturating_mul(8)) as u32;
        if nbits == 0 {
            return;
        }
        let h64 = wyhash_with_seed(0, key);
        let mut h = (h64 as u32) ^ ((h64 >> 32) as u32);
        let delta = h.rotate_left(15);
        for _ in 0..self.num_probes {
            let bitpos = h % nbits;
            self.bits[(bitpos >> 3) as usize] |= 1 << (bitpos & 7);
            h = h.wrapping_add(delta);
        }
    }

    /// Test membership (no false negatives).
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let nbits = (self.bits.len().saturating_mul(8)) as u32;
        if nbits == 0 {
            return true;
        }
        let h64 = wyhash_with_seed(0, key);
        let mut h = (h64 as u32) ^ ((h64 >> 32) as u32);
        let delta = h.rotate_left(15);
        for _ in 0..self.num_probes {
            let bitpos = h % nbits;
            if (self.bits[(bitpos >> 3) as usize] >> (bitpos & 7)) & 1 == 0 {
                return false;
            }
            h = h.wrapping_add(delta);
        }
        true
    }
}

#[derive(Clone, Debug, Default)]
struct BlockCacheEntry {
    key: Vec<u8>,
    value: Vec<u8>,
}

/// Bounded byte cache with a FIFO-ish clock eviction policy.
///
/// Capacity `0` is valid and keeps at most one latest entry (matching the Go
/// fix `TestBlockCacheZeroCapacityStaysBounded`).
#[derive(Clone, Debug, Default)]
pub struct BlockCache {
    capacity_bytes: usize,
    used_bytes: usize,
    index: HashMap<Vec<u8>, usize>,
    entries: Vec<BlockCacheEntry>,
    clock_hand: usize,
    hits: u64,
    misses: u64,
}

impl BlockCache {
    /// Create a cache bounded by `capacity_bytes`.
    pub fn new(capacity_bytes: usize) -> Self {
        BlockCache {
            capacity_bytes,
            index: HashMap::new(),
            ..BlockCache::default()
        }
    }

    /// Lookup a cached value by key.
    pub fn lookup(&mut self, key: &[u8]) -> Option<&[u8]> {
        if let Some(&idx) = self.index.get(key) {
            self.hits += 1;
            return Some(&self.entries[idx].value);
        }
        self.misses += 1;
        None
    }

    /// Insert or replace an entry, evicting from `clock_hand` on capacity.
    /// Entries larger than `capacity_bytes` (key + value) are not cached when
    /// capacity is positive; an existing oversized replacement is removed.
    pub fn insert(&mut self, key: &[u8], value: &[u8]) {
        let need = key.len().saturating_add(value.len());
        if self.capacity_bytes > 0 && need > self.capacity_bytes {
            self.remove(key);
            return;
        }
        if let Some(&idx) = self.index.get(key) {
            let old_len = self.entries[idx].value.len();
            self.used_bytes -= old_len;
            let e = &mut self.entries[idx];
            e.value = value.to_vec();
            self.used_bytes += e.value.len();
            return;
        }
        while !self.entries.is_empty()
            && self.used_bytes + key.len() + value.len() > self.capacity_bytes
        {
            if self.clock_hand >= self.entries.len() {
                self.clock_hand = 0;
            }
            let idx = self.clock_hand;
            let removed = self.entries.remove(idx);
            self.index.remove(&removed.key);
            self.used_bytes -= removed.key.len() + removed.value.len();
            // Reindex entries that shifted left after removal.
            for v in self.index.values_mut() {
                if *v > idx {
                    *v -= 1;
                }
            }
            if self.entries.is_empty() {
                self.clock_hand = 0;
                break;
            }
            if self.clock_hand >= self.entries.len() {
                self.clock_hand = 0;
            }
        }
        let idx = self.entries.len();
        self.entries.push(BlockCacheEntry {
            key: key.to_vec(),
            value: value.to_vec(),
        });
        self.used_bytes += key.len() + value.len();
        self.index.insert(key.to_vec(), idx);
    }

    /// Remove an entry (no-op when absent).
    pub fn remove(&mut self, key: &[u8]) {
        let Some(idx) = self.index.remove(key) else {
            return;
        };
        let removed = self.entries.remove(idx);
        self.used_bytes -= removed.key.len() + removed.value.len();
        for v in self.index.values_mut() {
            if *v > idx {
                *v -= 1;
            }
        }
        if self.clock_hand > 0 {
            self.clock_hand -= 1;
        }
    }

    /// Number of cache hits.
    pub fn hits(&self) -> u64 {
        self.hits
    }

    /// Number of cache misses.
    pub fn misses(&self) -> u64 {
        self.misses
    }

    /// Bytes currently occupied (keys + values).
    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    /// Number of live entries (used by diagnostics/tests).
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True when the cache has no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// In-place sort of a `u64` slice.
pub fn sort_u64(a: &mut [u64]) {
    a.sort_unstable();
}

/// Join `dir/file` with exactly one `/` between them.
pub fn join_path(dir: &str, file: &str) -> String {
    if dir.is_empty() {
        return file.to_string();
    }
    if !dir.ends_with('/') {
        format!("{dir}/{file}")
    } else {
        format!("{dir}{file}")
    }
}

/// Read `FURNACE_SEED`; returns `0` when unset or unparseable.
pub fn test_seed() -> u64 {
    match std::env::var("FURNACE_SEED") {
        Ok(s) if !s.is_empty() => {
            if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                u64::from_str_radix(hex, 16).unwrap_or(0)
            } else if s.starts_with('0') && s.len() > 1 {
                u64::from_str_radix(&s[1..], 8).unwrap_or(0)
            } else {
                s.parse::<u64>().unwrap_or(0)
            }
        }
        _ => 0,
    }
}

/// Generate a random-ish `u64` seed without external dependencies.
pub fn random_seed() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = t ^ (n.wrapping_mul(0x9e37_79b9_7f4a_7c15)) ^ (std::process::id() as u64);
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    x.wrapping_mul(2685821657736338717)
}

#[cfg(test)]
mod tests {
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
}
