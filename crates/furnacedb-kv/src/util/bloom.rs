//! Double-hashed Bloom filter.

use crate::util::wyhash_with_seed;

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
