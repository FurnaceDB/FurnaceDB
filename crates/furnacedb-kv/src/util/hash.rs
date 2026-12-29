//! Wyhash (Zig std.hash.Wyhash compatible).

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
