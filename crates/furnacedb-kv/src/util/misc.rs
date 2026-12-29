//! Small helpers: u64 sort, path join and deterministic/random seeds.

use std::sync::atomic::{AtomicU64, Ordering};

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
