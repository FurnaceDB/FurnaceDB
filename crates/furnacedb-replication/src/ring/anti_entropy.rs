//! Streaming anti-entropy digests: one bounded pass over a prefix computes
//! every partition's digest instead of rescanning the store per partition.

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::repl_core::is_reserved_key;

use super::placement::{partition_for_key, validate_ring_shape, Partition, Ring};
use super::scan::for_each_scanned;

/// Computes the XOR digest of each partition in one pass over `prefix`.
fn partition_digests(store: &dyn kv::KvStore, ring: &Ring, prefix: &[u8]) -> Result<Vec<u64>> {
    validate_ring_shape(ring)?;
    let mut digests = vec![0u64; ring.partitions as usize];
    for_each_scanned(store, prefix, |entry| {
        if is_reserved_key(&entry.key) {
            return Ok(());
        }
        let p = partition_for_key(&entry.key, ring.partitions) as usize;
        let Some(slot) = digests.get_mut(p) else {
            return Err(Error::RingMismatch);
        };
        *slot ^= kv::wyhash(&entry.key) ^ kv::wyhash(&entry.value);
        Ok(())
    })?;
    Ok(digests)
}

/// XOR of every partition digest over `prefix`.
pub fn ring_fingerprint(store: &dyn kv::KvStore, ring: &Ring, prefix: &[u8]) -> Result<u64> {
    let digests = partition_digests(store, ring, prefix)?;
    Ok(digests.into_iter().fold(0u64, |acc, d| acc ^ d))
}

/// Order-free digest of one partition's live user keys under `prefix`: XOR
/// of per-key `Wyhash(key) ^ Wyhash(value)`. Reserved keys are excluded.
pub fn partition_digest(
    store: &dyn kv::KvStore,
    ring: &Ring,
    partition: Partition,
    prefix: &[u8],
) -> Result<u64> {
    validate_ring_shape(ring)?;
    if partition >= ring.partitions {
        return Err(Error::BadPartition);
    }
    let mut acc = 0u64;
    for_each_scanned(store, prefix, |entry| {
        if is_reserved_key(&entry.key) {
            return Ok(());
        }
        if partition_for_key(&entry.key, ring.partitions) == partition {
            acc ^= kv::wyhash(&entry.key) ^ kv::wyhash(&entry.value);
        }
        Ok(())
    })?;
    Ok(acc)
}

/// Ascending partitions whose digests differ between two stores.
pub fn divergent_partitions(
    a: &dyn kv::KvStore,
    b: &dyn kv::KvStore,
    ring: &Ring,
    prefix: &[u8],
) -> Result<Vec<Partition>> {
    validate_ring_shape(ring)?;
    let da = partition_digests(a, ring, prefix)?;
    let db = partition_digests(b, ring, prefix)?;
    let mut out = Vec::new();
    for (partition, (x, y)) in da.into_iter().zip(db).enumerate() {
        if x != y {
            out.push(partition as Partition);
        }
    }
    Ok(out)
}
