//! Durable hinted-handoff stash, generation-scoped handback and operator
//! discard.
//!
//! Hints live under [`HINT_PREFIX`] in the local KV store, keyed by
//! destination node id (u64 little-endian) followed by the user key. The
//! encoded value is `epoch u64LE || tombstone u8 || value bytes`; a nil value
//! records a delete. Handback applies only hints matching the expected
//! generation and deletes exactly the applied ones in one batch.
//!
//! 对应 Zig: src/replication/hints.zig
//! 对应 Go: replication/hints.go

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::repl_core::{is_reserved_key, store_ops_lock, NodeId};

/// Reserved hint prefix: control-space keys are never user data, never
/// migrated and never user-visible.
pub const HINT_PREFIX: &[u8] = b"\x00__ring__/hint/";

/// Default per-destination stash bound.
pub const DEFAULT_MAX_HINTS_PER_DEST: usize = 1024;

const ENCODED_HINT_OVERHEAD: usize = 8 + 1; // epoch u64LE + tombstone u8

pub(crate) fn hint_key(dest: NodeId, key: &[u8]) -> Vec<u8> {
    let mut out = hint_dest_prefix(dest);
    out.extend_from_slice(key);
    out
}

pub(crate) fn hint_dest_prefix(dest: NodeId) -> Vec<u8> {
    let mut out = Vec::with_capacity(HINT_PREFIX.len() + 8);
    out.extend_from_slice(HINT_PREFIX);
    out.extend_from_slice(&dest.to_le_bytes());
    out
}

fn encode_hint(epoch: u64, value: Option<&[u8]>) -> Vec<u8> {
    let body_len = value.map_or(0, |v| v.len());
    let tombstone: u8 = if value.is_none() { 1 } else { 0 };
    let mut out = Vec::with_capacity(ENCODED_HINT_OVERHEAD + body_len);
    out.extend_from_slice(&epoch.to_le_bytes());
    out.push(tombstone);
    if let Some(body) = value {
        out.extend_from_slice(body);
    }
    out
}

fn decode_hint(buf: &[u8]) -> Result<(u64, bool, &[u8])> {
    if buf.len() < ENCODED_HINT_OVERHEAD {
        return Err(Error::Corruption);
    }
    let mut epoch_bytes = [0u8; 8];
    epoch_bytes.copy_from_slice(&buf[..8]);
    let epoch = u64::from_le_bytes(epoch_bytes);
    if epoch == 0 {
        return Err(Error::Corruption);
    }
    let tombstone = buf[8];
    if tombstone != 0 && tombstone != 1 {
        return Err(Error::Corruption);
    }
    if tombstone == 1 && buf.len() != ENCODED_HINT_OVERHEAD {
        return Err(Error::Corruption);
    }
    Ok((epoch, tombstone == 1, &buf[ENCODED_HINT_OVERHEAD..]))
}

/// Stashes one hint for `dest`: the value written to a fallback replica while
/// `dest` was down (`None` records a delete, `Some(&[])` records a present
/// empty value). It overwrites an earlier hint for the same key at the same or
/// an older generation, but refuses to let a delayed older-epoch hint replace a
/// newer one.
///
/// Reserved keys, zero dest/epoch, a zero `max_per_dest`, older epochs than an
/// existing hint, corrupt existing hints, and full stashes fail loudly.
pub fn stash_hint(
    stash: &dyn kv::KvStore,
    key: &[u8],
    value: Option<&[u8]>,
    dest: NodeId,
    epoch: u64,
    max_per_dest: usize,
) -> Result<()> {
    if dest == 0 {
        return Err(Error::BadNode);
    }
    if epoch == 0 {
        return Err(Error::BadEpoch);
    }
    if is_reserved_key(key) {
        return Err(Error::ReservedKey);
    }
    if max_per_dest == 0 {
        return Err(Error::BadLimit);
    }
    let _guard = store_ops_lock();
    let prefix = hint_dest_prefix(dest);
    let existing = stash.scan(&prefix)?;
    let matching = existing.iter().find(|entry| {
        entry.key.len() == prefix.len() + key.len() && entry.key.get(prefix.len()..) == Some(key)
    });
    if let Some(entry) = matching {
        let (existing_epoch, _, _) = decode_hint(&entry.value)?;
        if epoch < existing_epoch {
            return Err(Error::StaleEpoch);
        }
    } else if existing.len() >= max_per_dest {
        return Err(Error::HintsFull);
    }
    let key_bytes = hint_key(dest, key);
    let value_bytes = encode_hint(epoch, value);
    stash.apply(&[kv::Write {
        key: key_bytes,
        value: Some(value_bytes),
    }])?;
    Ok(())
}

/// Number of stashed hints for `dest`.
pub fn hint_count(stash: &dyn kv::KvStore, dest: NodeId) -> Result<usize> {
    if dest == 0 {
        return Err(Error::BadNode);
    }
    let _guard = store_ops_lock();
    let prefix = hint_dest_prefix(dest);
    Ok(stash.scan(&prefix)?.len())
}

/// Counts applied and stale hints during one handback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HandbackStats {
    /// Hints applied to the destination and removed from the stash.
    pub applied: usize,
    /// Hints skipped because their generation did not match.
    pub stale: usize,
}

/// Replays up to `limit` hints for a recovered `dest` onto `dest_store`, then
/// deletes exactly the applied ones. Only hints matching `expected_epoch`
/// apply; others remain stashed and count as stale.
///
/// `limit` counts hints examined (stale hints consume the limit). Corrupt
/// hint payloads fail closed with [`Error::Corruption`].
pub fn handback_hints(
    dest_store: &dyn kv::KvStore,
    stash: &dyn kv::KvStore,
    dest: NodeId,
    expected_epoch: u64,
    limit: usize,
) -> Result<HandbackStats> {
    if dest == 0 {
        return Err(Error::BadNode);
    }
    if expected_epoch == 0 {
        return Err(Error::BadEpoch);
    }
    if limit == 0 {
        return Err(Error::BadLimit);
    }
    let _guard = store_ops_lock();
    let prefix = hint_dest_prefix(dest);
    let all = stash.scan(&prefix)?;
    let mut stats = HandbackStats::default();
    let mut dest_writes: Vec<kv::Write> = Vec::new();
    let mut applied_keys: Vec<Vec<u8>> = Vec::new();
    let n = limit.min(all.len());
    // Decode and validate the entire selected prefix before touching either
    // store, then apply destination changes atomically.
    for entry in &all[..n] {
        let Some(user_key) = entry.key.strip_prefix(prefix.as_slice()) else {
            return Err(Error::Corruption);
        };
        if is_reserved_key(user_key) {
            return Err(Error::ReservedKey);
        }
        let (epoch, tombstone, value) = decode_hint(&entry.value)?;
        if epoch != expected_epoch {
            stats.stale += 1;
            continue;
        }
        dest_writes.push(kv::Write {
            key: user_key.to_vec(),
            value: if tombstone {
                None
            } else {
                Some(value.to_vec())
            },
        });
        applied_keys.push(entry.key.clone());
        stats.applied += 1;
    }
    if !dest_writes.is_empty() {
        dest_store.apply(&dest_writes)?;
    }
    if !applied_keys.is_empty() {
        let writes: Vec<kv::Write> = applied_keys
            .into_iter()
            .map(|key| kv::Write { key, value: None })
            .collect();
        stash.apply(&writes)?;
    }
    Ok(stats)
}

/// Explicit operator escape hatch: drops every hint for `dest` and returns
/// how many were dropped.
pub fn discard_hints(stash: &dyn kv::KvStore, dest: NodeId) -> Result<usize> {
    if dest == 0 {
        return Err(Error::BadNode);
    }
    let _guard = store_ops_lock();
    let prefix = hint_dest_prefix(dest);
    let all = stash.scan(&prefix)?;
    let count = all.len();
    if all.is_empty() {
        return Ok(0);
    }
    let writes: Vec<kv::Write> = all
        .into_iter()
        .map(|entry| kv::Write {
            key: entry.key,
            value: None,
        })
        .collect();
    stash.apply(&writes)?;
    Ok(count)
}
