//! Handoff collection, verification, deletion and bounded paged migration.
//!
//! Collection filters control-space keys and ownership; every mutating
//! helper validates untrusted `HandoffBatch` inputs before touching storage.

use furnacedb_kv as kv;

use crate::error::{Error, Result};
use crate::repl_core::{is_reserved_key, NodeId};

use super::placement::{partition_for_key, Partition, Ring};
use super::scan::for_each_scanned;

/// Counts keys seen, collected and skipped during a handoff scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HandoffStats {
    /// Keys examined from the underlying store scan.
    pub scanned: usize,
    /// Keys collected for the destination.
    pub collected: usize,
    /// Control-space keys skipped and left in place.
    pub skipped_reserved: usize,
}

/// Owned key set for one handoff destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffBatch {
    /// Collected user key/value entries.
    pub keys: Vec<kv::Kv>,
    /// Scan accounting for the collection.
    pub stats: HandoffStats,
}

fn validate_batch_keys(batch: &HandoffBatch) -> Result<()> {
    if batch.keys.iter().any(|entry| is_reserved_key(&entry.key)) {
        return Err(Error::ReservedKey);
    }
    Ok(())
}

/// Collects keys under `prefix` whose current owner is `new_owner`. Reserved
/// keys are counted in `skipped_reserved` and left in place. Unknown owners
/// fail with [`Error::UnknownOwner`].
pub fn collect_handoff_keys(
    source: &dyn kv::KvStore,
    ring: &Ring,
    new_owner: NodeId,
    prefix: &[u8],
) -> Result<HandoffBatch> {
    if !ring.contains_owner(new_owner) {
        return Err(Error::UnknownOwner);
    }
    let mut out = Vec::new();
    let mut stats = HandoffStats::default();
    for_each_scanned(source, prefix, |entry| {
        stats.scanned += 1;
        if is_reserved_key(&entry.key) {
            stats.skipped_reserved += 1;
            return Ok(());
        }
        if ring.owner_for_key(&entry.key) != new_owner {
            return Ok(());
        }
        out.push(entry);
        stats.collected += 1;
        Ok(())
    })?;
    Ok(HandoffBatch { keys: out, stats })
}

/// Copies a batch to the destination in one atomic backend batch. Rejects
/// reserved control-space keys before writing anything.
pub fn apply_handoff_keys(dest: &dyn kv::KvStore, batch: &HandoffBatch) -> Result<()> {
    validate_batch_keys(batch)?;
    let writes: Vec<kv::Write> = batch
        .keys
        .iter()
        .map(|entry| kv::Write {
            key: entry.key.clone(),
            value: Some(entry.value.clone()),
        })
        .collect();
    dest.apply(&writes)?;
    Ok(())
}

/// Verifies every batched key is present with identical bytes at the
/// destination. First absence fails with [`Error::NotReplicated`]; first
/// mismatch fails with [`Error::Mismatch`].
pub fn verify_handoff_keys(dest: &dyn kv::KvStore, batch: &HandoffBatch) -> Result<()> {
    validate_batch_keys(batch)?;
    for entry in &batch.keys {
        let Some(got) = dest.get(&entry.key)? else {
            return Err(Error::NotReplicated);
        };
        if got.as_slice() != entry.value.as_slice() {
            return Err(Error::Mismatch);
        }
    }
    Ok(())
}

/// Collects one partition's keys under `prefix` (same reserved-key skipping
/// as [`collect_handoff_keys`]). Repair uses this: copy and verify, no
/// delete.
pub fn collect_partition_keys(
    source: &dyn kv::KvStore,
    ring: &Ring,
    partition: Partition,
    prefix: &[u8],
) -> Result<HandoffBatch> {
    if partition >= ring.partitions {
        return Err(Error::BadPartition);
    }
    let mut out = Vec::new();
    let mut stats = HandoffStats::default();
    for_each_scanned(source, prefix, |entry| {
        stats.scanned += 1;
        if is_reserved_key(&entry.key) {
            stats.skipped_reserved += 1;
            return Ok(());
        }
        if partition_for_key(&entry.key, ring.partitions) != partition {
            return Ok(());
        }
        out.push(entry);
        stats.collected += 1;
        Ok(())
    })?;
    Ok(HandoffBatch { keys: out, stats })
}

/// Deletes a verified batch from the source in one atomic backend batch.
/// Rejects reserved control-space keys before deleting anything.
pub fn delete_handoff_keys(source: &dyn kv::KvStore, batch: &HandoffBatch) -> Result<()> {
    validate_batch_keys(batch)?;
    let writes: Vec<kv::Write> = batch
        .keys
        .iter()
        .map(|entry| kv::Write {
            key: entry.key.clone(),
            value: None,
        })
        .collect();
    source.apply(&writes)?;
    Ok(())
}

/// Per-page budget for streaming migration: at most `max_keys` collected
/// keys, and (when `max_bytes > 0`) at most that many key+value bytes.
///
/// `max_keys == 0` is rejected by [`PageLimit::validate`]; `max_bytes == 0`
/// means unlimited. If a single matching key+value pair is larger than
/// `max_bytes`, collection fails with [`Error::BadLimit`] instead of
/// silently exceeding the budget or looping forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PageLimit {
    /// Maximum keys collected per page (must be > 0).
    pub max_keys: usize,
    /// Maximum key+value bytes collected per page; 0 means unlimited.
    pub max_bytes: usize,
}

impl PageLimit {
    /// Rejects a zero key limit. Negative budgets are unrepresentable in
    /// this unsigned representation.
    pub fn validate(&self) -> Result<()> {
        if self.max_keys == 0 {
            return Err(Error::BadLimit);
        }
        Ok(())
    }
}

/// One streaming-migration page: a batch plus the resume cursor.
///
/// `next` is `Some` when more keys may remain; `Some(vec![])` resumes after
/// the empty key, while `None` means the stream is exhausted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PagedBatch {
    /// Keys and stats collected for this page.
    pub batch: HandoffBatch,
    /// Resume cursor; `Some(vec![])` resumes after the empty key, `None`
    /// means the stream is exhausted.
    pub next: Option<Vec<u8>>,
}

/// Collects one page of `new_owner`'s keys under `prefix`, resuming strictly
/// after `start_after` (`None` starts at the beginning). Same ownership/filter
/// rules as [`collect_handoff_keys`] plus [`PageLimit`] caps.
pub fn collect_handoff_keys_paged(
    source: &dyn kv::KvStore,
    ring: &Ring,
    new_owner: NodeId,
    prefix: &[u8],
    start_after: Option<&[u8]>,
    limit: PageLimit,
) -> Result<PagedBatch> {
    if !ring.contains_owner(new_owner) {
        return Err(Error::UnknownOwner);
    }
    limit.validate()?;
    let mut after: Option<Vec<u8>> = start_after.map(|b| b.to_vec());
    let mut out: Vec<kv::Kv> = Vec::new();
    let mut stats = HandoffStats::default();
    let mut total_bytes: usize = 0;
    let mut next: Option<Vec<u8>> = None;
    let scan_limit = limit.max_keys.max(64);

    while out.len() < limit.max_keys && (limit.max_bytes == 0 || total_bytes < limit.max_bytes) {
        let page = source.scan_page(prefix, after.as_deref(), scan_limit)?;
        let Some(page_last) = page.last().map(|entry| entry.key.clone()) else {
            break;
        };
        let mut last_taken: Option<Vec<u8>> = None;
        let mut stopped = false;
        for entry in page {
            stats.scanned += 1;
            if is_reserved_key(&entry.key) {
                stats.skipped_reserved += 1;
                continue;
            }
            if ring.owner_for_key(&entry.key) != new_owner {
                continue;
            }
            if out.len() >= limit.max_keys {
                stopped = true;
                break;
            }
            let entry_bytes = entry.key.len().saturating_add(entry.value.len());
            if limit.max_bytes > 0 && total_bytes.saturating_add(entry_bytes) > limit.max_bytes {
                if out.is_empty() {
                    return Err(Error::BadLimit);
                }
                stopped = true;
                break;
            }
            total_bytes = total_bytes.saturating_add(entry_bytes);
            stats.collected += 1;
            last_taken = Some(entry.key.clone());
            out.push(entry);
            if out.len() >= limit.max_keys
                || (limit.max_bytes > 0 && total_bytes >= limit.max_bytes)
            {
                stopped = true;
                break;
            }
        }
        let cursor = match last_taken {
            Some(key) => key,
            None => page_last,
        };
        if let Some(prev) = after.as_deref() {
            if cursor.as_slice() <= prev {
                return Err(Error::Corruption);
            }
        }
        after = Some(cursor);
        if stopped
            || out.len() >= limit.max_keys
            || (limit.max_bytes > 0 && total_bytes >= limit.max_bytes)
        {
            next = after;
            break;
        }
    }
    Ok(PagedBatch {
        batch: HandoffBatch { keys: out, stats },
        next,
    })
}

/// Totals across a streaming migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MigrateStats {
    /// Pages processed (including a final exhausted page).
    pub pages: usize,
    /// Keys copied, verified and deleted.
    pub keys: usize,
    /// Key+value bytes copied across all collected keys.
    pub bytes: usize,
}

/// Migrates a whole namespace in bounded pages: per page, copy, verify, then
/// delete. Completed pages are verified replicas; a verification failure
/// aborts with the source intact for the failed page. `dest` and `source`
/// must be distinct stores.
pub fn migrate_handoff_paged(
    dest: &dyn kv::KvStore,
    source: &dyn kv::KvStore,
    ring: &Ring,
    new_owner: NodeId,
    prefix: &[u8],
    limit: PageLimit,
) -> Result<MigrateStats> {
    if std::ptr::addr_eq(dest, source) {
        return Err(Error::SameStore);
    }
    let mut stats = MigrateStats::default();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let PagedBatch { batch, next } =
            collect_handoff_keys_paged(source, ring, new_owner, prefix, after.as_deref(), limit)?;
        for entry in &batch.keys {
            stats.bytes += entry.key.len() + entry.value.len();
        }
        stats.keys += batch.keys.len();
        stats.pages += 1;
        apply_handoff_keys(dest, &batch)?;
        verify_handoff_keys(dest, &batch)?;
        delete_handoff_keys(source, &batch)?;
        if let Some(next) = next {
            after = Some(next);
        } else {
            break;
        }
    }
    Ok(stats)
}
