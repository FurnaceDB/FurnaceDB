//! Bounded byte cache used for SST/blob images and block cache tests.

use std::collections::HashMap;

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
