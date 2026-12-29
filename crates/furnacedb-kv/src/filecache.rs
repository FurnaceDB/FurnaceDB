//! Bounded FIFO cache of SST table readers keyed by file number.
//!
//! 对应 Zig: `src/kv/filecache.zig`；对应 Go: `kv/filecache.go`。

use std::collections::HashMap;
use std::sync::Arc;

use crate::table_reader::TableReader;

/// Bounded FIFO cache of [`TableReader`] handles.
#[derive(Clone)]
pub struct FileCache {
    pub capacity: usize,
    pub order: Vec<u64>,
    pub readers: HashMap<u64, Arc<TableReader>>,
    pub hits: u64,
    pub misses: u64,
}

impl Default for FileCache {
    fn default() -> Self {
        FileCache::new(0)
    }
}

impl FileCache {
    /// Create a reader cache; capacity `0` selects the default of 32.
    pub fn new(capacity: usize) -> Self {
        let capacity = if capacity == 0 { 32 } else { capacity };
        FileCache {
            capacity,
            order: Vec::new(),
            readers: HashMap::new(),
            hits: 0,
            misses: 0,
        }
    }

    /// Look up a cached reader by file number.
    pub fn lookup(&mut self, file_num: u64) -> Option<&Arc<TableReader>> {
        if self.readers.contains_key(&file_num) {
            self.hits += 1;
            return self.readers.get(&file_num);
        }
        self.misses += 1;
        None
    }

    /// Insert a reader, evicting the oldest entry when over capacity.
    pub fn insert(&mut self, file_num: u64, reader: Arc<TableReader>) {
        if let std::collections::hash_map::Entry::Occupied(mut e) = self.readers.entry(file_num) {
            e.insert(reader);
            return;
        }
        while self.readers.len() >= self.capacity && !self.order.is_empty() {
            let oldest = self.order.remove(0);
            if self.readers.remove(&oldest).is_none() {
                continue;
            }
        }
        self.readers.insert(file_num, reader);
        self.order.push(file_num);
    }

    /// Remove one cached reader (no-op when absent).
    pub fn evict(&mut self, file_num: u64) {
        self.readers.remove(&file_num);
        if let Some(pos) = self.order.iter().position(|&n| n == file_num) {
            self.order.remove(pos);
        }
    }

    /// Drop every cached reader.
    pub fn clear(&mut self) {
        self.readers.clear();
        self.order.clear();
    }

    /// Number of cached readers.
    pub fn len(&self) -> usize {
        self.readers.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.readers.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{encode_key, Kind};
    use crate::sstable::TableBuilder;

    fn sample_table() -> Vec<u8> {
        let mut b = TableBuilder::new(128);
        b.add(&encode_key(b"a", 1, Kind::SET), b"va").unwrap();
        b.finish().unwrap()
    }

    #[test]
    fn file_cache_fifo() {
        let mut fc = FileCache::new(2);
        let data = sample_table();
        let mk = || Arc::new(crate::table_reader::open_table_reader(data.clone()).unwrap());
        fc.insert(1, mk());
        fc.insert(2, mk());
        assert!(fc.lookup(1).is_some());
        fc.insert(3, mk());
        assert!(fc.lookup(1).is_none());
        assert_eq!(fc.len(), 2);
        fc.evict(2);
        assert!(fc.lookup(2).is_none());
        assert_eq!(fc.hits, 1);
        assert_eq!(fc.misses, 2);
        fc.clear();
        assert!(fc.is_empty());
        assert_eq!(FileCache::new(0).capacity, 32);
        assert_eq!(FileCache::default().capacity, 32);
    }
}
