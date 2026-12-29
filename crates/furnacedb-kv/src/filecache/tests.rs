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
