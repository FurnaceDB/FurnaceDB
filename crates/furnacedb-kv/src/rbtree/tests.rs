use super::*;
use crate::keys::{encode_key, Kind};

#[test]
fn rbtree_fuzz_small_invariants_and_order() {
    let mut tr = RBTree::new();
    let mut model: std::collections::HashMap<Vec<u8>, u8> = std::collections::HashMap::new();
    for i in 0..500u64 {
        let seq = i + 1;
        let k = ((b'a' + (i % 24) as u8) as char).to_string();
        let e = encode_key(k.as_bytes(), seq, Kind::SET);
        let v = ((b'A' + (i % 26) as u8) as char).to_string();
        tr.put(&e, v.as_bytes());
        model.insert(e, v.as_bytes()[0]);
        if i % 32 == 0 {
            tr.check_invariants().unwrap();
        }
    }
    tr.check_invariants().unwrap();
    let mut keys: Vec<Vec<u8>> = model.keys().cloned().collect();
    keys.sort_by(|a, b| compare_encoded(a, b));
    let mut it = tr.iterator();
    let mut idx = 0usize;
    while it.valid() {
        assert_eq!(it.key(), keys[idx].as_slice());
        idx += 1;
        it.next();
    }
    assert_eq!(idx, keys.len());
    assert!(tr.approx_size > 0);
}

#[test]
fn rbtree_get_snapshot_and_shadowed() {
    let mut tr = RBTree::new();
    tr.put(&encode_key(b"foo", 1, Kind::SET), b"v1");
    tr.put(&encode_key(b"foo", 2, Kind::SET), b"v2");
    assert_eq!(tr.get(b"foo", MAX_SEQUENCE_NUM).unwrap().value, b"v2");
    assert_eq!(tr.get(b"foo", 1).unwrap().value, b"v1");
    assert!(!tr.is_shadowed(b"foo", MAX_SEQUENCE_NUM));
    let mut tr2 = RBTree::new();
    tr2.put(&encode_key(b"k", 1, Kind::SET), b"base");
    tr2.put(&encode_key(b"k", 2, Kind::DEL), b"");
    tr2.put(&encode_key(b"k", 3, Kind::MERGE), b"m");
    assert!(tr2.is_shadowed(b"k", MAX_SEQUENCE_NUM));
    let mut it = tr2.iterator();
    it.seek(&encode_key(b"k", 3, Kind::MERGE));
    assert!(it.valid());
}
