use super::*;
use crate::rbtree::RB_NODE_OVERHEAD;
use crate::skiplist::SKIP_NODE_OVERHEAD;

#[test]
fn memtable_semantics() {
    let mut m = MemTable::new(1, MemtableBackend::SkipList);
    m.set(1, b"a", b"1");
    m.set(2, b"b", b"2");
    m.delete(3, b"a");
    assert_eq!(m.get(b"a", 99), Err(Error::NotFound));
    assert_eq!(m.get(b"a", 2).unwrap(), b"1");
    assert!(m.is_shadowed(b"a", 99));
    assert!(!m.is_shadowed(b"b", 99));
    assert_eq!(m.count(), 3);
    assert_eq!(m.min_seq, 1);
    assert_eq!(m.max_seq, 3);

    let mut m2 = MemTable::new(2, MemtableBackend::RbTree);
    m2.set(1, b"k", b"base");
    m2.merge(2, b"k", b"m1");
    m2.merge(3, b"k", b"m2");
    assert_eq!(m2.get(b"k", 99).unwrap(), b"base,m1,m2");
    m2.rb_tree().unwrap().check_invariants().unwrap();

    let mut m3 = MemTable::new(3, MemtableBackend::SkipList);
    m3.set(1, b"k", b"base");
    m3.delete(2, b"k");
    m3.merge(3, b"k", b"m1");
    assert_eq!(m3.get(b"k", 99), Err(Error::NotFound));
    assert!(m3.is_shadowed(b"k", 99));

    let mut m4 = MemTable::new(4, MemtableBackend::SkipList);
    m4.set(1, b"e", b"");
    let ev = m4.get(b"e", 99).unwrap();
    assert!(ev.is_empty());

    // Entries at MAX_SEQUENCE_NUM with kind > SET must not be skipped by
    // the per-key seek key.
    for backend in [MemtableBackend::SkipList, MemtableBackend::RbTree] {
        let mut m5 = MemTable::new(5, backend);
        m5.put(MAX_SEQUENCE_NUM, Kind::MERGE, b"k", b"m");
        let hit = m5.get_hit(b"k", MAX_SEQUENCE_NUM).unwrap();
        assert_eq!(hit.kind, Kind::MERGE);
        let chain = m5.get_chain(b"k", MAX_SEQUENCE_NUM).unwrap().unwrap();
        assert_eq!(chain.merge_seqs, vec![MAX_SEQUENCE_NUM]);
        let mut m6 = MemTable::new(6, backend);
        m6.put(MAX_SEQUENCE_NUM, Kind::DEL, b"k", b"");
        assert_eq!(m6.get_hit(b"k", MAX_SEQUENCE_NUM).unwrap().kind, Kind::DEL);
        assert!(m6.is_shadowed(b"k", MAX_SEQUENCE_NUM));
    }
}

#[test]
fn memtable_backends_iterate_in_order() {
    for backend in [MemtableBackend::SkipList, MemtableBackend::RbTree] {
        let mut m = MemTable::new(1, backend);
        m.set(1, b"foo", b"v1");
        m.set(2, b"foo", b"v2");
        m.set(1, b"bar", b"bar-v");
        assert_eq!(m.count(), 3);
        let hit = m.get_hit(b"foo", MAX_SEQUENCE_NUM).unwrap();
        assert_eq!(hit.value, b"v2");
        let hit = m.get_hit(b"foo", 1).unwrap();
        assert_eq!(hit.value, b"v1");
        let mut it = m.iterator();
        let mut prev: Option<Vec<u8>> = None;
        let mut n = 0;
        while it.valid() {
            if let Some(p) = &prev {
                assert!(!crate::keys::compare_encoded(p, it.key()).is_gt());
            }
            prev = Some(it.key().to_vec());
            n += 1;
            it.next();
        }
        assert_eq!(n, 3);
    }
}

#[test]
fn memtable_approx_size_includes_node_overhead() {
    for backend in [MemtableBackend::SkipList, MemtableBackend::RbTree] {
        let mut m = MemTable::new(1, backend);
        m.set(1, b"k", b"v");
        let overhead = match backend {
            MemtableBackend::SkipList => SKIP_NODE_OVERHEAD,
            MemtableBackend::RbTree => RB_NODE_OVERHEAD,
        };
        let want = "k".len() + TRAILER_LEN + "v".len() + overhead;
        assert_eq!(m.approx_size(), want);
        if let Some(rb) = m.rb_tree() {
            rb.check_invariants().unwrap();
        }
    }
}

#[test]
fn memtable_apply_batch() {
    let mut m = MemTable::new(1, MemtableBackend::SkipList);
    let mut b = Batch::new();
    b.set(b"a", b"1");
    b.delete(b"b");
    let next = m.apply_batch(&b, 10);
    assert_eq!(next, 12);
    assert_eq!(m.get(b"a", 11).unwrap(), b"1");
    assert_eq!(m.get(b"b", 11), Err(Error::NotFound));
    assert_eq!(m.min_seq, 10);
    assert_eq!(m.max_seq, 11);
}
