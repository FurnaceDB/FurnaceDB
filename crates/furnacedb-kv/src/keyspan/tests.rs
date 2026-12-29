use super::*;

#[test]
fn keyspan_stores() {
    let mut ds = RangeDelStore::default();
    ds.add(b"b", b"d", 10).unwrap();
    assert!(ds.covers(b"c", 10));
    assert!(!ds.covers(b"a", 10));
    assert!(!ds.covers(b"d", 10));
    assert!(!ds.covers(b"c", 9));
    assert_eq!(ds.count(), 1);
    // Empty range is ignored.
    ds.add(b"d", b"b", 20).unwrap();
    assert_eq!(ds.count(), 1);

    let mut ks = RangeKeyStore::default();
    ks.range_key_set(b"a", b"z", b"@1", b"v1", 5).unwrap();
    assert_eq!(ks.lookup(b"m", 10).unwrap().value, b"v1");
    assert!(ks.lookup(b"m", 4).is_none());
    assert!(ks.lookup(b"zz", 10).is_none());
    // UNSET suppresses only its own suffix; DEL suppresses all older SETs.
    ks.range_key_set(b"a", b"z", b"@2", b"v2", 6).unwrap();
    ks.range_key_set(b"a", b"z", b"@1", b"v3", 7).unwrap();
    ks.range_key_unset(b"a", b"z", b"@1", 8).unwrap();
    assert_eq!(ks.lookup(b"m", 10).unwrap().suffix, b"@2");
    assert_eq!(ks.lookup(b"m", 8).unwrap().suffix, b"@2");
    assert_eq!(ks.lookup(b"m", 7).unwrap().suffix, b"@1");
    ks.range_key_set(b"a", b"z", b"@3", b"v4", 9).unwrap();
    ks.range_key_delete(b"a", b"z", 10).unwrap();
    assert!(ks.lookup(b"m", 10).is_none());
    assert_eq!(ks.lookup(b"m", 9).unwrap().suffix, b"@3");
    assert_eq!(ks.range_key_delete(b"b", b"a", 1), Err(Error::EmptyRange));
    assert_eq!(
        ks.range_key_unset(b"b", b"b", b"@1", 1),
        Err(Error::EmptyRange)
    );
}
