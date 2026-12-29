use super::*;

#[test]
fn comparer_resolution_and_order() {
    assert_eq!(
        resolve_comparer("leveldb.BytewiseComparator").name,
        "leveldb.BytewiseComparator"
    );
    assert_eq!(
        resolve_comparer("test.Fixed4Prefix").name,
        "test.Fixed4Prefix"
    );
    assert_eq!(resolve_comparer("bogus").name, "leveldb.BytewiseComparator");
    assert!(try_resolve_comparer("bogus").is_none());
    let c = resolve_comparer("");
    assert!(c.less(b"a", b"b"));
    assert_eq!(c.compare(b"a", b"a"), Ordering::Equal);
    assert_eq!(fixed4_prefix(b"abcdef"), b"abcd");
    assert_eq!(fixed4_prefix(b"ab"), b"ab");
}
