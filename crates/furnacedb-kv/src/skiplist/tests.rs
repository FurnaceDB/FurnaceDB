use super::*;
use crate::keys::{encode_key, Kind};

#[test]
fn skiplist_put_get_order_and_overhead() {
    let mut s = SkipList::new();
    s.put(&encode_key(b"foo", 1, Kind::SET), b"v1");
    s.put(&encode_key(b"foo", 2, Kind::SET), b"v2");
    s.put(&encode_key(b"bar", 1, Kind::SET), b"bar-v");
    assert_eq!(s.len, 3);
    assert!(s.approx_size >= 3 * SKIP_NODE_OVERHEAD);
    let hit = s.get(b"foo", MAX_SEQUENCE_NUM).unwrap();
    assert_eq!(hit.value, b"v2");
    let hit = s.get(b"foo", 1).unwrap();
    assert_eq!(hit.value, b"v1");
    let mut it = s.iterator();
    let mut prev: Option<Vec<u8>> = None;
    let mut n = 0;
    while it.valid() {
        if let Some(p) = &prev {
            assert!(!compare_encoded(p, it.key()).is_gt());
        }
        prev = Some(it.key().to_vec());
        n += 1;
        it.next();
    }
    assert_eq!(n, 3);
    // Replacement of same encoded key updates only value bytes.
    let before = s.approx_size;
    s.put(&encode_key(b"foo", 1, Kind::SET), b"longer-value");
    assert!(s.approx_size > before);
    assert_eq!(s.len, 3);
}
