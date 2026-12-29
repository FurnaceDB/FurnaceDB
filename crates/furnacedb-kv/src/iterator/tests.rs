use super::*;
use crate::keys::{encode_key, Kind};

fn hide_all(base: Option<&[u8]>, merges: &[Vec<u8>]) -> crate::errors::Result<Option<Vec<u8>>> {
    if merges.is_empty() {
        Ok(base.map(|b| b.to_vec()))
    } else {
        Ok(None)
    }
}

fn be(user: &str, seq: SequenceNum, kind: Kind, value: &str) -> BorrowedEntry {
    BorrowedEntry {
        enc_key: encode_key(user.as_bytes(), seq, kind),
        value: value.as_bytes().to_vec(),
    }
}

#[test]
fn eager_iterator_default_options_see_latest() {
    let mut it =
        DbIterator::new_eager(vec![be("k", 5, Kind::SET, "v")], IterOptions::default()).unwrap();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"k");
    assert_eq!(it.value(), b"v");
    assert!(it.err().is_none());
    assert_eq!(it.clone_iter().unwrap().key(), b"k");
}

#[test]
fn eager_iterator_merge_tombstone_bounds_prefix_snapshot() {
    let entries = vec![
        be("a", 5, Kind::SET, "a5"),
        be("b", 3, Kind::MERGE, "m3"),
        be("b", 2, Kind::SET, "b2"),
        be("c", 4, Kind::DEL, ""),
        be("c", 1, Kind::SET, "c1"),
        be("m", 3, Kind::MERGE, "m2"),
        be("m", 2, Kind::MERGE, "m1"),
        be("z", 1, Kind::SET, ""),
    ];
    let mut it = DbIterator::new_eager(entries.clone(), IterOptions::default()).unwrap();
    let mut got = Vec::new();
    it.seek_to_first().unwrap();
    while it.valid() {
        got.push((
            String::from_utf8_lossy(it.key()).into_owned(),
            String::from_utf8_lossy(it.value()).into_owned(),
        ));
        it.next().unwrap();
    }
    assert_eq!(
        got,
        vec![
            ("a".into(), "a5".into()),
            ("b".into(), "b2,m3".into()),
            ("m".into(), "m1,m2".into()),
            ("z".into(), "".into()),
        ]
    );
    it.seek_to_last().unwrap();
    assert_eq!(it.key(), b"z");
    assert_eq!(it.value(), b"");
    // Prev from normal first, and empty key behavior.
    it.seek_ge(b"b").unwrap();
    assert_eq!(it.key(), b"b");
    it.prev().unwrap();
    assert_eq!(it.key(), b"a");
    it.prev().unwrap();
    assert!(!it.valid());

    // Snapshot 2: a5 hidden, b2 visible, c1 visible, m1 only, z visible.
    let mut snap = DbIterator::new_eager(
        entries.clone(),
        IterOptions {
            snapshot: Some(2),
            ..Default::default()
        },
    )
    .unwrap();
    snap.seek_to_first().unwrap();
    let mut keys = Vec::new();
    while snap.valid() {
        keys.push((snap.key().to_vec(), snap.value().to_vec()));
        snap.next().unwrap();
    }
    assert_eq!(
        keys,
        vec![
            (b"b".to_vec(), b"b2".to_vec()),
            (b"c".to_vec(), b"c1".to_vec()),
            (b"m".to_vec(), b"m1".to_vec()),
            (b"z".to_vec(), b"".to_vec()),
        ]
    );
    // Explicit snapshot 0 sees nothing.
    let mut zero = DbIterator::new_eager(
        entries.clone(),
        IterOptions {
            snapshot: Some(0),
            ..Default::default()
        },
    )
    .unwrap();
    zero.seek_to_first().unwrap();
    assert!(!zero.valid());

    // Bounds/prefix/table filter.
    let mut bounded = DbIterator::new_eager(
        entries.clone(),
        IterOptions {
            lower: Some(b"b".to_vec()),
            upper: Some(b"m".to_vec()),
            ..Default::default()
        },
    )
    .unwrap();
    bounded.seek_to_first().unwrap();
    assert_eq!(bounded.key(), b"b");
    bounded.next().unwrap();
    assert!(!bounded.valid());

    let mut filtered = DbIterator::new_eager(
        entries.clone(),
        IterOptions {
            prefix: Some(b"m".to_vec()),
            ..Default::default()
        },
    )
    .unwrap();
    filtered.seek_to_first().unwrap();
    assert_eq!(filtered.key(), b"m");
    filtered.next().unwrap();
    assert!(!filtered.valid());

    let mut tf = DbIterator::new_eager(
        entries,
        IterOptions {
            table_filter: Some(Arc::new(|k: &[u8]| k != b"b")),
            ..Default::default()
        },
    )
    .unwrap();
    tf.seek_to_first().unwrap();
    assert_eq!(tf.key(), b"a");
    tf.next().unwrap();
    assert_eq!(tf.key(), b"m");
}

#[test]
fn eager_iterator_empty_key_and_seek_lt_nil() {
    let mut e = DbIterator::new_eager(
        vec![be("", 1, Kind::SET, "empty"), be("a", 1, Kind::SET, "a")],
        IterOptions::default(),
    )
    .unwrap();
    e.seek_lt(&[]).unwrap();
    assert!(!e.valid());
    e.seek_to_first().unwrap();
    assert!(e.valid());
    assert!(e.key().is_empty());
    assert_eq!(e.value(), b"empty");
    e.prev().unwrap();
    assert!(!e.valid());
    e.next().unwrap();
    assert!(!e.valid()); // invalid stays invalid
    e.seek_to_first().unwrap();
    e.next().unwrap();
    assert_eq!(e.key(), b"a");
    e.prev().unwrap();
    assert!(e.key().is_empty());

    // set_bounds invalidates cursor and filters stored items.
    e.set_bounds(Some(b"a"), None);
    assert!(!e.valid());
    e.seek_to_first().unwrap();
    assert_eq!(e.key(), b"a");
}

#[test]
fn eager_iterator_honors_merger_none_hiding_key() {
    let entries = vec![
        be("a", 3, Kind::MERGE, "m"),
        be("a", 2, Kind::SET, "base"),
        be("b", 1, Kind::SET, "keep"),
    ];
    let mut it = DbIterator::new_eager(
        entries,
        IterOptions {
            merger: Some(Merger {
                name: "hide",
                assemble: hide_all,
            }),
            ..Default::default()
        },
    )
    .unwrap();
    it.seek_to_first().unwrap();
    assert!(it.valid());
    assert_eq!(it.key(), b"b");
    assert_eq!(it.value(), b"keep");
    it.next().unwrap();
    assert!(!it.valid());
}
