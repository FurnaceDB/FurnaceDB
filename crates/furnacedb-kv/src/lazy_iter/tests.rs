use std::sync::Arc;

use super::*;
use crate::keys::{encode_key, Kind as K, SequenceNum, MAX_SEQUENCE_NUM};
use crate::sstable::TableBuilder;

fn mk_entries(mut items: Vec<OwnedEntry>) -> Vec<OwnedEntry> {
    items.sort_by(|a, b| crate::keys::compare_encoded(&a.enc_key, &b.enc_key));
    items
}

fn entry(user: &str, seq: SequenceNum, kind: K, value: &str) -> OwnedEntry {
    OwnedEntry {
        enc_key: encode_key(user.as_bytes(), seq, kind),
        value: value.as_bytes().to_vec(),
    }
}

fn collect_iter(l: &mut LazyIterator, backward: bool) -> Vec<String> {
    let mut out = Vec::new();
    if backward {
        l.seek_to_last().unwrap();
        while l.valid() {
            out.push(format!(
                "{}={}",
                String::from_utf8_lossy(l.key()),
                String::from_utf8_lossy(l.value())
            ));
            l.prev().unwrap();
        }
    } else {
        l.seek_to_first().unwrap();
        while l.valid() {
            out.push(format!(
                "{}={}",
                String::from_utf8_lossy(l.key()),
                String::from_utf8_lossy(l.value())
            ));
            l.next().unwrap();
        }
    }
    assert!(l.err().is_none(), "iterator err: {:?}", l.err());
    out
}

fn new_test_lazy(opts: LazyIterOptions) -> LazyIterator {
    let mut l = LazyIterator::new(opts, None);
    l.add_owned_entries(mk_entries(vec![
        entry("a", 5, K::SET, "a5"),
        entry("b", 3, K::MERGE, "m3"),
        entry("c", 1, K::SET, "c1"),
        entry("d", 9, K::SET, "d9"),
    ]));
    l.add_owned_entries(mk_entries(vec![
        entry("a", 3, K::SET, "a3"),
        entry("b", 2, K::SET, "b2"),
        entry("c", 4, K::DEL, ""),
        entry("e", 1, K::SET, "e1"),
    ]));
    l
}

#[test]
fn lazy_iterator_forward_backward_and_seek() {
    let mut l = new_test_lazy(LazyIterOptions {
        snapshot: MAX_SEQUENCE_NUM,
        merger: Some(DEFAULT_MERGER),
        ..Default::default()
    });
    let want = ["a=a5", "b=b2,m3", "d=d9", "e=e1"];
    let fwd = collect_iter(&mut l, false);
    assert_eq!(fwd, want);
    let bwd = collect_iter(&mut l, true);
    let want_rev: Vec<String> = want.iter().rev().map(|s| s.to_string()).collect();
    assert_eq!(bwd, want_rev);

    l.seek_ge(b"b").unwrap();
    assert!(l.valid());
    assert_eq!(l.key(), b"b");
    assert_eq!(l.value(), b"b2,m3");
    l.next().unwrap();
    assert_eq!(l.key(), b"d");
    l.prev().unwrap();
    assert_eq!(l.key(), b"b");
    l.prev().unwrap();
    assert_eq!(l.key(), b"a");
    l.prev().unwrap();
    assert!(!l.valid());
    l.seek_lt(b"d").unwrap();
    assert_eq!(l.key(), b"b");
    l.seek_ge(b"zzz").unwrap();
    assert!(!l.valid());
    l.seek_lt(b"a").unwrap();
    assert!(!l.valid());

    l.seek_ge(b"b").unwrap();
    let mut c = l.clone_iter().unwrap();
    assert!(c.valid());
    assert_eq!(c.key(), b"b");
    l.next().unwrap();
    c.next().unwrap();
    assert_eq!(l.key(), b"d");
    assert_eq!(c.key(), b"d");
}

#[test]
fn lazy_iterator_bounds_prefix_filter_set_bounds() {
    let mut l = new_test_lazy(LazyIterOptions {
        snapshot: MAX_SEQUENCE_NUM,
        merger: Some(DEFAULT_MERGER),
        lower: Some(b"b".to_vec()),
        upper: Some(b"e".to_vec()),
        ..Default::default()
    });
    let got = collect_iter(&mut l, false);
    assert_eq!(got, ["b=b2,m3", "d=d9"]);
    l.set_bounds(Some(b"c"), Some(b"e"));
    assert_eq!(collect_iter(&mut l, false), ["d=d9"]);
    l.set_bounds(Some(b"a"), Some(b"z"));
    assert_eq!(collect_iter(&mut l, false), ["d=d9"]);

    let mut lp = new_test_lazy(LazyIterOptions {
        snapshot: MAX_SEQUENCE_NUM,
        merger: Some(DEFAULT_MERGER),
        prefix: Some(b"a".to_vec()),
        ..Default::default()
    });
    assert_eq!(collect_iter(&mut lp, false), ["a=a5"]);

    let mut lf = new_test_lazy(LazyIterOptions {
        snapshot: MAX_SEQUENCE_NUM,
        merger: Some(DEFAULT_MERGER),
        table_filter: Some(Arc::new(|k: &[u8]| k != b"b")),
        ..Default::default()
    });
    let want = ["a=a5", "d=d9", "e=e1"];
    let f = collect_iter(&mut lf, false);
    let b = collect_iter(&mut lf, true);
    assert_eq!(f, want);
    let want_rev: Vec<String> = want.iter().rev().map(|s| s.to_string()).collect();
    assert_eq!(b, want_rev);
}

#[test]
fn lazy_iterator_snapshot_and_empty_value() {
    let mut ls = new_test_lazy(LazyIterOptions {
        snapshot: 2,
        merger: Some(DEFAULT_MERGER),
        ..Default::default()
    });
    assert_eq!(collect_iter(&mut ls, false), ["b=b2", "c=c1", "e=e1"]);

    let mut le = LazyIterator::new(
        LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(DEFAULT_MERGER),
            ..Default::default()
        },
        None,
    );
    le.add_owned_entries(vec![entry("e", 1, K::SET, "")]);
    assert_eq!(collect_iter(&mut le, false), ["e="]);
    le.seek_to_first().unwrap();
    assert!(le.valid());
    assert!(le.value().is_empty());
}

#[test]
fn lazy_iterator_with_table_source() {
    let mut b = TableBuilder::new(64);
    for (u, s, kind, v) in [
        ("a", 5u64, K::SET, "a5"),
        ("b", 4, K::SET, "b4"),
        ("c", 3, K::SET, "c3"),
        ("d", 2, K::SET, "d2"),
    ] {
        b.add(&encode_key(u.as_bytes(), s, kind), v.as_bytes())
            .unwrap();
    }
    let data = b.finish().unwrap();
    let tr = crate::table_reader::open_table_reader(data).unwrap();

    let mut l = LazyIterator::new(
        LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(DEFAULT_MERGER),
            ..Default::default()
        },
        None,
    );
    l.add_table_reader(tr.clone());
    l.add_owned_entries(mk_entries(vec![
        entry("e", 1, K::SET, "e1"),
        entry("b", 6, K::SET, "b6"),
    ]));
    assert_eq!(
        collect_iter(&mut l, false),
        ["a=a5", "b=b6", "c=c3", "d=d2", "e=e1"]
    );

    let mut l2 = LazyIterator::new(
        LazyIterOptions {
            snapshot: 4,
            merger: Some(DEFAULT_MERGER),
            ..Default::default()
        },
        None,
    );
    l2.add_table_reader(tr.clone());
    l2.add_owned_entries(mk_entries(vec![entry("e", 1, K::SET, "e1")]));
    let want = ["b=b4", "c=c3", "d=d2", "e=e1"];
    assert_eq!(collect_iter(&mut l2, false), want);
    let want_rev: Vec<String> = want.iter().rev().map(|s| s.to_string()).collect();
    assert_eq!(collect_iter(&mut l2, true), want_rev);
}

#[test]
fn lazy_iterator_empty_key_prev_and_seek_lt_nil() {
    let new_iter = || {
        let mut l = LazyIterator::new(
            LazyIterOptions {
                snapshot: MAX_SEQUENCE_NUM,
                merger: Some(DEFAULT_MERGER),
                ..Default::default()
            },
            None,
        );
        l.add_owned_entries(vec![
            OwnedEntry {
                enc_key: encode_key(b"", 1, K::SET),
                value: b"empty".to_vec(),
            },
            OwnedEntry {
                enc_key: encode_key(b"a", 1, K::SET),
                value: b"a".to_vec(),
            },
        ]);
        l
    };
    let mut l = new_iter();
    l.seek_to_first().unwrap();
    assert!(l.valid());
    assert!(l.key().is_empty());
    assert_eq!(l.value(), b"empty");
    l.prev().unwrap();
    assert!(!l.valid());
    assert!(l.err().is_none());
    l.seek_lt(&[]).unwrap();
    assert!(!l.valid());
    assert!(l.err().is_none());
    l.seek_to_first().unwrap();
    l.next().unwrap();
    assert!(l.valid());
    assert_eq!(l.key(), b"a");
    l.prev().unwrap();
    assert!(l.valid());
    assert!(l.key().is_empty());
}

#[test]
fn lazy_iterator_surfaces_blob_resolution_errors() {
    // Without a resolver, a blob handle value is corruption.
    let h = crate::blob::BlobHandle {
        file_num: 1,
        offset: 0,
        len: 3,
    };
    let mut l = LazyIterator::new(
        LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(DEFAULT_MERGER),
            ..Default::default()
        },
        None,
    );
    l.add_owned_entries(vec![OwnedEntry {
        enc_key: encode_key(b"bk", 1, K::SET),
        value: h.encode_bytes(),
    }]);
    assert!(l.seek_to_first().is_err());
    assert_eq!(l.err(), Some(&Error::Corruption));
    assert!(!l.valid());
}

#[test]
fn lazy_iterator_honors_merger_none_hiding_key() {
    fn hide_all(base: Option<&[u8]>, merges: &[Vec<u8>]) -> crate::errors::Result<Option<Vec<u8>>> {
        if merges.is_empty() {
            Ok(base.map(|b| b.to_vec()))
        } else {
            Ok(None)
        }
    }
    let mut l = LazyIterator::new(
        LazyIterOptions {
            snapshot: MAX_SEQUENCE_NUM,
            merger: Some(Merger {
                name: "hide",
                assemble: hide_all,
            }),
            ..Default::default()
        },
        None,
    );
    l.add_owned_entries(vec![
        OwnedEntry {
            enc_key: encode_key(b"a", 3, K::MERGE),
            value: b"m".to_vec(),
        },
        OwnedEntry {
            enc_key: encode_key(b"a", 2, K::SET),
            value: b"base".to_vec(),
        },
        OwnedEntry {
            enc_key: encode_key(b"b", 1, K::SET),
            value: b"keep".to_vec(),
        },
    ]);
    l.seek_to_first().unwrap();
    assert!(l.valid());
    assert_eq!(l.key(), b"b");
    assert_eq!(l.value(), b"keep");
    l.next().unwrap();
    assert!(!l.valid());
}

#[test]
fn default_options_see_latest_snapshot() {
    assert_eq!(LazyIterOptions::default().snapshot, MAX_SEQUENCE_NUM);
    let mut l = LazyIterator::new(LazyIterOptions::default(), None);
    l.add_owned_entries(mk_entries(vec![entry("k", 7, K::SET, "v7")]));
    l.seek_to_first().unwrap();
    assert!(l.valid());
    assert_eq!(l.value(), b"v7");
}
