use super::*;
use crate::keys::{encode_key, Kind, MAX_SEQUENCE_NUM};
use crate::sstable::TableBuilder;

fn mk(items: &[(&str, u64, Kind, &str)]) -> Vec<OwnedEntry> {
    let mut v: Vec<OwnedEntry> = items
        .iter()
        .map(|(k, seq, kind, val)| OwnedEntry {
            enc_key: encode_key(k.as_bytes(), *seq, *kind),
            value: val.as_bytes().to_vec(),
        })
        .collect();
    v.sort_by(|a, b| compare_encoded_strict(&a.enc_key, &b.enc_key).unwrap());
    v
}

#[test]
fn merge_iter_order_advance_and_clone() {
    let mut m = MergeIter::new();
    m.add_owned_entries(mk(&[("a", 5, Kind::SET, "a5"), ("c", 1, Kind::SET, "c1")]));
    m.add_owned_entries(mk(&[("a", 3, Kind::SET, "a3"), ("b", 2, Kind::SET, "b2")]));
    m.seek_to_first().unwrap();
    let mut got = Vec::new();
    while m.valid() {
        got.push((m.key().to_vec(), m.value().to_vec()));
        m.advance().unwrap();
    }
    let wanted = vec![
        (encode_key(b"a", 5, Kind::SET), b"a5".to_vec()),
        (encode_key(b"a", 3, Kind::SET), b"a3".to_vec()),
        (encode_key(b"b", 2, Kind::SET), b"b2".to_vec()),
        (encode_key(b"c", 1, Kind::SET), b"c1".to_vec()),
    ];
    assert_eq!(got, wanted);

    m.seek_ge(&encode_key(b"b", 99, Kind::SET)).unwrap();
    assert_eq!(m.value(), b"b2");
    let mut c = m.try_clone().unwrap();
    assert_eq!(c.value(), b"b2");
    m.advance().unwrap();
    c.advance().unwrap();
    assert_eq!(m.value(), b"c1");
    assert_eq!(c.value(), b"c1");
    m.advance().unwrap();
    assert!(!m.valid());
}

#[test]
fn merge_iter_reverse_max_current_and_table_source() {
    let mut tb = TableBuilder::new(64);
    for (k, seq, val) in [("a", 5u64, "a5"), ("b", 4, "b4"), ("c", 3, "c3")] {
        tb.add(&encode_key(k.as_bytes(), seq, Kind::SET), val.as_bytes())
            .unwrap();
    }
    let data = tb.finish().unwrap();
    let tr = crate::table_reader::open_table_reader(data).unwrap();
    let mut m = MergeIter::new();
    m.add_table_reader(tr.clone());
    m.add_owned_entries(mk(&[("b", 6, Kind::SET, "b6"), ("d", 2, Kind::SET, "d2")]));
    m.seek_all_lt(&encode_key(b"c", MAX_SEQUENCE_NUM, Kind(0xff)))
        .unwrap();
    let idx = m.max_current_index().unwrap().unwrap();
    let user = m.source_user_key(idx).unwrap();
    assert_eq!(user, b"b");
    // Reverse iteration by max_current_index.
    m.seek_all_last().unwrap();
    let mut keys = Vec::new();
    while let Some(i) = m.max_current_index().unwrap() {
        keys.push(m.source_user_key(i).unwrap());
        m.source_prev(i).unwrap();
    }
    // Reverse max discovery returns raw encoded-key maxima; the two
    // versions of user key `b` (owned b@6 and table b@4) both appear.
    assert_eq!(
        keys,
        vec![
            b"d".to_vec(),
            b"c".to_vec(),
            b"b".to_vec(),
            b"b".to_vec(),
            b"a".to_vec()
        ]
    );
    // Cloned table source is independent.
    m.seek_to_first().unwrap();
    let mut c = m.try_clone().unwrap();
    m.advance().unwrap();
    c.advance().unwrap();
    assert_eq!(m.key(), c.key());
}
