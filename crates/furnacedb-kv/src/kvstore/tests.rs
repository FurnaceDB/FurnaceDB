use super::*;

#[test]
fn memstore_roundtrip_and_paging() {
    let m = MemStore::new();
    let s: &dyn KvStore = &m;
    store_put(s, b"b/2", b"v2").unwrap();
    store_put(s, b"a/1", b"v1").unwrap();
    store_put(s, b"b/1", b"v0").unwrap();
    store_put(s, b"b/3", b"v3").unwrap();
    store_put(s, b"other", b"x").unwrap();
    assert_eq!(s.get(b"b/2").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(s.get(b"missing").unwrap(), None);

    let p1 = s.scan_page(b"b/", None, 2).unwrap();
    assert_eq!(p1.len(), 2);
    assert_eq!(p1[0].key, b"b/1");
    assert_eq!(p1[1].key, b"b/2");
    let p2 = s.scan_page(b"b/", Some(&p1[1].key), 2).unwrap();
    assert_eq!(p2.len(), 1);
    assert_eq!(p2[0].key, b"b/3");
    let p3 = s.scan_page(b"b/", Some(&p2[0].key), 2).unwrap();
    assert!(p3.is_empty());
    let p4 = s.scan_page(b"b/", Some(b"a/1"), 10).unwrap();
    assert_eq!(p4.len(), 3);
    assert_eq!(s.scan_page(b"b/", None, 0).unwrap_err(), Error::BadLimit);

    let all = s.scan(&[]).unwrap();
    assert_eq!(all.len(), 5);
    s.apply(&[
        Write::delete(b"b/2"),
        Write::set(b"b/4", b"v4"),
        Write::set(b"empty", b""),
    ])
    .unwrap();
    assert_eq!(s.get(b"b/2").unwrap(), None);
    assert_eq!(s.get(b"b/4").unwrap(), Some(b"v4".to_vec()));
    assert_eq!(s.get(b"empty").unwrap(), Some(Vec::new()));
    store_del(s, b"b/4").unwrap();
    assert_eq!(s.get(b"b/4").unwrap(), None);
}

#[test]
fn memstore_is_shareable() {
    let m = MemStore::new();
    let c = m.clone();
    store_put(&m, b"k", b"v").unwrap();
    assert_eq!(c.get(b"k").unwrap(), Some(b"v".to_vec()));
    let shared = std::thread::spawn(move || {
        let _ = c.scan(b"");
        c.get(b"k").unwrap()
    });
    assert_eq!(shared.join().unwrap(), Some(b"v".to_vec()));
}
