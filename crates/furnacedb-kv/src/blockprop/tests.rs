use super::*;

#[test]
fn prefix_filter_intersections() {
    let pf = PrefixFilter::new(b"app/");
    let flt = pf.filter();
    assert_eq!(flt.name, "test.PrefixFilter");
    let props = |lo: Option<&[u8]>, hi: Option<&[u8]>| TableProperties {
        smallest_user: lo.map(|b| b.to_vec()),
        largest_user: hi.map(|b| b.to_vec()),
        ..Default::default()
    };
    assert!(flt.intersects(&props(Some(b"app/a"), Some(b"app/z"))));
    assert!(flt.intersects(&props(Some(b"a"), Some(b"app/z"))));
    assert!(flt.intersects(&props(Some(b"a"), Some(b"bzz"))));
    assert!(flt.intersects(&props(Some(b"a"), Some(b"b"))));
    assert!(!flt.intersects(&props(Some(b"zzz"), Some(b"zzzz"))));
    assert!(!flt.intersects(&props(Some(b"ap"), Some(b"aozz"))));
    assert!(flt.intersects(&props(None, None)));
    // Empty prefix overlaps everything.
    let empty = PrefixFilter::default().filter();
    assert!(empty.intersects(&props(Some(b"x"), Some(b"y"))));
}

#[test]
fn collector_callbacks() {
    use std::sync::Mutex;
    let seen = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let s2 = seen.clone();
    let collector = BlockPropertyCollector {
        name: "test".into(),
        on_add: Some(Arc::new(move |k, _v| {
            s2.lock().unwrap().push(k.to_vec());
            Ok(())
        })),
        on_finish: Some(Arc::new(|| Ok(b"blob".to_vec()))),
        on_reset: None,
    };
    assert_eq!(collector.name(), "test");
    collector.add(b"a", b"1").unwrap();
    assert_eq!(collector.finish().unwrap(), b"blob");
    assert_eq!(collector.finish_blob().unwrap(), b"blob");
    assert_eq!(&*seen.lock().unwrap(), &[b"a".to_vec()]);
    collector.reset();
}
