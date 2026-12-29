use super::*;

fn m(v: &[&str]) -> Vec<Vec<u8>> {
    v.iter().map(|s| s.as_bytes().to_vec()).collect()
}

#[test]
fn default_and_semicolon_mergers() {
    assert_eq!(
        assemble_default(Some(b"base"), &m(&["m2", "m1"])).unwrap(),
        Some(b"base,m1,m2".to_vec())
    );
    assert_eq!(
        assemble_default(Some(b""), &m(&["m1"])).unwrap(),
        Some(b",m1".to_vec())
    );
    assert_eq!(
        assemble_default(None, &m(&["m2", "m1"])).unwrap(),
        Some(b"m1,m2".to_vec())
    );
    assert_eq!(assemble_default(None, &[]).unwrap(), None);
    assert_eq!(
        assemble_default(Some(b"x"), &[]).unwrap(),
        Some(b"x".to_vec())
    );
    // Only the join separators are semicolons; embedded commas survive.
    assert_eq!(
        resolve_merger("test.SemicolonAppend")
            .assemble(Some(b"a,b"), &m(&["c,d"]))
            .unwrap(),
        Some(b"a,b;c,d".to_vec())
    );
    assert_eq!(resolve_merger("nope").name, "furnace.DefaultAppend");
    assert!(try_resolve_merger("nope").is_none());
}
