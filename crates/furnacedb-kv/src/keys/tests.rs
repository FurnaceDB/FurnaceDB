use super::*;

#[test]
fn internal_key_order_and_strict_compare() {
    let a = encode_key(b"a", 3, Kind::SET);
    let b = encode_key(b"a", 1, Kind::SET);
    let c = encode_key(b"b", 2, Kind::SET);
    assert_eq!(compare_encoded(&a, &b), Ordering::Less);
    assert_eq!(compare_encoded(&a, &c), Ordering::Less);
    let k = InternalKey::decode(&a).unwrap();
    assert_eq!(k.user_key, b"a");
    assert_eq!(k.seq, 3);
    assert_eq!(k.kind, Kind::SET);
    assert!(compare_encoded_strict(b"short", &b).is_err());
    assert_eq!(compare_encoded(b"short", &b), Ordering::Less);
    assert_eq!(compare_encoded(&b, b"short"), Ordering::Greater);
    // Two malformed keys stay antisymmetric by raw byte order.
    assert_eq!(compare_encoded(b"short", b"tiny"), Ordering::Less);
    assert_eq!(compare_encoded(b"tiny", b"short"), Ordering::Greater);
    assert_eq!(compare_encoded(b"short", b"short"), Ordering::Equal);
}

#[test]
fn trailer_roundtrip_preserves_unknown_kind() {
    let (seq, kind) = unpack_trailer(pack_trailer(42, Kind::from_u8(99)));
    assert_eq!(seq, 42);
    assert_eq!(kind.0, 99);
}
