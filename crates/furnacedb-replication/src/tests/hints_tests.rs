//! Port of `replication/hints_test.go` (hints.zig embedded tests and
//! generation/limit/corruption coverage).

use furnacedb_kv::KvStore;

use crate::error::Error;
use crate::hints::{
    discard_hints, handback_hints, hint_count, hint_dest_prefix, hint_key, stash_hint,
    DEFAULT_MAX_HINTS_PER_DEST, HINT_PREFIX,
};
use crate::repl_core::NodeId;
use crate::tests::common::{get, new_memstore, put};

fn raw_hint(epoch: u64, tombstone: bool, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + value.len());
    out.extend_from_slice(&epoch.to_le_bytes());
    out.push(u8::from(tombstone));
    out.extend_from_slice(value);
    out
}

#[test]
fn test_hint_stash_handback_and_stale_generations() {
    let stash = new_memstore();
    let dest = new_memstore();
    stash_hint(
        &stash,
        b"u/a",
        Some(b"va"),
        2,
        5,
        DEFAULT_MAX_HINTS_PER_DEST,
    )
    .unwrap();
    stash_hint(
        &stash,
        b"u/b",
        Some(b"vb"),
        2,
        5,
        DEFAULT_MAX_HINTS_PER_DEST,
    )
    .unwrap();
    stash_hint(&stash, b"u/c", None, 2, 5, DEFAULT_MAX_HINTS_PER_DEST).unwrap();
    assert_eq!(hint_count(&stash, 2).unwrap(), 3);
    // Restash overwrites (last write wins), it does not duplicate.
    stash_hint(
        &stash,
        b"u/a",
        Some(b"va2"),
        2,
        5,
        DEFAULT_MAX_HINTS_PER_DEST,
    )
    .unwrap();
    assert_eq!(hint_count(&stash, 2).unwrap(), 3);
    let hb = handback_hints(&dest, &stash, 2, 5, 100).unwrap();
    assert_eq!((hb.applied, hb.stale), (3, 0));
    assert_eq!(hint_count(&stash, 2).unwrap(), 0);
    assert_eq!(get(&dest, b"u/a"), Some(b"va2".to_vec()));
    assert_eq!(get(&dest, b"u/c"), None);
    // Stale generation: left in place, counted, never applied.
    stash_hint(
        &stash,
        b"u/d",
        Some(b"vd"),
        2,
        5,
        DEFAULT_MAX_HINTS_PER_DEST,
    )
    .unwrap();
    let hb2 = handback_hints(&dest, &stash, 2, 7, 100).unwrap();
    assert_eq!((hb2.applied, hb2.stale), (0, 1));
    assert_eq!(hint_count(&stash, 2).unwrap(), 1);
    assert_eq!(get(&dest, b"u/d"), None);
    // Operator discard clears it loudly (with a count).
    assert_eq!(discard_hints(&stash, 2).unwrap(), 1);
    assert_eq!(hint_count(&stash, 2).unwrap(), 0);
}

#[test]
fn test_hint_stash_rejects_hostile_inputs_and_full_stashes() {
    let stash = new_memstore();
    let dest = new_memstore();
    assert_eq!(
        stash_hint(&stash, b"k", Some(b"v"), 0, 1, 8).unwrap_err(),
        Error::BadNode
    );
    assert_eq!(
        stash_hint(&stash, b"k", Some(b"v"), 2, 0, 8).unwrap_err(),
        Error::BadEpoch
    );
    assert_eq!(
        stash_hint(&stash, b"\x00__raft__/x", Some(b"v"), 2, 1, 8).unwrap_err(),
        Error::ReservedKey
    );
    assert_eq!(
        stash_hint(&stash, b"k", Some(b"v"), 2, 1, 0).unwrap_err(),
        Error::BadLimit
    );
    assert_eq!(
        handback_hints(&dest, &stash, 0, 1, 8).unwrap_err(),
        Error::BadNode
    );
    assert_eq!(
        handback_hints(&dest, &stash, 2, 0, 8).unwrap_err(),
        Error::BadEpoch
    );
    assert_eq!(
        handback_hints(&dest, &stash, 2, 1, 0).unwrap_err(),
        Error::BadLimit
    );
    assert_eq!(discard_hints(&stash, 0).unwrap_err(), Error::BadNode);
    // Full stash: the (cap+1)-th DISTINCT key fails; restashing an existing
    // key still succeeds.
    stash_hint(&stash, b"k1", Some(b"v"), 2, 1, 2).unwrap();
    stash_hint(&stash, b"k2", Some(b"v"), 2, 1, 2).unwrap();
    assert_eq!(
        stash_hint(&stash, b"k3", Some(b"v"), 2, 1, 2).unwrap_err(),
        Error::HintsFull
    );
    stash_hint(&stash, b"k1", Some(b"v2"), 2, 1, 2).unwrap();
    // Fullness is per-destination.
    stash_hint(&stash, b"k3", Some(b"v"), 3, 1, 2).unwrap();
    // Corrupt hint payloads fail closed on handback.
    put(&stash, &hint_key(2, b"k9"), b"short");
    assert_eq!(
        handback_hints(&dest, &stash, 2, 1, 100).unwrap_err(),
        Error::Corruption
    );
}

#[test]
fn test_hint_handback_limit_and_tombstone_and_empty_value() {
    let stash = new_memstore();
    let dest = new_memstore();
    put(&dest, b"u/b", b"old");
    stash_hint(
        &stash,
        b"u/a",
        Some(b"v1"),
        2,
        5,
        DEFAULT_MAX_HINTS_PER_DEST,
    )
    .unwrap();
    stash_hint(&stash, b"u/b", None, 2, 5, DEFAULT_MAX_HINTS_PER_DEST).unwrap();
    stash_hint(
        &stash,
        b"u/c",
        Some(b"v3"),
        2,
        5,
        DEFAULT_MAX_HINTS_PER_DEST,
    )
    .unwrap();
    stash_hint(
        &stash,
        b"u/empty",
        Some(b""),
        2,
        5,
        DEFAULT_MAX_HINTS_PER_DEST,
    )
    .unwrap();
    // Scan order is lexicographic by user key after the destination prefix.
    let hb = handback_hints(&dest, &stash, 2, 5, 2).unwrap();
    assert_eq!((hb.applied, hb.stale), (2, 0));
    assert_eq!(hint_count(&stash, 2).unwrap(), 2);
    assert_eq!(get(&dest, b"u/a"), Some(b"v1".to_vec()));
    assert_eq!(get(&dest, b"u/b"), None);
    let hb2 = handback_hints(&dest, &stash, 2, 5, 100).unwrap();
    assert_eq!((hb2.applied, hb2.stale), (2, 0));
    assert_eq!(get(&dest, b"u/c"), Some(b"v3".to_vec()));
    assert_eq!(get(&dest, b"u/empty"), Some(Vec::new()));
    assert_eq!(hint_count(&stash, 2).unwrap(), 0);
}

#[test]
fn test_hint_handback_stale_consumes_limit() {
    let stash = new_memstore();
    let dest = new_memstore();
    stash_hint(&stash, b"u/a", Some(b"old-gen"), 2, 5, 16).unwrap();
    stash_hint(&stash, b"u/b", Some(b"new-gen"), 2, 7, 16).unwrap();
    // Limit counts hints examined; scan order puts u/a first.
    let hb = handback_hints(&dest, &stash, 2, 7, 1).unwrap();
    assert_eq!((hb.applied, hb.stale), (0, 1));
    assert_eq!(hint_count(&stash, 2).unwrap(), 2);
    assert_eq!(get(&dest, b"u/b"), None);
    let hb2 = handback_hints(&dest, &stash, 2, 7, 16).unwrap();
    assert_eq!((hb2.applied, hb2.stale), (1, 1));
    assert_eq!(hint_count(&stash, 2).unwrap(), 1);
    assert_eq!(get(&dest, b"u/a"), None);
}

#[test]
fn test_hint_decode_corruption_variants() {
    let cases: Vec<Vec<u8>> = vec![
        vec![],
        vec![1, 2, 3, 4, 5, 6, 7, 8],
        vec![0u8; 9],
        vec![1, 0, 0, 0, 0, 0, 0, 0, 2],
        vec![1, 0, 0, 0, 0, 0, 0, 0, 1, 9],
    ];
    for (i, raw) in cases.iter().enumerate() {
        let stash = new_memstore();
        let dest = new_memstore();
        put(&stash, &hint_key(2, b"u/k"), raw);
        assert_eq!(
            handback_hints(&dest, &stash, 2, 1, 10).unwrap_err(),
            Error::Corruption,
            "case {i} raw={raw:?}"
        );
        assert_eq!(
            hint_count(&stash, 2).unwrap(),
            1,
            "case {i}: corrupt hint not left in place"
        );
        assert_eq!(get(&dest, b"u/k"), None, "case {i}: corrupt hint applied");
    }
}

#[test]
fn test_hint_stash_encoding_key_layout() {
    let stash = new_memstore();
    let dest: NodeId = 0x0102030405060708;
    stash_hint(&stash, b"u/k", Some(b"v"), dest, 9, 4).unwrap();
    let all = stash.scan(HINT_PREFIX).unwrap();
    assert_eq!(all.len(), 1);
    let mut want_key = hint_dest_prefix(dest);
    want_key.extend_from_slice(b"u/k");
    assert_eq!(all[0].key, want_key);
    assert_eq!(all[0].value.len(), 9 + 1);
    assert_eq!(all[0].value[8], 0);
    assert_eq!(&all[0].value[9..], b"v");
    // Tombstone encodes as overhead with tag 1.
    stash_hint(&stash, b"u/t", None, dest, 9, 4).unwrap();
    let all = stash.scan(HINT_PREFIX).unwrap();
    assert_eq!(all.len(), 2);
    let prefix = hint_dest_prefix(dest);
    for entry in &all {
        let user_key = &entry.key[prefix.len()..];
        if user_key == b"u/t" {
            assert_eq!(entry.value.len(), 9);
            assert_eq!(entry.value[8], 1);
        }
    }
    assert_eq!(hint_count(&stash, dest).unwrap(), 2);
    assert_eq!(discard_hints(&stash, dest).unwrap(), 2);
    assert_eq!(hint_count(&stash, 2).unwrap(), 0);
}

#[test]
fn test_hint_stash_rejects_older_epoch_and_corrupt_existing_hint() {
    let stash = new_memstore();
    stash_hint(&stash, b"u/k", Some(b"new"), 2, 7, 8).unwrap();
    assert_eq!(
        stash_hint(&stash, b"u/k", Some(b"old"), 2, 5, 8).unwrap_err(),
        Error::StaleEpoch
    );
    let dest = new_memstore();
    let hb = handback_hints(&dest, &stash, 2, 7, 10).unwrap();
    assert_eq!(hb.applied, 1);
    assert_eq!(get(&dest, b"u/k").as_deref(), Some(b"new".as_slice()));

    let stash2 = new_memstore();
    put(&stash2, &hint_key(2, b"u/bad"), b"short");
    assert_eq!(
        stash_hint(&stash2, b"u/bad", Some(b"v"), 2, 1, 8).unwrap_err(),
        Error::Corruption
    );
    assert_eq!(
        get(&stash2, &hint_key(2, b"u/bad")).as_deref(),
        Some(b"short".as_slice())
    );
}

#[test]
fn test_hint_handback_corrupt_later_hint_does_not_apply_prefix() {
    let stash = new_memstore();
    let dest = new_memstore();
    stash_hint(&stash, b"u/a", Some(b"va"), 2, 5, 16).unwrap();
    put(&stash, &hint_key(2, b"u/b"), b"corrupt");
    assert_eq!(
        handback_hints(&dest, &stash, 2, 5, 100).unwrap_err(),
        Error::Corruption
    );
    assert_eq!(
        get(&dest, b"u/a"),
        None,
        "earlier hint applied before error"
    );
    assert_eq!(hint_count(&stash, 2).unwrap(), 2);
}

#[test]
fn test_hint_handback_rejects_reserved_user_key_in_stash() {
    let stash = new_memstore();
    let dest = new_memstore();
    put(
        &stash,
        &hint_key(2, b"\x00__repl__/evil"),
        &raw_hint(5, false, b"x"),
    );
    assert_eq!(
        handback_hints(&dest, &stash, 2, 5, 100).unwrap_err(),
        Error::ReservedKey
    );
    assert_eq!(get(&dest, b"\x00__repl__/evil"), None);
    assert_eq!(hint_count(&stash, 2).unwrap(), 1);
}
