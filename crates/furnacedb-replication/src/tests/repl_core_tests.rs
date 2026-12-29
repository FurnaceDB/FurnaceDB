//! Port of `replication/repl_core_test.go` (repl_core.zig embedded tests and
//! hostile-payload coverage).

use crate::error::Error;
use crate::repl_core::{
    apply_op, epoch_key, parse_protocol, read_applied, read_epoch, read_local, replay,
    try_parse_protocol, write_epoch, Journal, Op, OpKind, Protocol, APPLIED_PREFIX,
};
use crate::tests::common::{get, new_memstore, put};

#[test]
fn test_journal_append_get_sequencing() {
    let mut j = Journal::new();
    assert_eq!(j.last_seq(), 0);
    assert!(j.get(1).is_none());
    let a = j.append_set(b"k", b"v");
    assert_eq!(a.seq, 1);
    let b = j.append_del(b"k");
    assert_eq!(b.seq, 2);
    assert_eq!(j.last_seq(), 2);
    let got = j.get(1).expect("Get(1) present");
    assert_eq!(got.key, b"k");
    assert_eq!(got.value, b"v");
    assert_eq!(got.kind, OpKind::SET);
    assert!(j.get(3).is_none());
    assert!(j.get(0).is_none());
    assert_eq!(b.kind, OpKind::DEL);
    assert!(b.value.is_empty());
    assert_eq!(b.epoch, 1);
}

#[test]
fn test_journal_owns_copies() {
    let mut j = Journal::new();
    let mut k = b"key".to_vec();
    let mut v = b"value".to_vec();
    let op = j.append_set(&k, &v);
    k[0] = b'X';
    v[0] = b'X';
    assert_eq!(op.key, b"key");
    assert_eq!(op.value, b"value");
}

#[test]
fn test_apply_op_strictly_in_order_with_atomic_applied_index() {
    let store = new_memstore();
    let mut j = Journal::new();
    let a = j.append_set(b"k", b"v1");
    let b = j.append_set(b"k", b"v2");
    // Skipping ahead is rejected, never reordered.
    assert_eq!(apply_op(&store, &b).unwrap_err(), Error::OutOfOrder);
    apply_op(&store, &a).unwrap();
    assert_eq!(read_applied(&store).unwrap(), 1);
    // Re-applying the same op is rejected (no silent double-apply).
    assert_eq!(apply_op(&store, &a).unwrap_err(), Error::OutOfOrder);
    apply_op(&store, &b).unwrap();
    let got = read_local(&store, b"k").unwrap();
    assert_eq!(got.as_deref(), Some(b"v2".as_slice()));
    // Reserved keys (all first-byte-zero control space) are invisible.
    let mut applied = APPLIED_PREFIX.to_vec();
    applied.extend_from_slice(b"applied");
    assert_eq!(read_local(&store, &applied).unwrap(), None);
    put(&store, b"\x00__ring__/hint/x", b"secret");
    assert_eq!(read_local(&store, b"\x00__ring__/hint/x").unwrap(), None);
}

#[test]
fn test_replay_rejects_store_ahead_of_journal() {
    let store = new_memstore();
    let mut j = Journal::new();
    let op = j.append_set(b"k", b"v");
    apply_op(&store, &op).unwrap();
    assert_eq!(
        replay(&store, &Journal::new(), 1).unwrap_err(),
        Error::Corruption
    );
    assert_eq!(replay(&store, &j, 2).unwrap_err(), Error::Corruption);
}

#[test]
fn test_apply_op_empty_value_and_delete() {
    let store = new_memstore();
    let mut j = Journal::new();
    let set_empty = j.append_set(b"e", b"");
    apply_op(&store, &set_empty).unwrap();
    let v = read_local(&store, b"e").unwrap();
    assert_eq!(v, Some(Vec::new()));
    let del = j.append_del(b"e");
    apply_op(&store, &del).unwrap();
    assert_eq!(read_local(&store, b"e").unwrap(), None);
}

#[test]
fn test_replay_converges_fresh_store_to_journal() {
    let store = new_memstore();
    let mut j = Journal::new();
    j.append_set(b"a", b"1");
    j.append_set(b"b", b"2");
    j.append_del(b"a");
    replay(&store, &j, 0).unwrap();
    assert_eq!(read_local(&store, b"a").unwrap(), None);
    assert_eq!(
        read_local(&store, b"b").unwrap().as_deref(),
        Some(b"2".as_slice())
    );
    assert_eq!(read_applied(&store).unwrap(), 3);
    // Replaying the suffix from the real position is a no-op.
    replay(&store, &j, 3).unwrap();
    assert_eq!(read_applied(&store).unwrap(), 3);
}

#[test]
fn test_protocol_parse_fails_open_to_raft() {
    let cases = [
        ("repl.Raft", Protocol::Raft),
        ("repl.ChainReplication", Protocol::Chain),
        ("repl.PrimaryBackup", Protocol::PrimaryBackup),
        ("bogus", Protocol::Raft),
        ("", Protocol::Raft),
    ];
    for (input, want) in cases {
        assert_eq!(parse_protocol(input), want, "ParseProtocol({input:?})");
        assert_eq!(Protocol::parse(input), want, "Protocol.Parse({input:?})");
    }
    assert_eq!(Protocol::Chain.name(), "repl.ChainReplication");
    assert_eq!(Protocol::PrimaryBackup.name(), "repl.PrimaryBackup");
    assert_eq!(Protocol::Raft.name(), "repl.Raft");
}

#[test]
fn test_protocol_try_parse_is_strict() {
    assert_eq!(
        try_parse_protocol("repl.ChainReplication"),
        Some(Protocol::Chain)
    );
    assert_eq!(
        Protocol::try_parse("repl.PrimaryBackup"),
        Some(Protocol::PrimaryBackup)
    );
    assert_eq!(try_parse_protocol("bogus"), None);
    assert_eq!(try_parse_protocol(""), None);
}

#[test]
fn test_stale_generation_ops_are_rejected_never_merged() {
    let store = new_memstore();
    let mut j = Journal::new();
    let a = j.append_set(b"k", b"v1");
    apply_op(&store, &a).unwrap();
    j.bump_epoch(2).unwrap();
    let b = j.append_set(b"k", b"v2");
    apply_op(&store, &b).unwrap();
    // Forged zombie op: right next seq (3), wrong (old) generation.
    let zombie = Op {
        seq: 3,
        kind: OpKind::SET,
        key: b"k".to_vec(),
        value: b"evil".to_vec(),
        epoch: 1,
    };
    assert_eq!(apply_op(&store, &zombie).unwrap_err(), Error::StaleEpoch);
    // No fork: converged value untouched, positions unmoved.
    assert_eq!(
        read_local(&store, b"k").unwrap().as_deref(),
        Some(b"v2".as_slice())
    );
    assert_eq!(read_applied(&store).unwrap(), 2);
    assert_eq!(read_epoch(&store).unwrap(), 2);
}

#[test]
fn test_epoch_generations_only_move_forward() {
    let store = new_memstore();
    let mut j = Journal::new();
    assert_eq!(j.epoch, 1);
    assert_eq!(j.bump_epoch(1).unwrap_err(), Error::EpochRegression);
    assert_eq!(j.bump_epoch(0).unwrap_err(), Error::EpochRegression);
    j.bump_epoch(2).unwrap();
    assert_eq!(j.epoch, 2);
    // Admin write path is monotonic too.
    write_epoch(&store, 2).unwrap();
    assert_eq!(write_epoch(&store, 1).unwrap_err(), Error::EpochRegression);
    assert_eq!(write_epoch(&store, 0).unwrap_err(), Error::InvalidEpoch);
    assert_eq!(read_epoch(&store).unwrap(), 2);
    // Same-epoch write is a no-op.
    write_epoch(&store, 2).unwrap();
}

#[test]
fn test_corrupt_persisted_metadata_fails_loudly() {
    let store = new_memstore();
    put(&store, &epoch_key(), &[1, 2, 3]);
    assert_eq!(read_epoch(&store).unwrap_err(), Error::Corruption);
    assert_eq!(write_epoch(&store, 5).unwrap_err(), Error::Corruption);

    let store2 = new_memstore();
    put(&store2, &crate::repl_core::applied_key(), &[9]);
    assert_eq!(read_applied(&store2).unwrap_err(), Error::Corruption);
    let mut j = Journal::new();
    let op = j.append_set(b"k", b"v");
    assert_eq!(apply_op(&store2, &op).unwrap_err(), Error::Corruption);
}

#[test]
fn test_read_local_preserves_empty_present_value() {
    let store = new_memstore();
    put(&store, b"empty", b"");
    let v = read_local(&store, b"empty").unwrap();
    assert_eq!(v, Some(Vec::new()));
    let missing = read_local(&store, b"missing").unwrap();
    assert_eq!(missing, None);
}

#[test]
fn test_newer_generation_adopted_forward_atomically() {
    let store = new_memstore();
    let mut j = Journal::new();
    let mut op = j.append_set(b"k", b"v");
    op.epoch = 7;
    apply_op(&store, &op).unwrap();
    assert_eq!(read_epoch(&store).unwrap(), 7);
    // Applied marker is little-endian u64.
    let raw = get(&store, &crate::repl_core::applied_key()).expect("applied marker");
    assert_eq!(raw.len(), 8);
    assert_eq!(u64::from_le_bytes(raw.as_slice().try_into().unwrap()), 1);
    let raw_epoch = get(&store, &epoch_key()).expect("epoch marker");
    assert_eq!(raw_epoch.len(), 8);
    assert_eq!(
        u64::from_le_bytes(raw_epoch.as_slice().try_into().unwrap()),
        7
    );
}

#[test]
fn test_apply_op_rejects_invalid_kind() {
    let store = new_memstore();
    let op = Op {
        seq: 1,
        kind: OpKind(99),
        key: b"k".to_vec(),
        value: Vec::new(),
        epoch: 1,
    };
    assert_eq!(apply_op(&store, &op).unwrap_err(), Error::Corruption);
    assert_eq!(read_applied(&store).unwrap(), 0);
}
