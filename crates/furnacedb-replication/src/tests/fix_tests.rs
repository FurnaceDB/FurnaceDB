//! Port of `replication/fix_test.go` (regression coverage for reserved-key
//! rejection, chain rejoin order, and failover status precheck).

use std::collections::HashMap;

use crate::chain::open_chain_cluster;
use crate::error::Error;
use crate::hints::HINT_PREFIX;
use crate::primary_backup::{open_pb_cluster, AckPolicy};
use crate::repl_core::{apply_op, read_applied, read_epoch, write_epoch, Journal, APPLIED_PREFIX};
use crate::tests::common::{new_memstore, open_repl_cluster, TempDir};

#[test]
fn test_apply_op_rejects_reserved_keys_atomically() {
    let store = new_memstore();
    write_epoch(&store, 5).unwrap();
    let mut j = Journal::new();
    let mut epoch_op_key = APPLIED_PREFIX.to_vec();
    epoch_op_key.extend_from_slice(b"epoch");
    let mut applied_op_key = APPLIED_PREFIX.to_vec();
    applied_op_key.extend_from_slice(b"applied");
    let mut hint_op_key = HINT_PREFIX.to_vec();
    hint_op_key.extend_from_slice(b"x");
    let cases = [
        (j.append_set(&epoch_op_key, &[0u8; 8]), "set epoch"),
        (j.append_del(&epoch_op_key), "del epoch"),
        (j.append_set(&applied_op_key, &[0u8; 8]), "set applied"),
        (j.append_set(&hint_op_key, b"v"), "hint prefix"),
    ];
    for (op, label) in cases {
        assert_eq!(
            apply_op(&store, &op).unwrap_err(),
            Error::ReservedKey,
            "{label}"
        );
        assert_eq!(read_applied(&store).unwrap(), 0, "{label}: applied");
        assert_eq!(read_epoch(&store).unwrap(), 5, "{label}: epoch");
    }
}

#[test]
fn test_chain_and_primary_backup_reject_reserved_keys_before_journaling() {
    let chain_dir = TempDir::new("fix-chain-reserved");
    let mut cc = open_chain_cluster(chain_dir.path(), 3).unwrap();
    let mut ckey = APPLIED_PREFIX.to_vec();
    ckey.extend_from_slice(b"epoch");
    assert_eq!(cc.write(&ckey, b"evil").unwrap_err(), Error::ReservedKey);
    assert_eq!(cc.delete(&ckey).unwrap_err(), Error::ReservedKey);
    assert_eq!(cc.journal.last_seq(), 0);
    cc.close();

    let pb_dir = TempDir::new("fix-pb-reserved");
    let mut pc = open_pb_cluster(pb_dir.path(), AckPolicy::All).unwrap();
    assert_eq!(pc.write(&ckey, b"evil").unwrap_err(), Error::ReservedKey);
    assert_eq!(pc.delete(&ckey).unwrap_err(), Error::ReservedKey);
    assert_eq!(pc.journal.last_seq(), 0);
    pc.close();
}

#[test]
fn test_replication_facade_rejects_reserved_keys() {
    let dir = TempDir::new("fix-repl-reserved");
    let mut r = open_repl_cluster(&dir, 701);
    let mut key = APPLIED_PREFIX.to_vec();
    key.extend_from_slice(b"x");
    assert_eq!(r.write(&key, b"v").unwrap_err(), Error::ReservedKey);
    assert_eq!(r.delete(&key).unwrap_err(), Error::ReservedKey);
}

#[test]
fn test_chain_kill_rejoin_without_reconfigure_keeps_unique_order() {
    let dir = TempDir::new("fix-chain-order");
    let mut c = open_chain_cluster(dir.path(), 3).unwrap();
    c.write(b"k", b"v1").unwrap();
    c.kill(2).unwrap();
    c.rejoin(2).unwrap();
    let mut seen: HashMap<u64, usize> = HashMap::new();
    for &id in &c.order {
        *seen.entry(id).or_insert(0) += 1;
    }
    assert_eq!(c.order.len(), 3);
    assert_eq!(seen.get(&1), Some(&1));
    assert_eq!(seen.get(&2), Some(&1));
    assert_eq!(seen.get(&3), Some(&1));
    assert_eq!(c.tail(), 2);
    c.write(b"k", b"v2").unwrap();
    for &id in &c.order {
        assert_eq!(c.applied_index(id), 2, "node {id} applied");
    }
    let got = c.read(b"k").unwrap();
    assert_eq!(got.as_deref(), Some(b"v2".as_slice()));
    c.close();
}

#[test]
fn test_failover_requires_status_before_killing_primary() {
    let dir = TempDir::new("fix-failover-precheck");
    let mut r = open_repl_cluster(&dir, 702).without_status();
    let lid = r.cluster_mut().run_until_leader(200).unwrap();
    assert_eq!(r.failover(50).unwrap_err(), Error::StatusUnavailable);
    assert_eq!(
        r.cluster().leader(),
        Some(lid),
        "leader changed after failed precheck"
    );
}
