//! Port of `replication/chain_test.go` (chain.zig embedded tests and hostile
//! edge coverage).

use furnacedb_kv as kv;

use crate::chain::{open_chain_cluster, ChainCluster};
use crate::error::Error;
use crate::repl_core::{apply_op, read_epoch, write_epoch, Op, OpKind};
use crate::support::store_of;
use crate::tests::common::TempDir;

fn open_test_chain(dir: &TempDir, n: usize) -> ChainCluster {
    open_chain_cluster(dir.path(), n).expect("OpenChainCluster")
}

#[test]
fn test_chain_basic_head_writes_tail_reads_prefix_invariant() {
    let dir = TempDir::new("chain-basic");
    let mut c = open_test_chain(&dir, 3);
    assert_eq!(c.head(), 1);
    assert_eq!(c.tail(), 3);
    for i in 0..5 {
        let k = format!("ck{i:03}");
        let v = format!("cv{i}");
        let receipt = c.write(k.as_bytes(), v.as_bytes()).unwrap();
        assert_eq!(receipt.seq, i as u64 + 1);
        assert_eq!(receipt.tail, 3);
        let mut prev = u64::MAX;
        for &id in &c.order {
            let a = c.applied_index(id);
            assert!(
                a <= prev,
                "prefix invariant violated: applied[{id}]={a} > prev={prev}"
            );
            prev = a;
        }
        let got = c.read(k.as_bytes()).unwrap();
        assert_eq!(got.as_deref(), Some(v.as_bytes()));
    }
    c.delete(b"ck000").unwrap();
    assert_eq!(c.read(b"ck000").unwrap(), None);
    c.close();
}

#[test]
fn test_chain_down_member_blocks_writes_until_reconfigure() {
    let dir = TempDir::new("chain-down");
    let mut c = open_test_chain(&dir, 3);
    c.write(b"k", b"v1").unwrap();
    c.kill(2).unwrap();
    assert_eq!(c.write(b"k", b"v2").unwrap_err(), Error::NodeDown);
    // Atomic refusal: head applied nothing and journal is untouched.
    assert_eq!(c.applied_index(1), 1);
    assert_eq!(c.journal.last_seq(), 1);
    let head = c.read_stale(1, b"k").unwrap();
    assert_eq!(head.as_deref(), Some(b"v1".as_slice()));
    assert!(!c.is_member(2));
    c.reconfigure(2).unwrap();
    assert_eq!(c.order.len(), 2);
    c.write(b"k", b"v2").unwrap();
    let got = c.read(b"k").unwrap();
    assert_eq!(got.as_deref(), Some(b"v2".as_slice()));
    c.rejoin(2).unwrap();
    assert_eq!(c.tail(), 2);
    let back = c.read_stale(2, b"k").unwrap();
    assert_eq!(back.as_deref(), Some(b"v2".as_slice()));
    c.close();
}

#[test]
fn test_chain_read_with_down_tail_returns_node_down() {
    let dir = TempDir::new("chain-down-tail");
    let mut c = open_test_chain(&dir, 3);
    c.write(b"k", b"v1").unwrap();
    c.kill(3).unwrap();
    assert_eq!(c.read(b"k").unwrap_err(), Error::NodeDown);
    assert_eq!(c.write(b"k", b"v2").unwrap_err(), Error::NodeDown);
    c.close();
}

#[test]
fn test_chain_head_and_tail_failover() {
    let dir = TempDir::new("chain-failover");
    let mut c = open_test_chain(&dir, 3);
    c.write(b"a", b"1").unwrap();
    c.write(b"b", b"2").unwrap();
    c.kill(1).unwrap();
    c.reconfigure(2).unwrap();
    assert_eq!(c.head(), 2);
    assert_eq!(c.read(b"a").unwrap().as_deref(), Some(b"1".as_slice()));
    c.write(b"c", b"3").unwrap();
    c.kill(3).unwrap();
    c.reconfigure(3).unwrap();
    assert_eq!(c.tail(), 2);
    assert_eq!(c.read(b"c").unwrap().as_deref(), Some(b"3".as_slice()));
    c.rejoin(1).unwrap();
    c.rejoin(3).unwrap();
    assert_eq!(c.order.len(), 3);
    assert_eq!(
        c.read_stale(3, b"b").unwrap().as_deref(),
        Some(b"2".as_slice())
    );
    c.close();
}

#[test]
fn test_chain_rejoin_converges_across_generations() {
    let dir = TempDir::new("chain-rejoin-gen");
    let mut c = open_test_chain(&dir, 3);
    c.write(b"k", b"v1").unwrap();
    c.kill(3).unwrap();
    c.reconfigure(2).unwrap();
    c.write(b"k", b"v2").unwrap();
    c.rejoin(3).unwrap();
    assert_eq!(
        c.read_stale(3, b"k").unwrap().as_deref(),
        Some(b"v2".as_slice())
    );
    let db3 = c.dbs.get(&3).expect("node 3 open after rejoin");
    let store = store_of(db3);
    assert_eq!(read_epoch(&store).unwrap(), 2);
    assert_eq!(c.journal.epoch, 2);
    // Regressing the generation is an operator bug: loud.
    assert_eq!(c.reconfigure(2).unwrap_err(), Error::EpochRegression);
    assert_eq!(c.reconfigure(1).unwrap_err(), Error::EpochRegression);
    c.close();
}

#[test]
fn test_chain_rejoin_rejects_future_generation_disks() {
    let dir = TempDir::new("chain-future-gen");
    let mut c = open_test_chain(&dir, 3);
    c.write(b"k", b"v1").unwrap();
    c.kill(3).unwrap();
    // Simulate moved disks / operator error: the dead node's store claims a
    // generation from the future.
    let dirname = c.node_dir_name(3);
    let db = kv::DB::open(&dirname, kv::Options::for_tests()).unwrap();
    write_epoch(&store_of(&db), 99).unwrap();
    db.close().unwrap();
    assert_eq!(c.rejoin(3).unwrap_err(), Error::EpochRegression);
    assert!(!c.dbs.contains_key(&3));
    assert!(!c.down.contains(&3));
    c.close();
}

#[test]
fn test_chain_reconfigure_fences_stale_generation_zombie_op() {
    let dir = TempDir::new("chain-zombie");
    let mut c = open_test_chain(&dir, 3);
    c.write(b"k", b"v1").unwrap();
    c.write(b"k", b"v2").unwrap();
    c.kill(3).unwrap();
    c.reconfigure(2).unwrap();
    // A zombie ex-member forges the coincidentally-right next seq under the
    // old generation: the live survivor must reject it, not fork state.
    let zombie = Op {
        seq: 3,
        kind: OpKind::SET,
        key: b"k".to_vec(),
        value: b"evil".to_vec(),
        epoch: 1,
    };
    let store = store_of(c.dbs.get(&1).expect("node 1 live"));
    assert_eq!(apply_op(&store, &zombie).unwrap_err(), Error::StaleEpoch);
    for id in 1..=2u64 {
        let got = c.read_stale(id, b"k").unwrap();
        assert_eq!(got.as_deref(), Some(b"v2".as_slice()));
        assert_eq!(c.applied_index(id), 2);
    }
    c.close();
}

#[test]
fn test_chain_hostile_rejoin_and_empty_chain() {
    let dir = TempDir::new("chain-hostile");
    let mut c = open_test_chain(&dir, 2);
    assert_eq!(c.rejoin(1).unwrap_err(), Error::AlreadyUp);
    assert_eq!(c.rejoin(99).unwrap_err(), Error::UnknownNode);
    assert_eq!(c.kill(99).unwrap_err(), Error::UnknownNode);
    assert_eq!(c.read_stale(99, b"k").unwrap_err(), Error::UnknownNode);
    assert_eq!(c.read(b"\x00__repl__/x").unwrap_err(), Error::ReservedKey);
    assert_eq!(
        c.read_stale(1, b"\x00__ring__/hint/x").unwrap_err(),
        Error::ReservedKey
    );
    c.kill(1).unwrap();
    c.kill(2).unwrap();
    assert_eq!(c.reconfigure(2).unwrap_err(), Error::EmptyChain);
    // Failed reconfiguration must not fence the generation.
    assert_eq!(c.journal.epoch, 1);
    assert_eq!(c.head(), 0);
    assert_eq!(c.tail(), 0);
    assert_eq!(c.read(b"k").unwrap_err(), Error::EmptyChain);
    assert_eq!(c.write(b"k", b"v").unwrap_err(), Error::EmptyChain);
    c.close();
}

#[test]
fn test_chain_lagging_live_replica_catches_up_before_next_write() {
    let dir = TempDir::new("chain-catchup");
    let mut c = open_test_chain(&dir, 3);
    // Simulate a partially completed propagation: op 1 is journaled and
    // applied only on node 1 while nodes 2/3 are still live at applied 0.
    let op = c.journal.append_set(b"manual", b"m");
    {
        let store = store_of(c.dbs.get(&1).expect("node 1"));
        apply_op(&store, &op).unwrap();
    }
    assert_eq!(c.applied_index(1), 1);
    assert_eq!(c.applied_index(2), 0);
    // The next write must replay the missing suffix first instead of wedging
    // node 2 with an out-of-order seq.
    let receipt = c.write(b"next", b"n").unwrap();
    assert_eq!(receipt.seq, 2);
    for id in 1..=3u64 {
        assert_eq!(c.applied_index(id), 2, "node {id}");
    }
    assert_eq!(c.read(b"manual").unwrap().as_deref(), Some(b"m".as_slice()));
    assert_eq!(
        c.read_stale(3, b"next").unwrap().as_deref(),
        Some(b"n".as_slice())
    );
    c.close();
}

#[test]
fn test_chain_reopen_existing_state_fails_loud() {
    let dir = TempDir::new("chain-reopen");
    let mut c = open_test_chain(&dir, 3);
    c.write(b"k", b"v").unwrap();
    c.close();
    assert_eq!(
        open_chain_cluster(dir.path(), 3).err(),
        Some(Error::UnsupportedReopen)
    );
}
