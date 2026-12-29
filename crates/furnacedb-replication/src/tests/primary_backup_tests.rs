//! Port of `replication/primary_backup_test.go` (primary_backup.zig embedded
//! tests and hostile edge coverage).

use std::collections::{HashMap, HashSet};

use furnacedb_kv as kv;

use crate::error::Error;
use crate::primary_backup::{open_pb_cluster, AckPolicy, PBCluster};
use crate::repl_core::{apply_op, read_epoch, write_epoch, NodeId};
use crate::support::store_of;
use crate::tests::common::{TempDir, XorshiftPrng};

fn open_test_pb(dir: &TempDir, policy: AckPolicy) -> PBCluster {
    open_pb_cluster(dir.path(), policy).expect("OpenPBCluster")
}

#[test]
fn test_pb_all_writes_hit_every_node_primary_reads() {
    let dir = TempDir::new("pb-all-writes");
    let mut c = open_test_pb(&dir, AckPolicy::All);
    assert_eq!(c.live_primary(), 1);
    for i in 0..5 {
        let k = format!("pk{i:03}");
        let v = format!("pv{i}");
        let receipt = c.write(k.as_bytes(), v.as_bytes()).unwrap();
        assert_eq!(receipt.seq, i as u64 + 1);
        assert_eq!(receipt.primary, 1);
        for id in 1..=3u64 {
            assert_eq!(c.applied_index(id), i as u64 + 1);
            let stale = c.read_stale(id, k.as_bytes()).unwrap();
            assert_eq!(stale.as_deref(), Some(v.as_bytes()));
        }
    }
    c.delete(b"pk000").unwrap();
    assert_eq!(c.read(b"pk000").unwrap(), None);
    c.close();
}

#[test]
fn test_pb_all_blocks_on_down_backup_until_rejoin() {
    let dir = TempDir::new("pb-all-down");
    let mut c = open_test_pb(&dir, AckPolicy::All);
    c.write(b"k", b"v1").unwrap();
    c.kill(3).unwrap();
    assert_eq!(c.write(b"k", b"v2").unwrap_err(), Error::NodeDown);
    assert_eq!(c.applied_index(1), 1);
    assert_eq!(c.journal.last_seq(), 1);
    c.rejoin(3).unwrap();
    assert_eq!(c.applied_index(3), 1);
    c.write(b"k", b"v3").unwrap();
    let got = c.read_stale(3, b"k").unwrap();
    assert_eq!(got.as_deref(), Some(b"v3".as_slice()));
    c.close();
}

#[test]
fn test_pb_majority_survives_one_failure_failover_keeps_acked_writes() {
    let dir = TempDir::new("pb-majority");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    for i in 0..6 {
        let k = format!("mk{i:03}");
        let v = format!("mv{i}");
        c.write(k.as_bytes(), v.as_bytes()).unwrap();
    }
    c.kill(3).unwrap();
    c.write(b"mk006", b"mv6")
        .expect("majority write with one backup down");
    c.kill(1).unwrap();
    assert_eq!(c.live_primary(), 0);
    let p1 = c.failover(2).unwrap();
    assert_eq!(p1, 2, "node 2 saw everything");
    for j in 0..7 {
        let k = format!("mk{j:03}");
        let want = format!("mv{j}");
        let got = c.read(k.as_bytes()).unwrap();
        assert_eq!(
            got.as_deref(),
            Some(want.as_bytes()),
            "Read({k}) after failover"
        );
    }
    c.rejoin(1).unwrap();
    c.rejoin(3).unwrap();
    assert_eq!(c.applied_index(2), c.applied_index(1));
    assert_eq!(c.applied_index(2), c.applied_index(3));
    c.close();
}

#[test]
fn test_pb_chaos_receipts_survive_faults_under_majority() {
    // Fixed seed matches the Zig test's seed==0 deterministic path.
    run_pb_chaos(0x9BAC0A05);
}

fn run_pb_chaos(seed: u64) {
    let dir = TempDir::new("pb-chaos");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    let rng_seed = if seed == 0 {
        0x9BAC0A05
    } else {
        seed.wrapping_mul(0x9e3779b97f4a7c15)
    };
    let mut rng = XorshiftPrng::new(rng_seed);
    let mut expected: HashMap<String, String> = HashMap::new(); // "" marks acked delete
    let mut touched: HashSet<String> = HashSet::new();
    let mut down_count: isize = 0;
    let mut cursor: usize = 0;
    for round in 0..80 {
        // Scripted double fault at round 50: primary + backup down, write must
        // fail loudly (no partial ack), then both rejoin.
        if round == 50 {
            c.kill(1).unwrap();
            c.kill(3).unwrap();
            let k = format!("qk{cursor:05}");
            cursor += 1;
            assert!(
                c.write(k.as_bytes(), b"doomed").is_err(),
                "round 50 write to down primary/backup unexpectedly acked"
            );
            touched.insert(k);
            c.rejoin(1).unwrap();
            c.rejoin(3).unwrap();
            down_count = 0;
            continue;
        }
        // Two deterministic failovers; receipts must survive. Generations
        // strictly increase.
        if (round == 30 || round == 65) && c.live_primary() != 0 {
            let epoch = if round == 65 { 3 } else { 2 };
            c.failover(epoch).unwrap_or_else(|e| {
                panic!("round {round} Failover({epoch}): {e}");
            });
        }
        let op = rng.below(100);
        if op < 40 {
            let k = format!("qk{cursor:05}");
            let v = format!("qv{cursor}");
            cursor += 1;
            if c.write(k.as_bytes(), v.as_bytes()).is_err() {
                touched.insert(k);
                continue;
            }
            expected.insert(k.clone(), v.clone());
            touched.insert(k.clone());
            // Read-your-receipt on the primary.
            let got = c.read(k.as_bytes()).unwrap();
            assert_eq!(
                got.as_deref(),
                Some(v.as_bytes()),
                "round {round} Read({k})"
            );
        } else if op < 50 {
            let k = format!("qk{cursor:05}");
            cursor += 1;
            if c.delete(k.as_bytes()).is_err() {
                touched.insert(k);
                continue;
            }
            expected.insert(k.clone(), String::new());
            touched.insert(k.clone());
        } else if op < 60 {
            if down_count > 0 {
                continue;
            }
            let id = rng.below(3) as NodeId + 1;
            if !c.dbs.contains_key(&id) {
                continue;
            }
            if c.kill(id).is_err() {
                continue;
            }
            down_count += 1;
        } else if op < 75 {
            let mut id: NodeId = 0;
            for candidate in 1..=3u64 {
                if c.down.contains(&candidate) {
                    id = candidate;
                    break;
                }
            }
            if id != 0 {
                if c.rejoin(id).is_err() {
                    continue;
                }
                down_count -= 1;
            }
        } else if op < 85 {
            let id = rng.below(3) as NodeId + 1;
            if c.dbs.contains_key(&id) && !c.down.contains(&id) {
                assert!(
                    c.applied_index(id) <= c.journal.last_seq(),
                    "round {round} appliedIndex({id}) > journal tail"
                );
            }
        }
        // Primary honesty: livePrimary agrees with the primary field.
        let p = c.live_primary();
        if p != 0 {
            assert_eq!(
                c.primary, p,
                "round {round} livePrimary {p} != primary field {}",
                c.primary
            );
        } else {
            assert!(
                c.primary == 0 || c.down.contains(&c.primary),
                "round {round} no live primary but primary field {} not marked down",
                c.primary
            );
        }
    }
    // Rejoin stragglers, then verify everything.
    for id in 1..=3u64 {
        if c.down.contains(&id) {
            c.rejoin(id).unwrap();
        }
    }
    for (k, want) in &expected {
        let got = c
            .read(k.as_bytes())
            .unwrap_or_else(|e| panic!("final Read({k}): {e}"));
        if want.is_empty() {
            assert_eq!(got, None, "final Read({k}) want absent");
        } else {
            assert_eq!(
                got.as_deref(),
                Some(want.as_bytes()),
                "final Read({k}) want {want}"
            );
        }
    }
    for k in &touched {
        let first = c
            .read_stale(1, k.as_bytes())
            .unwrap_or_else(|e| panic!("final ReadStale(1,{k}): {e}"));
        for id in 2..=3u64 {
            let got = c
                .read_stale(id, k.as_bytes())
                .unwrap_or_else(|e| panic!("final ReadStale({id},{k}): {e}"));
            assert_eq!(
                got, first,
                "touched key {k} diverged: node1={first:?} node{id}={got:?}"
            );
        }
    }
    c.close();
}

#[test]
fn test_pb_failover_fences_generation_forward() {
    let dir = TempDir::new("pb-failover-gen");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    c.write(b"k", b"v1").unwrap();
    c.kill(1).unwrap();
    let p = c.failover(2).unwrap();
    assert!(p == 2 || p == 3, "failover winner = {p}");
    for id in 1..=3u64 {
        if c.down.contains(&id) {
            continue;
        }
        let db = c.dbs.get(&id).expect("live node db");
        let store = store_of(db);
        assert_eq!(read_epoch(&store).unwrap(), 2, "live node {id} epoch");
    }
    c.write(b"k", b"v2").unwrap();
    let back = c.read(b"k").unwrap();
    assert_eq!(back.as_deref(), Some(b"v2".as_slice()));
    assert_eq!(c.failover(2).unwrap_err(), Error::EpochRegression);
    assert_eq!(c.failover(1).unwrap_err(), Error::EpochRegression);
    c.close();
}

#[test]
fn test_pb_hostile_no_primary_no_candidate_no_quorum() {
    let dir = TempDir::new("pb-hostile");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    c.write(b"k", b"v1").unwrap();
    c.kill(1).unwrap();
    assert_eq!(c.read(b"k").unwrap_err(), Error::NoPrimary);
    assert_eq!(c.write(b"k", b"v2").unwrap_err(), Error::NoPrimary);
    assert_eq!(c.delete(b"k").unwrap_err(), Error::NoPrimary);
    c.kill(2).unwrap();
    c.kill(3).unwrap();
    assert_eq!(c.failover(2).unwrap_err(), Error::NoCandidate);
    assert_eq!(c.journal.epoch, 1, "failed failover must not fence");
    c.close();
}

#[test]
fn test_pb_majority_write_without_backup_leaves_no_quorum_receipt() {
    let dir = TempDir::new("pb-no-quorum");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    c.kill(2).unwrap();
    c.kill(3).unwrap();
    assert_eq!(c.write(b"k", b"v").unwrap_err(), Error::NoQuorum);
    // A deterministic policy refusal leaves no trace anywhere: no op is
    // journaled and the primary is not mutated.
    for id in 1..=3u64 {
        assert_eq!(c.applied_index(id), 0, "node {id}");
    }
    assert_eq!(c.journal.last_seq(), 0);
    c.rejoin(2).unwrap();
    c.rejoin(3).unwrap();
    for id in 1..=3u64 {
        assert_eq!(c.applied_index(id), 0);
    }
    let got = c.read(b"k").unwrap();
    assert_eq!(got, None);
    c.close();
}

#[test]
fn test_pb_rejoin_future_generation_and_hostile() {
    let dir = TempDir::new("pb-rejoin-future");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    assert_eq!(c.rejoin(1).unwrap_err(), Error::AlreadyUp);
    assert_eq!(c.rejoin(99).unwrap_err(), Error::UnknownNode);
    assert_eq!(c.kill(99).unwrap_err(), Error::UnknownNode);
    assert_eq!(c.read_stale(99, b"k").unwrap_err(), Error::UnknownNode);
    assert_eq!(c.read(b"\x00__repl__/x").unwrap_err(), Error::ReservedKey);
    assert_eq!(
        c.read_stale(1, b"\x00__ring__/hint/x").unwrap_err(),
        Error::ReservedKey
    );
    c.write(b"k", b"v1").unwrap();
    c.kill(3).unwrap();
    let dirname = c.node_dir_name(3);
    let db = kv::DB::open(&dirname, kv::Options::for_tests()).unwrap();
    write_epoch(&store_of(&db), 99).unwrap();
    db.close().unwrap();
    assert_eq!(c.rejoin(3).unwrap_err(), Error::EpochRegression);
    assert!(!c.dbs.contains_key(&3));
    assert_eq!(c.read_stale(3, b"k").unwrap_err(), Error::UnknownNode);
    c.close();
}

#[test]
fn test_pb_all_rejoin_failure_missing_handle_blocks_writes_atomically() {
    let dir = TempDir::new("pb-all-missing-handle");
    let mut c = open_test_pb(&dir, AckPolicy::All);
    c.write(b"k", b"v").unwrap();
    c.kill(3).unwrap();
    // Succeeding rejoin is not allowed to fake liveness if the disk claims a
    // future generation; the failed rejoin removes the down mark but leaves
    // no open DB handle.
    let dirname = c.node_dir_name(3);
    let db = kv::DB::open(&dirname, kv::Options::for_tests()).unwrap();
    write_epoch(&store_of(&db), 99).unwrap();
    db.close().unwrap();
    assert_eq!(c.rejoin(3).unwrap_err(), Error::EpochRegression);
    assert!(!c.down.contains(&3));
    assert!(!c.dbs.contains_key(&3));
    assert_eq!(c.write(b"k", b"v2").unwrap_err(), Error::NodeDown);
    assert_eq!(c.journal.last_seq(), 1);
    for id in 1..=2u64 {
        assert_eq!(c.applied_index(id), 1);
    }
    c.close();
}

#[test]
fn test_pb_failover_replays_journal_before_promotion() {
    let dir = TempDir::new("pb-failover-replay");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    c.write(b"a", b"1").unwrap();
    // Simulate a journaled op applied only on the primary, then kill it.
    let op = c.journal.append_set(b"manual", b"m");
    {
        let store = store_of(c.dbs.get(&1).expect("primary"));
        apply_op(&store, &op).unwrap();
    }
    c.kill(1).unwrap();
    let new_primary = c.failover(2).unwrap();
    assert_eq!(new_primary, 2);
    // Backups were caught up to the journal tail before the epoch fence, so
    // the new primary can serve the journaled value and accept the next write.
    assert_eq!(c.read(b"manual").unwrap().as_deref(), Some(b"m".as_slice()));
    let receipt = c.write(b"b", b"2").unwrap();
    assert_eq!(receipt.seq, 3);
    assert_eq!(c.read(b"b").unwrap().as_deref(), Some(b"2".as_slice()));
    c.close();
}

#[test]
fn test_pb_reopen_existing_state_fails_loud() {
    let dir = TempDir::new("pb-reopen");
    let mut c = open_test_pb(&dir, AckPolicy::Majority);
    c.write(b"k", b"v").unwrap();
    c.close();
    assert_eq!(
        open_pb_cluster(dir.path(), AckPolicy::Majority).err(),
        Some(Error::UnsupportedReopen)
    );
}
