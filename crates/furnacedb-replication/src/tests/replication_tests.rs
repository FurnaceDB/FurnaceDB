//! Port of `replication/replication_test.go` (replication.zig embedded tests
//! and decode/hostile coverage).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use furnacedb_kv as kv;
use furnacedb_raft as raft;

use crate::error::Error;
use crate::repl_core::NodeId;
use crate::replication::{decode_read, map_cluster_err, ClusterStatus, Index, Replication, Role};
use crate::tests::common::{open_repl_cluster, TempDir, XorshiftPrng};

fn require_cluster_status(r: &Replication) {
    assert!(
        r.status().is_some(),
        "raft.Cluster does not implement replication.ClusterStatus"
    );
}

#[test]
fn test_replication_primary_writes_secondaries_converge() {
    let dir = TempDir::new("repl-primary");
    let mut r = open_repl_cluster(&dir, 501);
    require_cluster_status(&r);
    let p0 = r.cluster_mut().run_until_leader(200).unwrap();
    assert_eq!(r.role(p0), Some(Role::Primary));
    for id in 1..=3u64 {
        if id == p0 {
            continue;
        }
        assert_eq!(r.role(id), Some(Role::Secondary));
    }
    assert_eq!(r.read(b"\x00__repl__/x").unwrap_err(), Error::ReservedKey);
    assert_eq!(
        r.read_stale(p0, b"\x00__ring__/hint/x").unwrap_err(),
        Error::ReservedKey
    );
    let mut last: Index = 0;
    for i in 0..5 {
        let k = format!("rk{i:03}");
        let v = format!("rv{i}");
        let receipt = r.write(k.as_bytes(), v.as_bytes()).unwrap();
        assert_eq!(receipt.primary, p0);
        last = receipt.index;
    }
    for id in 1..=3u64 {
        r.wait_synced(id, last, 200).unwrap();
        assert_eq!(r.lag(id), Some(0), "Lag({id})");
    }
    for i in 0..5 {
        let k = format!("rk{i:03}");
        let want = format!("rv{i}");
        let linear = r.read(k.as_bytes()).unwrap();
        assert_eq!(linear.as_deref(), Some(want.as_bytes()));
        for id in 1..=3u64 {
            let stale = r.read_stale(id, k.as_bytes()).unwrap();
            assert_eq!(stale.as_deref(), Some(want.as_bytes()));
        }
    }
}

#[test]
fn test_replication_stale_lags_linearizable_does_not() {
    let dir = TempDir::new("repl-stale");
    let mut r = open_repl_cluster(&dir, 502);
    require_cluster_status(&r);
    let p0 = r.cluster_mut().run_until_leader(200).unwrap();
    let sec: NodeId = if p0 == 1 { 2 } else { 1 };
    r.write(b"sk", b"v1").unwrap();
    let commit = r.commit_index();
    r.wait_synced(sec, commit, 200).unwrap();
    r.cluster_mut().isolate(sec);
    r.write(b"sk", b"v2").unwrap();
    let lag = r.lag(sec).expect("isolated lag");
    assert!(lag > 0, "isolated Lag({sec}) = {lag}, want >0");
    let stale = r.read_stale(sec, b"sk").unwrap();
    assert_eq!(stale.as_deref(), Some(b"v1".as_slice()));
    let linear = r.read(b"sk").unwrap();
    assert_eq!(linear.as_deref(), Some(b"v2".as_slice()));
    r.cluster_mut().heal(sec);
    let commit = r.commit_index();
    r.wait_synced(sec, commit, 200).unwrap();
    assert_eq!(r.lag(sec), Some(0));
    let stale2 = r.read_stale(sec, b"sk").unwrap();
    assert_eq!(stale2.as_deref(), Some(b"v2".as_slice()));
}

#[test]
fn test_replication_failover_keeps_committed_writes() {
    let dir = TempDir::new("repl-failover");
    let mut r = open_repl_cluster(&dir, 503);
    require_cluster_status(&r);
    let p0 = r.cluster_mut().run_until_leader(200).unwrap();
    for i in 0..10 {
        let k = format!("fk{i:03}");
        let v = format!("fv{i}");
        r.write(k.as_bytes(), v.as_bytes()).unwrap();
    }
    let p1 = r.failover(300).unwrap();
    assert_ne!(p1, p0);
    assert_eq!(r.role(p1), Some(Role::Primary));
    assert_eq!(r.role(p0), None, "killed ex-primary still has a role");
    assert_eq!(r.lag(p0), None);
    for i in 0..10 {
        let k = format!("fk{i:03}");
        let want = format!("fv{i}");
        let got = r.read(k.as_bytes()).unwrap();
        assert_eq!(
            got.as_deref(),
            Some(want.as_bytes()),
            "Read({k}) after failover"
        );
    }
    r.cluster_mut().restart(p0).unwrap();
    assert_eq!(r.role(p0), Some(Role::Secondary));
    let commit = r.commit_index();
    r.wait_synced(p0, commit, 300).unwrap();
    assert_eq!(r.lag(p0), Some(0));
    let stale = r.read_stale(p0, b"fk000").unwrap();
    assert_eq!(stale.as_deref(), Some(b"fv0".as_slice()));
    r.write(b"fk010", b"fv10").unwrap();
    let got = r.read(b"fk010").unwrap();
    assert_eq!(got.as_deref(), Some(b"fv10".as_slice()));
}

#[test]
fn test_replication_chaos_keeps_receipts_roles_and_lag_honest() {
    run_replication_chaos(0xBEEC40C5);
}

fn check_roles(r: &Replication) {
    let mut primaries = 0;
    for id in 1..=3u64 {
        match r.role(id) {
            None => {
                assert!(r.lag(id).is_none(), "down node {id} reports lag");
            }
            Some(role) => {
                if role == Role::Primary {
                    primaries += 1;
                }
            }
        }
    }
    assert!(primaries <= 1, "multiple primary roles: {primaries}");
    let p = r.primary();
    if p != 0 {
        assert_eq!(
            r.role(p),
            Some(Role::Primary),
            "Primary({p}) disagrees with Role"
        );
    }
}

fn run_replication_chaos(rng_seed: u64) {
    let dir = TempDir::new("repl-chaos");
    let mut r = open_repl_cluster(&dir, 505);
    require_cluster_status(&r);
    let mut rng = XorshiftPrng::new(rng_seed);
    let mut expected: HashMap<String, String> = HashMap::new(); // "" marks receipted delete
    let mut touched: HashSet<String> = HashSet::new();
    let mut down = [false; 3];
    let mut down_count: isize = 0;
    let mut isolated = [false; 3];
    let mut cursor = 0usize;
    let mut last_commit: Index = 0;

    r.cluster_mut()
        .run_until_leader(200)
        .expect("RunUntilLeader");
    for round in 0..100 {
        // Two deterministic failovers; receipts must survive both.
        if (round == 40 || round == 75) && r.primary() != 0 && down_count == 0 {
            r.failover(300)
                .unwrap_or_else(|e| panic!("round {round} Failover: {e}"));
        }
        let op = rng.below(100);
        if op < 35 {
            let k = format!("qk{cursor:05}");
            let v = format!("qv{cursor}");
            cursor += 1;
            if r.write(k.as_bytes(), v.as_bytes()).is_err() {
                touched.insert(k);
                r.cluster_mut().tick_n(2).unwrap_or_else(|e| {
                    panic!("round {round} TickN: {e}");
                });
                continue;
            }
            expected.insert(k.clone(), v.clone());
            touched.insert(k.clone());
            let got = r.read(k.as_bytes()).unwrap();
            assert_eq!(
                got.as_deref(),
                Some(v.as_bytes()),
                "round {round} read-your-receipt {k}"
            );
            r.cluster_mut().tick_n(2).unwrap_or_else(|e| {
                panic!("round {round} TickN: {e}");
            });
        } else if op < 45 {
            let k = format!("qk{cursor:05}");
            cursor += 1;
            if r.delete(k.as_bytes()).is_err() {
                touched.insert(k);
                r.cluster_mut().tick_n(2).unwrap_or_else(|e| {
                    panic!("round {round} TickN: {e}");
                });
                continue;
            }
            expected.insert(k.clone(), String::new());
            touched.insert(k.clone());
            r.cluster_mut().tick_n(2).unwrap_or_else(|e| {
                panic!("round {round} TickN: {e}");
            });
        } else if op < 55 {
            if down_count > 0 {
                r.cluster_mut().tick_n(2).unwrap_or_else(|e| {
                    panic!("round {round} TickN: {e}");
                });
                continue;
            }
            let id = rng.below(3) as NodeId + 1;
            if !r.node_exists(id) {
                r.cluster_mut().tick_n(2).unwrap_or_else(|e| {
                    panic!("round {round} TickN: {e}");
                });
                continue;
            }
            if r.cluster_mut().kill(id).is_err() {
                r.cluster_mut().tick_n(2).unwrap_or_else(|e| {
                    panic!("round {round} TickN: {e}");
                });
                continue;
            }
            down[(id - 1) as usize] = true;
            down_count += 1;
            r.cluster_mut().tick_n(3).unwrap_or_else(|e| {
                panic!("round {round} TickN: {e}");
            });
        } else if op < 65 {
            let id: NodeId = down
                .iter()
                .position(|&is_down| is_down)
                .map(|i| i as NodeId + 1)
                .unwrap_or(0);
            if id != 0 {
                let _ = r.cluster_mut().restart(id);
                down[(id - 1) as usize] = false;
                down_count -= 1;
            }
            r.cluster_mut().tick_n(3).unwrap_or_else(|e| {
                panic!("round {round} TickN: {e}");
            });
        } else if op < 75 {
            let mut cands: Vec<NodeId> = Vec::with_capacity(3);
            for i in 0..3 {
                let nid = i as NodeId + 1;
                if !down[i] && !isolated[i] && r.node_exists(nid) {
                    cands.push(nid);
                }
            }
            if !cands.is_empty() {
                let pick = cands[rng.below(cands.len())];
                r.cluster_mut().isolate(pick);
                isolated[(pick - 1) as usize] = true;
            }
            r.cluster_mut().tick_n(3).unwrap_or_else(|e| {
                panic!("round {round} TickN: {e}");
            });
        } else if op < 85 {
            let mut cands: Vec<NodeId> = Vec::with_capacity(3);
            for (i, &is_isolated) in isolated.iter().enumerate() {
                if is_isolated {
                    cands.push(i as NodeId + 1);
                }
            }
            if !cands.is_empty() {
                let pick = cands[rng.below(cands.len())];
                r.cluster_mut().heal(pick);
                isolated[(pick - 1) as usize] = false;
            }
            r.cluster_mut().tick_n(5).unwrap_or_else(|e| {
                panic!("round {round} TickN: {e}");
            });
        } else {
            r.cluster_mut().tick_n(3).unwrap_or_else(|e| {
                panic!("round {round} TickN: {e}");
            });
        }
        check_roles(&r);
        let commit = r.commit_index();
        assert!(
            commit >= last_commit,
            "round {round} commitIndex regressed: {commit} < {last_commit}"
        );
        last_commit = commit;
    }
    // Heal + restart everything, elect, settle.
    for i in 0..3 {
        let nid = i as NodeId + 1;
        if isolated[i] {
            r.cluster_mut().heal(nid);
            isolated[i] = false;
        }
        if down[i] {
            let _ = r.cluster_mut().restart(nid);
            down[i] = false;
            down_count -= 1;
        }
    }
    r.cluster_mut()
        .run_until_leader(300)
        .expect("final RunUntilLeader");
    let mut max_applied: Index = 0;
    for id in 1..=3u64 {
        let applied = r.applied_index(id);
        if applied > max_applied {
            max_applied = applied;
        }
    }
    r.cluster_mut()
        .wait_applied(max_applied, 300)
        .expect("final WaitApplied");
    for (k, want) in &expected {
        let got = r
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
        let first = r
            .read_stale(1, k.as_bytes())
            .unwrap_or_else(|e| panic!("final ReadStale(1,{k}): {e}"));
        for id in 2..=3u64 {
            let got = r
                .read_stale(id, k.as_bytes())
                .unwrap_or_else(|e| panic!("final ReadStale({id},{k}): {e}"));
            assert_eq!(
                got, first,
                "touched key {k} diverged: node1={first:?} node{id}={got:?}"
            );
        }
    }
    for id in 1..=3u64 {
        assert_eq!(r.lag(id), Some(0), "final Lag({id})");
    }
    check_roles(&r);
    assert_ne!(r.primary(), 0, "no primary at rest");
    let _ = down_count;
}

#[test]
fn test_replication_write_fails_without_majority() {
    let dir = TempDir::new("repl-no-majority");
    let mut r = open_repl_cluster(&dir, 504);
    require_cluster_status(&r);
    r.cluster_mut().run_until_leader(200).unwrap();
    r.write(b"qk", b"v1").unwrap();
    r.cluster_mut().kill(1).unwrap();
    r.cluster_mut().kill(2).unwrap();
    assert_eq!(r.role(1), None);
    assert_eq!(r.lag(2), None);
    assert_eq!(r.read_stale(1, b"qk").unwrap_err(), Error::UnknownNode);
    assert_eq!(r.wait_synced(2, 1, 10).unwrap_err(), Error::UnknownNode);
    assert!(
        r.write(b"qk", b"v2").is_err(),
        "Write without majority was acked"
    );
}

#[test]
fn test_replication_facade_base_cluster_api() {
    let dir = TempDir::new("repl-base-api");
    let mut r = open_repl_cluster(&dir, 601);
    let p0 = r.cluster_mut().run_until_leader(200).unwrap();
    assert_eq!(r.primary(), p0);
    assert_eq!(r.role(p0), Some(Role::Primary));
    for id in 1..=3u64 {
        if id == p0 {
            continue;
        }
        assert_eq!(r.role(id), Some(Role::Secondary));
    }
    assert_eq!(r.role(99), None);
    assert_eq!(r.read_stale(99, b"k").unwrap_err(), Error::UnknownNode);
    let receipt = r.write(b"a", b"1").unwrap();
    assert_eq!(receipt.primary, p0);
    assert_ne!(receipt.index, 0);
    let got = r.read(b"a").unwrap();
    assert_eq!(got.as_deref(), Some(b"1".as_slice()));
    for id in 1..=3u64 {
        let st = r.read_stale(id, b"a").unwrap();
        assert_eq!(st.as_deref(), Some(b"1".as_slice()));
    }
    r.delete(b"a").unwrap();
    assert_eq!(r.read(b"a").unwrap(), None);
    r.write(b"b", b"2").unwrap();
    let p1 = r.failover(300).unwrap();
    assert_ne!(p1, p0);
    assert_eq!(r.role(p1), Some(Role::Primary));
    let got = r.read(b"b").unwrap();
    assert_eq!(got.as_deref(), Some(b"2".as_slice()));
    assert_eq!(r.role(p0), None, "killed ex-primary still has role");
    // Killing the rest leaves no single leader: new writes and linearizable
    // reads fail loudly, never a receipt.
    let third = 6u64 - p0 - p1;
    r.cluster_mut().kill(p1).unwrap();
    r.cluster_mut().kill(third).unwrap();
    let werr = r.write(b"c", b"3").unwrap_err();
    assert!(
        werr == Error::NoLeader || werr == Error::Timeout,
        "Write with no leader = {werr}"
    );
    let rerr = r.read(b"b").unwrap_err();
    assert!(
        rerr == Error::NoLeader || rerr == Error::Timeout,
        "Read with no leader = {rerr}"
    );
    assert_eq!(r.role(p1), None, "killed primary still has role");
}

#[test]
fn test_replication_no_leader_before_election() {
    let dir = TempDir::new("repl-no-leader");
    let mut r = open_repl_cluster(&dir, 602);
    assert_eq!(r.primary(), 0);
    assert_eq!(r.role(1), Some(Role::Secondary));
    assert_eq!(r.write(b"k", b"v").unwrap_err(), Error::NoLeader);
    assert_eq!(r.read(b"k").unwrap_err(), Error::NoLeader);
    assert_eq!(r.failover(10).unwrap_err(), Error::NoLeader);
}

#[test]
fn test_decode_read_strict() {
    assert_eq!(decode_read(&[0]).unwrap(), None);
    assert_eq!(decode_read(&[]).unwrap_err(), Error::Corruption);
    assert_eq!(decode_read(&[2]).unwrap_err(), Error::Corruption);
    let mut empty = vec![1u8];
    kv::append_uvarint(&mut empty, 0);
    let v = decode_read(&empty).unwrap();
    assert_eq!(v, Some(Vec::new()));
    let mut raw = vec![1u8];
    kv::append_uvarint(&mut raw, 3);
    raw.extend_from_slice(b"abc");
    let v = decode_read(&raw).unwrap();
    assert_eq!(v.as_deref(), Some(b"abc".as_slice()));
    // Trailing garbage after the value is corruption.
    let mut extra = raw.clone();
    extra.push(b'x');
    assert_eq!(decode_read(&extra).unwrap_err(), Error::Corruption);
    // Truncated varint.
    assert_eq!(decode_read(&[1, 0x80]).unwrap_err(), Error::Corruption);
    // Declared length beyond the buffer.
    let mut short = vec![1u8];
    kv::append_uvarint(&mut short, 5);
    short.extend_from_slice(b"ab");
    assert_eq!(decode_read(&short).unwrap_err(), Error::Corruption);
}

struct FakeClusterStatus {
    up: HashMap<NodeId, bool>,
    applied: HashMap<NodeId, Index>,
    max_com: Index,
    max_appl: Index,
}

impl ClusterStatus for FakeClusterStatus {
    fn node_up(&self, id: NodeId) -> bool {
        self.up.get(&id).copied().unwrap_or(false)
    }

    fn node_applied_index(&self, id: NodeId) -> Index {
        self.applied.get(&id).copied().unwrap_or(0)
    }

    fn max_commit_index(&self) -> Index {
        self.max_com
    }

    fn max_applied_index(&self) -> Index {
        self.max_appl
    }
}

#[test]
fn test_replication_status_math_and_unavailable() {
    let dir = TempDir::new("repl-status");
    let mut r = open_repl_cluster(&dir, 603);
    let fake = FakeClusterStatus {
        up: HashMap::from([(1, true), (2, true), (3, true)]),
        applied: HashMap::from([(1, 7), (2, 10), (3, 12)]),
        max_com: 10,
        max_appl: 12,
    };
    let status_override: Arc<dyn ClusterStatus> = Arc::new(fake);
    r.set_status_override(Some(status_override));
    assert_eq!(r.commit_index(), 10);
    assert_eq!(r.applied_index(1), 7);
    assert_eq!(r.lag(1), Some(3));
    assert_eq!(r.lag(2), Some(0));
    // Saturating: applied ahead of max commit never underflows.
    assert_eq!(r.lag(3), Some(0));
    assert_eq!(r.lag(4), None);
    assert_eq!(r.role(4), None);
    r.wait_synced(1, 7, 5).unwrap();
    r.wait_synced(1, 7, 0).unwrap();
    assert_eq!(r.wait_synced(1, 8, 0).unwrap_err(), Error::Timeout);
    assert_eq!(r.wait_synced(1, 8, 2).unwrap_err(), Error::Timeout);
    assert_eq!(r.wait_synced(4, 1, 5).unwrap_err(), Error::UnknownNode);

    // With no status surface, stats stay zero/unavailable and waits fail
    // loudly instead of pretending the node is synced.
    let cluster = r.into_cluster();
    let mut r2 = Replication::new(cluster).without_status();
    assert_eq!(r2.commit_index(), 0);
    assert_eq!(r2.applied_index(1), 0);
    assert_eq!(r2.lag(1), None);
    assert_eq!(
        r2.wait_synced(1, 1, 5).unwrap_err(),
        Error::StatusUnavailable
    );
}

#[test]
fn test_map_cluster_err() {
    assert_eq!(map_cluster_err(raft::Error::NoLeader), Error::NoLeader);
    assert_eq!(map_cluster_err(raft::Error::Timeout), Error::Timeout);
    assert_eq!(
        map_cluster_err(raft::Error::UnknownNode),
        Error::UnknownNode
    );
    assert_eq!(map_cluster_err(raft::Error::AlreadyUp), Error::AlreadyUp);
    let other = raft::Error::CommandTooLarge;
    assert_eq!(map_cluster_err(other.clone()), Error::Raft(other));
}

#[test]
fn test_replication_cluster_status_bridge() {
    let dir = TempDir::new("repl-status-bridge");
    let mut r = open_repl_cluster(&dir, 604);
    r.cluster_mut().run_until_leader(200).unwrap();
    let receipt = r.write(b"k", b"v").unwrap();
    {
        let status = r.status().expect("default cluster exposes ClusterStatus");
        for id in 1..=3u64 {
            assert!(status.node_up(id), "node {id} should be up");
            assert!(
                status.node_applied_index(id) >= receipt.index,
                "node {id} applied index below receipt"
            );
        }
        assert!(status.max_commit_index() >= receipt.index);
        assert!(status.max_applied_index() >= receipt.index);
    }
    let fake = FakeClusterStatus {
        up: HashMap::from([(1, true)]),
        applied: HashMap::from([(1, 42)]),
        max_com: 42,
        max_appl: 42,
    };
    let override_status: Arc<dyn ClusterStatus> = Arc::new(fake);
    r.set_status_override(Some(override_status));
    assert_eq!(r.commit_index(), 42);
    assert_eq!(r.applied_index(1), 42);
    assert!(r.role(1).is_some());
    assert_eq!(r.lag(1), Some(0));
}
