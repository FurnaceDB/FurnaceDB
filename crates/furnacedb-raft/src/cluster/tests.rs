use super::*;
use crate::message::{ClientRequestMessage, Message, Request, RequestKind, ResponseKind};
use crate::store::{encode_get, encode_set};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "furnacedb-raft-cluster-{}-{}-{}",
            tag,
            std::process::id(),
            n
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn open_test_cluster(n: usize, seed: u64) -> (TempDir, Cluster) {
    let dir = TempDir::new("cluster");
    let c = Cluster::open(dir.path().join("cluster"), n, Config::for_tests(), seed).unwrap();
    (dir, c)
}

fn open_test_cluster_cfg(n: usize, cfg: Config, seed: u64) -> (TempDir, Cluster) {
    let dir = TempDir::new("cluster");
    let c = Cluster::open(dir.path().join("cluster"), n, cfg, seed).unwrap();
    (dir, c)
}

fn decode_found(raw: &[u8]) -> Option<Vec<u8>> {
    if raw.is_empty() || raw[0] == 0 {
        return None;
    }
    let (vl, n) = furnacedb_kv::util::decode_uvarint(&raw[1..]).expect("varint");
    let s = furnacedb_kv::util::checked_slice(raw, 1 + n, vl).expect("slice");
    Some(s.to_vec())
}

fn cluster_read_key(c: &Cluster, id: NodeId, key: &str) -> Option<Vec<u8>> {
    let raw = c
        .read_local(id, &encode_get(key.as_bytes()))
        .unwrap_or_else(|e| panic!("read local node {id} key {key:?}: {e}"));
    decode_found(&raw)
}

fn require_cluster_value(c: &Cluster, id: NodeId, key: &str, want: &str) {
    let got = cluster_read_key(c, id, key);
    assert_eq!(
        got.as_deref(),
        Some(want.as_bytes()),
        "node {id} key {key:?} value mismatch"
    );
}

fn cluster_write_keys(c: &mut Cluster, start: usize, count: usize) {
    for i in 0..count {
        let k = format!("k{:03}", start + i);
        let v = format!("v{}", start + i);
        let op = encode_set(k.as_bytes(), v.as_bytes());
        let p = c
            .propose(&op)
            .unwrap_or_else(|e| panic!("propose {k}: {e}"));
        c.wait_committed(p.index, 200)
            .unwrap_or_else(|e| panic!("wait committed {k}: {e}"));
        c.wait_applied(p.index, 200)
            .unwrap_or_else(|e| panic!("wait applied {k}: {e}"));
    }
}

fn cluster_leader_id(c: &Cluster) -> NodeId {
    c.leader().expect("expected a leader")
}

fn first_node_not(size: usize, id: NodeId) -> NodeId {
    for nid in 1..=size as NodeId {
        if nid != id {
            return nid;
        }
    }
    0
}

#[test]
fn cluster_single_node_elects_and_serves() {
    let (_dir, mut c) = open_test_cluster(1, 11);
    let lid = c.run_until_leader(60).unwrap();
    assert_eq!(lid, 1);
    let op = encode_set(b"hello", b"world");
    let p = c.propose(&op).unwrap();
    c.wait_committed(p.index, 100).unwrap();
    c.wait_applied(p.index, 100).unwrap();
    let got = c.read_on_leader(&encode_get(b"hello"), 100).unwrap();
    assert_eq!(decode_found(&got).as_deref(), Some(&b"world"[..]));
    c.nodes
        .get_mut(&lid)
        .unwrap()
        .client_status(0, 999)
        .unwrap();
    c.tick_n(5).unwrap();
    let resps = c.take_responses(lid);
    // The earlier proposal response remains queued; read_on_leader must not
    // steal unrelated responses.
    assert!(resps
        .iter()
        .any(|r| r.id == p.index || r.response.kind == ResponseKind::Write));
    let status = resps
        .iter()
        .find(|r| r.id == 999)
        .expect("status response for id 999");
    assert_eq!(status.response.kind, ResponseKind::Status);
    assert_eq!(status.response.status.leader, lid);
    let m = c.raft_metrics();
    assert_eq!(m.elections_won, 1);
    assert!(m.elections_started >= 1);
    assert!(m.entries_applied >= 2);
    assert_eq!(m.reads_served, 1);
}

#[test]
fn cluster_three_nodes_elect_one_leader() {
    let (_dir, mut c) = open_test_cluster(3, 22);
    c.run_until_leader(100).unwrap();
    let mut leaders = 0;
    let mut term = 0;
    for nid in 1..=3u64 {
        let nd = c.nodes.get(&nid).unwrap();
        if nd.is_leader() {
            leaders += 1;
        }
        if term == 0 {
            term = nd.term;
        } else {
            assert_eq!(nd.term, term, "terms disagree on node {nid}");
        }
    }
    assert_eq!(leaders, 1);
    c.tick_n(8).unwrap();
    let lid = c.leader().expect("expected leader");
    for nid in 1..=3u64 {
        let nd = c.nodes.get(&nid).unwrap();
        if nd.is_leader() {
            continue;
        }
        assert_eq!(nd.leader_id(), lid, "follower {nid} leader_id mismatch");
    }
}

#[test]
fn cluster_replicates_to_all_nodes() {
    let (_dir, mut c) = open_test_cluster(3, 33);
    c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 10);
    for nid in 1..=3u64 {
        require_cluster_value(&c, nid, "k007", "v7");
    }
}

#[test]
fn cluster_forwards_follower_client_requests() {
    let (_dir, mut c) = open_test_cluster(3, 44);
    let lid = c.run_until_leader(100).unwrap();
    c.tick_n(8).unwrap();
    let fid = first_node_not(c.size, lid);
    let term = c.nodes.get(&fid).unwrap().term;
    assert_ne!(c.nodes.get(&fid).unwrap().leader_id(), 0);
    let op = encode_set(b"fw", b"1");
    c.nodes.get_mut(&fid).unwrap().receive(Envelope {
        from: 0,
        to: fid,
        term,
        message: Message::ClientRequest(ClientRequestMessage {
            reply_to: 0,
            id: 4242,
            request: Request {
                kind: RequestKind::Write,
                command: op,
            },
        }),
    });
    let mut done = false;
    for _ in 0..200 {
        if done {
            break;
        }
        c.tick().unwrap();
        for r in c.take_responses(fid) {
            if r.id == 4242 {
                assert_eq!(r.response.kind, ResponseKind::Write);
                done = true;
            }
        }
    }
    assert!(done, "forwarded request did not complete");
    require_cluster_value(&c, lid, "fw", "1");
}

#[test]
fn cluster_reelects_after_leader_kill_and_heals_on_restart() {
    let (_dir, mut c) = open_test_cluster(3, 55);
    let lid1 = c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 5);
    c.kill(lid1).unwrap();
    let lid2 = c.run_until_leader(150).unwrap();
    assert_ne!(lid2, lid1);
    cluster_write_keys(&mut c, 5, 5);
    c.restart(lid1).unwrap();
    c.tick_n(120).unwrap();
    for nid in 1..=3u64 {
        require_cluster_value(&c, nid, "k009", "v9");
    }
    assert!(c.leader().is_some());
}

#[test]
fn cluster_minority_stalls_while_majority_proceeds() {
    let (_dir, mut c) = open_test_cluster(3, 66);
    let lid = c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 3);
    let fid = first_node_not(c.size, lid);
    c.isolate(fid);
    cluster_write_keys(&mut c, 3, 4);
    assert!(cluster_read_key(&c, fid, "k006").is_none());
    c.heal(fid);
    c.tick_n(150).unwrap();
    require_cluster_value(&c, fid, "k006", "v6");
    assert!(c.leader().is_some());
}

#[test]
fn cluster_snapshot_transfers_to_lagging_follower() {
    let mut cfg = Config::for_tests();
    cfg.snapshot_threshold = 8;
    let (_dir, mut c) = open_test_cluster_cfg(3, cfg, 77);
    let lid = c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 5);
    let fid = first_node_not(c.size, lid);
    c.isolate(fid);
    cluster_write_keys(&mut c, 5, 40);
    let leader = c.nodes.get(&cluster_leader_id(&c)).unwrap();
    assert_ne!(leader.log.base_index, 0);
    c.heal(fid);
    c.tick_n(300).unwrap();
    for nid in 1..=3u64 {
        require_cluster_value(&c, nid, "k044", "v44");
    }
    assert_ne!(c.nodes.get(&fid).unwrap().log.base_index, 0);
    let lid3 = c.leader().expect("expected leader before kill");
    c.kill(lid3).unwrap();
    c.restart(lid3).unwrap();
    c.tick_n(200).unwrap();
    assert!(c.leader().is_some());
    assert_ne!(c.nodes.get(&lid3).unwrap().log.base_index, 0);
    for nid in 1..=3u64 {
        require_cluster_value(&c, nid, "k044", "v44");
    }
}

#[test]
fn cluster_conf_change_adds_voter_end_to_end() {
    let (_dir, mut c) = open_test_cluster(3, 31);
    c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 3);
    let voters = c.current_voters().unwrap();
    c.join_node(4, &voters).unwrap();
    assert!(!c.nodes.get(&4).unwrap().is_voter());
    let add = c.propose_conf_add(4, b"10.0.0.4:9004").unwrap();
    c.wait_committed(add.index, 300).unwrap();
    c.wait_applied(add.index, 300).unwrap();
    let mut spins = 0;
    while !c.nodes.get(&4).unwrap().is_voter() && spins < 300 {
        spins += 1;
        c.tick().unwrap();
    }
    assert!(c.nodes.get(&4).unwrap().is_voter());
    let leader = c.nodes.get(&cluster_leader_id(&c)).unwrap();
    assert_eq!(leader.cluster_size(), 4);
    cluster_write_keys(&mut c, 3, 3);
    require_cluster_value(&c, 4, "k005", "v5");
    c.kill(4).unwrap();
    assert_eq!(c.join_node(4, &voters).err(), Some(Error::AlreadyUp));
    c.restart(4).unwrap();
    c.tick_n(60).unwrap();
    assert!(c.nodes.get(&4).unwrap().is_voter());
    require_cluster_value(&c, 4, "k005", "v5");
}

#[test]
fn cluster_conf_change_removes_follower() {
    let (_dir, mut c) = open_test_cluster(3, 41);
    let lid = c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 3);
    let fid = first_node_not(c.size, lid);
    let rm = c.propose_conf_remove(fid).unwrap();
    c.wait_committed(rm.index, 300).unwrap();
    c.wait_applied(rm.index, 300).unwrap();
    let leader = c.nodes.get(&lid).unwrap();
    assert_eq!(leader.cluster_size(), 2);
    assert!(!leader.voter_addrs.contains_key(&fid));
    c.kill(fid).unwrap();
    c.tick_n(120).unwrap();
    assert!(c.leader().is_some());
    cluster_write_keys(&mut c, 3, 2);
}

#[test]
fn cluster_leader_removing_itself_hands_off() {
    let (_dir, mut c) = open_test_cluster(3, 51);
    let lid = c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 3);
    let rm = c.propose_conf_remove(lid).unwrap();
    c.wait_committed(rm.index, 300).unwrap();
    c.tick_n(120).unwrap();
    {
        let old = c.nodes.get(&lid).unwrap();
        assert!(!old.is_leader());
        assert!(!old.is_voter());
    }
    let lid2 = c.run_until_leader(300).unwrap();
    assert_ne!(lid2, lid);
    assert_eq!(c.nodes.get(&lid2).unwrap().cluster_size(), 2);
    cluster_write_keys(&mut c, 3, 2);
}

#[test]
fn cluster_snapshot_install_carries_membership() {
    let mut cfg = Config::for_tests();
    cfg.snapshot_threshold = 8;
    let (_dir, mut c) = open_test_cluster_cfg(3, cfg, 61);
    c.run_until_leader(100).unwrap();
    cluster_write_keys(&mut c, 0, 3);
    let voters = c.current_voters().unwrap();
    c.join_node(4, &voters).unwrap();
    let add = c.propose_conf_add(4, b"127.0.0.1:9004").unwrap();
    c.wait_committed(add.index, 300).unwrap();
    c.wait_applied(add.index, 300).unwrap();
    c.kill(4).unwrap();
    cluster_write_keys(&mut c, 3, 40);
    let leader = c.nodes.get(&cluster_leader_id(&c)).unwrap();
    assert!(
        leader.log.base_index > add.index,
        "leader base index {} want > {}",
        leader.log.base_index,
        add.index
    );
    c.restart(4).unwrap();
    c.tick_n(600).unwrap();
    assert!(c.nodes.get(&4).unwrap().is_voter());
    require_cluster_value(&c, 4, "k042", "v42");
}

#[test]
fn cluster_dedups_retried_client_writes() {
    let (_dir, mut c) = open_test_cluster(3, 71);
    let lid = c.run_until_leader(100).unwrap();
    let op = encode_set(b"dk", b"dv");
    let idx = {
        let leader = c.nodes.get_mut(&lid).unwrap();
        let idx = leader.propose(&op, 0, 9001).unwrap();
        assert_eq!(leader.propose(&op, 0, 9001), Err(Error::RequestInFlight));
        idx
    };
    c.wait_committed(idx, 200).unwrap();
    c.wait_applied(idx, 200).unwrap();
    let leader = c.nodes.get_mut(&lid).unwrap();
    let _ = leader.take_responses();
    let op2 = encode_set(b"dk2", b"nope");
    let last_before = leader.log.last_index();
    let idx2 = leader.propose(&op2, 0, 9001).unwrap();
    assert_eq!(idx2, idx);
    assert_eq!(leader.log.last_index(), last_before);
    let resps = leader.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 9001);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    assert!(leader.metrics.requests_deduped >= 2);
}

#[test]
fn cluster_dedups_retried_forwarded_requests() {
    let (_dir, mut c) = open_test_cluster(3, 81);
    let lid = c.run_until_leader(100).unwrap();
    let fid = first_node_not(c.size, lid);
    let last_before = c.nodes.get(&lid).unwrap().log.last_index();
    for _ in 0..2 {
        let term = c.nodes.get(&fid).unwrap().term;
        c.nodes.get_mut(&fid).unwrap().receive(Envelope {
            from: 0,
            to: fid,
            term,
            message: Message::ClientRequest(ClientRequestMessage {
                reply_to: 0,
                id: 777,
                request: Request {
                    kind: RequestKind::Write,
                    command: encode_set(b"fk", b"fv"),
                },
            }),
        });
    }
    c.tick_n(300).unwrap();
    assert_eq!(c.nodes.get(&lid).unwrap().log.last_index(), last_before + 1);
    let resps = c.take_responses(fid);
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 777);
    assert!(
        c.nodes.get(&lid).unwrap().metrics.requests_deduped
            + c.nodes.get(&fid).unwrap().metrics.requests_deduped
            >= 1
    );
    require_cluster_value(&c, fid, "fk", "fv");
}

#[test]
fn cluster_linearizable_reads_see_committed_writes() {
    let (_dir, mut c) = open_test_cluster(3, 88);
    c.run_until_leader(100).unwrap();
    let p = c.propose(&encode_set(b"rk", b"rv")).unwrap();
    c.wait_committed(p.index, 200).unwrap();
    let got = c.read_on_leader(&encode_get(b"rk"), 200).unwrap();
    assert_eq!(decode_found(&got).as_deref(), Some(&b"rv"[..]));
}

#[test]
fn cluster_uncommitted_write_lost_on_leader_failover() {
    let (_dir, mut c) = open_test_cluster(3, 101);
    let lid = c.run_until_leader(100).unwrap();
    let _ = c.propose(&encode_set(b"q", b"1")).unwrap();
    c.kill(lid).unwrap();
    let lid2 = c.run_until_leader(150).unwrap();
    assert_ne!(lid2, lid);
    let got = c.read_on_leader(&encode_get(b"q"), 200).unwrap();
    assert!(decode_found(&got).is_none(), "uncommitted write visible");
}

#[test]
fn cluster_two_nodes_commit_only_with_both() {
    let (_dir, mut c) = open_test_cluster(2, 102);
    let lid = c.run_until_leader(100).unwrap();
    let p = c.propose(&encode_set(b"q", b"1")).unwrap();
    c.wait_committed(p.index, 200).unwrap();
    c.wait_applied(p.index, 200).unwrap();
    let other = if lid == 1 { 2 } else { 1 };
    require_cluster_value(&c, other, "q", "1");
    c.isolate(other);
    let p2 = c.propose(&encode_set(b"q", b"2")).unwrap();
    for _ in 0..30 {
        c.tick().unwrap();
    }
    let leader = c.nodes.get(&cluster_leader_id(&c)).unwrap();
    assert!(leader.log.commit_index < p2.index);
    c.heal(other);
    c.wait_committed(p2.index, 200).unwrap();
}

/// Ticks until a live leader exists whose term is at least every live
/// non-isolated node's term. `leader()` alone can return a stale minority
/// leader immediately after `heal`: its role is still Leader until a tick
/// delivers a higher-term message, and proposing into it loses the entry
/// once the real quorum elects a newer leader. The chaos test's snapshot
/// drill must start from a settled leader for its isolated-lagger writes
/// to remain committed.
fn settle_leader(c: &mut Cluster, max_rounds: usize) -> NodeId {
    for _ in 0..max_rounds {
        if let Some(lid) = c.leader() {
            let leader_term = c.nodes.get(&lid).map(|n| n.term).unwrap_or(0);
            let max_up_term = c
                .sorted_node_ids()
                .into_iter()
                .filter(|id| c.is_up(*id) && !c.isolated.contains(id))
                .filter_map(|id| c.nodes.get(&id).map(|n| n.term))
                .max()
                .unwrap_or(0);
            if leader_term >= max_up_term {
                return lid;
            }
        }
        c.tick().unwrap();
    }
    panic!("no settled leader after {max_rounds} rounds");
}

fn chaos_test_seed() -> u64 {
    match std::env::var("FURNACE_SEED") {
        Ok(s) if !s.is_empty() => {
            if let Some(rest) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                u64::from_str_radix(rest, 16).unwrap_or(0)
            } else {
                s.parse::<u64>().unwrap_or(0)
            }
        }
        _ => 0,
    }
}

struct Prng {
    s: u64,
}

fn prng_below(p: &mut Prng, n: u64) -> u64 {
    let mut x = p.s;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    p.s = x;
    (x.wrapping_mul(2685821657736338717)) % n
}

#[test]
fn cluster_chaos_converges_with_metrics() {
    let mut cfg = Config::for_tests();
    cfg.snapshot_threshold = 16;
    let seed = chaos_test_seed();
    let cluster_seed = if seed == 0 { 20240 } else { seed };
    let (_dir, mut c) = open_test_cluster_cfg(3, cfg, cluster_seed);

    let mut rng = Prng {
        s: if seed == 0 {
            0xC0FFEE
        } else {
            seed.wrapping_mul(0x9e3779b97f4a7c15)
        },
    };
    let mut expected: HashMap<String, String> = HashMap::new();
    // Phase-2 keys are overwritten repeatedly while leaders fail over. A
    // write whose Propose succeeded may still commit after WaitApplied
    // timed out, so final state for those keys can legitimately be any
    // attempted version at or after the last acknowledged version.
    let mut attempted: HashMap<String, Vec<u64>> = HashMap::new();
    let mut last_acked_ver: HashMap<String, u64> = HashMap::new();
    let mut touched: HashSet<String> = HashSet::new();
    let mut down = [false; 3];
    let mut down_count = 0usize;
    let mut isolated = [false; 3];
    let mut ver = 0u64;

    c.run_until_leader(200).unwrap();
    for kidx in 0..10 {
        ver += 1;
        let k = format!("ck{kidx:03}");
        let v = format!("v{ver}");
        let p = c.propose(&encode_set(k.as_bytes(), v.as_bytes())).unwrap();
        c.wait_committed(p.index, 200).unwrap();
        c.wait_applied(p.index, 200).unwrap();
        expected.insert(k.clone(), v);
        touched.insert(k);
    }

    let mut key_cursor = 100usize;
    const NKEYS: usize = 20;
    for round in 0..120 {
        if round == 60 && down_count == 0 {
            if let Some(lid) = c.leader() {
                if c.kill(lid).is_ok() {
                    down[(lid - 1) as usize] = true;
                    down_count += 1;
                }
            }
        }
        let r = prng_below(&mut rng, 100);
        if r < 30 {
            let kidx = 100 + (key_cursor % NKEYS);
            key_cursor += 1;
            ver += 1;
            let ks = format!("ck{kidx:03}");
            let vs = format!("v{ver}");
            let p = match c.propose(&encode_set(ks.as_bytes(), vs.as_bytes())) {
                Ok(p) => p,
                Err(_) => {
                    touched.insert(ks);
                    let _ = c.tick_n(2);
                    continue;
                }
            };
            touched.insert(ks.clone());
            attempted.entry(ks.clone()).or_default().push(ver);
            if c.wait_applied(p.index, 25).is_err() {
                let _ = c.tick_n(2);
                continue;
            }
            last_acked_ver.insert(ks, ver);
            let _ = c.tick_n(2);
        } else if r < 40 {
            if down_count > 0 {
                let _ = c.tick_n(2);
                continue;
            }
            let id = prng_below(&mut rng, 3) + 1;
            if !c.nodes.contains_key(&id) {
                let _ = c.tick_n(2);
                continue;
            }
            if c.kill(id).is_err() {
                let _ = c.tick_n(2);
                continue;
            }
            down[(id - 1) as usize] = true;
            down_count += 1;
            let _ = c.tick_n(3);
        } else if r < 50 {
            let id = down
                .iter()
                .position(|&is_down| is_down)
                .map(|i| i as u64 + 1)
                .unwrap_or(0);
            if id != 0 {
                c.restart(id)
                    .unwrap_or_else(|e| panic!("phase2 restart {id}: {e}"));
                down[(id - 1) as usize] = false;
                down_count = down_count.saturating_sub(1);
            }
            let _ = c.tick_n(3);
        } else if r < 60 {
            let mut cands = Vec::new();
            for (i, (&is_down, &is_isolated)) in down.iter().zip(&isolated).enumerate() {
                let nid = i as u64 + 1;
                if !is_down && !is_isolated && c.nodes.contains_key(&nid) {
                    cands.push(nid);
                }
            }
            if !cands.is_empty() {
                let pick = cands[prng_below(&mut rng, cands.len() as u64) as usize];
                c.isolate(pick);
                isolated[(pick - 1) as usize] = true;
            }
            let _ = c.tick_n(3);
        } else if r < 70 {
            let mut cands = Vec::new();
            for (i, &is_isolated) in isolated.iter().enumerate() {
                if is_isolated {
                    cands.push(i as u64 + 1);
                }
            }
            if !cands.is_empty() {
                let pick = cands[prng_below(&mut rng, cands.len() as u64) as usize];
                c.heal(pick);
                isolated[(pick - 1) as usize] = false;
            }
            let _ = c.tick_n(5);
        } else {
            let _ = c.tick_n(3);
        }
    }

    for i in 0..3 {
        let nid = i as u64 + 1;
        if isolated[i] {
            c.heal(nid);
            isolated[i] = false;
        }
        if down[i] {
            c.restart(nid)
                .unwrap_or_else(|e| panic!("phase3 restart {nid}: {e}"));
            down[i] = false;
            down_count = down_count.saturating_sub(1);
        }
    }
    settle_leader(&mut c, 300);

    // Deterministic snapshot drill.
    {
        let lid = settle_leader(&mut c, 300);
        let lagger = first_node_not(c.size, lid);
        assert_ne!(lagger, 0);
        c.isolate(lagger);
        isolated[(lagger - 1) as usize] = true;
        for w in 0..30 {
            ver += 1;
            let k = format!("ck{:03}", 200 + w);
            let v = format!("v{ver}");
            touched.insert(k.clone());
            let p = c
                .propose(&encode_set(k.as_bytes(), v.as_bytes()))
                .unwrap_or_else(|e| panic!("drill propose {k}: {e}"));
            c.wait_committed(p.index, 300)
                .unwrap_or_else(|e| panic!("drill wait committed {k}: {e}"));
            c.wait_applied(p.index, 300)
                .unwrap_or_else(|e| panic!("drill wait applied {k}: {e}"));
            let _ = v;
        }
        c.heal(lagger);
        let _ = isolated[(lagger - 1) as usize];
        let _ = settle_leader(&mut c, 300);
    }

    for f in 0..5 {
        ver += 1;
        let k = format!("ck{:03}", 30 + f);
        let v = format!("v{ver}");
        let p = c
            .propose(&encode_set(k.as_bytes(), v.as_bytes()))
            .unwrap_or_else(|e| panic!("final propose {k}: {e}"));
        c.wait_committed(p.index, 200).unwrap();
        c.wait_applied(p.index, 200).unwrap();
        expected.insert(k.clone(), v);
        touched.insert(k);
    }

    let got = c.read_on_leader(&encode_get(b"ck000"), 200).unwrap();
    assert!(decode_found(&got).is_some(), "final read ck000 missing");

    // Quiesce: every node applies everything anyone applied.
    let mut max_applied = 0;
    for i in 1..=3u64 {
        let a = c
            .nodes
            .get(&i)
            .unwrap_or_else(|| panic!("node {i} missing after chaos phases"))
            .applied_index;
        if a > max_applied {
            max_applied = a;
        }
    }
    c.wait_applied(max_applied, 300).unwrap();

    // Settle until applied indexes stop moving entirely.
    {
        let mut quiet = 0;
        let mut rounds = 0;
        let mut prev = [0u64; 3];
        let mut first = true;
        while quiet < 3 && rounds < 200 {
            rounds += 1;
            c.tick_n(10).unwrap();
            let mut cur = [0u64; 3];
            for i in 1..=3u64 {
                cur[(i - 1) as usize] = c
                    .nodes
                    .get(&i)
                    .unwrap_or_else(|| panic!("node {i} missing while settling"))
                    .applied_index;
            }
            if !first && prev == cur {
                quiet += 1;
            } else {
                quiet = 0;
            }
            prev = cur;
            first = false;
        }
        assert_eq!(quiet, 3, "cluster did not settle after {rounds} rounds");
    }

    let mut mismatches = 0;
    for k in &touched {
        let v1 = cluster_read_key(&c, 1, k);
        let v2 = cluster_read_key(&c, 2, k);
        let v3 = cluster_read_key(&c, 3, k);
        if v1 != v2 || v1 != v3 {
            mismatches += 1;
        }
    }
    assert_eq!(mismatches, 0, "convergence mismatches");
    for (k, want) in &expected {
        let got = cluster_read_key(&c, 1, k);
        assert_eq!(
            got.as_deref()
                .map(|b| String::from_utf8_lossy(b).into_owned()),
            Some(want.clone()),
            "acked key {k}"
        );
    }
    for (k, versions) in &attempted {
        let got = cluster_read_key(&c, 1, k);
        let Some(raw) = got else {
            assert!(
                !last_acked_ver.contains_key(k),
                "acked key {k} missing after convergence"
            );
            continue;
        };
        let text = String::from_utf8_lossy(&raw).into_owned();
        let n = text
            .strip_prefix('v')
            .and_then(|d| d.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("key {k} has malformed value {text:?}"));
        assert!(
            versions.contains(&n),
            "key {k} value {text:?} was never proposed (attempted={versions:?})"
        );
        if let Some(&acked) = last_acked_ver.get(k) {
            assert!(
                n >= acked,
                "key {k} regressed to v{n}, below last acked v{acked}"
            );
        }
    }
    let m = c.raft_metrics();
    assert!(m.elections_won >= 2);
    assert!(m.elections_started >= m.elections_won);
    assert!(m.heartbeats_sent > 0);
    assert!(m.appends_sent > 0);
    assert!(m.entries_applied >= 15);
    assert!(m.reads_served >= 1);
    assert!(m.snapshots_sent + m.snapshots_installed >= 1);
}

#[test]
fn cluster_splits_batches_by_byte_budget() {
    let mut cfg = Config::for_tests();
    cfg.max_append_entries = 100;
    cfg.max_command_bytes = 256;
    cfg.max_append_bytes = 300;
    let (_dir, mut c) = open_test_cluster_cfg(3, cfg, 92);
    c.run_until_leader(100).unwrap();
    for i in 0..10 {
        let k = format!("bk{i:03}");
        let vb = vec![b'a' + i as u8; 200];
        let p = c
            .propose(&encode_set(k.as_bytes(), &vb))
            .unwrap_or_else(|e| panic!("propose bk{i}: {e}"));
        c.wait_committed(p.index, 500).unwrap();
        c.wait_applied(p.index, 500).unwrap();
    }
    for nid in 1..=3u64 {
        let v = cluster_read_key(&c, nid, "bk009");
        assert_eq!(v.map(|v| v.len()), Some(200));
    }
}

#[test]
fn cluster_open_rejects_incoherent_size_config() {
    let dir = TempDir::new("incoherent");
    let mut cfg = Config::for_tests();
    cfg.max_command_bytes = 1 << 20;
    cfg.max_append_bytes = 1 << 10;
    let res = Cluster::open(dir.path().join("base"), 1, cfg, 93);
    assert_eq!(res.err(), Some(Error::InvalidConfig));
}

#[test]
fn cluster_rejects_oversized_and_reserved_commands() {
    let mut cfg = Config::for_tests();
    cfg.max_command_bytes = 1024;
    let (_dir, mut c) = open_test_cluster_cfg(3, cfg, 91);
    c.run_until_leader(100).unwrap();
    let big = vec![b'x'; 1025];
    assert_eq!(c.propose(&big).err(), Some(Error::CommandTooLarge));
    let forged = [crate::types::RESERVED_CMD_BYTE, 1, 2, 3];
    assert_eq!(c.propose(&forged).err(), Some(Error::ReservedCommand));
    cluster_write_keys(&mut c, 0, 3);
}

#[test]
fn cluster_admits_exactly_at_cap_commands() {
    let cfg = Config::for_tests();
    let cap_bytes = cfg.max_command_bytes;
    let (_dir, mut c) = open_test_cluster_cfg(1, cfg, 94);
    c.run_until_leader(100).unwrap();
    let key = "edge";
    let value_len = cap_bytes - 2 - key.len() - 4;
    let val = vec![b'y'; value_len];
    let op = encode_set(key.as_bytes(), &val);
    assert_eq!(op.len(), cap_bytes);
    let lid = c.leader().expect("no leader");
    let idx = c
        .nodes
        .get_mut(&lid)
        .unwrap()
        .propose(&op, 0, 9001)
        .expect("propose at cap");
    c.wait_committed(idx, 200).unwrap();
    c.wait_applied(idx, 200).unwrap();
    let back = cluster_read_key(&c, 1, key);
    assert_eq!(back.map(|b| b.len()), Some(value_len));
}

#[test]
fn cluster_state_persists_across_process_restart_on_disk() {
    let dir = TempDir::new("persist");
    let base = dir.path().join("base");
    let cfg = Config::for_tests();
    let seed = 4242u64;
    let mut c = Cluster::open(&base, 3, cfg.clone(), seed).unwrap();
    c.run_until_leader(200).unwrap();
    let p = c.propose(&encode_set(b"persist", b"disk")).unwrap();
    c.wait_committed(p.index, 200).unwrap();
    c.wait_applied(p.index, 200).unwrap();
    c.close();
    assert!(base.join("n1").join("MANIFEST").exists());
    let mut c2 = Cluster::open(&base, 3, cfg, seed).unwrap();
    for id in 1..=3u64 {
        let got = c2.read_local(id, &encode_get(b"persist")).unwrap();
        assert_eq!(
            decode_found(&got).as_deref(),
            Some(&b"disk"[..]),
            "node {id} reopened read"
        );
    }
    let lid2 = c2.run_until_leader(200).unwrap();
    let p2 = c2.propose(&encode_set(b"after", b"reopen")).unwrap();
    c2.wait_applied(p2.index, 200).unwrap();
    let got = c2.read_local(lid2, &encode_get(b"after")).unwrap();
    assert!(decode_found(&got).is_some());
}
