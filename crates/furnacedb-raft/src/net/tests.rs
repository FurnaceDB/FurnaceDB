use super::cluster::NetClusterInner;
use super::wire::client_request_frame_with_kind;
use super::*;
use crate::store::{encode_get, encode_set};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, AtomicU64};
use std::sync::mpsc;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);
// Each test reserves a 512-port range (client ports use +500..+504),
// keeping parallel test clusters collision-free.
static NEXT_PORT_BASE: AtomicU16 = AtomicU16::new(20000);

fn alloc_port_base() -> u16 {
    NEXT_PORT_BASE.fetch_add(512, Ordering::SeqCst)
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "furnacedb-raft-net-{}-{}-{}",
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

fn net_test_config() -> Config {
    // Loopback tests run wall-clock Raft over real sockets/threads, unlike
    // the deterministic simulator. `Config::for_tests()`'s 40-80ms
    // election window is shorter than one initial dial-backoff retry
    // (100ms full jitter + 50ms poll) and shorter than scheduler pauses
    // on loaded runners, so a follower can expire before its outbound
    // stream dials and force a spurious re-election mid-request. Give
    // heartbeats and startup/reconnect dials ample wall-clock headroom.
    let mut cfg = Config::for_tests();
    cfg.election_timeout_min_ms = 500;
    cfg.election_timeout_max_ms = 1000;
    cfg.heartbeat_interval_ms = 50;
    cfg.client_timeout_ms = 500;
    cfg
}

fn open_test_net_cluster(dir: &TempDir, n: usize, port_base: u16) -> NetCluster {
    open_net_cluster(
        dir.path().join("net"),
        n,
        port_base,
        net_test_config(),
        9000,
    )
    .unwrap()
}

/// Retries writes that observed a transient leaderless window (a wall-
/// clock re-election), pumping until a leader emerges again.
fn propose_with_retry(c: &NetCluster, command: &[u8], deadline_ms: u64) -> Proposal {
    let deadline = Instant::now() + Duration::from_millis(deadline_ms);
    loop {
        match c.propose(command) {
            Ok(p) => return p,
            Err(Error::NoLeader) if Instant::now() < deadline => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let _ = c.run_until_leader(remaining.as_millis() as u64);
            }
            Err(e) => panic!("propose failed: {e}"),
        }
    }
}

/// Linearizable read that retries on a leadership change (`Aborted` /
/// `NoLeader`), which ReadIndex reports instead of serving a stale answer.
fn read_on_leader_with_retry(c: &NetCluster, command: &[u8], deadline_ms: u64) -> Vec<u8> {
    let deadline = Instant::now() + Duration::from_millis(deadline_ms);
    loop {
        match c.read_on_leader(command, 2000) {
            Ok(data) => return data,
            Err(Error::Aborted) | Err(Error::NoLeader) if Instant::now() < deadline => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let _ = c.run_until_leader(remaining.as_millis() as u64);
            }
            Err(e) => panic!("read_on_leader failed: {e}"),
        }
    }
}

fn net_decode_found(data: &[u8]) -> Option<Vec<u8>> {
    if data.is_empty() || data[0] == 0 {
        return None;
    }
    let (vl, n) = furnacedb_kv::util::decode_uvarint(&data[1..]).ok()?;
    let s = furnacedb_kv::util::checked_slice(data, 1 + n, vl).ok()?;
    Some(s.to_vec())
}

fn first_node_not(size: usize, id: NodeId) -> NodeId {
    for nid in 1..=size as NodeId {
        if nid != id {
            return nid;
        }
    }
    0
}

fn node_is_voter(c: &NetCluster, id: NodeId) -> bool {
    let st = lock(&c.inner.state);
    st.nodes
        .get(&id)
        .map(|n| n.node.is_voter())
        .unwrap_or(false)
}

fn current_leader_has_peer(c: &NetCluster, peer: NodeId) -> Option<bool> {
    let st = lock(&c.inner.state);
    let lid = NetClusterInner::leader_locked(&st)?;
    st.nodes.get(&lid).map(|n| n.has_peer(peer))
}

#[test]
fn net_dial_backoff_schedule_is_exponential_and_capped() {
    let cases: &[(u32, u64)] = &[
        (0, 100),
        (1, 200),
        (2, 400),
        (5, 3200),
        (6, 5000),
        (100, 5000),
        (u32::MAX, 5000),
    ];
    for (fails, want) in cases {
        assert_eq!(dial_backoff_ms(*fails), *want, "fails={fails}");
    }
    for i in 0..8u32 {
        let cap_ms = dial_backoff_ms(i);
        for r in 0..50u64 {
            let s = dial_sleep_ms(i, r.wrapping_mul(0x9E3779B97F4A7C15).wrapping_add(i as u64));
            assert!(s <= cap_ms, "dial_sleep_ms({i},{r}) = {s} > cap {cap_ms}");
        }
    }
    assert_eq!(dial_sleep_ms(0, 0), 0);
}

#[test]
fn net_send_queue_fifo_and_close_semantics() {
    let q = SendQueue::new(3, 1 << 20);
    for s in ["a", "bb", "ccc"] {
        assert_eq!(q.push(s.as_bytes().to_vec()), 0, "push {s}");
    }
    assert_eq!(q.push(b"dddd".to_vec()), 1);
    q.close();
    let mut got = Vec::new();
    while let Some(b) = q.pop() {
        got.push(String::from_utf8(b).unwrap());
    }
    assert_eq!(got, vec!["bb", "ccc", "dddd"]);
    assert_eq!(q.push(b"x".to_vec()), 1);
    q.close();
    assert_eq!(q.pop(), None);
    q.drain();
}

#[test]
fn net_send_queue_byte_cap_sheds_oldest() {
    let q = SendQueue::new(1024, 10);
    assert_eq!(q.push(b"12345".to_vec()), 0);
    assert_eq!(q.push(b"12345678".to_vec()), 1);
    let first = q.pop().unwrap();
    assert_eq!(first, b"12345678");
    q.close();
    assert_eq!(q.pop(), None);
}

#[test]
fn parse_peer_addr_good_and_bad() {
    let good = [
        ("127.0.0.1:9004", "127.0.0.1:9004"),
        ("10.0.0.2:1", "10.0.0.2:1"),
        ("::1:9004", "[::1]:9004"),
    ];
    for (input, want) in good {
        assert_eq!(parse_peer_addr(input).unwrap(), want, "input={input}");
    }
    let bad = [
        "",
        "host:9004",
        "127.0.0.1:",
        ":9004",
        "127.0.0.1:abc",
        "127.0.0.1:99999",
        "127.0.0.1",
    ];
    for input in bad {
        assert_eq!(
            parse_peer_addr(input),
            Err(Error::InvalidPeerAddr),
            "input={input}"
        );
    }
}

#[test]
fn client_frame_helpers_roundtrip_and_reject_corruption() {
    for kind in [ClientKind::Read, ClientKind::Write, ClientKind::Status] {
        for body in [&b""[..], &b"payload"[..]] {
            let frame = client_request_frame(42, kind, body).unwrap();
            let view = parse_client_request(&frame).unwrap();
            assert_eq!(view.id, 42);
            assert_eq!(view.kind, kind);
            assert_eq!(view.body, body);
            assert_eq!(frame.len(), CLIENT_HEADER_LEN + body.len());
        }
    }
    assert_eq!(
        client_request_frame_with_kind(1, 9, &[]),
        Err(Error::Corruption)
    );
    let req_frame = client_request_frame(7, ClientKind::Write, b"ab").unwrap();
    let mut bad_tag = req_frame.clone();
    bad_tag[0] = 0;
    assert!(parse_client_request(&bad_tag).is_none());
    let mut bad_kind = req_frame.clone();
    bad_kind[9] = 3;
    assert!(parse_client_request(&bad_kind).is_none());
    let mut bad_len = req_frame.clone();
    bad_len[10] += 1;
    assert!(parse_client_request(&bad_len).is_none());
    assert!(parse_client_request(&req_frame[..CLIENT_HEADER_LEN - 1]).is_none());

    let resp_frame = client_response_frame(99, 1, &[2]).unwrap();
    let rv = parse_client_response(&resp_frame).unwrap();
    assert_eq!(rv.id, 99);
    assert_eq!(rv.result, 1);
    assert_eq!(rv.body, &[2][..]);
    let mut bad_result = resp_frame.clone();
    bad_result[9] = 2;
    assert!(parse_client_response(&bad_result).is_none());
}

#[test]
fn net_three_nodes_elect_replicate_and_read() {
    let dir = TempDir::new("net3");
    let base = alloc_port_base();
    let c = open_test_net_cluster(&dir, 3, base);
    let lid = c.run_until_leader(30000).unwrap();
    assert!((1..=3).contains(&lid));
    for i in 0..5 {
        let k = format!("nk{i:03}");
        let v = format!("nv{i}");
        let op = encode_set(k.as_bytes(), v.as_bytes());
        let p = propose_with_retry(&c, &op, 30000);
        c.wait_committed(p.index, 30000).unwrap();
        c.wait_applied(p.index, 30000).unwrap();
        let got = read_on_leader_with_retry(&c, &encode_get(k.as_bytes()), 30000);
        let val = net_decode_found(&got);
        assert_eq!(val.as_deref(), Some(v.as_bytes()));
    }
}

#[test]
fn net_leader_kill_fails_over_without_losing_committed_writes() {
    let dir = TempDir::new("netkill");
    let base = alloc_port_base();
    let c = open_test_net_cluster(&dir, 3, base);
    let p0 = c.run_until_leader(30000).unwrap();
    let p = propose_with_retry(&c, &encode_set(b"fk", b"fv"), 30000);
    c.wait_committed(p.index, 30000).unwrap();
    c.wait_applied(p.index, 30000).unwrap();
    c.kill(p0).unwrap();
    let p1 = c.run_until_leader(30000).unwrap();
    assert_ne!(p1, p0);
    let got = read_on_leader_with_retry(&c, &encode_get(b"fk"), 30000);
    assert_eq!(net_decode_found(&got).as_deref(), Some(&b"fv"[..]));
    c.restart(p0).unwrap();
    let p2 = c.run_until_leader(30000).unwrap();
    assert_eq!(p2, p1);
}

#[test]
fn net_conf_change_adds_voter_over_the_wire() {
    let dir = TempDir::new("netadd");
    let port_base = alloc_port_base();
    let c = open_test_net_cluster(&dir, 3, port_base);
    c.run_until_leader(30000).unwrap();
    let p = c.propose(&encode_set(b"mk", b"mv")).unwrap();
    c.wait_committed(p.index, 30000).unwrap();
    c.wait_applied(p.index, 30000).unwrap();
    let voters = c.current_voters().unwrap();
    c.join_node(4, &voters).unwrap();
    assert!(!node_is_voter(&c, 4));
    let addr = format!("127.0.0.1:{}", port_base + 4);
    let add = c.propose_conf_add(4, addr.as_bytes()).unwrap();
    c.wait_committed(add.index, 30000).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !node_is_voter(&c, 4) && Instant::now() < deadline {
        c.pump_all().unwrap();
        thread::sleep(Duration::from_millis(2));
    }
    assert!(node_is_voter(&c, 4), "joiner did not become a voter");
    let p2 = c.propose(&encode_set(b"mk2", b"mv2")).unwrap();
    c.wait_committed(p2.index, 30000).unwrap();
    c.wait_applied(p2.index, 30000).unwrap();
    let got = c.read_local(4, &encode_get(b"mk2")).unwrap();
    assert_eq!(net_decode_found(&got).as_deref(), Some(&b"mv2"[..]));
    c.kill(4).unwrap();
    assert_eq!(c.join_node(4, &voters).err(), Some(Error::AlreadyUp));
    c.restart(4).unwrap();
    c.run_until_leader(30000).unwrap();
    assert!(node_is_voter(&c, 4), "membership did not survive restart");
}

#[test]
fn net_conf_change_removes_voter_tears_down_transport() {
    let dir = TempDir::new("netrm");
    let base = alloc_port_base();
    let c = open_test_net_cluster(&dir, 3, base);
    c.run_until_leader(30000).unwrap();
    let lid = c.leader().expect("leader");
    let fid = first_node_not(3, lid);
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let has = current_leader_has_peer(&c, fid);
        if has == Some(false) {
            break;
        }
        if has.is_some() {
            // Re-propose removal on each pumped round: under heavy load a
            // leader change can overwrite the uncommitted conf entry's
            // index with a noop. wait_committed(index)/wait_applied(index)
            // then return Ok even though the voter was never removed, so
            // check the real peer table and retry until it converges.
            // Already-applied/in-flight/no-leader errors are expected.
            let _ = c.propose_conf_remove(fid);
        }
        c.pump_all().unwrap();
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(current_leader_has_peer(&c, fid), Some(false));
    let p = propose_with_retry(&c, &encode_set(b"rk", b"rv"), 30000);
    c.wait_committed(p.index, 30000).unwrap();
    c.wait_applied(p.index, 30000).unwrap();
    c.kill(fid).unwrap();
    let leader = c.run_until_leader(30000).unwrap();
    assert_ne!(leader, fid);
}

#[test]
fn net_node_lifecycle_starts_pumps_stops_cleanly() {
    let dir = TempDir::new("netlife");
    let mut n = open_net_node(
        1,
        dir.path().join("n1"),
        0,
        0,
        &HashMap::new(),
        net_test_config(),
        777,
    )
    .unwrap();
    n.start().unwrap();
    for i in 0..50 {
        n.pump().unwrap_or_else(|e| panic!("pump {i}: {e}"));
    }
    n.close();
}

#[test]
fn net_client_port_serves_reads_writes_status_with_forwarding() {
    let dir = TempDir::new("netclient");
    let base = alloc_port_base();
    let c = open_test_net_cluster(&dir, 3, base);
    let lid = c.run_until_leader(30000).unwrap();
    let fid = first_node_not(3, lid);
    let lead_addr = c.client_addr(lid);
    let follow_addr = c.client_addr(fid);
    c.start_pumps();

    let mut lead_cli = Client::open(lead_addr, wall_now_ms() as u64).unwrap();
    let set = encode_set(b"ck", b"cv");
    let w = lead_cli.request(ClientKind::Write, &set, 200).unwrap();
    let idx = write_response_index(&w).expect("write response index");
    assert!(idx > 0);
    let r = lead_cli
        .request(ClientKind::Read, &encode_get(b"ck"), 200)
        .unwrap();
    assert_eq!(r.kind, ResponseKind::Read);
    assert_eq!(net_decode_found(&r.data).as_deref(), Some(&b"cv"[..]));
    let st = lead_cli.request(ClientKind::Status, &[], 200).unwrap();
    assert_eq!(st.kind, ResponseKind::Status);
    assert_eq!(st.status.leader, lid);

    let mut fcli = Client::open(follow_addr, (wall_now_ms() as u64) ^ 0xA5A5A5A5A5A5A5A5).unwrap();
    let set2 = encode_set(b"fk2", b"fv2");
    let w2 = fcli.request(ClientKind::Write, &set2, 200).unwrap();
    assert!(write_response_index(&w2).is_some());
    let r2 = fcli
        .request(ClientKind::Read, &encode_get(b"fk2"), 200)
        .unwrap();
    assert_eq!(r2.kind, ResponseKind::Read);
    assert_eq!(net_decode_found(&r2.data).as_deref(), Some(&b"fv2"[..]));
    c.stop_pumps();
}

#[test]
fn net_open_client_validation() {
    assert_eq!(
        Client::open("127.0.0.1:1", 0).err(),
        Some(Error::InvalidClientId)
    );
    let mut cli = Client::open("127.0.0.1:1", 7).unwrap();
    assert_eq!(
        cli.request(ClientKind::Read, &[], 0),
        Err(Error::InvalidAttempts)
    );
    assert_eq!(
        cli.request(ClientKind::Read, &[], -1),
        Err(Error::InvalidAttempts)
    );
    assert_eq!(
        client_request_frame_with_kind(1, 9, &[]),
        Err(Error::Corruption)
    );
}

#[test]
fn dialer_does_not_hold_peers_lock_while_dialing() {
    let dir = TempDir::new("diallock");
    let mut peer_addrs = HashMap::new();
    peer_addrs.insert(1u64, "127.0.0.1:1".to_string());
    let mut n = open_net_node(
        2,
        dir.path().join("n2"),
        0,
        0,
        &peer_addrs,
        net_test_config(),
        5,
    )
    .unwrap();
    let (started_tx, started_rx) = mpsc::sync_channel::<()>(1);
    n.set_dialer(move |_addr, stop| {
        let _ = started_tx.try_send(());
        stop.wait_stopped();
        Err(io::Error::new(io::ErrorKind::Interrupted, "stopped"))
    });
    n.start().unwrap();
    started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("dialLoop never attempted the peer");
    // Must return immediately even though the custom dialer is blocked.
    assert!(n.has_peer(1), "peer missing from transport map");
    n.close();
}

#[test]
fn client_request_deadline_bounds_stalled_peer() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (accepted_tx, accepted_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let handle = thread::spawn(move || match listener.accept() {
        Ok((conn, _)) => {
            let _ = accepted_tx.send(());
            let _ = release_rx.recv();
            let _ = conn.shutdown(Shutdown::Both);
        }
        Err(_) => {
            let _ = accepted_tx.send(());
        }
    });
    let mut c = Client::open(addr, 1).unwrap();
    c.attempt_timeout = Duration::from_millis(50);
    let start = Instant::now();
    let res = c.request(ClientKind::Status, &[], 1);
    let elapsed = start.elapsed();
    let _ = release_tx.send(());
    let _ = accepted_rx.recv_timeout(Duration::from_secs(2));
    let _ = handle.join();
    assert_eq!(res, Err(Error::ClientExhausted));
    assert!(
        elapsed <= Duration::from_secs(1),
        "Request took {elapsed:?}, deadline did not bound stalled read"
    );
}

#[test]
fn net_cluster_state_persists_across_close_and_reopen() {
    let dir = TempDir::new("netpersist");
    let port_base = alloc_port_base();
    let c = open_net_cluster(
        dir.path().join("net"),
        3,
        port_base,
        net_test_config(),
        1234,
    )
    .unwrap();
    c.run_until_leader(30000).unwrap();
    let p = propose_with_retry(&c, &encode_set(b"netpersist", b"ondisk"), 30000);
    c.wait_committed(p.index, 30000).unwrap();
    c.wait_applied(p.index, 30000).unwrap();
    c.close();
    let c2 = open_net_cluster(
        dir.path().join("net"),
        3,
        port_base,
        net_test_config(),
        1234,
    )
    .unwrap();
    c2.run_until_leader(30000).unwrap();
    let got = read_on_leader_with_retry(&c2, &encode_get(b"netpersist"), 30000);
    assert_eq!(net_decode_found(&got).as_deref(), Some(&b"ondisk"[..]));
}

#[test]
fn client_invalid_response_surfaces_request_id_reused() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut lb = [0u8; 4];
        stream.read_exact(&mut lb).unwrap();
        let len = u32::from_le_bytes(lb) as usize;
        let mut req = vec![0u8; len];
        stream.read_exact(&mut req).unwrap();
        let id = u64::from_le_bytes(req[1..9].try_into().unwrap());
        let frame = client_response_frame(id, 1, &[ERR_CODE_INVALID]).unwrap();
        stream
            .write_all(&(frame.len() as u32).to_le_bytes())
            .unwrap();
        stream.write_all(&frame).unwrap();
    });
    let mut c = Client::open(addr, 7).unwrap();
    assert_eq!(
        c.request(ClientKind::Status, &[], 3),
        Err(Error::RequestIdReused)
    );
    handle.join().unwrap();
}

#[test]
fn net_membership_sync_updates_existing_peer_addr_and_drops_removed() {
    let dir = TempDir::new("netsync");
    let mut addrs = HashMap::new();
    addrs.insert(1u64, "127.0.0.1:41001".to_string());
    addrs.insert(3u64, "127.0.0.1:41003".to_string());
    let mut node = open_net_node(
        2,
        dir.path().join("n2"),
        0,
        0,
        &addrs,
        net_test_config(),
        77,
    )
    .unwrap();
    // Same voter set index but changed address must replace the peer.
    node.node_mut()
        .voter_addrs
        .insert(1, b"127.0.0.1:42001".to_vec());
    node.sync_membership().unwrap();
    {
        let peers = read_lock(&node.shared.peers);
        assert_eq!(peers.get(&1).unwrap().addr, "127.0.0.1:42001");
        assert!(peers.contains_key(&3));
    }
    // Removing a voter drops its peer transport.
    node.node_mut().voter_addrs.remove(&1);
    node.sync_membership().unwrap();
    assert!(!node.has_peer(1));
    assert!(node.has_peer(3));
    node.close();
}
