use super::*;
use crate::persist::{
    load_commit, load_hard_state, load_log_entries, load_snapshot, load_voters, save_commit,
    save_hard_state, save_snapshot, save_voters, write_log_entries, Snapshot as PersistSnapshot,
};
use crate::store::{encode_get, encode_set, FurnaceStateMachine};
use crate::types::{Entry, Voter};
use furnacedb_kv::{MemStore, Write};

fn mem() -> Arc<MemStore> {
    Arc::new(MemStore::new())
}

fn open_test_node(
    id: NodeId,
    peers: &[NodeId],
    cfg: Config,
    store: Arc<MemStore>,
    seed: u64,
    now_ms: i64,
) -> Result<(Node, Arc<FurnaceStateMachine>)> {
    let store_dyn: Arc<dyn KvStore> = store;
    let fsm = Arc::new(FurnaceStateMachine::new(store_dyn.clone())?);
    let node = Node::open(id, peers, cfg, fsm.clone(), store_dyn, seed, now_ms)?;
    Ok((node, fsm))
}

fn run_until_leader(node: &mut Node, cfg: &Config, now: &mut i64) {
    for _ in 0..200 {
        if node.is_leader() {
            return;
        }
        *now += i64::from(cfg.tick_ms);
        node.tick(*now).unwrap();
    }
    panic!("node {} did not become leader", node.id);
}

fn force_leader_with(node: &mut Node, peers: &[NodeId], term: Term) {
    node.term = term;
    let next = node.log.last_index().saturating_add(1);
    let mut progress = HashMap::new();
    for &p in peers {
        progress.insert(
            p,
            PeerProgress {
                match_index: 0,
                next_index: next,
                read_ack: 0,
            },
        );
    }
    node.role = RoleState::Leader(LeaderState {
        progress,
        pending_writes: HashMap::new(),
        pending_reads: Vec::new(),
        snapshot_inflight: HashMap::new(),
        read_seq: 0,
        last_heartbeat_ms: node.now_ms,
    });
}

fn push_uvarint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v & 0x7f) as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn snapshot_image(applied: u64, kvs: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&applied.to_le_bytes());
    out.extend_from_slice(&(kvs.len() as u32).to_le_bytes());
    for (k, v) in kvs {
        push_uvarint(&mut out, k.len() as u64);
        out.extend_from_slice(k);
        push_uvarint(&mut out, v.len() as u64);
        out.extend_from_slice(v);
    }
    out
}

#[test]
fn node_open_config_validation() {
    // Default config opens fine.
    let store = mem();
    let (mut node, _fsm) = open_test_node(1, &[], Config::default(), store, 1, 28_777).unwrap();
    node.close();

    type ConfigCase = (&'static str, Box<dyn Fn(&mut Config)>);
    let cases: Vec<ConfigCase> = vec![
        (
            "max<=min",
            Box::new(|c| c.election_timeout_max_ms = c.election_timeout_min_ms),
        ),
        (
            "min<3*heartbeat",
            Box::new(|c| c.election_timeout_min_ms = c.heartbeat_interval_ms * 2),
        ),
        (
            "append budget < command cap",
            Box::new(|c| c.max_append_bytes = c.max_command_bytes - 1),
        ),
        ("snapshot retry zero", Box::new(|c| c.snapshot_retry_ms = 0)),
        ("dedup capacity zero", Box::new(|c| c.dedup_capacity = 0)),
        ("client timeout zero", Box::new(|c| c.client_timeout_ms = 0)),
        ("max connections zero", Box::new(|c| c.max_connections = 0)),
        ("max inbox zero", Box::new(|c| c.max_inbox_messages = 0)),
        (
            "max reassembly zero",
            Box::new(|c| c.max_reassembly_bytes = 0),
        ),
    ];
    for (name, mutate) in cases {
        let mut cfg = Config::default();
        mutate(&mut cfg);
        let res = open_test_node(1, &[], cfg, mem(), 1, 0);
        assert!(
            matches!(res, Err(Error::InvalidConfig)),
            "{name}: expected InvalidConfig"
        );
    }

    // Peers must exclude self: fail closed, never panic.
    assert_eq!(
        open_test_node(1, &[1], Config::default(), mem(), 1, 0).err(),
        Some(Error::InvalidNode)
    );
}

#[test]
fn node_single_node_write_read_dedup_and_admission() {
    let store = mem();
    let fsm_placeholder =
        Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let cfg = {
        let mut c = Config::for_tests();
        c.max_command_bytes = 1024;
        c
    };
    let fsm = fsm_placeholder;
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node = Node::open(1, &[], cfg.clone(), fsm.clone(), store_dyn, 11, 0).unwrap();
    let mut now = 0i64;
    run_until_leader(&mut node, &cfg, &mut now);
    assert_eq!(node.leader_id(), 1);
    assert!(node.term > 0);

    // Write commits and applies synchronously on a single node.
    let idx = node
        .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 1)
        .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    let got_idx = Index::from_le_bytes(resps[0].response.data[..8].try_into().unwrap());
    assert_eq!(got_idx, idx);

    // Retry with the same id replays the cached result, appends nothing.
    let last_before = node.log.last_index();
    let idx2 = node
        .propose(&encode_set(b"k2", b"nope"), LOCAL_CLIENT, 1)
        .unwrap();
    assert_eq!(idx2, idx);
    assert_eq!(node.log.last_index(), last_before);
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    assert!(node.metrics.requests_deduped >= 1);
    assert_eq!(fsm.read(&encode_get(b"k2")).unwrap(), vec![0]);

    // ReadIndex read on a single node is served synchronously.
    node.client_read(&encode_get(b"k"), LOCAL_CLIENT, 2)
        .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 2);
    assert_eq!(resps[0].response.kind, ResponseKind::Read);
    assert_eq!(resps[0].response.data, vec![1, 1, b'v']);
    assert!(node.metrics.reads_served >= 1);

    // Retrying a completed read id replays the cached read result.
    node.client_read(&encode_get(b"other"), LOCAL_CLIENT, 2)
        .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 2);
    assert_eq!(resps[0].response.kind, ResponseKind::Read);
    assert_eq!(resps[0].response.data, vec![1, 1, b'v']);

    // Status request is served immediately with live counters.
    node.local_client_request(
        3,
        &Request {
            kind: RequestKind::Status,
            command: Vec::new(),
        },
    )
    .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Status);
    assert_eq!(resps[0].response.status.leader, 1);
    assert_eq!(resps[0].response.status.term, node.term);
    assert_eq!(resps[0].response.status.applied_index, node.applied_index);

    // Admission: oversized and reserved-prefix commands are rejected
    // loudly with nothing appended.
    let before = node.log.last_index();
    let big = vec![0u8; cfg.max_command_bytes + 1];
    assert_eq!(
        node.propose(&big, LOCAL_CLIENT, 4),
        Err(Error::CommandTooLarge)
    );
    let forged = [RESERVED_CMD_BYTE, 1, 2, 3];
    assert_eq!(
        node.propose(&forged, LOCAL_CLIENT, 5),
        Err(Error::ReservedCommand)
    );
    assert_eq!(node.log.last_index(), before);
}

#[test]
fn node_snapshot_and_restart_recovery() {
    let store = mem();
    let cfg = {
        let mut c = Config::for_tests();
        c.snapshot_threshold = 2;
        c
    };
    let sm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let mut node = Node::open(1, &[], cfg.clone(), sm, store.clone(), 5, 0).unwrap();
    let mut now = 0i64;
    run_until_leader(&mut node, &cfg, &mut now);
    for i in 0..3u8 {
        let key = vec![b'k', b'0' + i];
        let val = vec![b'v', b'0' + i];
        node.propose(&encode_set(&key, &val), LOCAL_CLIENT, 10 + u64::from(i))
            .unwrap();
        let _ = node.take_responses();
    }
    assert!(node.log.base_index > 0, "expected snapshot to advance base");
    let base = node.log.base_index;
    node.close();

    // Reopen against the same store: snapshot base, applied state, and
    // applied index are recovered.
    let fsm2 = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node2 = Node::open(1, &[], cfg, fsm2.clone(), store_dyn, 5, now).unwrap();
    assert_eq!(node2.log.base_index, base);
    assert!(node2.applied_index >= base);
    let got = fsm2.read(&encode_get(b"k2")).unwrap();
    assert_eq!(got, vec![1, 2, b'v', b'2']);
    node2.close();
}

#[test]
fn follower_append_persists_overwritten_suffix() {
    let store = mem();
    let cfg = Config::default();
    let (mut node, _fsm) = open_test_node(2, &[1, 3], cfg.clone(), store.clone(), 7, 0).unwrap();
    node.receive(Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![
                Entry {
                    index: 1,
                    term: 1,
                    command: Some(b"a".to_vec()),
                    conf: None,
                },
                Entry {
                    index: 2,
                    term: 1,
                    command: Some(b"b".to_vec()),
                    conf: None,
                },
            ],
        }),
    });
    node.tick(1).unwrap();
    // New leader 3 in term 2 replaces entry 2 and appends entry 3.
    node.receive(Envelope {
        from: 3,
        to: 2,
        term: 2,
        message: Message::Append(AppendMessage {
            base_index: 1,
            base_term: 1,
            entries: vec![
                Entry {
                    index: 2,
                    term: 2,
                    command: Some(b"c".to_vec()),
                    conf: None,
                },
                Entry {
                    index: 3,
                    term: 2,
                    command: Some(b"d".to_vec()),
                    conf: None,
                },
            ],
        }),
    });
    node.tick(2).unwrap();
    node.close();

    // Reopen: rewritten entry 2 must be term2:c on disk too.
    let fsm2 = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node2 = Node::open(2, &[1, 3], cfg, fsm2, store_dyn, 7, 2).unwrap();
    let e = node2.log.get(2).unwrap();
    assert_eq!((e.term, e.command.as_deref()), (2, Some(&b"c"[..])));
    let e = node2.log.get(3).unwrap();
    assert_eq!((e.term, e.command.as_deref()), (2, Some(&b"d"[..])));
    let e = node2.log.get(1).unwrap();
    assert_eq!((e.term, e.command.as_deref()), (1, Some(&b"a"[..])));
    node2.close();
}

#[test]
fn follower_append_truncation_persists_tail_deletion() {
    let store = mem();
    let cfg = Config::default();
    let (mut node, _fsm) = open_test_node(2, &[1, 3], cfg.clone(), store.clone(), 7, 0).unwrap();
    // Leader 1 term 1 appends [1:a, 2:b, 3:c].
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![
                Entry {
                    index: 1,
                    term: 1,
                    command: Some(b"a".to_vec()),
                    conf: None,
                },
                Entry {
                    index: 2,
                    term: 1,
                    command: Some(b"b".to_vec()),
                    conf: None,
                },
                Entry {
                    index: 3,
                    term: 1,
                    command: Some(b"c".to_vec()),
                    conf: None,
                },
            ],
        }),
    })
    .unwrap();
    // New leader 3 term 2 keeps entry 1, replaces 2, drops 3.
    node.on_message(&Envelope {
        from: 3,
        to: 2,
        term: 2,
        message: Message::Append(AppendMessage {
            base_index: 1,
            base_term: 1,
            entries: vec![Entry {
                index: 2,
                term: 2,
                command: Some(b"B".to_vec()),
                conf: None,
            }],
        }),
    })
    .unwrap();
    assert_eq!(node.log.last_index(), 2);
    assert!(node.log.get(3).is_none());
    let loaded = load_log_entries(store.as_ref(), 0).unwrap();
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[1].term, 2);
    assert_eq!(loaded[1].command.as_deref(), Some(&b"B"[..]));
    node.close();
}

#[test]
fn open_node_restores_commit_and_replays_applied() {
    let store = mem();
    write_log_entries(
        store.as_ref(),
        &[
            Entry {
                index: 1,
                term: 1,
                command: Some(encode_set(b"k", b"v")),
                conf: None,
            },
            Entry {
                index: 2,
                term: 1,
                command: None,
                conf: None,
            },
        ],
    )
    .unwrap();
    save_commit(store.as_ref(), 2, 1).unwrap();
    save_hard_state(store.as_ref(), 1, None).unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node = Node::open(1, &[], Config::default(), fsm.clone(), store_dyn, 3, 0).unwrap();
    assert_eq!(node.log.commit_index, 2);
    assert_eq!(node.commit_index, 2);
    assert_eq!(node.applied_index, 2);
    let got = fsm.read(&encode_get(b"k")).unwrap();
    assert_eq!(got, vec![1, 1, b'v']);
    node.close();
}

#[test]
fn append_base_index_zero_rejected_on_compacted_follower() {
    let store = mem();
    let (mut node, _fsm) =
        open_test_node(2, &[1, 3], Config::default(), store.clone(), 9, 0).unwrap();
    // Simulate a snapshot-compacted follower (base 10, term 1) receiving
    // a hostile/legacy leader Append with BaseIndex=0 and entry 11.
    node.term = 1;
    node.log.base_index = 10;
    node.log.base_term = 1;
    node.log.commit_index = 10;
    node.applied_index = 10;
    let env = Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 11,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            }],
        }),
    };
    node.on_message(&env)
        .expect("hostile append returned error instead of rejecting");
    assert!(node.log.entries.is_empty());
    assert_eq!(node.log.last_index(), 10);
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    let Message::AppendResponse(resp) = &out[0].message else {
        panic!("want append rejection, got {:?}", out[0]);
    };
    assert_eq!(resp.match_index, 0);
    assert_eq!(resp.reject_index, 11);

    // A valid append at the compacted base is still accepted.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 10,
            base_term: 1,
            entries: vec![Entry {
                index: 11,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            }],
        }),
    })
    .unwrap();
    let e = node.log.get(11).unwrap();
    assert_eq!(e.command.as_deref(), Some(&b"x"[..]));
    let loaded = load_log_entries(store.as_ref(), 11).unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].index, 11);
    node.close();
}

#[test]
fn hostile_append_entries_are_rejected_without_mutation() {
    let store = mem();
    let (mut node, _fsm) = open_test_node(2, &[1, 3], Config::default(), store, 7, 0).unwrap();
    // Mismatched entry index.
    let bad = Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 5,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            }],
        }),
    };
    assert_eq!(node.on_message(&bad), Err(Error::Corruption));
    assert!(node.log.entries.is_empty());
    assert_eq!(node.log.last_index(), 0);
    // Dual payload arm.
    let both = Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 1,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: Some(ConfChange {
                    op: ConfOp::Add,
                    node: 4,
                    addr: b"addr".to_vec(),
                }),
            }],
        }),
    };
    assert_eq!(node.on_message(&both), Err(Error::Corruption));
    assert!(node.log.entries.is_empty());
    // Entry term beyond the current/envelope term.
    let future = Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 1,
                term: 2,
                command: Some(b"x".to_vec()),
                conf: None,
            }],
        }),
    };
    assert_eq!(node.on_message(&future), Err(Error::Corruption));
    assert!(node.log.entries.is_empty());
    // Valid append of entry 1, then term regression in a later batch.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 1,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            }],
        }),
    })
    .unwrap();
    let regress = Envelope {
        from: 2,
        to: 2,
        term: 2,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![
                Entry {
                    index: 1,
                    term: 2,
                    command: Some(b"x".to_vec()),
                    conf: None,
                },
                Entry {
                    index: 2,
                    term: 1,
                    command: Some(b"y".to_vec()),
                    conf: None,
                },
            ],
        }),
    };
    assert_eq!(node.on_message(&regress), Err(Error::Corruption));
    assert_eq!(node.log.last_index(), 1);
    assert!(node.log.get(2).is_none());
    node.close();
}

#[test]
fn open_node_rejects_hostile_store_state() {
    // Persisted commit beyond the log end.
    let store = mem();
    write_log_entries(
        store.as_ref(),
        &[Entry {
            index: 1,
            term: 1,
            command: Some(b"x".to_vec()),
            conf: None,
        }],
    )
    .unwrap();
    save_commit(store.as_ref(), 5, 1).unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );
    // Gap in persisted log.
    let store = mem();
    write_log_entries(
        store.as_ref(),
        &[Entry {
            index: 2,
            term: 1,
            command: Some(b"x".to_vec()),
            conf: None,
        }],
    )
    .unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );
    // Zero-term log row.
    let store = mem();
    store
        .apply(&[Write {
            key: crate::persist::log_key(1),
            value: Some([0u8; 8].to_vec()),
        }])
        .unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );
    // Snapshot with nonzero index and zero term.
    let store = mem();
    save_snapshot(
        store.as_ref(),
        &PersistSnapshot {
            last_index: 4,
            last_term: 0,
            data: Vec::new(),
            voters: Vec::new(),
            voters_index: 0,
        },
    )
    .unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::default(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );
}

#[test]
fn node_election_campaign_vote_and_stepdown_rules() {
    let store = mem();
    let (mut node, _fsm) =
        open_test_node(2, &[1, 3], Config::default(), store.clone(), 7, 0).unwrap();
    node.receive(Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Campaign(CampaignMessage {
            last_index: 0,
            last_term: 0,
        }),
    });
    node.tick(0).unwrap();
    assert_eq!(node.term, 1);
    assert_eq!(node.voted_for, Some(1));
    assert_eq!(node.role_tag(), RoleTag::Follower);
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].from, 2);
    assert_eq!(out[0].to, 1);
    assert_eq!(out[0].term, 1);
    match &out[0].message {
        Message::CampaignResponse(r) => assert!(r.vote),
        m => panic!("unexpected {:?}", m),
    }
    let hs = load_hard_state(store.as_ref()).unwrap();
    assert_eq!(hs.term, 1);
    assert_eq!(hs.voted_for, Some(1));

    // Same-term competing campaign: deny without changing the vote.
    node.receive(Envelope {
        from: 3,
        to: 2,
        term: 1,
        message: Message::Campaign(CampaignMessage {
            last_index: 0,
            last_term: 0,
        }),
    });
    node.tick(1).unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::CampaignResponse(r) => assert!(!r.vote),
        m => panic!("unexpected {:?}", m),
    }
    assert_eq!(node.voted_for, Some(1));
    let hs = load_hard_state(store.as_ref()).unwrap();
    assert_eq!(hs.term, 1);
    assert_eq!(hs.voted_for, Some(1));

    // Higher-term campaign resets the vote and grants to the new term.
    node.receive(Envelope {
        from: 1,
        to: 2,
        term: 2,
        message: Message::Campaign(CampaignMessage {
            last_index: 0,
            last_term: 0,
        }),
    });
    node.tick(2).unwrap();
    assert_eq!(node.term, 2);
    assert_eq!(node.voted_for, Some(1));
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].term, 2);
    match &out[0].message {
        Message::CampaignResponse(r) => assert!(r.vote),
        m => panic!("unexpected {:?}", m),
    }
}

#[test]
fn removed_node_never_votes_or_campaigns() {
    let store = mem();
    save_voters(
        store.as_ref(),
        0,
        &[Voter::new(1, Vec::new()), Voter::new(3, Vec::new())],
    )
    .unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node = Node::open(2, &[1, 3], Config::for_tests(), fsm, store_dyn, 7, 0).unwrap();
    assert!(!node.is_voter());
    assert_eq!(node.cluster_size(), 2);
    assert_eq!(node.majority(), 2);
    node.receive(Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Campaign(CampaignMessage {
            last_index: 0,
            last_term: 0,
        }),
    });
    node.tick(0).unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::CampaignResponse(r) => assert!(!r.vote),
        m => panic!("unexpected {:?}", m),
    }
    let hs = load_hard_state(store.as_ref()).unwrap();
    assert_eq!(hs.term, 1);
    assert_eq!(hs.voted_for, None);
    node.tick(1000).unwrap();
    assert_eq!(node.role_tag(), RoleTag::Follower);
    assert_eq!(node.metrics.elections_started, 0);
    assert!(node.take_outbox().is_empty());
}

#[test]
fn voter_ignores_campaign_from_removed_node() {
    let store = mem();
    save_voters(
        store.as_ref(),
        0,
        &[Voter::new(1, Vec::new()), Voter::new(3, Vec::new())],
    )
    .unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node = Node::open(1, &[3], Config::for_tests(), fsm, store_dyn, 7, 0).unwrap();
    // Node 2 was removed from the config; its stale higher-term campaign
    // must be ignored (no term bump, no vote, no hard-state write).
    node.receive(Envelope {
        from: 2,
        to: 1,
        term: 9,
        message: Message::Campaign(CampaignMessage {
            last_index: 0,
            last_term: 0,
        }),
    });
    node.tick(0).unwrap();
    assert_eq!(node.term, 0);
    assert_eq!(node.voted_for, None);
    assert!(node.take_outbox().is_empty());
    let hs = load_hard_state(store.as_ref()).unwrap();
    assert_eq!((hs.term, hs.voted_for), (0, None));
    // A configured voter campaigning in a legitimate new term still wins
    // our vote.
    node.receive(Envelope {
        from: 3,
        to: 1,
        term: 1,
        message: Message::Campaign(CampaignMessage {
            last_index: 0,
            last_term: 0,
        }),
    });
    node.tick(0).unwrap();
    assert_eq!(node.term, 1);
    assert_eq!(node.voted_for, Some(3));
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::CampaignResponse(r) => assert!(r.vote),
        m => panic!("unexpected {:?}", m),
    }
}

#[test]
fn follower_applies_conf_changes_and_persists_voters() {
    let store = mem();
    let (mut node, fsm) =
        open_test_node(2, &[1, 3], Config::default(), store.clone(), 7, 0).unwrap();
    // Append term1 entry 1 = add node 4.
    let add = ConfChange {
        op: ConfOp::Add,
        node: 4,
        addr: b"127.0.0.1:9004".to_vec(),
    };
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 1,
                term: 1,
                command: None,
                conf: Some(add.clone()),
            }],
        }),
    })
    .unwrap();
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 1,
            commit_index: 1,
            read_seq: 0,
        }),
    })
    .unwrap();
    let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
    assert_eq!(ids, vec![1, 2, 3, 4]);
    assert_eq!(node.peers, vec![1, 3, 4]);
    assert_eq!(node.voters_index, 1);
    assert_eq!(node.log.commit_index, 1);
    assert_eq!(node.applied_index, 1);
    assert_eq!(fsm.get_applied_index(), 0, "conf entries never reach SM");
    let saved = load_voters(store.as_ref()).unwrap().unwrap();
    assert_eq!(saved.voters_index, 1);
    let saved_ids: Vec<NodeId> = saved.voters.iter().map(|v| v.id).collect();
    assert_eq!(saved_ids, vec![1, 2, 3, 4]);
    let commit = load_commit(store.as_ref()).unwrap();
    assert_eq!((commit.index, commit.term), (1, 1));

    // Entry 2 removes node 4.
    let rem = ConfChange {
        op: ConfOp::Remove,
        node: 4,
        addr: Vec::new(),
    };
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 1,
            base_term: 1,
            entries: vec![Entry {
                index: 2,
                term: 1,
                command: None,
                conf: Some(rem),
            }],
        }),
    })
    .unwrap();
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 2,
            commit_index: 2,
            read_seq: 0,
        }),
    })
    .unwrap();
    let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
    assert_eq!(ids, vec![1, 2, 3]);
    assert_eq!(node.peers, vec![1, 3]);
    assert_eq!(node.voters_index, 2);
    assert_eq!(node.applied_index, 2);
    let saved = load_voters(store.as_ref()).unwrap().unwrap();
    assert_eq!(saved.voters_index, 2);
    assert_eq!(saved.voters.len(), 3);

    // Monotonicity guard rejects stale conf entries without mutation.
    node.apply_conf_change(1, &add).unwrap();
    assert_eq!(node.voters_index, 2);
    assert_eq!(node.voters().len(), 3);
    node.close();
}

#[test]
fn node_conf_propose_validation_and_single_step() {
    let store = mem();
    let cfg = Config::for_tests();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node = Node::open(1, &[], cfg.clone(), fsm, store_dyn, 1, 0).unwrap();
    let mut now = 0i64;
    run_until_leader(&mut node, &cfg, &mut now);

    assert_eq!(
        node.propose_conf_change(ConfOp::Add, 0, b"a", LOCAL_CLIENT, 1),
        Err(Error::InvalidNode)
    );
    assert_eq!(
        node.propose_conf_change(ConfOp::Add, 2, &[], LOCAL_CLIENT, 1),
        Err(Error::InvalidNode)
    );
    assert_eq!(
        node.propose_conf_change(
            ConfOp::Add,
            2,
            &vec![b'a'; MAX_CONF_ADDR + 1],
            LOCAL_CLIENT,
            1
        ),
        Err(Error::InvalidNode)
    );
    assert_eq!(
        node.propose_conf_change(ConfOp::Remove, 1, &[], LOCAL_CLIENT, 1),
        Err(Error::LastVoter)
    );
    assert_eq!(
        node.propose_conf_change(ConfOp::Remove, 9, &[], LOCAL_CLIENT, 1),
        Err(Error::NotVoter)
    );

    // Adding a voter commits synchronously on a one-voter cluster.
    let idx = node
        .propose_conf_change(ConfOp::Add, 2, b"127.0.0.1:9002", LOCAL_CLIENT, 2)
        .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
    assert_eq!(ids, vec![1, 2]);
    assert_eq!(node.voters_index, idx);
    assert_eq!(
        node.propose_conf_change(ConfOp::Add, 2, b"x", LOCAL_CLIENT, 3),
        Err(Error::AlreadyVoter)
    );
    assert_eq!(
        node.propose_conf_change(ConfOp::Remove, 2, b"x", LOCAL_CLIENT, 3),
        Err(Error::InvalidNode)
    );
    // Adding node 3 stays uncommitted (needs the new majority), and a
    // second in-flight conf change is refused.
    let idx2 = node
        .propose_conf_change(ConfOp::Add, 3, b"127.0.0.1:9003", LOCAL_CLIENT, 4)
        .unwrap();
    assert_eq!(idx2, idx + 1);
    assert_eq!(
        node.propose_conf_change(ConfOp::Add, 4, b"127.0.0.1:9004", LOCAL_CLIENT, 5),
        Err(Error::ConfChangeInFlight)
    );
    assert_eq!(node.voters_index, idx);
    node.close();
}

#[test]
fn node_dedup_inflight_capacity_and_abort_not_cached() {
    let store = mem();
    let cfg = {
        let mut c = Config::for_tests();
        c.dedup_capacity = 1;
        c
    };
    let (mut node, _fsm) = open_test_node(1, &[2, 3], cfg, store.clone(), 1, 0).unwrap();
    force_leader_with(&mut node, &[2, 3], 1);
    let idx = node
        .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 1)
        .unwrap();
    assert_eq!(idx, 1);
    assert!(node.dedup.map.contains_key(&1));
    assert_eq!(
        node.propose(&encode_set(b"k2", b"v2"), LOCAL_CLIENT, 1),
        Err(Error::RequestInFlight)
    );
    assert_eq!(
        node.propose(&encode_set(b"k3", b"v3"), LOCAL_CLIENT, 2),
        Err(Error::TooManyPendingRequests)
    );
    assert_eq!(node.metrics.requests_deduped, 1);

    // Step down in a higher term: pending write aborts client-visibly,
    // and the error is not cached.
    node.on_message(&Envelope {
        from: 2,
        to: 1,
        term: 2,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 0,
            commit_index: 0,
            read_seq: 0,
        }),
    })
    .unwrap();
    assert_eq!(node.role_tag(), RoleTag::Follower);
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Err);
    assert_eq!(resps[0].response.err, ClientError::Abort);
    assert_eq!(node.metrics.client_aborts, 1);
    assert!(!node.dedup.map.contains_key(&1));

    // Retrying the aborted id on a new leader executes fresh again.
    force_leader_with(&mut node, &[2, 3], 3);
    let idx2 = node
        .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 1)
        .unwrap();
    assert_eq!(idx2, 2);
    assert!(node.dedup.map.contains_key(&1));
    node.close();
}

#[test]
fn node_read_index_waits_for_quorum_and_serves_read() {
    let store = mem();
    let cfg = Config::for_tests();
    let (mut node, fsm) = open_test_node(1, &[2, 3], cfg, store.clone(), 1, 0).unwrap();
    force_leader_with(&mut node, &[2, 3], 1);
    // ReadIndex requires a committed entry from the leader's current term.
    node.append_and_replicate(None).unwrap();
    node.log.commit(1).unwrap();
    node.apply_committed().unwrap();
    let _ = node.take_outbox();
    node.client_read(&encode_get(b"k"), LOCAL_CLIENT, 9)
        .unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 2);
    for env in &out {
        assert!(matches!(env.message, Message::Read(ReadMessage { seq: 1 })));
    }
    assert!(node.take_responses().is_empty());
    // One follower ack gives a quorum (leader + 1 of 3).
    node.on_message(&Envelope {
        from: 2,
        to: 1,
        term: 1,
        message: Message::ReadResponse(ReadResponseMessage { seq: 1 }),
    })
    .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 9);
    assert_eq!(resps[0].response.kind, ResponseKind::Read);
    assert_eq!(resps[0].response.data, vec![0]);
    assert_eq!(node.metrics.reads_served, 1);
    // Only the current-term noop was applied; the read does not replicate.
    assert_eq!(fsm.get_applied_index(), 1);
    node.close();
}

#[test]
fn node_follower_forwards_client_requests_with_window_and_response() {
    let store = mem();
    let cfg = {
        let mut c = Config::for_tests();
        c.client_timeout_ms = 5;
        c
    };
    let (mut node, _fsm) = open_test_node(2, &[1, 3], cfg, store, 7, 0).unwrap();
    // Establish leader 1 in term 1.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 0,
            commit_index: 0,
            read_seq: 0,
        }),
    })
    .unwrap();
    let _ = node.take_outbox();
    let req = Request {
        kind: RequestKind::Write,
        command: encode_set(b"k", b"v"),
    };
    node.local_client_request(7, &req).unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].from, 2);
    assert_eq!(out[0].to, 1);
    match &out[0].message {
        Message::ClientRequest(c) => {
            assert_eq!(c.reply_to, 2);
            assert_eq!(c.id, 7);
            assert_eq!(c.request.kind, RequestKind::Write);
            assert_eq!(c.request.command, encode_set(b"k", b"v"));
        }
        m => panic!("unexpected {:?}", m),
    }
    // Duplicate inside the forward window is dropped and counted.
    node.local_client_request(7, &req).unwrap();
    assert!(node.take_outbox().is_empty());
    assert_eq!(node.metrics.requests_deduped, 1);
    // Past the window it is forwarded again.
    node.now_ms = 10;
    node.local_client_request(7, &req).unwrap();
    assert_eq!(node.take_outbox().len(), 1);
    // Response routed back from leader completes the local request.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 2,
            id: 7,
            response: Response::read(vec![1, 1, b'v']),
        }),
    })
    .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 7);
    assert_eq!(resps[0].response.kind, ResponseKind::Read);
    assert_eq!(resps[0].response.data, vec![1, 1, b'v']);
    // Response for an unforwarded id is dropped.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 2,
            id: 999,
            response: Response::read(vec![0]),
        }),
    })
    .unwrap();
    assert!(node.take_responses().is_empty());
    node.close();
}

#[test]
fn open_node_prefers_persisted_voters_over_args() {
    let store = mem();
    save_voters(
        store.as_ref(),
        3,
        &[Voter::new(1, Vec::new()), Voter::new(3, Vec::new())],
    )
    .unwrap();
    let entries: Vec<Entry> = (1..=3)
        .map(|i| Entry {
            index: i,
            term: 1,
            command: None,
            conf: None,
        })
        .collect();
    write_log_entries(store.as_ref(), &entries).unwrap();
    save_commit(store.as_ref(), 3, 1).unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node = Node::open(2, &[1, 3, 4], Config::for_tests(), fsm, store_dyn, 7, 0).unwrap();
    let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
    assert_eq!(ids, vec![1, 3]);
    assert_eq!(node.voters_index, 3);
    assert!(!node.is_voter());
    assert_eq!(node.peers, vec![1, 3]);
    node.close();
}

#[test]
fn leader_sends_snapshot_with_retry_backoff_and_advances_progress() {
    let store = mem();
    let img = snapshot_image(10, &[(b"k", b"v")]);
    save_snapshot(
        store.as_ref(),
        &PersistSnapshot {
            last_index: 10,
            last_term: 2,
            data: img.clone(),
            voters: vec![Voter::new(1, b"1".to_vec()), Voter::new(2, b"2".to_vec())],
            voters_index: 7,
        },
    )
    .unwrap();
    save_commit(store.as_ref(), 10, 2).unwrap();
    {
        let seed_fsm = FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap();
        seed_fsm.install_snapshot(&img).unwrap();
    }
    let cfg = Config::for_tests();
    let (mut node, _fsm) = open_test_node(1, &[2], cfg.clone(), store.clone(), 1, 0).unwrap();
    assert_eq!(node.log.base_index, 10);
    assert_eq!(node.log.base_term, 2);
    force_leader_with(&mut node, &[2], 2);
    // Simulate a follower far behind the compacted prefix.
    if let RoleState::Leader(l) = &mut node.role {
        l.progress.get_mut(&2).unwrap().next_index = 5;
    }
    node.replicate_to(2).unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::Snapshot(s) => {
            assert_eq!(s.last_index, 10);
            assert_eq!(s.last_term, 2);
            assert_eq!(s.data, img);
            assert_eq!(s.voters.len(), 2);
            assert_eq!(s.voters_index, 7);
        }
        m => panic!("unexpected {:?}", m),
    }
    assert_eq!(node.metrics.snapshots_sent, 1);
    // Inflight within retry window is not resent.
    node.replicate_to(2).unwrap();
    assert!(node.take_outbox().is_empty());
    // Past retry window it is resent.
    node.now_ms = i64::from(cfg.snapshot_retry_ms);
    node.replicate_to(2).unwrap();
    assert_eq!(node.take_outbox().len(), 1);
    assert_eq!(node.metrics.snapshots_sent, 2);
    // SnapshotResponse advances match/next and clears inflight.
    node.on_message(&Envelope {
        from: 2,
        to: 1,
        term: 2,
        message: Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
    })
    .unwrap();
    let progress = match &node.role {
        RoleState::Leader(l) => *l.progress.get(&2).unwrap(),
        _ => panic!("not leader"),
    };
    assert_eq!(progress.match_index, 10);
    assert_eq!(progress.next_index, 11);
    assert!(node.log.commit_index >= 10);
    node.replicate_to(2).unwrap();
    assert!(node.take_outbox().is_empty());
    node.close();
}

#[test]
fn node_without_leader_aborts_client_requests() {
    let store = mem();
    let (mut node, _fsm) = open_test_node(2, &[1, 3], Config::for_tests(), store, 7, 0).unwrap();
    let req = Request {
        kind: RequestKind::Read,
        command: encode_get(b"k"),
    };
    node.local_client_request(3, &req).unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Err);
    assert_eq!(resps[0].response.err, ClientError::Abort);
    node.abort_client(4);
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 4);
    assert_eq!(resps[0].response.err, ClientError::Abort);
}

#[test]
fn snapshot_install_discards_stale_persisted_suffix() {
    let store = mem();
    let (mut node, _fsm) =
        open_test_node(2, &[1, 3], Config::for_tests(), store.clone(), 7, 0).unwrap();
    // Establish term 1 leadership contact so the snapshot is accepted.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 0,
            commit_index: 0,
            read_seq: 0,
        }),
    })
    .unwrap();
    let _ = node.take_outbox();
    // Follower has an uncommitted suffix persisted beyond the incoming
    // snapshot's last index.
    let entries: Vec<Entry> = (1..=9)
        .map(|i| Entry {
            index: i,
            term: 1,
            command: Some(b"x".to_vec()),
            conf: None,
        })
        .collect();
    node.log.splice(1, &entries).unwrap();
    write_log_entries(store.as_ref(), &node.log.entries).unwrap();
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Snapshot(SnapshotMessage {
            last_index: 5,
            last_term: 1,
            data: snapshot_image(5, &[]),
            voters: Vec::new(),
            voters_index: 0,
        }),
    })
    .unwrap();
    assert_eq!(node.log.base_index, 5);
    assert!(node.log.entries.is_empty());
    assert!(
        load_log_entries(store.as_ref(), 1).unwrap().is_empty(),
        "stale suffix rows must be deleted from the store"
    );
    // Reopening must not resurrect rows 6..=9 as phantom log entries.
    drop(node);
    let (reopened, _fsm) = open_test_node(2, &[1, 3], Config::for_tests(), store, 7, 0).unwrap();
    assert_eq!(reopened.log.base_index, 5);
    assert_eq!(reopened.log.last_index(), 5);
    assert!(reopened.log.entries.is_empty());
    assert_eq!(reopened.applied_index, 5);
}

#[test]
fn node_installs_follower_snapshot_and_adopts_voters() {
    let store = mem();
    let (mut node, fsm) =
        open_test_node(2, &[1, 3], Config::for_tests(), store.clone(), 7, 0).unwrap();
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 0,
            commit_index: 0,
            read_seq: 0,
        }),
    })
    .unwrap();
    let _ = node.take_outbox();
    let img = snapshot_image(5, &[(b"a", b"1")]);
    let voters = vec![
        Voter::new(1, b"1".to_vec()),
        Voter::new(2, b"2".to_vec()),
        Voter::new(4, b"4".to_vec()),
    ];
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Snapshot(SnapshotMessage {
            last_index: 5,
            last_term: 1,
            data: img.clone(),
            voters,
            voters_index: 5,
        }),
    })
    .unwrap();
    assert_eq!(node.log.base_index, 5);
    assert_eq!(node.log.base_term, 1);
    assert!(node.log.entries.is_empty());
    assert_eq!(node.log.commit_index, 5);
    assert_eq!(node.applied_index, 5);
    assert_eq!(node.voters_index, 5);
    let ids: Vec<NodeId> = node.voters().iter().map(|v| v.id).collect();
    assert_eq!(ids, vec![1, 2, 4]);
    assert_eq!(node.peers, vec![1, 4]);
    assert_eq!(fsm.get_applied_index(), 5);
    assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::SnapshotResponse(r) => assert!(r.ok),
        m => panic!("unexpected {:?}", m),
    }
    let commit = load_commit(store.as_ref()).unwrap();
    assert_eq!((commit.index, commit.term), (5, 1));
    let saved_snap = load_snapshot(store.as_ref()).unwrap().unwrap();
    assert_eq!(saved_snap.last_index, 5);
    assert_eq!(saved_snap.data, img);
    let snap_ids: Vec<NodeId> = saved_snap.voters.iter().map(|v| v.id).collect();
    assert_eq!(snap_ids, vec![1, 2, 4]);
    assert_eq!(saved_snap.voters_index, 5);
    let saved_voters = load_voters(store.as_ref()).unwrap().unwrap();
    assert_eq!(saved_voters.voters_index, 5);
    let saved_ids: Vec<NodeId> = saved_voters.voters.iter().map(|v| v.id).collect();
    assert_eq!(saved_ids, vec![1, 2, 4]);

    // Duplicate/older snapshot acknowledges OK without reinstalling.
    let installed = node.metrics.snapshots_installed;
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Snapshot(SnapshotMessage {
            last_index: 5,
            last_term: 1,
            data: snapshot_image(5, &[(b"a", b"999")]),
            voters: Vec::new(),
            voters_index: 0,
        }),
    })
    .unwrap();
    assert_eq!(node.metrics.snapshots_installed, installed);
    assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::SnapshotResponse(r) => assert!(r.ok),
        m => panic!("unexpected {:?}", m),
    }
    node.close();
}

#[test]
fn node_heartbeat_commit_applies_entries() {
    let store = mem();
    let cfg = Config::for_tests();
    let (mut node, fsm) = open_test_node(2, &[1, 3], cfg, store, 7, 0).unwrap();
    // Heartbeat from leader 1 first (empty log, commit 0).
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 0,
            commit_index: 0,
            read_seq: 0,
        }),
    })
    .unwrap();
    assert_eq!(node.leader_id(), 1);
    let _ = node.take_outbox();
    // Append entry 1, then heartbeat advancing commit to 1.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 1,
                term: 1,
                command: Some(encode_set(b"k", b"v")),
                conf: None,
            }],
        }),
    })
    .unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::AppendResponse(r) => {
            assert_eq!(r.match_index, 1);
            assert_eq!(r.reject_index, 0);
        }
        m => panic!("unexpected {:?}", m),
    }
    assert_eq!(node.applied_index, 0);
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Heartbeat(HeartbeatMessage {
            last_index: 1,
            commit_index: 1,
            read_seq: 0,
        }),
    })
    .unwrap();
    assert_eq!(node.log.commit_index, 1);
    assert_eq!(node.applied_index, 1);
    assert_eq!(fsm.get_applied_index(), 1);
    assert_eq!(fsm.read(&encode_get(b"k")).unwrap(), vec![1, 1, b'v']);
    let out = node.take_outbox();
    match &out[0].message {
        Message::HeartbeatResponse(r) => {
            assert_eq!(r.match_index, 1);
            assert_eq!(r.read_seq, 0);
        }
        m => panic!("unexpected {:?}", m),
    }
    // Follower confirms read requests only from its known leader.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Read(ReadMessage { seq: 7 }),
    })
    .unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].message {
        Message::ReadResponse(r) => assert_eq!(r.seq, 7),
        m => panic!("unexpected {:?}", m),
    }
    node.on_message(&Envelope {
        from: 3,
        to: 2,
        term: 1,
        message: Message::Read(ReadMessage { seq: 8 }),
    })
    .unwrap();
    assert!(node.take_outbox().is_empty());
    node.close();
}

#[test]
fn leader_heartbeat_tick_broadcasts() {
    let store = mem();
    let cfg = {
        let mut c = Config::for_tests();
        c.heartbeat_interval_ms = 10;
        c
    };
    let (mut node, _fsm) = open_test_node(1, &[2, 3], cfg.clone(), store, 1, 0).unwrap();
    force_leader_with(&mut node, &[2, 3], 1);
    node.tick(9).unwrap();
    assert!(node.take_outbox().is_empty());
    node.tick(10).unwrap();
    let out = node.take_outbox();
    assert_eq!(out.len(), 2);
    for env in out {
        assert!(matches!(
            env.message,
            Message::Heartbeat(HeartbeatMessage {
                last_index: 0,
                commit_index: 0,
                read_seq: 0
            })
        ));
    }
    assert_eq!(node.metrics.heartbeats_sent, 2);
    node.close();
}

#[test]
fn non_voter_leader_claim_and_vote_are_ignored() {
    let store = mem();
    let (mut node, _) = open_test_node(2, &[1, 3], Config::for_tests(), store, 1, 0).unwrap();
    // A rogue Append from a non-voter with a higher term must not depose or
    // advance the node.
    node.on_message(&Envelope {
        from: 99,
        to: 2,
        term: 5,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: Vec::new(),
        }),
    })
    .unwrap();
    assert_eq!(node.term, 0);
    assert_eq!(node.role_tag(), RoleTag::Follower);
    assert!(node.take_outbox().is_empty());

    // A candidate must not count a CampaignResponse from a non-voter.
    node.term = 1;
    let mut votes = HashSet::new();
    votes.insert(node.id);
    node.role = RoleState::Candidate(CandidateState {
        votes,
        election_deadline_ms: node.now_ms + 1000,
    });
    node.on_message(&Envelope {
        from: 99,
        to: 2,
        term: 1,
        message: Message::CampaignResponse(CampaignResponseMessage { vote: true }),
    })
    .unwrap();
    match &node.role {
        RoleState::Candidate(c) => assert_eq!(c.votes.len(), 1),
        other => panic!("non-voter vote changed role: {other:?}"),
    }
}

#[test]
fn fresh_leader_waits_for_current_term_commit_before_serving_readindex() {
    let store = mem();
    let (mut node, _) = open_test_node(1, &[2, 3], Config::for_tests(), store, 1, 0).unwrap();
    force_leader_with(&mut node, &[2, 3], 1);
    node.client_read(&encode_get(b"k"), LOCAL_CLIENT, 9)
        .unwrap();
    let _ = node.take_outbox();
    // Quorum acks arrive, but no entry from term 1 is committed yet. A fresh
    // leader must not serve the read from an older-term/snapshot commit.
    node.on_message(&Envelope {
        from: 2,
        to: 1,
        term: 1,
        message: Message::ReadResponse(ReadResponseMessage { seq: 1 }),
    })
    .unwrap();
    assert!(node.take_responses().is_empty());
    // Commit the term-1 noop, then another ack serves the queued read.
    node.append_and_replicate(None).unwrap();
    node.log.commit(1).unwrap();
    node.apply_committed().unwrap();
    let _ = node.take_outbox();
    node.on_message(&Envelope {
        from: 2,
        to: 1,
        term: 1,
        message: Message::ReadResponse(ReadResponseMessage { seq: 1 }),
    })
    .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 9);
    assert_eq!(resps[0].response.kind, ResponseKind::Read);
}

#[test]
fn follower_reports_only_append_prefix_match_not_stale_suffix() {
    let store = mem();
    let (mut node, _) = open_test_node(2, &[1, 3], Config::for_tests(), store, 1, 0).unwrap();
    node.term = 1;
    node.log.append(1, Some(b"one".to_vec())).unwrap();
    node.log.append(1, Some(b"two".to_vec())).unwrap();
    // Empty probe at base 0 verifies only index 0, not the follower's suffix.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: Vec::new(),
        }),
    })
    .unwrap();
    let out = node.take_outbox();
    let Message::AppendResponse(resp) = &out[0].message else {
        panic!("want append response");
    };
    assert_eq!(resp.match_index, 0);
    // Sending entry 1 only must echo match_index 1 even though entry 2 is
    // still present locally.
    node.on_message(&Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 1,
                term: 1,
                command: Some(b"one".to_vec()),
                conf: None,
            }],
        }),
    })
    .unwrap();
    let out = node.take_outbox();
    let Message::AppendResponse(resp) = &out[0].message else {
        panic!("want append response");
    };
    assert_eq!(resp.match_index, 1);
}

#[test]
fn leader_clamps_forged_ack_to_sent_log_tail() {
    let store = mem();
    let (mut node, _) = open_test_node(1, &[2, 3], Config::for_tests(), store, 1, 0).unwrap();
    force_leader_with(&mut node, &[2, 3], 1);
    node.append_and_replicate(None).unwrap();
    let _ = node.take_outbox();
    node.on_message(&Envelope {
        from: 2,
        to: 1,
        term: 1,
        message: Message::AppendResponse(AppendResponseMessage {
            match_index: u64::MAX,
            reject_index: 0,
        }),
    })
    .unwrap();
    let progress = match &node.role {
        RoleState::Leader(l) => l.progress.get(&2).expect("peer progress"),
        _ => panic!("leader stepped down"),
    };
    assert_eq!(progress.match_index, node.log.last_index());
    assert!(progress.next_index <= node.log.last_index().saturating_add(1));
}

#[test]
fn config_validation_rejects_zero_and_wedging_knobs() {
    let bads = [
        Config {
            max_append_entries: 0,
            ..Config::default()
        },
        Config {
            heartbeat_interval_ms: 0,
            ..Config::default()
        },
        Config {
            tick_ms: 0,
            ..Config::default()
        },
        Config {
            send_queue_items: 0,
            ..Config::default()
        },
        Config {
            send_queue_bytes: 0,
            ..Config::default()
        },
        Config {
            election_timeout_min_ms: 0,
            ..Config::default()
        },
    ];
    for bad in bads {
        assert_eq!(bad.validate(), Err(Error::InvalidConfig));
    }
    assert_eq!(
        Node::open(
            0,
            &[2],
            Config::default(),
            Arc::new(FurnaceStateMachine::new(Arc::new(MemStore::new())).unwrap()),
            Arc::new(MemStore::new()),
            1,
            0,
        )
        .err(),
        Some(Error::InvalidNode)
    );
}

#[test]
fn client_read_rejects_cached_write_response_for_same_id() {
    let store = mem();
    let (mut node, _) = open_test_node(1, &[], Config::for_tests(), store, 1, 0).unwrap();
    force_leader_with(&mut node, &[], 1);
    node.propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 5)
        .unwrap();
    let _ = node.take_responses();
    assert_eq!(
        node.client_read(&encode_get(b"k"), LOCAL_CLIENT, 5),
        Err(Error::RequestIdReused)
    );
}

#[test]
fn remote_client_admission_error_returns_abort_without_failing_tick() {
    let store = mem();
    let (mut node, _) = open_test_node(1, &[2, 3], Config::for_tests(), store, 1, 0).unwrap();
    force_leader_with(&mut node, &[2, 3], 1);
    let too_big = vec![1u8; node.config.max_command_bytes + 1];
    node.on_message(&Envelope {
        from: 2,
        to: 1,
        term: 0,
        message: Message::ClientRequest(ClientRequestMessage {
            reply_to: 2,
            id: 10,
            request: Request {
                kind: RequestKind::Write,
                command: too_big,
            },
        }),
    })
    .unwrap();
    assert!(!node.dedup.map.contains_key(&10));
    let out = node.take_outbox();
    let Some(env) = out.first() else {
        panic!("expected abort response envelope");
    };
    match &env.message {
        Message::ClientResponse(r) => {
            assert_eq!(r.reply_to, 2);
            assert_eq!(r.id, 10);
            assert_eq!(r.response.kind, ResponseKind::Err);
            assert_eq!(r.response.err, ClientError::Abort);
        }
        m => panic!("unexpected reply {m:?}"),
    }
}

#[test]
fn follower_aborts_forwarded_request_to_original_reply_to() {
    let store = mem();
    let (mut node, _) = open_test_node(2, &[1, 3], Config::for_tests(), store, 1, 0).unwrap();
    let mut forwarded = HashMap::new();
    forwarded.insert(
        7,
        ForwardedRequest {
            sent_ms: 0,
            reply_to: 77,
        },
    );
    node.role = RoleState::Follower(FollowerState {
        leader: 1,
        election_deadline_ms: node.now_ms + 1000,
        forwarded,
    });
    // Response from a non-leader is ignored and leaves the forward pending.
    node.on_message(&Envelope {
        from: 99,
        to: 2,
        term: 1,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 2,
            id: 7,
            response: Response::read(b"spoof".to_vec()),
        }),
    })
    .unwrap();
    assert!(node.take_outbox().is_empty());
    // Step-down aborts the pending forward to its original reply_to (77).
    node.step_down_same_term();
    let out = node.take_outbox();
    let Message::ClientResponse(r) = &out[0].message else {
        panic!("want abort response");
    };
    assert_eq!(r.reply_to, 77);
    assert_eq!(r.id, 7);
    assert_eq!(r.response.kind, ResponseKind::Err);
    assert_eq!(r.response.err, ClientError::Abort);
}

#[test]
fn node_open_validates_restored_indices_and_snapshot_voters() {
    // voters_index beyond the recovered log tail is corruption.
    let store = mem();
    save_voters(store.as_ref(), 3, &[Voter::new(1, Vec::new())]).unwrap();
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::for_tests(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );

    // A state machine applied past the persisted commit is corruption.
    let store = mem();
    {
        let seed_fsm = FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap();
        seed_fsm
            .apply(&Entry {
                index: 1,
                term: 1,
                command: None,
                conf: None,
            })
            .unwrap();
    }
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::for_tests(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );

    // Commit index behind the snapshot base is corruption.
    let store = mem();
    let img = snapshot_image(2, &[(b"k", b"v")]);
    save_snapshot(
        store.as_ref(),
        &PersistSnapshot {
            last_index: 2,
            last_term: 1,
            data: img.clone(),
            voters: vec![],
            voters_index: 0,
        },
    )
    .unwrap();
    save_commit(store.as_ref(), 1, 1).unwrap();
    {
        let seed_fsm = FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap();
        seed_fsm.install_snapshot(&img).unwrap();
    }
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::for_tests(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );

    // Snapshot-embedded voters are used when no voters key exists.
    let store = mem();
    let img = snapshot_image(2, &[(b"k", b"v")]);
    let snap_voters = vec![Voter::new(1, b"a1".to_vec()), Voter::new(3, b"a3".to_vec())];
    save_snapshot(
        store.as_ref(),
        &PersistSnapshot {
            last_index: 2,
            last_term: 1,
            data: img.clone(),
            voters: snap_voters.clone(),
            voters_index: 2,
        },
    )
    .unwrap();
    save_commit(store.as_ref(), 2, 1).unwrap();
    {
        let seed_fsm = FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap();
        seed_fsm.install_snapshot(&img).unwrap();
    }
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    let mut node = Node::open(2, &[1, 3], Config::for_tests(), fsm, store_dyn, 1, 0).unwrap();
    assert_eq!(node.voters(), snap_voters);
    assert_eq!(node.voters_index, 2);
    assert!(!node.is_voter());
    node.close();

    // Same-index snapshot/voters disagreement fails closed.
    let store = mem();
    let img = snapshot_image(2, &[(b"k", b"v")]);
    save_snapshot(
        store.as_ref(),
        &PersistSnapshot {
            last_index: 2,
            last_term: 1,
            data: img.clone(),
            voters: vec![Voter::new(1, Vec::new()), Voter::new(3, Vec::new())],
            voters_index: 2,
        },
    )
    .unwrap();
    save_voters(
        store.as_ref(),
        2,
        &[Voter::new(1, Vec::new()), Voter::new(4, Vec::new())],
    )
    .unwrap();
    save_commit(store.as_ref(), 2, 1).unwrap();
    {
        let seed_fsm = FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap();
        seed_fsm.install_snapshot(&img).unwrap();
    }
    let fsm = Arc::new(FurnaceStateMachine::new(store.clone() as Arc<dyn KvStore>).unwrap());
    let store_dyn: Arc<dyn KvStore> = store.clone();
    assert_eq!(
        Node::open(1, &[], Config::for_tests(), fsm, store_dyn, 1, 0).err(),
        Some(Error::Corruption)
    );
}

#[test]
fn admission_rejections_preserve_inflight_and_cached_dedup_slots() {
    let store = mem();
    let (mut node, fsm) = open_test_node(1, &[2, 3], Config::for_tests(), store, 1, 0).unwrap();
    force_leader_with(&mut node, &[2, 3], 1);
    let idx = node
        .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 7)
        .unwrap();
    let last = node.log.last_index();
    assert!(matches!(
        node.dedup.map.get(&7),
        Some(slot) if !slot.done
    ));

    // Duplicate requests while the original write is still in flight: both
    // same-kind and cross-kind retries answer Abort without canceling the
    // original slot or appending another command.
    for req in [
        Request {
            kind: RequestKind::Write,
            command: encode_set(b"k", b"other"),
        },
        Request {
            kind: RequestKind::Status,
            command: Vec::new(),
        },
    ] {
        node.local_client_request(7, &req).unwrap();
        let resps = node.take_responses();
        assert_eq!(resps.len(), 1);
        assert_eq!(resps[0].id, 7);
        assert_eq!(resps[0].response.kind, ResponseKind::Err);
        assert_eq!(resps[0].response.err, ClientError::Abort);
        assert!(matches!(node.dedup.map.get(&7), Some(slot) if !slot.done));
        assert_eq!(node.log.last_index(), last);
        assert!(matches!(
            &node.role,
            RoleState::Leader(l) if l.pending_writes.contains_key(&idx)
        ));
    }

    // The original write still commits once and completes with its index.
    node.log.commit(idx).unwrap();
    node.apply_committed().unwrap();
    assert_eq!(fsm.get_applied_index(), idx);
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].id, 7);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    assert_eq!(
        Index::from_le_bytes(resps[0].response.data[..8].try_into().unwrap()),
        idx
    );

    // Once done, a cross-kind retry is rejected without erasing the cached
    // Write result; a same-kind retry still replays it with no new entry.
    node.local_client_request(
        7,
        &Request {
            kind: RequestKind::Read,
            command: encode_get(b"k"),
        },
    )
    .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Err);
    assert_eq!(resps[0].response.err, ClientError::Abort);
    assert!(matches!(node.dedup.map.get(&7), Some(slot) if slot.done));

    node.local_client_request(
        7,
        &Request {
            kind: RequestKind::Write,
            command: encode_set(b"k", b"ignored"),
        },
    )
    .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    assert_eq!(
        Index::from_le_bytes(resps[0].response.data[..8].try_into().unwrap()),
        idx
    );
    assert_eq!(node.log.last_index(), last);
    node.close();
}

#[test]
fn role_and_manual_aborts_preserve_completed_dedup_results() {
    let store = mem();
    let (mut node, _fsm) = open_test_node(1, &[], Config::for_tests(), store, 1, 0).unwrap();
    force_leader_with(&mut node, &[], 1);
    let idx = node
        .propose(&encode_set(b"k", b"v"), LOCAL_CLIENT, 3)
        .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    let last = node.log.last_index();

    // Leaderless follower rejects without dropping the completed slot.
    node.step_down(2).unwrap();
    node.local_client_request(
        3,
        &Request {
            kind: RequestKind::Write,
            command: encode_set(b"k", b"ignored"),
        },
    )
    .unwrap();
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.err, ClientError::Abort);

    // Manual pump-side abort is equally non-destructive.
    node.abort_client(3);
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.err, ClientError::Abort);

    // Re-electing this node still serves the cached Write result and appends
    // nothing for a retry with the same id.
    force_leader_with(&mut node, &[], 3);
    let idx2 = node
        .propose(&encode_set(b"k", b"ignored"), LOCAL_CLIENT, 3)
        .unwrap();
    assert_eq!(idx2, idx);
    let resps = node.take_responses();
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].response.kind, ResponseKind::Write);
    assert_eq!(node.log.last_index(), last);
    node.close();
}
