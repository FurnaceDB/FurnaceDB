use super::*;
use furnacedb_kv::MemStore;

fn new_store() -> MemStore {
    MemStore::new()
}

fn raw_put(store: &dyn KvStore, key: &[u8], value: &[u8]) {
    store
        .apply(&[Write {
            key: key.to_vec(),
            value: Some(value.to_vec()),
        }])
        .unwrap();
}

#[test]
fn hard_state_roundtrip_and_bytes() {
    let store = new_store();
    let hs = load_hard_state(&store).unwrap();
    assert_eq!(hs, HardState::default());
    save_hard_state(&store, 7, Some(3)).unwrap();
    let raw = store.get(&meta_key("hs")).unwrap().unwrap();
    let mut want = vec![0u8; 17];
    want[0..8].copy_from_slice(&7u64.to_le_bytes());
    want[8] = 1;
    want[9..17].copy_from_slice(&3u64.to_le_bytes());
    assert_eq!(raw, want);
    let hs = load_hard_state(&store).unwrap();
    assert_eq!(hs.term, 7);
    assert_eq!(hs.voted_for, Some(3));
    save_hard_state(&store, 8, None).unwrap();
    let raw = store.get(&meta_key("hs")).unwrap().unwrap();
    assert_eq!(raw[8], 0);
    let hs = load_hard_state(&store).unwrap();
    assert_eq!(hs.term, 8);
    assert_eq!(hs.voted_for, None);
    // Hostile lengths fail closed.
    raw_put(&store, &meta_key("hs"), b"short");
    assert_eq!(load_hard_state(&store), Err(Error::Corruption));
}

#[test]
fn log_entries_roundtrip_with_truncation() {
    let store = new_store();
    let e1 = Entry {
        index: 1,
        term: 1,
        command: Some(b"a".to_vec()),
        conf: None,
    };
    let e2 = Entry {
        index: 2,
        term: 1,
        command: None,
        conf: None,
    };
    let e3 = Entry {
        index: 3,
        term: 2,
        command: Some(b"b".to_vec()),
        conf: None,
    };
    write_log_entries(&store, &[e1.clone(), e2.clone(), e3.clone()]).unwrap();
    // Exact wire-compatible bytes for the first row.
    let raw = store.get(&log_key(1)).unwrap().unwrap();
    assert_eq!(raw, [1u64.to_le_bytes().to_vec(), b"a".to_vec()].concat());
    let raw2 = store.get(&log_key(2)).unwrap().unwrap();
    assert_eq!(raw2, 1u64.to_le_bytes().to_vec());
    let last = load_last_index(&store).unwrap();
    assert_eq!(last, 3);
    let loaded = load_log_entries(&store, 2).unwrap();
    assert_eq!(loaded, vec![e2.clone(), e3.clone()]);
    delete_log_range(&store, 3, 3).unwrap();
    assert_eq!(load_last_index(&store).unwrap(), 2);
    // Save/load commit.
    save_commit(&store, 2, 1).unwrap();
    let c = load_commit(&store).unwrap();
    assert_eq!(c, CommitState { index: 2, term: 1 });
    let raw = store.get(&meta_key("commit")).unwrap().unwrap();
    assert_eq!(
        raw,
        [2u64.to_le_bytes().to_vec(), 1u64.to_le_bytes().to_vec()].concat()
    );
    // Conf log row and snapshot.
    let conf = Entry {
        index: 3,
        term: 2,
        command: None,
        conf: Some(ConfChange {
            op: crate::types::ConfOp::Remove,
            node: 9,
            addr: Vec::new(),
        }),
    };
    write_log_entry(&store, &conf).unwrap();
    let loaded = load_log_entries(&store, 3).unwrap();
    assert_eq!(loaded, vec![conf.clone()]);
    let raw = store.get(&log_key(3)).unwrap().unwrap();
    assert_eq!(
        raw,
        [
            2u64.to_le_bytes().to_vec(),
            vec![CONF_MAGIC],
            conf.conf.as_ref().unwrap().encode().unwrap()
        ]
        .concat()
    );
    let snap = Snapshot {
        last_index: 2,
        last_term: 1,
        data: b"snapdata".to_vec(),
        voters: Vec::new(),
        voters_index: 0,
    };
    save_snapshot(&store, &snap).unwrap();
    let loaded_snap = load_snapshot(&store).unwrap().unwrap();
    assert_eq!(loaded_snap.data, b"snapdata");
    assert_eq!(loaded_snap.last_index, 2);
    assert_eq!(loaded_snap.last_term, 1);
}

#[test]
fn voters_state_roundtrips_and_snapshots_carry_membership() {
    let store = new_store();
    assert!(load_voters(&store).unwrap().is_none());
    let voters = vec![
        Voter {
            id: 2,
            addr: b"10.0.0.2:9001".to_vec(),
        },
        Voter {
            id: 5,
            addr: Vec::new(),
        },
    ];
    save_voters(&store, 42, &voters).unwrap();
    let loaded = load_voters(&store).unwrap().unwrap();
    assert_eq!(loaded.voters_index, 42);
    assert_eq!(loaded.voters.len(), 2);
    assert_eq!(loaded.voters[0].id, 2);
    assert_eq!(loaded.voters[0].addr, b"10.0.0.2:9001");
    assert_eq!(loaded.voters[1].id, 5);
    assert!(loaded.voters[1].addr.is_empty());

    let snap = Snapshot {
        last_index: 9,
        last_term: 3,
        data: b"img".to_vec(),
        voters: voters.clone(),
        voters_index: 7,
    };
    save_snapshot(&store, &snap).unwrap();
    let back = load_snapshot(&store).unwrap().unwrap();
    assert_eq!(back.last_index, 9);
    assert_eq!(back.voters_index, 7);
    assert_eq!(back.voters.len(), 2);
    assert_eq!(back.voters[0].addr, b"10.0.0.2:9001");

    // Legacy image (no voter section) decodes as empty.
    let legacy_raw = [
        1u64.to_le_bytes().to_vec(),
        1u64.to_le_bytes().to_vec(),
        1u64.to_le_bytes().to_vec(),
        b"x".to_vec(),
    ]
    .concat();
    raw_put(&store, &meta_key("snap"), &legacy_raw);
    let legacy = load_snapshot(&store).unwrap().unwrap();
    assert!(legacy.voters.is_empty());
    assert_eq!(legacy.voters_index, 0);
    assert_eq!(legacy.data, b"x");
}

#[test]
fn malformed_log_keys_fail_loudly() {
    let store = new_store();
    raw_put(&store, &meta_key("log/not-an-index"), b"junk");
    assert_eq!(load_log_entries(&store, 0), Err(Error::Corruption));
    assert_eq!(load_last_index(&store), Err(Error::Corruption));
    assert_eq!(delete_log_range(&store, 0, 99), Err(Error::Corruption));
    // Parse helper is strict on width, digits and prefix.
    assert_eq!(parse_log_index(&log_key(7)), Some(7));
    assert_eq!(parse_log_index(&meta_key("log/7")), None);
    assert_eq!(parse_log_index(&meta_key("log/0000000000000000000a")), None);
}

#[test]
fn hostile_records_fail_closed() {
    let store = new_store();
    // Hard state wrong length, commit wrong length, snapshot short.
    raw_put(&store, &meta_key("hs"), &[0u8; 16]);
    assert_eq!(load_hard_state(&store), Err(Error::Corruption));
    raw_put(&store, &meta_key("commit"), &[0u8; 15]);
    assert_eq!(load_commit(&store), Err(Error::Corruption));
    raw_put(&store, &meta_key("snap"), &[0u8; 23]);
    assert_eq!(load_snapshot(&store), Err(Error::Corruption));
    // Snapshot claiming more data than present.
    let mut bad_snap = vec![0u8; 24];
    bad_snap[16..24].copy_from_slice(&99u64.to_le_bytes());
    raw_put(&store, &meta_key("snap"), &bad_snap);
    assert_eq!(load_snapshot(&store), Err(Error::Corruption));
    // Voter count over the bound and node 0.
    raw_put(&store, &meta_key("voters"), &[0u8; 8]);
    let mut v = vec![0u8; 8];
    v.extend_from_slice(&[0x80, 0x80, 0x01]); // count 16384 > 4096
    raw_put(&store, &meta_key("voters"), &v);
    assert_eq!(load_voters(&store), Err(Error::Corruption));
    let mut v = vec![0u8; 8];
    v.push(1); // count 1
    v.extend_from_slice(&0u64.to_le_bytes()); // id 0
    v.push(0);
    raw_put(&store, &meta_key("voters"), &v);
    assert_eq!(load_voters(&store), Err(Error::Corruption));
    // Log row shorter than term header.
    raw_put(&store, &log_key(1), b"abc");
    assert_eq!(load_log_entries(&store, 0), Err(Error::Corruption));
    // Conf-magic row with invalid payload.
    raw_put(
        &store,
        &log_key(1),
        &[1u8, 0, 0, 0, 0, 0, 0, 0, CONF_MAGIC, 1],
    );
    assert_eq!(load_log_entries(&store, 0), Err(Error::Corruption));
    // Trailing bytes after snapshot voter section fail closed.
    let snap = Snapshot {
        last_index: 1,
        last_term: 1,
        data: Vec::new(),
        voters: Vec::new(),
        voters_index: 0,
    };
    save_snapshot(&store, &snap).unwrap();
    let mut raw = store.get(&meta_key("snap")).unwrap().unwrap();
    raw.push(0xAA);
    raw_put(&store, &meta_key("snap"), &raw);
    assert_eq!(load_snapshot(&store), Err(Error::Corruption));
}

#[test]
fn log_value_preserves_noop_and_empty_command_legacy_bytes() {
    let noop = Entry {
        index: 1,
        term: 4,
        command: None,
        conf: None,
    };
    let empty = Entry {
        index: 1,
        term: 4,
        command: Some(Vec::new()),
        conf: None,
    };
    let a = encode_log_value(&noop).unwrap();
    let b = encode_log_value(&empty).unwrap();
    assert_eq!(a, 4u64.to_le_bytes().to_vec());
    assert_eq!(b, a);
    // Both decode as noop (legacy semantic).
    let d = decode_log_value(1, &a).unwrap();
    assert!(d.command.is_none() && d.conf.is_none());
    // Dual arms are rejected at encode time.
    let both = Entry {
        index: 1,
        term: 1,
        command: Some(b"x".to_vec()),
        conf: Some(ConfChange {
            op: crate::types::ConfOp::Remove,
            node: 2,
            addr: Vec::new(),
        }),
    };
    assert_eq!(encode_log_value(&both), Err(Error::Corruption));
}

#[test]
fn load_hard_state_rejects_invalid_vote_flag_and_zero_id() {
    let store = furnacedb_kv::MemStore::new();
    let key = meta_key("hs");
    let mut bad_flag = [0u8; 17];
    bad_flag[8] = 2;
    store
        .apply(&[furnacedb_kv::Write {
            key: key.clone(),
            value: Some(bad_flag.to_vec()),
        }])
        .unwrap();
    assert_eq!(load_hard_state(&store), Err(Error::Corruption));
    let mut zero_vote = [0u8; 17];
    zero_vote[8] = 1;
    store
        .apply(&[furnacedb_kv::Write {
            key,
            value: Some(zero_vote.to_vec()),
        }])
        .unwrap();
    assert_eq!(load_hard_state(&store), Err(Error::Corruption));
}
