use super::*;
use furnacedb_kv::MemStore;

fn new_store_arc() -> Arc<dyn KvStore> {
    Arc::new(MemStore::new())
}

#[test]
fn store_apply_read_roundtrip_and_reopen() {
    let store = new_store_arc();
    let fsm = FurnaceStateMachine::new(store.clone()).unwrap();
    assert_eq!(fsm.get_applied_index(), 0);
    let op = encode_set(b"k", b"v");
    assert_eq!(
        op,
        [vec![1, 1], b"k".to_vec(), vec![1], b"v".to_vec()].concat()
    );
    let res = fsm
        .apply(&Entry {
            index: 1,
            term: 1,
            command: Some(op),
            conf: None,
        })
        .unwrap();
    assert_eq!(res.len(), 8);
    assert_eq!(u64::from_le_bytes(res.as_slice().try_into().unwrap()), 1);
    assert_eq!(fsm.get_applied_index(), 1);
    let got = fsm.read(&encode_get(b"k")).unwrap();
    assert_eq!(got, vec![1, 1, b'v']);
    // Noop advances without touching data.
    fsm.apply(&Entry {
        index: 2,
        term: 1,
        command: None,
        conf: None,
    })
    .unwrap();
    assert_eq!(fsm.get_applied_index(), 2);
    // Delete removes the key and advances the index.
    let del = encode_del(b"k");
    fsm.apply(&Entry {
        index: 3,
        term: 1,
        command: Some(del),
        conf: None,
    })
    .unwrap();
    assert_eq!(fsm.read(&encode_get(b"k")).unwrap(), vec![0]);
    // Reopen recovers persisted applied index.
    let fsm2 = FurnaceStateMachine::new(store).unwrap();
    assert_eq!(fsm2.get_applied_index(), 3);

    // Raw read result carries length prefix.
    let res = fsm2.read(&encode_get(b"missing")).unwrap();
    assert_eq!(res, vec![0]);
    fsm2.apply(&Entry {
        index: 4,
        term: 1,
        command: Some(encode_set(b"x", b"disk")),
        conf: None,
    })
    .unwrap();
    let got = fsm2.read(&encode_get(b"x")).unwrap();
    assert_eq!(got[0], 1);
    assert_eq!(&got[1..], b"\x04disk");
}

#[test]
fn store_snapshot_install_roundtrip() {
    let store = new_store_arc();
    let fsm = FurnaceStateMachine::new(store).unwrap();
    for (i, (k, v)) in [(b"a", b"1"), (b"b", b"2")].into_iter().enumerate() {
        fsm.apply(&Entry {
            index: (i + 1) as Index,
            term: 1,
            command: Some(encode_set(k, v)),
            conf: None,
        })
        .unwrap();
    }
    let snap = fsm.take_snapshot().unwrap();
    fsm.apply(&Entry {
        index: 3,
        term: 1,
        command: Some(encode_set(b"c", b"3")),
        conf: None,
    })
    .unwrap();
    fsm.install_snapshot(&snap).unwrap();
    assert_eq!(fsm.get_applied_index(), 2);
    assert_eq!(fsm.read(&encode_get(b"c")).unwrap(), vec![0]);
    assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
    // A fresh state machine sees restored values and applied index.
    let store2 = new_store_arc();
    let fsm2 = FurnaceStateMachine::new(store2).unwrap();
    fsm2.install_snapshot(&snap).unwrap();
    assert_eq!(fsm2.read(&encode_get(b"b")).unwrap(), vec![1, 1, b'2']);
}

#[test]
fn store_rejects_reserved_prefix_writes_and_hides_reads() {
    let store = new_store_arc();
    let fsm = FurnaceStateMachine::new(store.clone()).unwrap();
    let mut bad_key = PREFIX.to_vec();
    bad_key.extend_from_slice(b"hs");
    let evil = encode_set(&bad_key, b"evil");
    assert_eq!(
        fsm.apply(&Entry {
            index: 1,
            term: 1,
            command: Some(evil),
            conf: None,
        }),
        Err(Error::Corruption)
    );
    // The rejected entry is still committed at index 1, so the persisted
    // applied index advances even though the write is refused.
    assert_eq!(fsm.get_applied_index(), 1);
    let hs = crate::persist::load_hard_state(store.as_ref()).unwrap();
    assert_eq!(hs.term, 0);
    assert_eq!(hs.voted_for, None);
    let got = fsm.read(&encode_get(&bad_key)).unwrap();
    assert_eq!(got, vec![0]);
}

#[test]
fn store_rejects_corrupt_snapshot_images_without_mutating_data() {
    let store = new_store_arc();
    let fsm = FurnaceStateMachine::new(store).unwrap();
    fsm.apply(&Entry {
        index: 1,
        term: 1,
        command: Some(encode_set(b"a", b"1")),
        conf: None,
    })
    .unwrap();
    // Truncated image (header claims 1 record, body empty) -> Truncated.
    let mut bad = vec![0u8; 12];
    bad[0..8].copy_from_slice(&1u64.to_le_bytes());
    bad[8..12].copy_from_slice(&1u32.to_le_bytes());
    assert_eq!(fsm.install_snapshot(&bad), Err(Error::Truncated));
    // A hostile huge record count fails immediately without allocating.
    let mut huge = vec![0u8; 12];
    huge[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(fsm.install_snapshot(&huge), Err(Error::Truncated));
    // Trailing garbage -> Corruption.
    let snap = fsm.take_snapshot().unwrap();
    let mut evil = snap.clone();
    evil.push(0xFF);
    assert_eq!(fsm.install_snapshot(&evil), Err(Error::Corruption));
    // Missing record bytes -> Corruption.
    let mut short = snap.clone();
    short.pop();
    assert!(fsm.install_snapshot(&short).is_err());
    // Good data still there in all cases.
    assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
    assert_eq!(fsm.get_applied_index(), 1);
}

#[test]
fn store_install_snapshot_rejects_reserved_keys_before_mutation() {
    let store = new_store_arc();
    let fsm = FurnaceStateMachine::new(store.clone()).unwrap();
    fsm.apply(&Entry {
        index: 1,
        term: 1,
        command: Some(encode_set(b"a", b"1")),
        conf: None,
    })
    .unwrap();
    let mut img = Vec::new();
    let mut hdr = [0u8; 12];
    hdr[0..8].copy_from_slice(&5u64.to_le_bytes());
    hdr[8..12].copy_from_slice(&1u32.to_le_bytes());
    img.extend_from_slice(&hdr);
    let bad_key = [PREFIX, b"hs"].concat();
    let bad_val = b"EVIL";
    append_uvarint(&mut img, bad_key.len() as u64);
    img.extend_from_slice(&bad_key);
    append_uvarint(&mut img, bad_val.len() as u64);
    img.extend_from_slice(bad_val);
    assert_eq!(fsm.install_snapshot(&img), Err(Error::Corruption));
    assert_eq!(fsm.get_applied_index(), 1);
    assert_eq!(fsm.read(&encode_get(b"a")).unwrap(), vec![1, 1, b'1']);
    assert!(store.get(&[PREFIX, b"hs"].concat()).unwrap().is_none());
}

#[test]
fn store_rejects_hostile_op_bytes() {
    let store = new_store_arc();
    let fsm = FurnaceStateMachine::new(store).unwrap();
    let apply_fail = |desc: &str, cmd: Vec<u8>| {
        let res = fsm.apply(&Entry {
            index: 1,
            term: 1,
            command: Some(cmd),
            conf: None,
        });
        assert!(res.is_err(), "{desc}: hostile command executed: {res:?}");
        assert_eq!(
            fsm.get_applied_index(),
            1,
            "{desc}: rejected committed entry must still mark applied"
        );
    };
    for kind in 0..=255u8 {
        apply_fail("single byte", vec![kind]);
    }
    let good = encode_set(b"hk", b"hv");
    for cut in 0..good.len() {
        apply_fail("strict prefix", good[..cut].to_vec());
    }
    let mut trailing = good.clone();
    trailing.push(0xAA);
    apply_fail("trailing junk", trailing);
    let evil = vec![
        1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F,
    ];
    apply_fail("uvarint overflow", evil);
    // uvarint 10th byte > 1 is overflow, not wrap.
    let overflow = vec![
        1, 1, b'k', 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02,
    ];
    apply_fail("ten-byte overflow", overflow);
    assert!(fsm.read(&encode_get(b"hk")).unwrap() == vec![0]);
    // Reading with a replicated write/delete command is rejected.
    assert_eq!(fsm.read(&encode_set(b"hk", b"x")), Err(Error::Corruption));
    assert_eq!(fsm.read(&encode_del(b"hk")), Err(Error::Corruption));
    // A later valid entry at index 2 still applies normally after hostile
    // rejected entry 1 was marked applied.
    let ok = fsm
        .apply(&Entry {
            index: 2,
            term: 1,
            command: Some(encode_set(b"ok", b"1")),
            conf: None,
        })
        .unwrap();
    assert_eq!(ok, 2u64.to_le_bytes().to_vec());
    assert_eq!(fsm.get_applied_index(), 2);
}

#[test]
fn store_open_rejects_corrupt_applied_key() {
    let store = new_store_arc();
    store
        .apply(&[Write {
            key: applied_key(),
            value: Some(vec![1, 2, 3]),
        }])
        .unwrap();
    assert_eq!(
        FurnaceStateMachine::new(store).err(),
        Some(Error::Corruption)
    );
}
