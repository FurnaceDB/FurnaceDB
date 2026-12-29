use super::*;

#[test]
fn entry_clone_roundtrip() {
    let e = Entry {
        index: 7,
        term: 3,
        command: Some(b"op".to_vec()),
        conf: None,
    };
    let mut c = e.clone();
    assert_eq!((c.index, c.term), (7, 3));
    assert_eq!(c.command.as_deref(), Some(&b"op"[..]));
    assert!(c.conf.is_none());
    // Deep copy: mutating the clone must not touch the original.
    c.command.as_mut().unwrap()[0] = b'X';
    assert_eq!(e.command.as_deref(), Some(&b"op"[..]));

    let n = Entry {
        index: 1,
        term: 1,
        command: None,
        conf: None,
    };
    let n2 = n.clone();
    assert!(n2.command.is_none());
    assert!(n.is_noop());
}

#[test]
fn conf_change_codec_roundtrips_with_validation() {
    let c = ConfChange {
        op: ConfOp::Add,
        node: 4,
        addr: b"127.0.0.1:9004".to_vec(),
    };
    let enc = c.encode().unwrap();
    assert_eq!(
        enc,
        [
            vec![1, 4, 0, 0, 0, 0, 0, 0, 0, 14],
            b"127.0.0.1:9004".to_vec()
        ]
        .concat()
    );
    let back = ConfChange::decode(&enc).unwrap();
    assert_eq!(back.op, ConfOp::Add);
    assert_eq!(back.node, 4);
    assert_eq!(back.addr, b"127.0.0.1:9004");

    // Remove must have an empty address.
    let remove = ConfChange {
        op: ConfOp::Remove,
        node: 9,
        addr: Vec::new(),
    };
    let enc_remove = remove.encode().unwrap();
    assert_eq!(enc_remove, vec![2, 9, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(ConfChange::decode(&enc_remove).unwrap(), remove);

    // Empty addr on add, node 0, unknown op: all corruption.
    let bad_add = ConfChange {
        op: ConfOp::Add,
        node: 1,
        addr: Vec::new(),
    };
    assert_eq!(bad_add.encode(), Err(Error::Corruption));
    let bad_remove = ConfChange {
        op: ConfOp::Remove,
        node: 1,
        addr: b"x".to_vec(),
    };
    assert_eq!(bad_remove.encode(), Err(Error::Corruption));
    let bad_cases: &[&[u8]] = &[
        &[],
        &[1],
        &[9, 1, 0, 0, 0, 0, 0, 0, 0, 0],
        &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    ];
    for tc in bad_cases {
        assert_eq!(ConfChange::decode(tc), Err(Error::Corruption));
    }
    let trunc = [1u8, 2, 0, 0, 0, 0, 0, 0, 0, 5, b'a', b'b'];
    assert_eq!(ConfChange::decode(&trunc), Err(Error::Corruption));
    let mut trailing = enc.clone();
    trailing.extend_from_slice(b"zz");
    assert_eq!(ConfChange::decode(&trailing), Err(Error::Corruption));
    // Varint overflow (more than 5 bytes) fails closed.
    let overflow = [
        1u8, 2, 0, 0, 0, 0, 0, 0, 0, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01,
    ];
    assert_eq!(ConfChange::decode(&overflow), Err(Error::Corruption));
}

#[test]
fn entry_arms_are_exclusive_and_clone_deep() {
    let both = Entry {
        index: 1,
        term: 1,
        command: Some(b"x".to_vec()),
        conf: Some(ConfChange {
            op: ConfOp::Add,
            node: 2,
            addr: b"a".to_vec(),
        }),
    };
    assert_eq!(both.validate(), Err(Error::Corruption));

    let ok = Entry {
        index: 1,
        term: 1,
        command: None,
        conf: Some(ConfChange {
            op: ConfOp::Remove,
            node: 2,
            addr: Vec::new(),
        }),
    };
    assert!(ok.validate().is_ok());
    let kc = ok.clone();
    assert_eq!(kc.conf.as_ref().map(|c| c.op), Some(ConfOp::Remove));

    let add = Entry {
        index: 2,
        term: 1,
        command: None,
        conf: Some(ConfChange {
            op: ConfOp::Add,
            node: 3,
            addr: b"abc".to_vec(),
        }),
    };
    let mut add_clone = add.clone();
    add_clone.conf.as_mut().unwrap().addr[0] = b'Z';
    assert_eq!(add.conf.as_ref().unwrap().addr, b"abc");
}

#[test]
fn error_display_matches_go_sentinels() {
    assert_eq!(Error::InvalidConfig.to_string(), "raft: invalid config");
    assert_eq!(Error::NotLeader.to_string(), "raft: not leader");
    assert_eq!(Error::Corruption.to_string(), "raft: corruption");
    assert_eq!(Error::Truncated.to_string(), "raft: truncated");
    assert_eq!(Error::Overflow.to_string(), "raft: varint overflow");
    let io = std::io::Error::new(std::io::ErrorKind::NotFound, "gone");
    assert_eq!(
        Error::from_io(&io).to_string(),
        "raft: io error (NotFound): gone"
    );
}
