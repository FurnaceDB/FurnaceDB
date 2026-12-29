use super::*;
use crate::types::{ConfChange, ConfOp};

#[test]
fn log_append_get_has_basics() {
    let mut log = RaftLog::new();
    assert_eq!(log.last_index(), 0);
    assert!(log.has(0, 99), "Has(0, any) must be true");
    let idx1 = log.append(1, Some(b"a".to_vec())).unwrap();
    let idx2 = log.append(1, None).unwrap();
    assert_eq!((idx1, idx2), (1, 2));
    assert_eq!(log.last_term(), 1);
    assert!(log.has(1, 1));
    assert!(!log.has(1, 2));
    assert!(!log.has(9, 1));
    let e = log.get(1).unwrap();
    assert_eq!(e.command.as_deref(), Some(&b"a"[..]));
    log.commit(1).unwrap();
    assert_eq!(log.commit_index, 1);
    log.commit(1).unwrap(); // idempotent, never regresses
    assert_eq!(log.commit_index, 1);
    // Invalid internal operations fail closed rather than panic.
    assert_eq!(log.append(0, None), Err(Error::Corruption));
    assert_eq!(log.commit(0), Err(Error::Corruption));
    assert_eq!(log.commit(99), Err(Error::Corruption));
    let mut reg = RaftLog::new();
    reg.append(2, None).unwrap();
    assert_eq!(reg.append(1, None), Err(Error::Corruption));
    assert_eq!(reg.append(0, None), Err(Error::Corruption));
}

#[test]
fn log_splice_replaces_divergent_tail() {
    let mut log = RaftLog::new();
    log.append(1, Some(b"a".to_vec())).unwrap();
    log.append(1, Some(b"b".to_vec())).unwrap();
    log.append(2, Some(b"c".to_vec())).unwrap();
    log.commit(1).unwrap();
    let incoming = vec![
        Entry {
            index: 2,
            term: 1,
            command: Some(b"b".to_vec()),
            conf: None,
        },
        Entry {
            index: 3,
            term: 3,
            command: Some(b"c2".to_vec()),
            conf: None,
        },
        Entry {
            index: 4,
            term: 3,
            command: None,
            conf: None,
        },
    ];
    let change = log.splice(2, &incoming).unwrap();
    assert_eq!(
        change,
        SpliceChange {
            changed: true,
            cut_at: 3,
            old_last: 3,
            new_last: 4
        }
    );
    assert_eq!((log.last_index(), log.last_term()), (4, 3));
    let got = log.get(3).unwrap();
    assert_eq!(got.command.as_deref(), Some(&b"c2"[..]));
    let got4 = log.get(4).unwrap();
    assert!(got4.command.is_none());
    let got1 = log.get(1).unwrap();
    assert_eq!(got1.command.as_deref(), Some(&b"a"[..]));
}

#[test]
fn log_splice_deep_copies_conf_entries() {
    let mut log = RaftLog::new();
    log.append(1, None).unwrap();
    let mut incoming = vec![Entry {
        index: 2,
        term: 1,
        command: None,
        conf: Some(ConfChange {
            op: ConfOp::Add,
            node: 7,
            addr: b"10.0.0.7:1".to_vec(),
        }),
    }];
    let change = log.splice(2, &incoming).unwrap();
    assert!(change.changed);
    assert_eq!(change.cut_at, 2);
    // Mutating the source must not affect the stored entry.
    incoming[0].conf.as_mut().unwrap().addr[0] = b'X';
    let stored = log.get(2).unwrap();
    let conf = stored.conf.as_ref().unwrap();
    assert_eq!(conf.op, ConfOp::Add);
    assert_eq!(conf.node, 7);
    assert_eq!(conf.addr, b"10.0.0.7:1");
    assert!(stored.command.is_none());
    // Redundant re-splice is a no-op.
    let again = vec![Entry {
        index: 2,
        term: 1,
        command: None,
        conf: Some(ConfChange {
            op: ConfOp::Add,
            node: 7,
            addr: b"10.0.0.7:1".to_vec(),
        }),
    }];
    let change = log.splice(2, &again).unwrap();
    assert!(!change.changed);
    assert_eq!(log.last_index(), 2);
}

#[test]
fn log_splice_tracks_rewritten_suffix_and_truncation() {
    let mut log = RaftLog::new();
    log.append(1, Some(b"a".to_vec())).unwrap();
    log.append(1, Some(b"b".to_vec())).unwrap();
    log.append(1, Some(b"c".to_vec())).unwrap();
    log.append(1, Some(b"d".to_vec())).unwrap();
    // Completely redundant suffix reports no change.
    let same = vec![
        Entry {
            index: 3,
            term: 1,
            command: Some(b"c".to_vec()),
            conf: None,
        },
        Entry {
            index: 4,
            term: 1,
            command: Some(b"d".to_vec()),
            conf: None,
        },
    ];
    assert_eq!(log.splice(3, &same).unwrap(), SpliceChange::default());
    // Truncating to a shorter suffix reports old/new last.
    let shorter = vec![Entry {
        index: 2,
        term: 2,
        command: Some(b"B".to_vec()),
        conf: None,
    }];
    let change = log.splice(2, &shorter).unwrap();
    assert_eq!(
        change,
        SpliceChange {
            changed: true,
            cut_at: 2,
            old_last: 4,
            new_last: 2
        }
    );
    assert_eq!(log.last_index(), 2);
    assert_eq!(log.get(2).unwrap().term, 2);
    assert!(log.get(3).is_none());
}

#[test]
fn log_splice_rejects_invalid_and_committed_mutations() {
    let mut log = RaftLog::new();
    log.append(1, Some(b"a".to_vec())).unwrap();
    log.append(1, Some(b"b".to_vec())).unwrap();
    log.commit(2).unwrap();
    // Rewriting a committed command is rejected.
    let bad = vec![Entry {
        index: 1,
        term: 1,
        command: Some(b"X".to_vec()),
        conf: None,
    }];
    assert_eq!(log.splice(1, &bad), Err(Error::Corruption));
    // Cutting a committed prefix by using a higher term is rejected.
    let cut_committed = vec![Entry {
        index: 1,
        term: 2,
        command: Some(b"a".to_vec()),
        conf: None,
    }];
    assert_eq!(log.splice(1, &cut_committed), Err(Error::Corruption));
    // Index into compacted prefix is rejected.
    log.commit(2).unwrap();
    log.compact(2, 1).unwrap();
    let into_compacted = vec![Entry {
        index: 2,
        term: 1,
        command: Some(b"b".to_vec()),
        conf: None,
    }];
    assert_eq!(log.splice(2, &into_compacted), Err(Error::Corruption));
    // Mismatched entry index, zero term, and dual payload are rejected.
    assert_eq!(
        log.splice(
            3,
            &[Entry {
                index: 4,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: None,
            }]
        ),
        Err(Error::Corruption)
    );
    assert_eq!(
        log.splice(
            3,
            &[Entry {
                index: 3,
                term: 0,
                command: Some(b"x".to_vec()),
                conf: None,
            }]
        ),
        Err(Error::Corruption)
    );
    assert_eq!(
        log.splice(
            3,
            &[Entry {
                index: 3,
                term: 1,
                command: Some(b"x".to_vec()),
                conf: Some(ConfChange {
                    op: ConfOp::Remove,
                    node: 2,
                    addr: Vec::new(),
                }),
            }]
        ),
        Err(Error::Corruption)
    );
    // Term regression is rejected.
    log.append(2, Some(b"c".to_vec())).unwrap();
    assert_eq!(
        log.splice(
            4,
            &[Entry {
                index: 4,
                term: 1,
                command: Some(b"d".to_vec()),
                conf: None,
            }]
        ),
        Err(Error::Corruption)
    );
    assert_eq!(log.last_index(), 3);
}

#[test]
fn log_compact_advances_base() {
    let mut log = RaftLog::new();
    log.append(1, Some(b"a".to_vec())).unwrap();
    log.append(2, Some(b"b".to_vec())).unwrap();
    log.append(2, Some(b"c".to_vec())).unwrap();
    log.commit(2).unwrap();
    log.compact(2, 2).unwrap();
    assert_eq!((log.base_index, log.base_term), (2, 2));
    assert!(log.get(1).is_none());
    assert!(log.get(2).is_none());
    assert!(log.has(2, 2));
    assert!(!log.has(2, 1));
    let got = log.get(3).unwrap();
    assert_eq!(got.command.as_deref(), Some(&b"c"[..]));
    assert_eq!(log.append(2, Some(b"d".to_vec())).unwrap(), 4);
    // Bounds are validated.
    assert_eq!(log.compact(1, 1), Err(Error::Corruption));
    assert_eq!(log.compact(9, 2), Err(Error::Corruption));
}

#[test]
fn log_splice_replaces_same_term_uncommitted_payload() {
    let mut log = RaftLog::new();
    log.append(1, Some(b"a".to_vec())).unwrap();
    log.append(1, Some(b"old".to_vec())).unwrap();
    let replacement = Entry {
        index: 2,
        term: 1,
        command: Some(b"new".to_vec()),
        conf: None,
    };
    let change = log.splice(2, &[replacement]).unwrap();
    assert!(change.changed);
    assert_eq!(
        log.get(2).and_then(|e| e.command.as_deref()),
        Some(&b"new"[..])
    );
    // Committed same-term payload mutation is still rejected.
    log.commit(2).unwrap();
    let bad = Entry {
        index: 2,
        term: 1,
        command: Some(b"other".to_vec()),
        conf: None,
    };
    assert_eq!(log.splice(2, &[bad]), Err(Error::Corruption));
}

#[test]
fn log_compact_requires_matching_committed_term() {
    let mut log = RaftLog::new();
    log.append(1, Some(b"a".to_vec())).unwrap();
    log.append(2, Some(b"b".to_vec())).unwrap();
    // Uncommitted entry cannot be compacted.
    assert_eq!(log.compact(1, 1), Err(Error::Corruption));
    log.commit(1).unwrap();
    // Wrong term for the target index is rejected.
    assert_eq!(log.compact(1, 2), Err(Error::Corruption));
    log.compact(1, 1).unwrap();
    assert_eq!((log.base_index, log.base_term), (1, 1));
}
