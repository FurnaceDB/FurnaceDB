use super::wire::wire_put_bytes;
use super::*;
use crate::message::{
    AppendMessage, AppendResponseMessage, CampaignMessage, CampaignResponseMessage, ClientError,
    ClientRequestMessage, ClientResponseMessage, HeartbeatMessage, HeartbeatResponseMessage,
    Message, ReadMessage, ReadResponseMessage, Request, RequestKind, Response, ResponseKind,
    SnapshotMessage, SnapshotResponseMessage, Status,
};
use crate::types::{ConfChange, ConfOp, Entry, Voter, MAX_CONF_ADDR};
use furnacedb_kv::util::append_uvarint;

fn codec_roundtrip(env: Envelope) -> Envelope {
    let back = decode_envelope(&encode(&env).expect("encode")).expect("decode");
    assert_eq!(back.from, env.from);
    assert_eq!(back.to, env.to);
    assert_eq!(back.term, env.term);
    assert_eq!(
        std::mem::discriminant(&back.message),
        std::mem::discriminant(&env.message)
    );
    back
}

fn empty_status() -> Status {
    Status {
        leader: 0,
        term: 0,
        commit_index: 0,
        applied_index: 0,
    }
}

fn empty_response(kind: ResponseKind, err: ClientError) -> Response {
    Response {
        kind,
        data: Vec::new(),
        status: empty_status(),
        err,
    }
}

#[test]
fn chunk_frames_reassemble_byte_exact() {
    let mut snap = vec![0u8; 9000];
    for (i, b) in snap.iter_mut().enumerate() {
        *b = (i * 31 % 251) as u8;
    }
    let env = Envelope {
        from: 1,
        to: 2,
        term: 4,
        message: Message::Snapshot(SnapshotMessage {
            last_index: 5,
            last_term: 3,
            data: snap.clone(),
            voters: vec![],
            voters_index: 5,
        }),
    };
    let encoded = encode(&env).expect("encode");
    let frames = chunk_encode(&encoded, 1000).expect("chunk");
    assert!(frames.len() > 2);
    let mut reasm = Assembler::new();
    for f in &frames[..frames.len() - 1] {
        assert!(reasm.feed(f).expect("feed").is_none());
    }
    let whole = reasm
        .feed(&frames[frames.len() - 1])
        .expect("final")
        .expect("completed");
    assert_eq!(whole, encoded);
    let back = decode_envelope(&whole).expect("decode reassembled");
    match back.message {
        Message::Snapshot(s) => {
            assert_eq!(s.data, snap);
        }
        _ => panic!("want snapshot"),
    }

    // Gap / overlap / size lie all fail closed.
    let mut bad = Assembler::new();
    assert_eq!(bad.feed(&frames[1]), Err(Error::Corruption));
    let mut overlap = Assembler::new();
    assert!(overlap.feed(&frames[0]).expect("first").is_none());
    assert_eq!(overlap.feed(&frames[0]), Err(Error::Corruption));
    // After abort the assembler can start a fresh transfer cleanly.
    assert!(overlap.feed(&frames[0]).expect("restart").is_none());

    let mut lie = frames[0].clone();
    lie[1] += 1;
    let mut lie_asm = Assembler::new();
    assert!(lie_asm.feed(&frames[0]).expect("lie setup").is_none());
    assert_eq!(lie_asm.feed(&lie), Err(Error::Corruption));

    assert_eq!(reasm.feed(&[CHUNK_TAG]), Err(Error::Corruption));
    let mut over = Assembler::new();
    let mut over_frame = vec![0u8; CHUNK_HEADER_LEN + 1];
    over_frame[0] = CHUNK_TAG;
    over_frame[1..9].copy_from_slice(&(MAX_REASSEMBLY_BYTES + 1).to_le_bytes());
    assert_eq!(over.feed(&over_frame), Err(Error::Corruption));
    assert_eq!(chunk_encode(&[], 10), Err(Error::Corruption));
}

#[test]
fn assembler_aborts_on_error_and_honors_limit() {
    let data = vec![7u8; 100];
    let frames = chunk_encode(&data, 30).unwrap();
    let mut asm = Assembler::new();
    assert!(asm.feed(&frames[0]).unwrap().is_none());
    // A malformed frame mid-transfer aborts the in-progress state so a new
    // transfer can start at offset 0 immediately.
    assert_eq!(asm.feed(&[CHUNK_TAG]), Err(Error::Corruption));
    assert!(asm.feed(&frames[0]).unwrap().is_none());
    // Per-transfer limit rejects oversize total even below the global cap.
    let mut limited = Assembler::new();
    assert_eq!(
        limited.feed_with_limit(&frames[0], 50),
        Err(Error::Corruption)
    );
    assert!(limited.feed_with_limit(&frames[0], 100).unwrap().is_none());
}

#[test]
fn chunk_frame_golden_header() {
    let frames = chunk_encode(b"abcdefghij", 4).expect("chunk");
    assert_eq!(frames.len(), 3);
    let mut want_first = vec![CHUNK_TAG];
    want_first.extend_from_slice(&[10, 0, 0, 0, 0, 0, 0, 0]);
    want_first.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
    want_first.extend_from_slice(b"abcd");
    assert_eq!(frames[0], want_first);
    let want_last = vec![CHUNK_TAG, 10, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0];
    assert_eq!(&frames[2][..CHUNK_HEADER_LEN], &want_last[..]);
    assert_eq!(&frames[2][CHUNK_HEADER_LEN..], b"ij");
}

#[test]
fn codec_roundtrips_every_variant() {
    let entries = vec![
        Entry {
            index: 1,
            term: 1,
            command: Some(b"a".to_vec()),
            conf: None,
        },
        Entry {
            index: 2,
            term: 1,
            command: None,
            conf: None,
        },
    ];
    let envs = vec![
        Envelope {
            from: 1,
            to: 2,
            term: 3,
            message: Message::Campaign(CampaignMessage {
                last_index: 9,
                last_term: 2,
            }),
        },
        Envelope {
            from: 2,
            to: 1,
            term: 3,
            message: Message::CampaignResponse(CampaignResponseMessage { vote: true }),
        },
        Envelope {
            from: 2,
            to: 1,
            term: 3,
            message: Message::CampaignResponse(CampaignResponseMessage { vote: false }),
        },
        Envelope {
            from: 1,
            to: 2,
            term: 4,
            message: Message::Heartbeat(HeartbeatMessage {
                last_index: 9,
                commit_index: 7,
                read_seq: 42,
            }),
        },
        Envelope {
            from: 2,
            to: 1,
            term: 4,
            message: Message::HeartbeatResponse(HeartbeatResponseMessage {
                match_index: 9,
                read_seq: 42,
            }),
        },
        Envelope {
            from: 1,
            to: 2,
            term: 4,
            message: Message::Append(AppendMessage {
                base_index: 7,
                base_term: 4,
                entries,
            }),
        },
        Envelope {
            from: 2,
            to: 1,
            term: 4,
            message: Message::AppendResponse(AppendResponseMessage {
                match_index: 9,
                reject_index: 0,
            }),
        },
        Envelope {
            from: 1,
            to: 2,
            term: 4,
            message: Message::Read(ReadMessage { seq: 11 }),
        },
        Envelope {
            from: 2,
            to: 1,
            term: 4,
            message: Message::ReadResponse(ReadResponseMessage { seq: 11 }),
        },
        Envelope {
            from: 1,
            to: 2,
            term: 4,
            message: Message::Snapshot(SnapshotMessage {
                last_index: 5,
                last_term: 3,
                data: b"snap-image".to_vec(),
                voters: vec![],
                voters_index: 5,
            }),
        },
        Envelope {
            from: 2,
            to: 1,
            term: 4,
            message: Message::SnapshotResponse(SnapshotResponseMessage { ok: true }),
        },
        Envelope {
            from: 0,
            to: 1,
            term: 4,
            message: Message::ClientRequest(ClientRequestMessage {
                reply_to: 0,
                id: 77,
                request: Request {
                    kind: RequestKind::Write,
                    command: b"op-bytes".to_vec(),
                },
            }),
        },
        Envelope {
            from: 1,
            to: 0,
            term: 4,
            message: Message::ClientResponse(ClientResponseMessage {
                reply_to: 0,
                id: 77,
                response: Response {
                    kind: ResponseKind::Err,
                    data: Vec::new(),
                    status: empty_status(),
                    err: ClientError::NotLeader,
                },
            }),
        },
    ];
    for env in envs {
        let back = codec_roundtrip(env.clone());
        assert_eq!(back, env);
    }

    let st = Envelope {
        from: 1,
        to: 0,
        term: 4,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 0,
            id: 78,
            response: Response {
                kind: ResponseKind::Status,
                data: Vec::new(),
                status: Status {
                    leader: 1,
                    term: 4,
                    commit_index: 9,
                    applied_index: 9,
                },
                err: ClientError::Abort,
            },
        }),
    };
    assert_eq!(codec_roundtrip(st.clone()), st);
    let rd = Envelope {
        from: 0,
        to: 1,
        term: 4,
        message: Message::ClientRequest(ClientRequestMessage {
            reply_to: 0,
            id: 79,
            request: Request {
                kind: RequestKind::Status,
                command: Vec::new(),
            },
        }),
    };
    assert_eq!(codec_roundtrip(rd.clone()), rd);
    let read_req = Envelope {
        from: 0,
        to: 1,
        term: 4,
        message: Message::ClientRequest(ClientRequestMessage {
            reply_to: 2,
            id: 80,
            request: Request {
                kind: RequestKind::Read,
                command: b"get-k".to_vec(),
            },
        }),
    };
    assert_eq!(codec_roundtrip(read_req.clone()), read_req);
    let read_resp = Envelope {
        from: 1,
        to: 0,
        term: 4,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 0,
            id: 80,
            response: Response {
                kind: ResponseKind::Read,
                data: vec![1, 2, 3],
                status: empty_status(),
                err: ClientError::Abort,
            },
        }),
    };
    assert_eq!(codec_roundtrip(read_resp.clone()), read_resp);
    let write_resp = Envelope {
        from: 0,
        to: 1,
        term: 4,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 0,
            id: 81,
            response: Response {
                kind: ResponseKind::Write,
                data: vec![9, 0, 0, 0, 0, 0, 0, 0],
                status: empty_status(),
                err: ClientError::Abort,
            },
        }),
    };
    assert_eq!(codec_roundtrip(write_resp.clone()), write_resp);
    let abort_resp = Envelope {
        from: 0,
        to: 1,
        term: 4,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 0,
            id: 82,
            response: empty_response(ResponseKind::Err, ClientError::Abort),
        }),
    };
    assert_eq!(codec_roundtrip(abort_resp.clone()), abort_resp);

    // Membership-change entries and non-empty voter lists.
    let conf_env = Envelope {
        from: 1,
        to: 2,
        term: 5,
        message: Message::Append(AppendMessage {
            base_index: 3,
            base_term: 2,
            entries: vec![
                Entry {
                    index: 4,
                    term: 2,
                    command: None,
                    conf: Some(ConfChange {
                        op: ConfOp::Add,
                        node: 4,
                        addr: b"127.0.0.1:9004".to_vec(),
                    }),
                },
                Entry {
                    index: 5,
                    term: 2,
                    command: Some(vec![]),
                    conf: None,
                },
            ],
        }),
    };
    let back = codec_roundtrip(conf_env.clone());
    assert_eq!(back, conf_env);
    let back = codec_roundtrip(conf_env);
    if let Message::Append(a) = &back.message {
        assert_eq!(a.entries[1].command, Some(Vec::new()));
        assert!(a.entries[0].conf.is_some());
        assert!(a.entries[0].command.is_none());
    } else {
        panic!("want append");
    }

    let voter_env = Envelope {
        from: 2,
        to: 1,
        term: 6,
        message: Message::Snapshot(SnapshotMessage {
            last_index: 12,
            last_term: 6,
            data: b"state".to_vec(),
            voters: vec![
                Voter {
                    id: 1,
                    addr: vec![],
                },
                Voter {
                    id: 2,
                    addr: b"10.0.0.2:9002".to_vec(),
                },
            ],
            voters_index: 9,
        }),
    };
    assert_eq!(codec_roundtrip(voter_env.clone()), voter_env);
}

#[test]
fn codec_wire_bytes_golden() {
    let env = Envelope {
        from: 1,
        to: 2,
        term: 3,
        message: Message::Campaign(CampaignMessage {
            last_index: 9,
            last_term: 2,
        }),
    };
    let got = encode(&env).expect("encode");
    let want = hex_bytes(
        "020100000000000000020000000000000003000000000000000109000000000000000200000000000000",
    );
    assert_eq!(got, want);

    let append_env = Envelope {
        from: 1,
        to: 2,
        term: 4,
        message: Message::Append(AppendMessage {
            base_index: 3,
            base_term: 2,
            entries: vec![Entry {
                index: 4,
                term: 2,
                command: Some(b"a".to_vec()),
                conf: None,
            }],
        }),
    };
    let got = encode(&append_env).expect("encode append");
    let want = hex_bytes(
            "0201000000000000000200000000000000040000000000000005030000000000000002000000000000000104000000000000000200000000000000010161",
        );
    assert_eq!(got, want);
}

fn hex_bytes(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn raw_header(from: u64, to: u64, term: u64) -> Vec<u8> {
    let mut raw = vec![WIRE_VERSION];
    raw.extend_from_slice(&from.to_le_bytes());
    raw.extend_from_slice(&to.to_le_bytes());
    raw.extend_from_slice(&term.to_le_bytes());
    raw
}

#[test]
fn codec_rejects_hostile_inputs() {
    let env = Envelope {
        from: 1,
        to: 2,
        term: 9,
        message: Message::Append(AppendMessage {
            base_index: 3,
            base_term: 2,
            entries: vec![Entry {
                index: 4,
                term: 2,
                command: Some(b"payload-123".to_vec()),
                conf: None,
            }],
        }),
    };
    let encoded = encode(&env).expect("encode");
    for cut in 0..encoded.len() {
        assert!(
            decode_envelope(&encoded[..cut]).is_err(),
            "strict prefix {cut} decoded"
        );
    }
    let mut tainted = encoded.clone();
    tainted[0] = 99;
    assert_eq!(decode_envelope(&tainted), Err(Error::Corruption));
    let mut trailing = encoded.clone();
    trailing.push(0xAA);
    assert_eq!(decode_envelope(&trailing), Err(Error::Corruption));
    assert_eq!(decode_envelope(&[1, 2, 3]), Err(Error::Corruption));
    assert_eq!(decode_envelope(&[]), Err(Error::Corruption));

    let mut bad_tag = encoded.clone();
    bad_tag[25] = 0;
    assert_eq!(decode_envelope(&bad_tag), Err(Error::Corruption));
    bad_tag[25] = 13;
    assert_eq!(decode_envelope(&bad_tag), Err(Error::Corruption));

    let mut bad_has = encoded.clone();
    bad_has[59] = 3;
    assert_eq!(decode_envelope(&bad_has), Err(Error::Corruption));

    let mut raw = raw_header(1, 2, 1);
    raw.push(5);
    raw.extend_from_slice(&0u64.to_le_bytes());
    raw.extend_from_slice(&0u64.to_le_bytes());
    append_uvarint(&mut raw, MAX_APPEND_ENTRIES_PER_MESSAGE + 1);
    assert_eq!(decode_envelope(&raw), Err(Error::Corruption));

    let mut raw = raw_header(1, 2, 1);
    raw.push(5);
    raw.extend_from_slice(&0u64.to_le_bytes());
    raw.extend_from_slice(&0u64.to_le_bytes());
    append_uvarint(&mut raw, 1_000_000);
    assert_eq!(decode_envelope(&raw), Err(Error::Corruption));

    let req_env = Envelope {
        from: 0,
        to: 1,
        term: 1,
        message: Message::ClientRequest(ClientRequestMessage {
            reply_to: 0,
            id: 5,
            request: Request {
                kind: RequestKind::Write,
                command: b"x".to_vec(),
            },
        }),
    };
    let req_bytes = encode(&req_env).expect("encode request");
    let mut bad_kind = req_bytes.clone();
    bad_kind[25 + 1 + 8 + 8] = 9;
    assert_eq!(decode_envelope(&bad_kind), Err(Error::Corruption));

    let resp_env = Envelope {
        from: 1,
        to: 0,
        term: 1,
        message: Message::ClientResponse(ClientResponseMessage {
            reply_to: 0,
            id: 5,
            response: empty_response(ResponseKind::Err, ClientError::Abort),
        }),
    };
    let resp_bytes = encode(&resp_env).expect("encode response");
    let mut bad_resp = resp_bytes.clone();
    bad_resp[25 + 1 + 8 + 8 + 1] = 7;
    assert_eq!(decode_envelope(&bad_resp), Err(Error::Corruption));
    let mut bad_resp_tag = resp_bytes;
    bad_resp_tag[25 + 1 + 8 + 8] = 9;
    assert_eq!(decode_envelope(&bad_resp_tag), Err(Error::Corruption));

    let mut vs = raw_header(1, 2, 1);
    vs.push(9);
    vs.extend_from_slice(&1u64.to_le_bytes());
    vs.extend_from_slice(&1u64.to_le_bytes());
    wire_put_bytes(&mut vs, &[]);
    append_uvarint(&mut vs, MAX_WIRE_VOTERS + 1);
    assert_eq!(decode_envelope(&vs), Err(Error::Corruption));

    // Invalid arms/values on encode fail loudly, never panic.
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
                    node: 2,
                    addr: b"a".to_vec(),
                }),
            }],
        }),
    };
    assert_eq!(encode(&both), Err(Error::Corruption));
    let bad_conf = Envelope {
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
                conf: Some(ConfChange {
                    op: ConfOp::Add,
                    node: 0,
                    addr: b"a".to_vec(),
                }),
            }],
        }),
    };
    assert_eq!(encode(&bad_conf), Err(Error::Corruption));
    let bad_voter = Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Snapshot(SnapshotMessage {
            last_index: 0,
            last_term: 0,
            data: Vec::new(),
            voters: vec![Voter {
                id: 0,
                addr: b"a".to_vec(),
            }],
            voters_index: 0,
        }),
    };
    assert_eq!(encode(&bad_voter), Err(Error::Corruption));
    let big_voter = Envelope {
        from: 1,
        to: 2,
        term: 1,
        message: Message::Snapshot(SnapshotMessage {
            last_index: 0,
            last_term: 0,
            data: Vec::new(),
            voters: vec![Voter {
                id: 1,
                addr: vec![0u8; MAX_CONF_ADDR + 1],
            }],
            voters_index: 0,
        }),
    };
    assert_eq!(encode(&big_voter), Err(Error::Corruption));

    // ConfChange payload strictness.
    assert_eq!(
        decode_conf_change_payload(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
        Err(Error::Corruption)
    );
    let mut cf = encode_conf_change(&ConfChange {
        op: ConfOp::Add,
        node: 2,
        addr: b"addr".to_vec(),
    })
    .expect("conf");
    cf.push(0);
    assert_eq!(decode_conf_change_payload(&cf), Err(Error::Corruption));
}
