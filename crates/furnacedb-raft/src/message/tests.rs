use super::*;

#[test]
fn envelope_message_names_and_payloads() {
    let env = Envelope {
        from: 1,
        to: 2,
        term: 3,
        message: Message::Append(AppendMessage {
            base_index: 0,
            base_term: 0,
            entries: vec![Entry {
                index: 1,
                term: 1,
                command: Some(b"cmd".to_vec()),
                conf: None,
            }],
        }),
    };
    assert_eq!(env.message.name(), "append");

    let names = [
        ("campaign", Message::Campaign(CampaignMessage::default())),
        (
            "campaign_response",
            Message::CampaignResponse(CampaignResponseMessage::default()),
        ),
        ("heartbeat", Message::Heartbeat(HeartbeatMessage::default())),
        (
            "heartbeat_response",
            Message::HeartbeatResponse(HeartbeatResponseMessage::default()),
        ),
        ("append", Message::Append(AppendMessage::default())),
        (
            "append_response",
            Message::AppendResponse(AppendResponseMessage::default()),
        ),
        ("read", Message::Read(ReadMessage::default())),
        (
            "read_response",
            Message::ReadResponse(ReadResponseMessage::default()),
        ),
        ("snapshot", Message::Snapshot(SnapshotMessage::default())),
        (
            "snapshot_response",
            Message::SnapshotResponse(SnapshotResponseMessage::default()),
        ),
        (
            "client_request",
            Message::ClientRequest(ClientRequestMessage::default()),
        ),
        (
            "client_response",
            Message::ClientResponse(ClientResponseMessage::default()),
        ),
    ];
    for (name, msg) in names {
        assert_eq!(msg.name(), name);
    }
}

#[test]
fn request_response_clone() {
    let req = Request {
        kind: RequestKind::Write,
        command: b"op".to_vec(),
    };
    let mut dup = req.clone();
    assert_eq!(dup.kind, RequestKind::Write);
    assert_eq!(dup.command, b"op");
    dup.command[0] = b'X';
    assert_eq!(req.command, b"op");

    let resp = ClientResponse {
        id: 9,
        response: Response::from_error(ClientError::Abort),
    };
    assert_eq!(resp.id, 9);
    assert_eq!(resp.response.kind, ResponseKind::Err);
    assert_eq!(resp.response.err, ClientError::Abort);

    let read_resp = Response::read(b"data".to_vec());
    let mut read_clone = read_resp.clone();
    assert_eq!(read_clone.kind, ResponseKind::Read);
    assert_eq!(read_clone.data, b"data");
    read_clone.data[0] = b'Z';
    assert_eq!(read_resp.data, b"data");

    let status_resp = Response::status(Status {
        leader: 3,
        term: 4,
        commit_index: 5,
        applied_index: 6,
    });
    let status_clone = status_resp.clone();
    assert_eq!(status_clone.kind, ResponseKind::Status);
    assert_eq!(status_clone.status, status_resp.status);
}

#[test]
fn enums_reject_unknown_discriminants() {
    assert_eq!(RequestKind::from_u8(0).unwrap(), RequestKind::Read);
    assert_eq!(RequestKind::from_u8(2).unwrap(), RequestKind::Status);
    assert_eq!(RequestKind::from_u8(9), Err(Error::Corruption));
    assert_eq!(ResponseKind::from_u8(3).unwrap(), ResponseKind::Err);
    assert_eq!(ResponseKind::from_u8(9), Err(Error::Corruption));
    assert_eq!(ClientError::from_u8(1).unwrap(), ClientError::NotLeader);
    assert_eq!(ClientError::from_u8(9), Err(Error::Corruption));
}
