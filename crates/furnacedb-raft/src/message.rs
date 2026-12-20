//! Raft protocol messages, client requests/responses, and status snapshots.
//!
//! 对应 Zig: src/raft/raft_message.zig
//! 对应 Go: raft/raft_message.go

use crate::types::{Entry, Error, Index, NodeId, ReadSequence, RequestId, Result, Term, Voter};

/// Envelope routes a message between nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    /// Sending node ID.
    pub from: NodeId,
    /// Destination node ID.
    pub to: NodeId,
    /// Sender's term at send time.
    pub term: Term,
    /// Message payload.
    pub message: Message,
}

/// Identifies the active [`Request`] arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum RequestKind {
    /// Read-only command, leader-only, never replicated.
    #[default]
    Read = 0,
    /// Write command, replicated then applied everywhere.
    Write = 1,
    /// Ask the leader for a status snapshot.
    Status = 2,
}

impl RequestKind {
    /// Return the wire discriminant.
    pub fn to_u8(self) -> u8 {
        self as u8
    }

    /// Parse a wire discriminant, rejecting unknown values.
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(RequestKind::Read),
            1 => Ok(RequestKind::Write),
            2 => Ok(RequestKind::Status),
            _ => Err(Error::Corruption),
        }
    }
}

/// Client request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Request {
    /// Selects the active arm.
    pub kind: RequestKind,
    /// Read/write payload (ignored for status).
    pub command: Vec<u8>,
}

/// Leader status snapshot served for a status request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Status {
    /// Serving leader's ID.
    pub leader: NodeId,
    /// Leader's current term.
    pub term: Term,
    /// Leader's commit index.
    pub commit_index: Index,
    /// Leader's applied index.
    pub applied_index: Index,
}

/// Client-visible failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum ClientError {
    /// Leadership/term changed mid-flight; client must retry.
    #[default]
    Abort = 0,
    /// Request hit a non-leader with no known leader to forward to.
    NotLeader = 1,
}

impl ClientError {
    /// Return the wire discriminant.
    pub fn to_u8(self) -> u8 {
        self as u8
    }

    /// Parse a wire discriminant, rejecting unknown values.
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(ClientError::Abort),
            1 => Ok(ClientError::NotLeader),
            _ => Err(Error::Corruption),
        }
    }
}

/// Identifies the active [`Response`] arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum ResponseKind {
    /// Carries a read result.
    #[default]
    Read = 0,
    /// Carries an apply result.
    Write = 1,
    /// Carries a leader status snapshot.
    Status = 2,
    /// Carries a [`ClientError`].
    Err = 3,
}

impl ResponseKind {
    /// Return the wire discriminant.
    pub fn to_u8(self) -> u8 {
        self as u8
    }

    /// Parse a wire discriminant, rejecting unknown values.
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(ResponseKind::Read),
            1 => Ok(ResponseKind::Write),
            2 => Ok(ResponseKind::Status),
            3 => Ok(ResponseKind::Err),
            _ => Err(Error::Corruption),
        }
    }
}

/// Client response.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Response {
    /// Selects the active arm.
    pub kind: ResponseKind,
    /// Owned read or write result bytes.
    pub data: Vec<u8>,
    /// Status payload (`ResponseKind::Status`).
    pub status: Status,
    /// Error payload (`ResponseKind::Err`).
    pub err: ClientError,
}

impl Response {
    /// Build a read response.
    pub fn read(data: Vec<u8>) -> Self {
        Response {
            kind: ResponseKind::Read,
            data,
            ..Response::default()
        }
    }

    /// Build a write response.
    pub fn write(data: Vec<u8>) -> Self {
        Response {
            kind: ResponseKind::Write,
            data,
            ..Response::default()
        }
    }

    /// Build a status response.
    pub fn status(status: Status) -> Self {
        Response {
            kind: ResponseKind::Status,
            status,
            ..Response::default()
        }
    }

    /// Build an error response.
    pub fn from_error(err: ClientError) -> Self {
        Response {
            kind: ResponseKind::Err,
            err,
            ..Response::default()
        }
    }
}

/// One completed client request routed back to `reply_to`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientResponse {
    /// Client request ID.
    pub id: RequestId,
    /// Completed outcome.
    pub response: Response,
}

/// Campaign message soliciting votes; granted only if the candidate's log is
/// at least as up-to-date as the voter's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CampaignMessage {
    /// Candidate's last log index.
    pub last_index: Index,
    /// Candidate's last log term.
    pub last_term: Term,
}

/// Vote grant or denial.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CampaignResponseMessage {
    /// Whether the vote was granted.
    pub vote: bool,
}

/// Leader heartbeat: liveness, commit advancement, and read quorum.
/// `last_index` implies the leader's term.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeartbeatMessage {
    /// Leader's last log index.
    pub last_index: Index,
    /// Leader's commit index.
    pub commit_index: Index,
    /// Leader's current read-index sequence.
    pub read_seq: ReadSequence,
}

/// Follower heartbeat reply; nonzero `match_index` proves log match.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeartbeatResponseMessage {
    /// `last_index` when the follower's log matches, else 0.
    pub match_index: Index,
    /// Echoes the heartbeat's read sequence.
    pub read_seq: ReadSequence,
}

/// Log replication after `base_index`/`base_term` (empty entries = probe).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppendMessage {
    /// Log index preceding `entries`.
    pub base_index: Index,
    /// Term of `base_index`.
    pub base_term: Term,
    /// Replicated entries.
    pub entries: Vec<Entry>,
}

/// Append outcome: nonzero `match_index` accepts, nonzero `reject_index`
/// asks the leader to retry earlier.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AppendResponseMessage {
    /// Follower's last matching log index, or 0.
    pub match_index: Index,
    /// Suggested retry index, or 0.
    pub reject_index: Index,
}

/// Read-index probe for linearizable reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadMessage {
    /// Read-index sequence being confirmed.
    pub seq: ReadSequence,
}

/// Read-index confirmation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadResponseMessage {
    /// Echoes the confirmed read-index sequence.
    pub seq: ReadSequence,
}

/// Installs a snapshot for followers missing the compacted prefix. Voters and
/// `voters_index` carry the membership as of `last_index`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SnapshotMessage {
    /// Snapshot's last included index.
    pub last_index: Index,
    /// Snapshot's last included term.
    pub last_term: Term,
    /// Owned opaque state bytes.
    pub data: Vec<u8>,
    /// Owned voter list (addrs owned).
    pub voters: Vec<Voter>,
    /// Log index that produced `voters` (0 = initial).
    pub voters_index: Index,
}

/// Snapshot install outcome.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SnapshotResponseMessage {
    /// Whether the snapshot was accepted/installed.
    pub ok: bool,
}

/// Client request from a harness (`reply_to == 0`) or a forwarder.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientRequestMessage {
    /// Where the response must be routed (`LOCAL_CLIENT` = local).
    pub reply_to: NodeId,
    /// Client request ID.
    pub id: RequestId,
    /// Client request payload.
    pub request: Request,
}

/// Routes a client response toward `reply_to`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientResponseMessage {
    /// Node the response is routed toward.
    pub reply_to: NodeId,
    /// Client request ID.
    pub id: RequestId,
    /// Completed outcome.
    pub response: Response,
}

/// One protocol message variant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// Campaign arm.
    Campaign(CampaignMessage),
    /// Campaign-response arm.
    CampaignResponse(CampaignResponseMessage),
    /// Heartbeat arm.
    Heartbeat(HeartbeatMessage),
    /// Heartbeat-response arm.
    HeartbeatResponse(HeartbeatResponseMessage),
    /// Append-entries arm.
    Append(AppendMessage),
    /// Append-response arm.
    AppendResponse(AppendResponseMessage),
    /// Read-index arm.
    Read(ReadMessage),
    /// Read-response arm.
    ReadResponse(ReadResponseMessage),
    /// Snapshot-install arm.
    Snapshot(SnapshotMessage),
    /// Snapshot-response arm.
    SnapshotResponse(SnapshotResponseMessage),
    /// Client-request arm.
    ClientRequest(ClientRequestMessage),
    /// Client-response arm.
    ClientResponse(ClientResponseMessage),
}

impl Message {
    /// Return the message variant name for logs/debugging.
    pub fn name(&self) -> &'static str {
        match self {
            Message::Campaign(_) => "campaign",
            Message::CampaignResponse(_) => "campaign_response",
            Message::Heartbeat(_) => "heartbeat",
            Message::HeartbeatResponse(_) => "heartbeat_response",
            Message::Append(_) => "append",
            Message::AppendResponse(_) => "append_response",
            Message::Read(_) => "read",
            Message::ReadResponse(_) => "read_response",
            Message::Snapshot(_) => "snapshot",
            Message::SnapshotResponse(_) => "snapshot_response",
            Message::ClientRequest(_) => "client_request",
            Message::ClientResponse(_) => "client_response",
        }
    }
}

#[cfg(test)]
mod tests {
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
}
