package raft

// 对应 Zig: src/raft/raft_message.zig

// Envelope routes a message between nodes.
type Envelope struct {
	// From is the sending node ID.
	From NodeID
	// To is the destination node ID.
	To NodeID
	// Term is the sender's term at send time.
	Term Term
	// Message is the payload.
	Message Message
}

// RequestKind identifies the active Request arm.
type RequestKind uint8

const (
	// RequestRead is a read-only command, leader-only, never replicated.
	RequestRead RequestKind = iota
	// RequestWrite is a write command, replicated then applied everywhere.
	RequestWrite
	// RequestStatus asks the leader for a status snapshot.
	RequestStatus
)

// Request is a client request.
type Request struct {
	// Kind selects which arm is active.
	Kind RequestKind
	// Command is the read/write payload (ignored for status).
	Command []byte
}

// Clone returns a deep copy of the request.
func (r *Request) Clone() Request {
	return Request{Kind: r.Kind, Command: cloneBytes(r.Command)}
}

// Status is the leader status snapshot served for a status request.
type Status struct {
	// Leader is the serving leader's ID.
	Leader NodeID
	// Term is the leader's current term.
	Term Term
	// CommitIndex is the leader's commit index.
	CommitIndex Index
	// AppliedIndex is the leader's applied index.
	AppliedIndex Index
}

// ClientError is a client-visible failure.
type ClientError uint8

const (
	// ClientErrorAbort means leadership/term changed mid-flight; the client
	// must retry.
	ClientErrorAbort ClientError = iota
	// ClientErrorNotLeader means the request hit a non-leader with no known
	// leader to forward to.
	ClientErrorNotLeader
)

// ResponseKind identifies the active Response arm.
type ResponseKind uint8

const (
	// ResponseRead carries a read result.
	ResponseRead ResponseKind = iota
	// ResponseWrite carries an apply result.
	ResponseWrite
	// ResponseStatus carries a leader status snapshot.
	ResponseStatus
	// ResponseErr carries a ClientError.
	ResponseErr
)

// Response is a client response.
type Response struct {
	// Kind selects which arm is active.
	Kind ResponseKind
	// Data is the owned read or write result bytes.
	Data []byte
	// Status is the status payload (ResponseStatus).
	Status Status
	// Err is the error payload (ResponseErr).
	Err ClientError
}

// Clone returns a deep copy of the response.
func (r *Response) Clone() Response {
	out := Response{Kind: r.Kind, Status: r.Status, Err: r.Err}
	if r.Data != nil {
		out.Data = cloneBytes(r.Data)
	}
	return out
}

// ClientResponse is one completed client request routed back to reply_to.
type ClientResponse struct {
	// ID is the client request ID.
	ID RequestID
	// Response is the completed outcome.
	Response Response
}

// CampaignMessage solicits votes; granted only if the candidate's log is at
// least as up-to-date as the voter's.
type CampaignMessage struct {
	// LastIndex is the candidate's last log index.
	LastIndex Index
	// LastTerm is the candidate's last log term.
	LastTerm Term
}

// CampaignResponseMessage is a vote grant or denial.
type CampaignResponseMessage struct {
	// Vote reports whether the vote was granted.
	Vote bool
}

// HeartbeatMessage is a leader heartbeat: liveness, commit advancement, and
// read quorum. LastIndex implies the leader's term.
type HeartbeatMessage struct {
	// LastIndex is the leader's last log index.
	LastIndex Index
	// CommitIndex is the leader's commit index.
	CommitIndex Index
	// ReadSeq is the leader's current read-index sequence.
	ReadSeq ReadSequence
}

// HeartbeatResponseMessage is a follower heartbeat reply; nonzero MatchIndex
// proves log match.
type HeartbeatResponseMessage struct {
	// MatchIndex is LastIndex when the follower's log matches, else 0.
	MatchIndex Index
	// ReadSeq echoes the heartbeat's read sequence.
	ReadSeq ReadSequence
}

// AppendMessage carries log replication after BaseIndex/BaseTerm (empty
// Entries = probe).
type AppendMessage struct {
	// BaseIndex is the log index preceding Entries.
	BaseIndex Index
	// BaseTerm is the term of BaseIndex.
	BaseTerm Term
	// Entries are the replicated entries.
	Entries []Entry
}

// AppendResponseMessage is an append outcome: nonzero MatchIndex accepts,
// nonzero RejectIndex asks the leader to retry earlier.
type AppendResponseMessage struct {
	// MatchIndex is the follower's last matching log index, or 0.
	MatchIndex Index
	// RejectIndex is the suggested retry index, or 0.
	RejectIndex Index
}

// ReadMessage is a read-index probe for linearizable reads.
type ReadMessage struct {
	// Seq is the read-index sequence being confirmed.
	Seq ReadSequence
}

// ReadResponseMessage is a read-index confirmation.
type ReadResponseMessage struct {
	// Seq echoes the confirmed read-index sequence.
	Seq ReadSequence
}

// SnapshotMessage installs a snapshot for followers missing the compacted
// prefix. Voters and VotersIndex carry the membership as of LastIndex.
type SnapshotMessage struct {
	// LastIndex is the snapshot's last included index.
	LastIndex Index
	// LastTerm is the snapshot's last included term.
	LastTerm Term
	// Data is the owned opaque state bytes.
	Data []byte
	// Voters is the owned voter list (addrs owned).
	Voters []Voter
	// VotersIndex is the log index that produced Voters (0 = initial).
	VotersIndex Index
}

// SnapshotResponseMessage is a snapshot install outcome.
type SnapshotResponseMessage struct {
	// OK reports whether the snapshot was accepted/installed.
	OK bool
}

// ClientRequestMessage is a client request from a harness (ReplyTo 0) or a
// forwarder.
type ClientRequestMessage struct {
	// ReplyTo is where the response must be routed (LocalClient = local).
	ReplyTo NodeID
	// ID is the client request ID.
	ID RequestID
	// Request is the client request payload.
	Request Request
}

// ClientResponseMessage routes a client response toward ReplyTo.
type ClientResponseMessage struct {
	// ReplyTo is the node the response is routed toward.
	ReplyTo NodeID
	// ID is the client request ID.
	ID RequestID
	// Response is the completed outcome.
	Response Response
}

// Message is one protocol message variant. Exactly one pointer field is
// non-nil; the field name identifies the active arm.
type Message struct {
	// Campaign is the campaign arm.
	Campaign *CampaignMessage
	// CampaignResponse is the campaign-response arm.
	CampaignResponse *CampaignResponseMessage
	// Heartbeat is the heartbeat arm.
	Heartbeat *HeartbeatMessage
	// HeartbeatResponse is the heartbeat-response arm.
	HeartbeatResponse *HeartbeatResponseMessage
	// Append is the append-entries arm.
	Append *AppendMessage
	// AppendResponse is the append-response arm.
	AppendResponse *AppendResponseMessage
	// Read is the read-index arm.
	Read *ReadMessage
	// ReadResponse is the read-response arm.
	ReadResponse *ReadResponseMessage
	// Snapshot is the snapshot-install arm.
	Snapshot *SnapshotMessage
	// SnapshotResponse is the snapshot-response arm.
	SnapshotResponse *SnapshotResponseMessage
	// ClientRequest is the client-request arm.
	ClientRequest *ClientRequestMessage
	// ClientResponse is the client-response arm.
	ClientResponse *ClientResponseMessage
}

// Name returns the message variant name for logs/debugging.
func (m Message) Name() string {
	switch {
	case m.Campaign != nil:
		return "campaign"
	case m.CampaignResponse != nil:
		return "campaign_response"
	case m.Heartbeat != nil:
		return "heartbeat"
	case m.HeartbeatResponse != nil:
		return "heartbeat_response"
	case m.Append != nil:
		return "append"
	case m.AppendResponse != nil:
		return "append_response"
	case m.Read != nil:
		return "read"
	case m.ReadResponse != nil:
		return "read_response"
	case m.Snapshot != nil:
		return "snapshot"
	case m.SnapshotResponse != nil:
		return "snapshot_response"
	case m.ClientRequest != nil:
		return "client_request"
	case m.ClientResponse != nil:
		return "client_response"
	default:
		return ""
	}
}
