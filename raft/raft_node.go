package raft

// 对应 Zig: src/raft/raft_node.zig

import (
	"errors"
	"fmt"
	"os"
	"sort"

	"github.com/summer-boythink/furnacedb/kv"
)

// Node errors returned by OpenNode and the client/membership entrypoints.
var (
	// ErrInvalidConfig reports an incoherent timing or size configuration.
	ErrInvalidConfig = errors.New("raft: invalid config")
	// ErrNotLeader reports a leader-only operation attempted on a non-leader.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrRequestInFlight reports a retry while the original is in flight.
	ErrRequestInFlight = errors.New("raft: request in flight")
	// ErrRequestIDReused reports a RequestID previously used for a read/status
	// being reused for a write proposal.
	ErrRequestIDReused = errors.New("raft: request id reused")
	// ErrAborted reports a client-visible abort replay from the dedup cache.
	ErrAborted = errors.New("raft: aborted")
	// ErrCommandTooLarge reports a command over MaxCommandBytes.
	ErrCommandTooLarge = errors.New("raft: command too large")
	// ErrReservedCommand reports a command starting with ReservedCmdByte.
	ErrReservedCommand = errors.New("raft: reserved command")
	// ErrTooManyPendingRequests reports a full dedup cache with all entries
	// in flight, so nothing can be evicted.
	ErrTooManyPendingRequests = errors.New("raft: too many pending requests")
	// ErrInvalidNode reports a malformed membership node/address.
	ErrInvalidNode = errors.New("raft: invalid node")
	// ErrAlreadyVoter reports adding a node that is already a voter.
	ErrAlreadyVoter = errors.New("raft: already voter")
	// ErrNotVoter reports removing a node that is not a voter.
	ErrNotVoter = errors.New("raft: not voter")
	// ErrLastVoter reports removing the only remaining voter.
	ErrLastVoter = errors.New("raft: last voter")
	// ErrConfChangeInFlight reports a second conf change proposed while a
	// previous one is still unapplied.
	ErrConfChangeInFlight = errors.New("raft: conf change in flight")
)

// Config holds Node timing and size knobs.
//
// All timeouts are wall-clock milliseconds (not ticks): the node compares
// them against the nowMs passed to every Tick call. The simulator passes a
// logical clock (deterministic); the TCP driver passes wall time. Production
// must pump at least every TickMs or timeouts effectively stretch by the pump
// gap.
type Config struct {
	// ElectionTimeoutMinMs is the shortest election timeout in ms.
	ElectionTimeoutMinMs uint32
	// ElectionTimeoutMaxMs is the exclusive upper bound on the election
	// timeout in ms (must be > ElectionTimeoutMinMs).
	ElectionTimeoutMaxMs uint32
	// HeartbeatIntervalMs is the leader heartbeat interval in ms.
	HeartbeatIntervalMs uint32
	// TickMs is the logical step per simulator tick and the maximum
	// production pump interval.
	TickMs uint32
	// MaxAppendEntries caps entries per Append message.
	MaxAppendEntries int
	// SnapshotThreshold triggers an auto-snapshot once entries beyond the
	// snapshot reach this (0 disables).
	SnapshotThreshold int
	// SnapshotRetryMs is the resend cadence for an unacknowledged snapshot.
	// Must be positive.
	SnapshotRetryMs uint32
	// DedupCapacity is the client-request dedup cache size (FIFO). Must be
	// positive and comfortably larger than concurrent in-flight requests.
	DedupCapacity int
	// ClientTimeoutMs is how long a TCP client handler waits for a response
	// before answering abort. Must be positive.
	ClientTimeoutMs uint32
	// MaxCommandBytes is the largest single client command admitted.
	MaxCommandBytes int
	// MaxAppendBytes is the byte budget per Append message on top of the
	// count cap. Must be >= MaxCommandBytes.
	MaxAppendBytes int
	// SendQueueItems is the per-peer send-queue depth (envelopes).
	SendQueueItems int
	// SendQueueBytes is the per-peer send-queue byte cap.
	SendQueueBytes int
}

// NodeConfig is an alias for Config.
type NodeConfig = Config

// DefaultConfig returns the production/WAN-sane default configuration,
// matching the Zig Config field defaults.
func DefaultConfig() Config {
	return Config{
		ElectionTimeoutMinMs: 150,
		ElectionTimeoutMaxMs: 300,
		HeartbeatIntervalMs:  30,
		TickMs:               10,
		MaxAppendEntries:     100,
		SnapshotThreshold:    1024,
		SnapshotRetryMs:      30000,
		DedupCapacity:        4096,
		ClientTimeoutMs:      10000,
		MaxCommandBytes:      8 << 20,
		MaxAppendBytes:       32 << 20,
		SendQueueItems:       1024,
		SendQueueBytes:       64 << 20,
	}
}

// TestConfig returns the loopback-fast timing configuration used by the
// deterministic cluster tests (snapshots disabled, short retry window).
func TestConfig() Config {
	cfg := DefaultConfig()
	cfg.ElectionTimeoutMinMs = 40
	cfg.ElectionTimeoutMaxMs = 80
	cfg.HeartbeatIntervalMs = 10
	cfg.MaxAppendEntries = 100
	cfg.SnapshotThreshold = 0
	cfg.SnapshotRetryMs = 200
	return cfg
}

// RoleTag identifies a node's current role.
type RoleTag uint8

const (
	// RoleFollower is a follower role.
	RoleFollower RoleTag = iota
	// RoleCandidate is a candidate role.
	RoleCandidate
	// RoleLeader is a leader role.
	RoleLeader
)

// RaftMetrics holds cumulative per-node Raft counters (best-effort
// observability). It survives role changes and resets on restart (only
// durable state is term/vote/log/commit/snapshot).
type RaftMetrics struct {
	// ElectionsStarted counts elections started.
	ElectionsStarted uint64
	// ElectionsWon counts elections won.
	ElectionsWon uint64
	// HeartbeatsSent counts heartbeat envelopes sent (per peer).
	HeartbeatsSent uint64
	// AppendsSent counts append envelopes sent.
	AppendsSent uint64
	// SnapshotsSent counts snapshot envelopes sent.
	SnapshotsSent uint64
	// SnapshotsInstalled counts snapshots installed.
	SnapshotsInstalled uint64
	// EntriesApplied counts entries advanced through apply.
	EntriesApplied uint64
	// ReadsServed counts reads answered via ReadIndex.
	ReadsServed uint64
	// ClientAborts counts client-visible aborts emitted by pending work.
	ClientAborts uint64
	// RequestsDeduped counts duplicate requests observed by the dedup layer.
	RequestsDeduped uint64
}

// AddInto accumulates m into acc.
func (m RaftMetrics) AddInto(acc *RaftMetrics) {
	acc.ElectionsStarted += m.ElectionsStarted
	acc.ElectionsWon += m.ElectionsWon
	acc.HeartbeatsSent += m.HeartbeatsSent
	acc.AppendsSent += m.AppendsSent
	acc.SnapshotsSent += m.SnapshotsSent
	acc.SnapshotsInstalled += m.SnapshotsInstalled
	acc.EntriesApplied += m.EntriesApplied
	acc.ReadsServed += m.ReadsServed
	acc.ClientAborts += m.ClientAborts
	acc.RequestsDeduped += m.RequestsDeduped
}

type followerState struct {
	leader             NodeID // 0 = unknown
	electionDeadlineMs int64
	forwarded          map[RequestID]int64
}

type candidateState struct {
	votes              map[NodeID]struct{}
	electionDeadlineMs int64
}

type peerProgress struct {
	matchIndex Index
	nextIndex  Index
	readAck    ReadSequence
}

type pendingWrite struct {
	replyTo NodeID
	id      RequestID
}

type pendingRead struct {
	seq     ReadSequence
	replyTo NodeID
	id      RequestID
	command []byte
}

type snapshotInflight struct {
	lastIndex Index
	sentMs    int64
}

type leaderState struct {
	progress         map[NodeID]*peerProgress
	pendingWrites    map[Index]pendingWrite
	pendingReads     []pendingRead
	snapshotInflight map[NodeID]snapshotInflight
	readSeq          ReadSequence
	lastHeartbeatMs  int64
}

type roleState struct {
	tag       RoleTag
	follower  *followerState
	candidate *candidateState
	leader    *leaderState
}

type dedupSlot struct {
	done     bool
	response Response
}

// dedupCache is a bounded FIFO cache of client-request outcomes. In-flight
// duplicate retries are dropped (the original completion answers the
// requester); completed ones are replayed byte-identically to retries.
// Eviction skips in-flight entries.
type dedupCache struct {
	m        map[RequestID]*dedupSlot
	order    []RequestID
	capacity int
}

type dedupOutcomeKind uint8

const (
	dedupFresh dedupOutcomeKind = iota
	dedupInFlight
	dedupDone
)

type dedupOutcome struct {
	kind     dedupOutcomeKind
	response Response
}

// Node is the Raft node state machine. It is transport-agnostic and
// single-threaded: messages flow through Inbox/Outbox slices drained by the
// harness, and every Tick advances wall/logical time by the supplied nowMs.
type Node struct {
	// ID is this node's ID.
	ID NodeID
	// Peers is the sorted list of other voters, excluding self; rebuilt from
	// VoterAddrs on conf apply.
	Peers []NodeID
	// VoterAddrs maps every voter (including self while a voter) to its dial
	// address. Single source of truth for membership.
	VoterAddrs map[NodeID][]byte
	// VotersIndex is the log index that produced the current voter set
	// (0 = initial/static).
	VotersIndex Index
	// Config is the node configuration.
	Config Config
	// Term is the current term.
	Term Term
	// VotedFor is the node voted for in Term, or nil if none.
	VotedFor *NodeID
	// Log is the in-memory replicated log.
	Log RaftLog
	// CommitIndex is the recover-time commit index snapshot (the active
	// commit index lives on Log.CommitIndex, matching the Zig Node fields).
	CommitIndex Index
	// AppliedIndex is the highest applied log index.
	AppliedIndex Index
	// NowMs is the current time in ms, set by Tick before any work.
	NowMs int64
	// Inbox holds remote envelopes delivered via Receive, awaiting Tick.
	Inbox []Envelope
	// Outbox holds envelopes produced by the node awaiting transport drain.
	Outbox []Envelope
	// Responses holds completed client responses awaiting harness drain.
	Responses []ClientResponse
	// SM is the state machine applied through Raft.
	SM StateMachine
	// Store is the borrowed persistence handle.
	Store kv.KvStore
	// Metrics holds cumulative per-node Raft counters.
	Metrics RaftMetrics

	dedup dedupCache
	rng   uint64
	role  roleState
}

// OpenNode opens a node, recovering durable state (term/vote/log/commit/
// snapshot). peers must exclude id. nowMs seeds the initial election deadline.
// The backend and state machine stay owned by the caller.
func OpenNode(id NodeID, peers []NodeID, config Config, sm StateMachine, store kv.KvStore, seed uint64, nowMs int64) (*Node, error) {
	for _, p := range peers {
		if p == id {
			panic("raft: peers must exclude self")
		}
	}
	// Operator-facing validation is loud (not assert): a bad timing or size
	// config must fail at startup, never stall at runtime.
	if config.ElectionTimeoutMaxMs <= config.ElectionTimeoutMinMs {
		return nil, ErrInvalidConfig
	}
	if uint64(config.ElectionTimeoutMinMs) < 3*uint64(config.HeartbeatIntervalMs) {
		return nil, ErrInvalidConfig
	}
	if config.MaxAppendBytes < config.MaxCommandBytes {
		return nil, ErrInvalidConfig
	}
	if config.SnapshotRetryMs == 0 {
		return nil, ErrInvalidConfig
	}
	if config.DedupCapacity == 0 {
		return nil, ErrInvalidConfig
	}
	if config.ClientTimeoutMs == 0 {
		return nil, ErrInvalidConfig
	}

	// Membership sources, in precedence order:
	// 1. persisted voters (a restart after conf changes resumes the CURRENT
	//    set);
	// 2. static open args (fresh cluster).
	voterAddrs := make(map[NodeID][]byte)
	var initVotersIndex Index
	vs, err := LoadVoters(store)
	if err != nil {
		return nil, err
	}
	if vs != nil {
		initVotersIndex = vs.VotersIndex
		for _, v := range vs.Voters {
			// Duplicate ids in hostile data: first wins.
			if _, exists := voterAddrs[v.ID]; !exists {
				voterAddrs[v.ID] = cloneBytes(v.Addr)
			}
		}
	} else {
		voterAddrs[id] = cloneBytes(nil)
		for _, p := range peers {
			if _, exists := voterAddrs[p]; !exists {
				voterAddrs[p] = cloneBytes(nil)
			}
		}
	}

	rng := seed
	if rng == 0 {
		rng = 0x9E3779B97F4A7C15
	}
	self := &Node{
		ID:          id,
		VoterAddrs:  voterAddrs,
		VotersIndex: initVotersIndex,
		Config:      config,
		NowMs:       nowMs,
		SM:          sm,
		Store:       store,
		rng:         rng,
		dedup: dedupCache{
			m:        make(map[RequestID]*dedupSlot),
			capacity: config.DedupCapacity,
		},
	}
	self.rebuildPeers()

	// Recover durable state.
	hs, err := LoadHardState(store)
	if err != nil {
		return nil, err
	}
	self.Term = hs.Term
	self.VotedFor = hs.VotedFor
	snap, err := LoadSnapshot(store)
	if err != nil {
		return nil, err
	}
	if snap != nil {
		self.Log.BaseIndex = snap.LastIndex
		self.Log.BaseTerm = snap.LastTerm
	}
	loaded, err := LoadLogEntries(store, self.Log.BaseIndex+1)
	if err != nil {
		return nil, err
	}
	self.Log.Entries = append(self.Log.Entries, loaded...)
	commit, err := LoadCommit(store)
	if err != nil {
		return nil, err
	}
	last := self.Log.LastIndex()
	if commit.Index > maxIndex(last, self.Log.BaseIndex) {
		panic("raft: persisted commit beyond log end")
	}
	recoveredCommit := minIndex(commit.Index, last)
	if recoveredCommit < self.Log.BaseIndex {
		recoveredCommit = self.Log.BaseIndex
	}
	self.CommitIndex = recoveredCommit
	// The live node reads/writes Log.CommitIndex everywhere (status, apply
	// loop, Splice committed guard); keep the recover-time field in sync.
	self.Log.CommitIndex = recoveredCommit
	smApplied := sm.GetAppliedIndex()
	self.AppliedIndex = maxIndex(smApplied, self.Log.BaseIndex)
	self.role = roleState{
		tag: RoleFollower,
		follower: &followerState{
			leader:             0,
			electionDeadlineMs: 0,
			forwarded:          make(map[RequestID]int64),
		},
	}
	self.resetElectionTimer()
	// Replay committed-but-unapplied entries now that Log.CommitIndex is
	// restored, so reads never observe a gap before the next tick/election.
	if err := self.applyCommitted(); err != nil {
		return nil, err
	}
	return self, nil
}

// Close releases the node's internal references. The store and state machine
// remain owned by the caller (GC handles the rest in Go).
func (n *Node) Close() {
	n.Inbox = nil
	n.Outbox = nil
	n.Responses = nil
	n.dedup = dedupCache{}
	n.role = roleState{}
}

// Voters returns the current voter set including self, sorted by ID, as a
// fully owned deep copy.
func (n *Node) Voters() []Voter {
	out := make([]Voter, 0, len(n.VoterAddrs))
	for id, addr := range n.VoterAddrs {
		out = append(out, Voter{ID: id, Addr: cloneBytes(addr)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// IsVoter reports whether this node is currently a voter. Derived from the
// membership table (single source of truth): false only after this node's own
// removal was committed and applied.
func (n *Node) IsVoter() bool {
	_, ok := n.VoterAddrs[n.ID]
	return ok
}

// rebuildPeers rebuilds Peers (sorted, excludes self) from the membership
// table. It is the only writer of Peers after open.
func (n *Node) rebuildPeers() {
	list := make([]NodeID, 0, len(n.VoterAddrs))
	for id := range n.VoterAddrs {
		if id == n.ID {
			continue
		}
		list = append(list, id)
	}
	sort.Slice(list, func(i, j int) bool { return list[i] < list[j] })
	n.Peers = list
}

// RoleTag returns the node's current role.
func (n *Node) RoleTag() RoleTag {
	return n.role.tag
}

// IsLeader reports whether the node currently leads.
func (n *Node) IsLeader() bool {
	return n.role.tag == RoleLeader
}

// LeaderID returns the known leader id, or LocalClient (0) when unknown.
func (n *Node) LeaderID() NodeID {
	switch n.role.tag {
	case RoleFollower:
		return n.role.follower.leader
	case RoleLeader:
		return n.ID
	default:
		return 0
	}
}

// ClusterSize returns the voter count of this node's current config. Self
// counts only while it is actually a voter.
func (n *Node) ClusterSize() int {
	size := len(n.Peers)
	if n.IsVoter() {
		size++
	}
	return size
}

func (n *Node) majority() int {
	return n.ClusterSize()/2 + 1
}

func (n *Node) randBelow(bound uint32) uint32 {
	if bound == 0 {
		panic("raft: randBelow(0)")
	}
	x := n.rng
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	n.rng = x
	v := x * 2685821657736338717
	return uint32(v % uint64(bound))
}

func (n *Node) drawElectionTimeout() uint32 {
	span := n.Config.ElectionTimeoutMaxMs - n.Config.ElectionTimeoutMinMs
	return n.Config.ElectionTimeoutMinMs + n.randBelow(span)
}

func (n *Node) resetElectionTimer() {
	switch n.role.tag {
	case RoleFollower:
		n.role.follower.electionDeadlineMs = n.NowMs + int64(n.drawElectionTimeout())
	case RoleCandidate:
		n.role.candidate.electionDeadlineMs = n.NowMs + int64(n.drawElectionTimeout())
	case RoleLeader:
	}
}

func (n *Node) send(to NodeID, msg Message) {
	n.Outbox = append(n.Outbox, Envelope{
		From:    n.ID,
		To:      to,
		Term:    n.Term,
		Message: msg,
	})
}

// TakeOutbox moves the outbox out for transport; the node starts a fresh one.
func (n *Node) TakeOutbox() []Envelope {
	out := n.Outbox
	n.Outbox = nil
	return out
}

// TakeResponses moves completed client responses out for the harness.
func (n *Node) TakeResponses() []ClientResponse {
	out := n.Responses
	n.Responses = nil
	return out
}

// Receive delivers one remote envelope into the inbox (transport moves
// ownership).
func (n *Node) Receive(env Envelope) {
	n.Inbox = append(n.Inbox, env)
}

func (n *Node) respond(replyTo NodeID, id RequestID, response Response) {
	if replyTo == LocalClient || replyTo == n.ID {
		n.Responses = append(n.Responses, ClientResponse{ID: id, Response: response})
	} else {
		n.send(replyTo, Message{ClientResponse: &ClientResponseMessage{
			ReplyTo:  replyTo,
			ID:       id,
			Response: response,
		}})
	}
}

func (n *Node) dupeVoters(src []Voter) []Voter {
	out := make([]Voter, len(src))
	for i := range src {
		out[i] = Voter{ID: src[i].ID, Addr: cloneBytes(src[i].Addr)}
	}
	return out
}

// dedupBegin classifies an incoming client request id.
//
//   - dedupFresh: no entry existed; an in-flight marker is inserted and the
//     caller MUST resolve it (dedupFinish on completion, dedupCancel on
//     synchronous refusal).
//   - dedupInFlight: someone is already executing it; the caller drops the
//     duplicate.
//   - dedupDone: the cached outcome (owned by caller) — replay it.
func (n *Node) dedupBegin(id RequestID) (dedupOutcome, error) {
	if slot, ok := n.dedup.m[id]; ok {
		n.Metrics.RequestsDeduped++
		if !slot.done {
			return dedupOutcome{kind: dedupInFlight}, nil
		}
		return dedupOutcome{kind: dedupDone, response: slot.response.Clone()}, nil
	}
	if len(n.dedup.m) >= n.dedup.capacity {
		evicted := false
		for i := 0; i < len(n.dedup.order); i++ {
			victim := n.dedup.order[i]
			slot, ok := n.dedup.m[victim]
			if !ok {
				continue
			}
			if !slot.done {
				continue // never evict a live request
			}
			delete(n.dedup.m, victim)
			copy(n.dedup.order[i:], n.dedup.order[i+1:])
			n.dedup.order = n.dedup.order[:len(n.dedup.order)-1]
			evicted = true
			break
		}
		// All slots in flight: more concurrent distinct requests than the
		// operator sized for. Loud, never silently double-apply.
		if !evicted {
			return dedupOutcome{}, ErrTooManyPendingRequests
		}
	}
	if n.dedup.m == nil {
		n.dedup.m = make(map[RequestID]*dedupSlot)
	}
	n.dedup.m[id] = &dedupSlot{}
	n.dedup.order = append(n.dedup.order, id)
	return dedupOutcome{kind: dedupFresh}, nil
}

// dedupFinish resolves an in-flight id with its final outcome (takes
// ownership). The entry must exist.
func (n *Node) dedupFinish(id RequestID, response Response) {
	slot, ok := n.dedup.m[id]
	if !ok {
		panic("raft: dedupFinish for unknown request id")
	}
	slot.done = true
	slot.response = response
}

// dedupCancel drops an in-flight marker after a synchronous refusal.
func (n *Node) dedupCancel(id RequestID) {
	delete(n.dedup.m, id)
	for i, oid := range n.dedup.order {
		if oid == id {
			copy(n.dedup.order[i:], n.dedup.order[i+1:])
			n.dedup.order = n.dedup.order[:len(n.dedup.order)-1]
			break
		}
	}
}

// completeClient completes one client request: caches the outcome for
// retries, then answers this caller. Aborts are never cached: an abort means
// that attempt died (term change, self-removal) and a retry must be free to
// execute again.
func (n *Node) completeClient(replyTo NodeID, id RequestID, response Response) {
	if _, ok := n.dedup.m[id]; ok {
		if response.Kind == ResponseErr {
			n.dedupCancel(id)
		} else {
			n.dedupFinish(id, response.Clone())
		}
	}
	n.respond(replyTo, id, response)
}

// Tick advances one deterministic step: drain the inbox, then run role
// timers. nowMs is monotonic per caller (simulator logical clock or TCP wall
// clock).
func (n *Node) Tick(nowMs int64) error {
	n.NowMs = nowMs
	for len(n.Inbox) > 0 {
		env := n.Inbox[0]
		copy(n.Inbox, n.Inbox[1:])
		n.Inbox[len(n.Inbox)-1] = Envelope{}
		n.Inbox = n.Inbox[:len(n.Inbox)-1]
		if len(n.Inbox) == 0 {
			n.Inbox = nil
		}
		if err := n.onMessage(&env); err != nil {
			return err
		}
	}
	switch n.role.tag {
	case RoleFollower:
		f := n.role.follower
		if nowMs >= f.electionDeadlineMs {
			if !n.IsVoter() {
				// Removed nodes never campaign.
				n.resetElectionTimer()
			} else {
				return n.startElection()
			}
		}
	case RoleCandidate:
		c := n.role.candidate
		if nowMs >= c.electionDeadlineMs {
			if !n.IsVoter() {
				// Removed mid-candidacy: campaigns would only bump terms.
				n.stepDownSameTerm()
			} else {
				return n.startElection()
			}
		}
	case RoleLeader:
		l := n.role.leader
		if nowMs-l.lastHeartbeatMs >= int64(n.Config.HeartbeatIntervalMs) {
			l.lastHeartbeatMs = nowMs
			n.broadcastHeartbeat()
		}
	}
	return nil
}

func (n *Node) onMessage(env *Envelope) error {
	// Client traffic is an application-level relay, not a Raft term claim: a
	// forwarder's stale term must never silently drop it, and a higher term
	// on a relay must not depose the receiver.
	msg := env.Message
	isClient := msg.ClientRequest != nil || msg.ClientResponse != nil
	if !isClient {
		if env.Term < n.Term {
			return nil // stale: drop
		}
		if env.Term > n.Term {
			if err := n.stepDown(env.Term); err != nil {
				return err
			}
		}
	}
	switch n.role.tag {
	case RoleFollower:
		return n.onFollowerMessage(env)
	case RoleCandidate:
		return n.onCandidateMessage(env)
	case RoleLeader:
		return n.onLeaderMessage(env)
	default:
		return nil
	}
}

// stepDown steps down to a leaderless follower in a newer term, aborting
// everything tied to the old term (pending writes/reads, forwarded requests).
func (n *Node) stepDown(term Term) error {
	if term < n.Term {
		panic("raft: stepDown to a lower term")
	}
	n.Term = term
	n.VotedFor = nil
	if err := SaveHardState(n.Store, term, nil); err != nil {
		return err
	}
	n.abortPending()
	n.deinitRole()
	n.role = roleState{
		tag: RoleFollower,
		follower: &followerState{
			leader:             0,
			electionDeadlineMs: 0,
			forwarded:          make(map[RequestID]int64),
		},
	}
	n.resetElectionTimer()
	return nil
}

// stepDownSameTerm steps down within the same term on a competing
// leader/candidate claim. Term and vote are preserved.
func (n *Node) stepDownSameTerm() {
	n.abortPending()
	n.deinitRole()
	n.role = roleState{
		tag: RoleFollower,
		follower: &followerState{
			leader:             0,
			electionDeadlineMs: 0,
			forwarded:          make(map[RequestID]int64),
		},
	}
	n.resetElectionTimer()
}

func (n *Node) deinitRole() {
	n.role = roleState{}
}

// abortPending aborts everything tied to the current role/term with
// client-visible aborts.
func (n *Node) abortPending() {
	switch n.role.tag {
	case RoleFollower:
		f := n.role.follower
		ids := make([]RequestID, 0, len(f.forwarded))
		for id := range f.forwarded {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			n.completeClient(LocalClient, id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
			n.Metrics.ClientAborts++
		}
		clear(f.forwarded)
	case RoleCandidate:
	case RoleLeader:
		l := n.role.leader
		indices := make([]Index, 0, len(l.pendingWrites))
		for idx := range l.pendingWrites {
			indices = append(indices, idx)
		}
		sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
		for _, idx := range indices {
			pw := l.pendingWrites[idx]
			n.completeClient(pw.replyTo, pw.id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
			n.Metrics.ClientAborts++
		}
		clear(l.pendingWrites)
		for i := range l.pendingReads {
			r := l.pendingReads[i]
			n.completeClient(r.replyTo, r.id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
			n.Metrics.ClientAborts++
		}
		l.pendingReads = nil
		clear(l.snapshotInflight)
	}
}

// startElection campaigns for leadership: bump term, vote self, solicit peer
// votes.
func (n *Node) startElection() error {
	n.abortPending()
	n.Metrics.ElectionsStarted++
	n.Term++
	voted := n.ID
	n.VotedFor = &voted
	if err := SaveHardState(n.Store, n.Term, n.VotedFor); err != nil {
		return err
	}
	n.deinitRole()
	n.role = roleState{
		tag: RoleCandidate,
		candidate: &candidateState{
			votes:              map[NodeID]struct{}{n.ID: {}},
			electionDeadlineMs: 0,
		},
	}
	n.resetElectionTimer()
	for _, p := range n.Peers {
		n.send(p, Message{Campaign: &CampaignMessage{
			LastIndex: n.Log.LastIndex(),
			LastTerm:  n.Log.LastTerm(),
		}})
	}
	return n.checkElectionWon()
}

func (n *Node) checkElectionWon() error {
	if n.role.tag != RoleCandidate {
		return nil
	}
	votes := len(n.role.candidate.votes)
	// A removed candidate must never win on stale votes.
	if !n.IsVoter() {
		return nil
	}
	if votes >= n.majority() {
		return n.becomeLeader()
	}
	return nil
}

func (n *Node) becomeLeader() error {
	if n.role.tag != RoleCandidate {
		panic("raft: becomeLeader while not candidate")
	}
	n.Metrics.ElectionsWon++
	progMap := make(map[NodeID]*peerProgress, len(n.Peers))
	for _, p := range n.Peers {
		progMap[p] = &peerProgress{
			matchIndex: 0,
			nextIndex:  n.Log.LastIndex() + 1,
			readAck:    0,
		}
	}
	n.deinitRole()
	n.role = roleState{
		tag: RoleLeader,
		leader: &leaderState{
			progress:         progMap,
			pendingWrites:    make(map[Index]pendingWrite),
			pendingReads:     nil,
			snapshotInflight: make(map[NodeID]snapshotInflight),
			readSeq:          0,
			lastHeartbeatMs:  0,
		},
	}
	// Commit a noop in the new term (§5.4.2) and announce immediately.
	if _, err := n.appendAndReplicate(nil); err != nil {
		return err
	}
	if err := n.advanceCommit(); err != nil {
		return err
	}
	n.broadcastHeartbeat()
	// Just announced: next heartbeat due a full interval from now.
	n.role.leader.lastHeartbeatMs = n.NowMs
	return nil
}

// appendAndReplicate appends one entry at the current term, persists it, and
// eagerly pushes it to every peer. A nil command is the noop marker; a
// non-nil (even empty) slice is a client command.
//
// Admission control (the single choke point for all client writes): oversized
// or reserved-prefix commands are rejected loudly before anything is appended
// or persisted.
func (n *Node) appendAndReplicate(command []byte) (Index, error) {
	if n.role.tag != RoleLeader {
		panic("raft: appendAndReplicate while not leader")
	}
	if command != nil {
		if len(command) > n.Config.MaxCommandBytes {
			return 0, ErrCommandTooLarge
		}
		// First byte reserved for internal log records (membership).
		if len(command) > 0 && command[0] == ReservedCmdByte {
			return 0, ErrReservedCommand
		}
	}
	idx := n.Log.Append(n.Term, command)
	stored := n.Log.Get(idx)
	if err := WriteLogEntry(n.Store, stored); err != nil {
		return 0, err
	}
	for _, p := range n.Peers {
		if err := n.replicateTo(p); err != nil {
			return 0, err
		}
	}
	// Deliberately does NOT advance the commit index: callers register
	// pending client state first.
	return idx, nil
}

// applyConfChange applies a committed conf entry: mutates membership,
// persists it, and fixes up leader tracking. Runs on every node at the same
// log position.
func (n *Node) applyConfChange(index Index, cf *ConfChange) error {
	// Monotonicity guard: a snapshot may already have carried a newer config
	// than this entry.
	if index <= n.VotersIndex {
		return nil
	}
	switch cf.Op {
	case ConfOpAdd:
		n.VoterAddrs[cf.Node] = cloneBytes(cf.Addr)
	case ConfOpRemove:
		delete(n.VoterAddrs, cf.Node)
	default:
		return ErrCorruption
	}
	n.rebuildPeers()
	n.VotersIndex = index
	// Persist BEFORE fixing leader tracking.
	if err := SaveVoters(n.Store, index, n.Voters()); err != nil {
		return err
	}
	// Candidate votes were cast under the old config: drop them all.
	if n.role.tag == RoleCandidate {
		clear(n.role.candidate.votes)
	}
	if n.role.tag == RoleLeader {
		l := n.role.leader
		// Drop tracking for removed peers.
		for pid := range l.progress {
			if _, ok := n.VoterAddrs[pid]; !ok {
				delete(l.progress, pid)
				delete(l.snapshotInflight, pid)
			}
		}
		// Seed tracking for fresh voters (never replicated to before).
		freshNext := Index(1)
		if n.Log.BaseIndex != 0 {
			freshNext = n.Log.BaseIndex
		}
		for _, p := range n.Peers {
			if _, ok := l.progress[p]; !ok {
				l.progress[p] = &peerProgress{
					matchIndex: 0,
					nextIndex:  freshNext,
					readAck:    0,
				}
			}
		}
		// A leader that just removed ITSELF steps down immediately.
		if !n.IsVoter() {
			n.abortPending()
			n.deinitRole()
			n.role = roleState{
				tag: RoleFollower,
				follower: &followerState{
					leader:             0,
					electionDeadlineMs: 0,
					forwarded:          make(map[RequestID]int64),
				},
			}
			n.resetElectionTimer()
		}
	}
	return nil
}

// Propose is the local leader client-write entrypoint. Non-leaders refuse.
// Deduped by RequestID: a retry of a completed request replays the cached
// result (same index) without appending; a retry while the original is in
// flight is refused with ErrRequestInFlight.
func (n *Node) Propose(command []byte, replyTo NodeID, id RequestID) (Index, error) {
	if n.role.tag != RoleLeader {
		return 0, ErrNotLeader
	}
	if command == nil {
		command = []byte{}
	}
	outcome, err := n.dedupBegin(id)
	if err != nil {
		return 0, err
	}
	switch outcome.kind {
	case dedupFresh:
	case dedupInFlight:
		return 0, ErrRequestInFlight
	case dedupDone:
		r := outcome.response
		switch r.Kind {
		case ResponseWrite:
			idx := Index(0)
			if len(r.Data) >= 8 {
				idx = Index(leUint64(r.Data[:8]))
			}
			n.respond(replyTo, id, r)
			return idx, nil
		case ResponseErr:
			n.respond(replyTo, id, r)
			switch r.Err {
			case ClientErrorAbort:
				return 0, ErrAborted
			case ClientErrorNotLeader:
				return 0, ErrNotLeader
			default:
				return 0, ErrAborted
			}
		default:
			return 0, ErrRequestIDReused
		}
	}
	idx, err := n.appendAndReplicate(command)
	if err != nil {
		n.dedupCancel(id)
		return 0, err
	}
	n.role.leader.pendingWrites[idx] = pendingWrite{replyTo: replyTo, id: id}
	if err := n.advanceCommit(); err != nil {
		n.dedupCancel(id)
		return 0, err
	}
	return idx, nil
}

// ProposeConfChange is the leader-only membership-change entrypoint: append
// exactly one voter add/remove as a replicated log entry. Single-step
// discipline: at most one unapplied conf entry may exist anywhere.
func (n *Node) ProposeConfChange(op ConfOp, node NodeID, addr []byte, replyTo NodeID, id RequestID) (Index, error) {
	if n.role.tag != RoleLeader {
		return 0, ErrNotLeader
	}
	if node == 0 {
		return 0, ErrInvalidNode
	}
	if len(addr) > MaxConfAddr {
		return 0, ErrInvalidNode
	}
	member := node == n.ID || n.isVoterMember(node)
	switch op {
	case ConfOpAdd:
		if member {
			return 0, ErrAlreadyVoter
		}
		if len(addr) == 0 {
			return 0, ErrInvalidNode
		}
	case ConfOpRemove:
		if !member {
			return 0, ErrNotVoter
		}
		if len(addr) != 0 {
			return 0, ErrInvalidNode
		}
		// The last voter cannot be removed.
		if n.voterCount() <= 1 {
			return 0, ErrLastVoter
		}
	default:
		return 0, ErrCorruption
	}
	unapplied, err := n.unappliedConf()
	if err != nil {
		return 0, err
	}
	if unapplied != 0 {
		return 0, ErrConfChangeInFlight
	}
	cf := ConfChange{Op: op, Node: node, Addr: cloneBytes(addr)}
	idx, err := n.appendConfEntry(cf)
	if err != nil {
		return 0, err
	}
	n.role.leader.pendingWrites[idx] = pendingWrite{replyTo: replyTo, id: id}
	// May apply synchronously (already-quorate): if this change removed us,
	// applyConfChange stepped down and aborted our pending write.
	if err := n.advanceCommit(); err != nil {
		return 0, err
	}
	return idx, nil
}

// isVoterMember reports whether node is currently a voter (self counts).
func (n *Node) isVoterMember(node NodeID) bool {
	if node == n.ID {
		return n.IsVoter()
	}
	for _, p := range n.Peers {
		if p == node {
			return true
		}
	}
	return false
}

// voterCount returns the current voter count (self included iff voter).
func (n *Node) voterCount() int {
	return len(n.VoterAddrs)
}

// unappliedConf returns the index of the oldest unapplied conf entry, or 0.
func (n *Node) unappliedConf() (Index, error) {
	idx := n.AppliedIndex + 1
	last := n.Log.LastIndex()
	for idx <= last {
		e := n.Log.Get(idx)
		if e == nil {
			return 0, ErrCorruption
		}
		if e.Conf != nil {
			return idx, nil
		}
		idx++
	}
	return 0, nil
}

// appendConfEntry appends a conf entry at the current term and replicates it
// (admission twin of appendAndReplicate for the config path).
func (n *Node) appendConfEntry(cf ConfChange) (Index, error) {
	if n.role.tag != RoleLeader {
		panic("raft: appendConfEntry while not leader")
	}
	idx := n.Log.AppendConf(n.Term, cf)
	stored := n.Log.Get(idx)
	if err := WriteLogEntry(n.Store, stored); err != nil {
		return 0, err
	}
	for _, p := range n.Peers {
		if err := n.replicateTo(p); err != nil {
			return 0, err
		}
	}
	return idx, nil
}

// ClientRead is the local leader client-read entrypoint (ReadIndex flow).
// Non-leaders refuse; deduped like Propose.
func (n *Node) ClientRead(command []byte, replyTo NodeID, id RequestID) error {
	if n.role.tag != RoleLeader {
		return ErrNotLeader
	}
	outcome, err := n.dedupBegin(id)
	if err != nil {
		return err
	}
	switch outcome.kind {
	case dedupFresh:
	case dedupInFlight:
		return ErrRequestInFlight
	case dedupDone:
		n.respond(replyTo, id, outcome.response)
		return nil
	}
	l := n.role.leader
	l.readSeq++
	cmd := cloneBytes(command)
	l.pendingReads = append(l.pendingReads, pendingRead{
		seq:     l.readSeq,
		replyTo: replyTo,
		id:      id,
		command: cmd,
	})
	for _, p := range n.Peers {
		n.send(p, Message{Read: &ReadMessage{Seq: l.readSeq}})
	}
	if len(n.Peers) == 0 {
		n.advanceReads()
	}
	return nil
}

// ClientStatus is the local client status entrypoint: served immediately by
// the leader.
func (n *Node) ClientStatus(replyTo NodeID, id RequestID) error {
	if n.role.tag != RoleLeader {
		return ErrNotLeader
	}
	n.respond(replyTo, id, Response{
		Kind: ResponseStatus,
		Status: Status{
			Leader:       n.ID,
			Term:         n.Term,
			CommitIndex:  n.Log.CommitIndex,
			AppliedIndex: n.AppliedIndex,
		},
	})
	return nil
}

func (n *Node) broadcastHeartbeat() {
	if n.role.tag != RoleLeader {
		panic("raft: broadcastHeartbeat while not leader")
	}
	if !(n.Log.LastTerm() == n.Term || n.Log.LastIndex() == n.Log.BaseIndex) {
		panic("raft: leader log head term mismatch")
	}
	n.Metrics.HeartbeatsSent += uint64(len(n.Peers))
	l := n.role.leader
	for _, p := range n.Peers {
		n.send(p, Message{Heartbeat: &HeartbeatMessage{
			LastIndex:   n.Log.LastIndex(),
			CommitIndex: n.Log.CommitIndex,
			ReadSeq:     l.readSeq,
		}})
	}
}

// replicateTo pushes entries (or a snapshot) toward one peer's nextIndex.
func (n *Node) replicateTo(peer NodeID) error {
	l := n.role.leader
	prog := l.progress[peer]
	if prog == nil {
		return nil
	}
	lastIdx := n.Log.LastIndex()
	// Send only when the peer lags or needs a probe; heartbeats cover the
	// rest.
	if prog.nextIndex > lastIdx+1 {
		prog.nextIndex = lastIdx + 1
	}
	caughtUp := prog.nextIndex == lastIdx+1 && prog.matchIndex == lastIdx
	if caughtUp {
		return nil
	}
	if prog.nextIndex <= n.Log.BaseIndex {
		// Retry stale inflight snapshots: the marker only clears on a
		// response, so a dropped image would otherwise wedge this peer
		// forever. A live transfer is left alone.
		if inflight, ok := l.snapshotInflight[peer]; ok {
			if n.NowMs-inflight.sentMs < int64(n.Config.SnapshotRetryMs) {
				return nil
			}
		}
		snap, err := LoadSnapshot(n.Store)
		if err != nil {
			return err
		}
		if snap == nil {
			return ErrCorruption
		}
		l.snapshotInflight[peer] = snapshotInflight{
			lastIndex: snap.LastIndex,
			sentMs:    n.NowMs,
		}
		data := cloneBytes(snap.Data)
		var sendVoters []Voter
		if len(snap.Voters) > 0 {
			sendVoters = n.dupeVoters(snap.Voters)
		} else {
			sendVoters = n.Voters()
		}
		sendVotersIndex := n.VotersIndex
		if len(snap.Voters) > 0 {
			sendVotersIndex = snap.VotersIndex
		}
		n.send(peer, Message{Snapshot: &SnapshotMessage{
			LastIndex:   snap.LastIndex,
			LastTerm:    snap.LastTerm,
			Data:        data,
			Voters:      sendVoters,
			VotersIndex: sendVotersIndex,
		}})
		n.Metrics.SnapshotsSent++
		return nil
	}
	baseIdx := prog.nextIndex - 1
	var baseTerm Term
	switch {
	case baseIdx == 0:
		baseTerm = 0
	case baseIdx == n.Log.BaseIndex:
		baseTerm = n.Log.BaseTerm
	default:
		e := n.Log.Get(baseIdx)
		if e == nil {
			return ErrCorruption
		}
		baseTerm = e.Term
	}
	var end Index
	if maxEntries := Index(n.Config.MaxAppendEntries); prog.nextIndex+maxEntries < lastIdx+1 {
		end = prog.nextIndex + maxEntries
	} else {
		end = lastIdx + 1
	}
	entries := make([]Entry, 0)
	// Byte budget alongside the count cap: estimated as payload + fixed
	// per-entry overhead (index/term/tag/lengths). The first entry always
	// ships even over budget.
	const entryOverhead = 64
	budgeted := 0
	idx := prog.nextIndex
	for idx < end {
		e := n.Log.Get(idx)
		if e == nil {
			return ErrCorruption
		}
		eSize := entryOverhead
		if e.Command != nil {
			eSize += len(e.Command)
		}
		if idx > prog.nextIndex && budgeted+eSize > n.Config.MaxAppendBytes {
			break
		}
		budgeted += eSize
		entries = append(entries, e.Clone())
		idx++
	}
	n.send(peer, Message{Append: &AppendMessage{
		BaseIndex: baseIdx,
		BaseTerm:  baseTerm,
		Entries:   entries,
	}})
	n.Metrics.AppendsSent++
	// Optimistic bump to what was ACTUALLY sent; regresses on reject.
	prog.nextIndex = idx
	return nil
}

// advanceCommit advances the commit index to the majority median
// (current-term only).
func (n *Node) advanceCommit() error {
	if n.role.tag != RoleLeader {
		panic("raft: advanceCommit while not leader")
	}
	l := n.role.leader
	matches := make([]Index, 0, len(l.progress)+1)
	matches = append(matches, n.Log.LastIndex())
	for _, p := range l.progress {
		matches = append(matches, p.matchIndex)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] < matches[j] })
	// Lower median: present on a majority (upper median over-commits on even
	// cluster sizes).
	median := matches[(len(matches)-1)/2]
	if median > n.Log.CommitIndex {
		e := n.Log.Get(median)
		if e == nil {
			return nil
		}
		if e.Term != n.Term {
			return nil // §5.4.2: only current-term entries
		}
		n.Log.Commit(median)
		if err := SaveCommit(n.Store, median, n.Term); err != nil {
			return err
		}
	}
	return n.applyCommitted()
}

// applyCommitted applies newly committed entries in order, completing client
// writes.
func (n *Node) applyCommitted() error {
	for n.AppliedIndex < n.Log.CommitIndex {
		next := n.AppliedIndex + 1
		e := n.Log.Get(next)
		if e == nil {
			break // compacted away; snapshot covers it
		}
		// Membership changes apply to the node itself, never to the user
		// state machine.
		if e.Conf != nil {
			if err := e.Validate(); err != nil {
				return err
			}
			// Fetch the pending write BEFORE applying: a leader that removes
			// ITSELF steps down inside applyConfChange, tearing the leader
			// role (and its pending map) down.
			var own pendingWrite
			hasOwn := false
			if n.role.tag == RoleLeader {
				if pw, ok := n.role.leader.pendingWrites[next]; ok {
					own = pw
					hasOwn = true
					delete(n.role.leader.pendingWrites, next)
				}
			}
			if err := n.applyConfChange(next, e.Conf); err != nil {
				return err
			}
			n.AppliedIndex = next
			n.Metrics.EntriesApplied++
			if hasOwn {
				out := make([]byte, 8)
				putLEUint64(out, uint64(next))
				n.completeClient(own.replyTo, own.id, Response{Kind: ResponseWrite, Data: out})
			}
			continue
		}
		res, err := n.SM.Apply(e)
		if err != nil {
			// Deterministic machines must not fail; a failure still counts as
			// applied (toydb) and aborts the client (defensive).
			fmt.Fprintf(os.Stderr, "raft: state machine apply failed at index %d: %v\n", next, err)
			n.AppliedIndex = next
			n.Metrics.EntriesApplied++
			if n.role.tag == RoleLeader {
				if pw, ok := n.role.leader.pendingWrites[next]; ok {
					delete(n.role.leader.pendingWrites, next)
					n.completeClient(pw.replyTo, pw.id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
				}
			}
			continue
		}
		n.AppliedIndex = next
		n.Metrics.EntriesApplied++
		if n.role.tag == RoleLeader {
			if pw, ok := n.role.leader.pendingWrites[next]; ok {
				delete(n.role.leader.pendingWrites, next)
				n.completeClient(pw.replyTo, pw.id, Response{Kind: ResponseWrite, Data: res})
			}
		}
	}
	return n.maybeSnapshot()
}

// advanceReads confirms queued reads whose sequence reached a quorum
// (ReadIndex).
func (n *Node) advanceReads() {
	l := n.role.leader
	acks := make([]ReadSequence, 0, len(l.progress)+1)
	acks = append(acks, l.readSeq) // leader counts itself
	for _, p := range l.progress {
		acks = append(acks, p.readAck)
	}
	sort.Slice(acks, func(i, j int) bool { return acks[i] < acks[j] })
	// Lower median, same majority argument as advanceCommit.
	quorum := acks[(len(acks)-1)/2]
	kept := make([]pendingRead, 0, len(l.pendingReads))
	for i := range l.pendingReads {
		r := l.pendingReads[i]
		if r.seq > quorum {
			kept = append(kept, r)
			continue
		}
		// Only serve when the commit belongs to this term and is applied.
		var commitTerm Term
		if n.Log.CommitIndex == 0 {
			commitTerm = n.Term
		} else if e := n.Log.Get(n.Log.CommitIndex); e != nil {
			commitTerm = e.Term
		} else {
			commitTerm = n.Term
		}
		if commitTerm != n.Term || n.AppliedIndex < n.Log.CommitIndex {
			kept = append(kept, r)
			continue
		}
		out, err := n.SM.Read(r.command)
		if err != nil {
			fmt.Fprintf(os.Stderr, "raft: state machine read failed: %v\n", err)
			n.completeClient(r.replyTo, r.id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
			continue
		}
		n.completeClient(r.replyTo, r.id, Response{Kind: ResponseRead, Data: out})
		n.Metrics.ReadsServed++
	}
	l.pendingReads = kept
}

// maybeSnapshot snapshots the applied prefix once it outgrows the threshold.
func (n *Node) maybeSnapshot() error {
	threshold := n.Config.SnapshotThreshold
	if threshold <= 0 {
		return nil
	}
	if n.Log.LastIndex()-n.Log.BaseIndex < Index(threshold) {
		return nil
	}
	if n.AppliedIndex <= n.Log.BaseIndex {
		return nil
	}
	data, err := n.SM.TakeSnapshot()
	if err != nil {
		return err
	}
	var termAt Term
	if n.AppliedIndex == n.Log.BaseIndex {
		termAt = n.Log.BaseTerm
	} else if e := n.Log.Get(n.AppliedIndex); e != nil {
		termAt = e.Term
	} else {
		return nil // compacted concurrently; retry later
	}
	snap := Snapshot{
		LastIndex:   n.AppliedIndex,
		LastTerm:    termAt,
		Data:        data,
		Voters:      n.Voters(),
		VotersIndex: n.VotersIndex,
	}
	if err := SaveSnapshot(n.Store, &snap); err != nil {
		return err
	}
	oldBase := n.Log.BaseIndex
	n.Log.Compact(n.AppliedIndex, termAt)
	return DeleteLogRange(n.Store, oldBase+1, n.AppliedIndex)
}

// -- role dispatch ---------------------------------------------------------

func (n *Node) onFollowerMessage(env *Envelope) error {
	f := n.role.follower
	msg := env.Message
	switch {
	case msg.Campaign != nil:
		c := msg.Campaign
		voteOK := n.VotedFor == nil || *n.VotedFor == env.From
		upToDate := c.LastTerm > n.Log.LastTerm() ||
			(c.LastTerm == n.Log.LastTerm() && c.LastIndex >= n.Log.LastIndex())
		// Removed nodes never grant votes. Deny fast without touching hard
		// state (denials persist nothing).
		grant := n.IsVoter() && voteOK && upToDate
		if grant {
			voted := env.From
			n.VotedFor = &voted
			if err := SaveHardState(n.Store, n.Term, n.VotedFor); err != nil {
				return err
			}
			n.resetElectionTimer()
			n.send(env.From, Message{CampaignResponse: &CampaignResponseMessage{Vote: true}})
		} else {
			n.send(env.From, Message{CampaignResponse: &CampaignResponseMessage{Vote: false}})
		}
		return nil
	case msg.Heartbeat != nil:
		h := msg.Heartbeat
		if f.leader != 0 {
			if f.leader != env.From {
				return nil // competing same-term leader: ignore
			}
		} else {
			f.leader = env.From
		}
		n.resetElectionTimer()
		if !n.Log.Has(h.LastIndex, n.Term) {
			// Divergent or lagging: report no match.
			n.send(env.From, Message{HeartbeatResponse: &HeartbeatResponseMessage{
				MatchIndex: 0,
				ReadSeq:    h.ReadSeq,
			}})
			return nil
		}
		commitTo := minIndex(h.CommitIndex, h.LastIndex)
		if commitTo > n.Log.CommitIndex {
			n.Log.Commit(commitTo)
			if err := SaveCommit(n.Store, commitTo, n.Term); err != nil {
				return err
			}
		}
		if err := n.applyCommitted(); err != nil {
			return err
		}
		n.send(env.From, Message{HeartbeatResponse: &HeartbeatResponseMessage{
			MatchIndex: h.LastIndex,
			ReadSeq:    h.ReadSeq,
		}})
		return nil
	case msg.Append != nil:
		a := msg.Append
		if f.leader != 0 {
			if f.leader != env.From {
				return nil
			}
		} else {
			f.leader = env.From
		}
		n.resetElectionTimer()
		// BaseIndex 0 is only valid against an uncompacted log. A snapshot-
		// compacted follower would otherwise pass Has(0,0) and feed Splice an
		// index below its base.
		if a.BaseIndex < n.Log.BaseIndex ||
			(a.BaseIndex != 0 && !n.Log.Has(a.BaseIndex, a.BaseTerm)) {
			reject := minIndex(a.BaseIndex, n.Log.LastIndex()+1)
			if a.BaseIndex < n.Log.BaseIndex {
				reject = n.Log.BaseIndex + 1
			}
			n.send(env.From, Message{AppendResponse: &AppendResponseMessage{
				MatchIndex:  0,
				RejectIndex: reject,
			}})
			return nil
		}
		change := n.Log.splice(a.BaseIndex+1, a.Entries)
		if change.changed {
			// Persist every rewritten entry, not just newly appended ones:
			// a conflicting suffix inside the old tail must hit disk too.
			start := int(change.cutAt - n.Log.BaseIndex - 1)
			if err := WriteLogEntries(n.Store, n.Log.Entries[start:]); err != nil {
				return err
			}
			if change.newLast < change.oldLast {
				if err := DeleteLogRange(n.Store, change.newLast+1, change.oldLast); err != nil {
					return err
				}
			}
		}
		n.send(env.From, Message{AppendResponse: &AppendResponseMessage{
			MatchIndex:  n.Log.LastIndex(),
			RejectIndex: 0,
		}})
		return nil
	case msg.Read != nil:
		r := msg.Read
		// Only the followed leader gets a confirmation.
		if f.leader != 0 && f.leader == env.From {
			n.send(env.From, Message{ReadResponse: &ReadResponseMessage{Seq: r.Seq}})
		}
		return nil
	case msg.Snapshot != nil:
		s := msg.Snapshot
		if f.leader != 0 {
			if f.leader != env.From {
				return nil
			}
		} else {
			f.leader = env.From
		}
		n.resetElectionTimer()
		if s.LastIndex <= n.Log.CommitIndex {
			n.send(env.From, Message{SnapshotResponse: &SnapshotResponseMessage{OK: true}})
			return nil
		}
		snap := Snapshot{LastIndex: s.LastIndex, LastTerm: s.LastTerm, Data: s.Data}
		if err := SaveSnapshot(n.Store, &snap); err != nil {
			return err
		}
		oldBase := n.Log.BaseIndex
		// Reset the in-memory log around the snapshot base.
		n.Log.Entries = nil
		n.Log.BaseIndex = s.LastIndex
		n.Log.BaseTerm = s.LastTerm
		if n.Log.CommitIndex < s.LastIndex {
			n.Log.CommitIndex = s.LastIndex
			if err := SaveCommit(n.Store, s.LastIndex, s.LastTerm); err != nil {
				return err
			}
		}
		if err := DeleteLogRange(n.Store, oldBase+1, s.LastIndex); err != nil {
			return err
		}
		if err := n.SM.InstallSnapshot(s.Data); err != nil {
			return err
		}
		n.AppliedIndex = s.LastIndex
		// Adopt the snapshot's membership iff it is live and at least as new
		// as ours.
		if len(s.Voters) > 0 && s.VotersIndex >= n.VotersIndex {
			newVoters := make(map[NodeID][]byte, len(s.Voters))
			for i := range s.Voters {
				v := &s.Voters[i]
				if _, exists := newVoters[v.ID]; !exists {
					newVoters[v.ID] = cloneBytes(v.Addr)
				}
			}
			n.VoterAddrs = newVoters
			n.rebuildPeers()
			n.VotersIndex = s.VotersIndex
			if err := SaveVoters(n.Store, s.VotersIndex, n.Voters()); err != nil {
				return err
			}
		}
		n.Metrics.SnapshotsInstalled++
		n.send(env.From, Message{SnapshotResponse: &SnapshotResponseMessage{OK: true}})
		return nil
	case msg.ClientRequest != nil:
		c := msg.ClientRequest
		return n.onClientRequest(c.ReplyTo, c.ID, &c.Request)
	case msg.ClientResponse != nil:
		c := msg.ClientResponse
		// Complete only requests we actually forwarded.
		if _, ok := f.forwarded[c.ID]; ok {
			delete(f.forwarded, c.ID)
			n.completeClient(LocalClient, c.ID, c.Response)
		}
		return nil
	default:
		return nil
	}
}

func (n *Node) onCandidateMessage(env *Envelope) error {
	msg := env.Message
	switch {
	case msg.CampaignResponse != nil:
		r := msg.CampaignResponse
		if !r.Vote {
			return nil
		}
		n.role.candidate.votes[env.From] = struct{}{}
		return n.checkElectionWon()
	case msg.Campaign != nil:
		// A same-term campaign changes nothing: deny fast.
		n.send(env.From, Message{CampaignResponse: &CampaignResponseMessage{Vote: false}})
		return nil
	case msg.Heartbeat != nil || msg.Append != nil || msg.Snapshot != nil:
		// Any same-term leader claim ends the candidacy.
		n.stepDownSameTerm()
		return n.onFollowerMessage(env)
	case msg.ClientRequest != nil:
		c := msg.ClientRequest
		return n.onClientRequest(c.ReplyTo, c.ID, &c.Request)
	default:
		return nil
	}
}

func (n *Node) onLeaderMessage(env *Envelope) error {
	msg := env.Message
	switch {
	case msg.Campaign != nil:
		// A same-term campaign is not a leadership claim: deny fast.
		n.send(env.From, Message{CampaignResponse: &CampaignResponseMessage{Vote: false}})
		return nil
	case msg.Heartbeat != nil || msg.Append != nil || msg.Snapshot != nil:
		// A competing same-term leader claim: step down, then follow.
		n.stepDownSameTerm()
		return n.onFollowerMessage(env)
	case msg.HeartbeatResponse != nil:
		h := msg.HeartbeatResponse
		l := n.role.leader
		prog := l.progress[env.From]
		if prog == nil {
			return nil
		}
		if h.ReadSeq > prog.readAck {
			prog.readAck = h.ReadSeq
		}
		if h.MatchIndex > prog.matchIndex {
			prog.matchIndex = h.MatchIndex
			if prog.nextIndex < h.MatchIndex+1 {
				prog.nextIndex = h.MatchIndex + 1
			}
		}
		if err := n.advanceCommit(); err != nil {
			return err
		}
		if n.role.tag != RoleLeader {
			return nil // applied our own removal
		}
		n.advanceReads()
		return n.replicateTo(env.From)
	case msg.AppendResponse != nil:
		r := msg.AppendResponse
		l := n.role.leader
		prog := l.progress[env.From]
		if prog == nil {
			return nil
		}
		if r.MatchIndex > 0 {
			if r.MatchIndex > prog.matchIndex {
				prog.matchIndex = r.MatchIndex
			}
			if prog.nextIndex < r.MatchIndex+1 {
				prog.nextIndex = r.MatchIndex + 1
			}
			if err := n.advanceCommit(); err != nil {
				return err
			}
			if n.role.tag != RoleLeader {
				return nil // applied our own removal
			}
			n.advanceReads()
			return n.replicateTo(env.From)
		} else if r.RejectIndex > 0 && r.RejectIndex > prog.matchIndex {
			prog.nextIndex = minIndex(r.RejectIndex, n.Log.LastIndex()+1)
			return n.replicateTo(env.From)
		}
		return nil
	case msg.ReadResponse != nil:
		r := msg.ReadResponse
		l := n.role.leader
		prog := l.progress[env.From]
		if prog == nil {
			return nil
		}
		if r.Seq > prog.readAck {
			prog.readAck = r.Seq
		}
		n.advanceReads()
		return nil
	case msg.SnapshotResponse != nil:
		r := msg.SnapshotResponse
		if !r.OK {
			return nil // follower retries via heartbeat probes
		}
		l := n.role.leader
		inflight, ok := l.snapshotInflight[env.From]
		if !ok {
			return nil
		}
		delete(l.snapshotInflight, env.From)
		prog := l.progress[env.From]
		if prog == nil {
			return nil
		}
		prog.matchIndex = inflight.lastIndex
		prog.nextIndex = inflight.lastIndex + 1
		if err := n.advanceCommit(); err != nil {
			return err
		}
		if n.role.tag != RoleLeader {
			return nil // applied our own removal
		}
		n.advanceReads()
		return n.replicateTo(env.From)
	case msg.ClientRequest != nil:
		c := msg.ClientRequest
		return n.onClientRequest(c.ReplyTo, c.ID, &c.Request)
	default:
		return nil
	}
}

// onClientRequest routes one client request by role: the leader serves it, a
// follower with a known leader forwards it (deduped at the forwarder so a
// retry in flight never reaches the leader twice), everyone else aborts.
func (n *Node) onClientRequest(replyTo NodeID, id RequestID, request *Request) error {
	switch n.role.tag {
	case RoleLeader:
		return n.serveClientRequest(replyTo, id, request)
	case RoleCandidate:
		n.completeClient(replyTo, id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
		return nil
	case RoleFollower:
		f := n.role.follower
		if f.leader == 0 {
			n.completeClient(replyTo, id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
			return nil
		}
		// Relay, not a cache: a retry inside the forward window is presumed
		// in flight and dropped; after the window it is forwarded again.
		if sentMs, ok := f.forwarded[id]; ok {
			if n.NowMs-sentMs < int64(n.Config.ClientTimeoutMs) {
				n.Metrics.RequestsDeduped++
				return nil
			}
		}
		duped := request.Clone()
		n.send(f.leader, Message{ClientRequest: &ClientRequestMessage{
			ReplyTo: n.ID,
			ID:      id,
			Request: duped,
		}})
		f.forwarded[id] = n.NowMs
		return nil
	default:
		return nil
	}
}

// LocalClientRequest is the local (in-process/TCP client port) entrypoint:
// behaves exactly like a request received over the network from LocalClient.
func (n *Node) LocalClientRequest(id RequestID, request *Request) error {
	return n.onClientRequest(LocalClient, id, request)
}

// AbortClient fails a locally-injected request client-visibly (pump-side
// delivery failure).
func (n *Node) AbortClient(id RequestID) {
	n.completeClient(LocalClient, id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
}

// serveClientRequest serves one client request as leader, preserving the
// origin for replies.
func (n *Node) serveClientRequest(replyTo NodeID, id RequestID, request *Request) error {
	switch request.Kind {
	case RequestWrite:
		_, err := n.Propose(request.Command, replyTo, id)
		if err != nil {
			if errors.Is(err, ErrRequestInFlight) {
				n.respond(replyTo, id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
				return nil
			}
			return err
		}
		return nil
	case RequestRead:
		err := n.ClientRead(request.Command, replyTo, id)
		if err != nil {
			if errors.Is(err, ErrRequestInFlight) {
				n.respond(replyTo, id, Response{Kind: ResponseErr, Err: ClientErrorAbort})
				return nil
			}
			return err
		}
		return nil
	case RequestStatus:
		n.respond(replyTo, id, Response{
			Kind: ResponseStatus,
			Status: Status{
				Leader:       n.ID,
				Term:         n.Term,
				CommitIndex:  n.Log.CommitIndex,
				AppliedIndex: n.AppliedIndex,
			},
		})
		return nil
	default:
		return ErrCorruption
	}
}

// small integer/byte helpers.

func minIndex(a, b Index) Index {
	if a < b {
		return a
	}
	return b
}

func maxIndex(a, b Index) Index {
	if a > b {
		return a
	}
	return b
}

func leUint64(b []byte) uint64 {
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}

func putLEUint64(b []byte, v uint64) {
	for i := 0; i < 8; i++ {
		b[i] = byte(v >> (8 * uint(i)))
	}
}
