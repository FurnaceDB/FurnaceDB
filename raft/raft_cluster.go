package raft

// 对应 Zig: src/raft/raft_cluster.zig
//
// Deterministic in-process Raft cluster simulator: owns N nodes, each with
// its own backing KV store + Furnace state machine + Raft node. Time
// advances in explicit Tick rounds (inbox drain, timers, delivery); links can
// drop or isolate nodes, and nodes can be killed/restarted from their
// persisted state. No threads, sockets, or wall clock: scenarios are fully
// deterministic.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/summer-boythink/furnacedb/kv"
)

// Simulator/cluster sentinel errors.
var (
	// ErrNoLeader reports that no single live leader is currently elected.
	ErrNoLeader = errors.New("raft: no leader")
	// ErrTimeout reports that a bounded wait ran out of rounds/deadline.
	ErrTimeout = errors.New("raft: timeout")
	// ErrAlreadyUp reports opening/restarting a node that is already live.
	ErrAlreadyUp = errors.New("raft: node already up")
	// ErrUnknownNode reports operating on a node id with no cluster entry.
	ErrUnknownNode = errors.New("raft: unknown node")
	// ErrUnexpectedResponse reports a client response of the wrong kind.
	ErrUnexpectedResponse = errors.New("raft: unexpected response")
	// ErrInvalidClusterSize reports a cluster size below 1.
	ErrInvalidClusterSize = errors.New("raft: invalid cluster size")
)

// Proposal is the result of proposing a write on the current leader.
type Proposal struct {
	// Leader is the node that accepted the proposal.
	Leader NodeID
	// Index is the appended log index.
	Index Index
	// ID is the harness-assigned client request id.
	ID RequestID
}

// ConfResult is the result of a membership proposal.
type ConfResult struct {
	// Leader is the node that accepted the proposal.
	Leader NodeID
	// Index is the appended log index of the conf entry.
	Index Index
}

// Cluster is the deterministic in-process Raft simulator.
type Cluster struct {
	baseDir   string
	seed      uint64
	config    Config
	size      int
	nodes     map[NodeID]*Node
	stores    map[NodeID]*FurnaceStateMachine
	dbs       map[NodeID]*kv.DB
	dirs      map[NodeID]string
	down      map[NodeID]struct{}
	isolated  map[NodeID]struct{}
	nextReqID uint64
	nowMs     int64
}

// OpenCluster creates n nodes (ids 1..=n) with identical config under
// baseDir and returns the ready simulator.
func OpenCluster(baseDir string, n int, config Config, seed uint64) (*Cluster, error) {
	if n < 1 {
		return nil, ErrInvalidClusterSize
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	c := &Cluster{
		baseDir:   baseDir,
		seed:      seed,
		config:    config,
		size:      n,
		nodes:     make(map[NodeID]*Node),
		stores:    make(map[NodeID]*FurnaceStateMachine),
		dbs:       make(map[NodeID]*kv.DB),
		dirs:      make(map[NodeID]string),
		down:      make(map[NodeID]struct{}),
		isolated:  make(map[NodeID]struct{}),
		nextReqID: 1,
	}
	for id := NodeID(1); id <= NodeID(n); id++ {
		if err := c.addNode(id); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) nodeDir(id NodeID) string {
	return filepath.Join(c.baseDir, fmt.Sprintf("n%d", id))
}

// peerList returns all static peer ids (1..=size) except self.
func (c *Cluster) peerList(id NodeID) []NodeID {
	out := make([]NodeID, 0, c.size-1)
	for pid := NodeID(1); pid <= NodeID(c.size); pid++ {
		if pid != id {
			out = append(out, pid)
		}
	}
	return out
}

func (c *Cluster) addNode(id NodeID) error {
	dirname := c.nodeDir(id)
	if err := os.MkdirAll(dirname, 0o755); err != nil {
		return err
	}
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		return err
	}
	store := kv.FromDB(db)
	fsm, err := OpenFurnaceStateMachine(store)
	if err != nil {
		_ = db.Close()
		return err
	}
	peers := c.peerList(id)
	nd, err := OpenNode(id, peers, c.config, fsm.StateMachine(), store, c.seed+uint64(id), c.nowMs)
	if err != nil {
		fsm.Close()
		_ = db.Close()
		return err
	}
	c.dirs[id] = dirname
	c.dbs[id] = db
	c.stores[id] = fsm
	c.nodes[id] = nd
	return nil
}

// Close closes all live node/state-machine/DB handles. Each node's on-disk
// state under baseDir is kept and reloaded by a later OpenCluster.
func (c *Cluster) Close() {
	for _, nd := range c.nodes {
		nd.Close()
	}
	for _, fsm := range c.stores {
		fsm.Close()
	}
	for _, db := range c.dbs {
		if db != nil {
			_ = db.Close()
		}
	}
	c.nodes = make(map[NodeID]*Node)
	c.stores = make(map[NodeID]*FurnaceStateMachine)
	c.dbs = make(map[NodeID]*kv.DB)
	c.dirs = make(map[NodeID]string)
	c.down = make(map[NodeID]struct{})
	c.isolated = make(map[NodeID]struct{})
}

func (c *Cluster) isUp(id NodeID) bool {
	if _, ok := c.nodes[id]; !ok {
		return false
	}
	_, down := c.down[id]
	return !down
}

// Tick advances the logical clock by one TickMs, ticks every live node at
// the new time, then delivers all outboxes subject to down/isolation drops.
func (c *Cluster) Tick() error {
	c.nowMs += int64(c.config.TickMs)
	for _, id := range c.sortedNodeIDs() {
		if !c.isUp(id) {
			continue
		}
		if err := c.nodes[id].Tick(c.nowMs); err != nil {
			return err
		}
	}
	for _, id := range c.sortedNodeIDs() {
		nd, ok := c.nodes[id]
		if !ok {
			continue
		}
		if !c.isUp(id) {
			_ = nd.TakeOutbox()
			continue
		}
		out := nd.TakeOutbox()
		for i := range out {
			env := out[i]
			c.deliver(&env)
		}
	}
	return nil
}

// TickN runs n deterministic Tick rounds, stopping on the first error.
func (c *Cluster) TickN(n int) error {
	for i := 0; i < n; i++ {
		if err := c.Tick(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) deliver(env *Envelope) {
	if !c.isUp(env.From) || !c.isUp(env.To) {
		return
	}
	if _, ok := c.isolated[env.From]; ok {
		return
	}
	if _, ok := c.isolated[env.To]; ok {
		return
	}
	if target := c.nodes[env.To]; target != nil {
		target.Receive(*env)
	}
}

// Leader returns the live leader id when exactly one node considers itself
// leader (split brain returns false).
func (c *Cluster) Leader() (NodeID, bool) {
	var found NodeID
	any := false
	for _, id := range c.sortedNodeIDs() {
		if !c.isUp(id) {
			continue
		}
		if c.nodes[id].IsLeader() {
			if any {
				return 0, false
			}
			found = id
			any = true
		}
	}
	if !any {
		return 0, false
	}
	return found, true
}

// RaftMetrics sums the Raft counters over all live nodes.
func (c *Cluster) RaftMetrics() RaftMetrics {
	var acc RaftMetrics
	for _, id := range c.sortedNodeIDs() {
		if !c.isUp(id) {
			continue
		}
		c.nodes[id].Metrics.AddInto(&acc)
	}
	return acc
}

// RunUntilLeader ticks until a single leader emerges (bounded).
func (c *Cluster) RunUntilLeader(maxRounds int) (NodeID, error) {
	for i := 0; i < maxRounds; i++ {
		if id, ok := c.Leader(); ok {
			return id, nil
		}
		if err := c.Tick(); err != nil {
			return 0, err
		}
	}
	return 0, ErrNoLeader
}

// Propose proposes a write command on the current leader.
func (c *Cluster) Propose(command []byte) (Proposal, error) {
	lid, ok := c.Leader()
	if !ok {
		return Proposal{}, ErrNoLeader
	}
	nd := c.nodes[lid]
	id := c.nextReqID
	c.nextReqID++
	idx, err := nd.Propose(command, LocalClient, RequestID(id))
	if err != nil {
		if errors.Is(err, ErrNotLeader) {
			return Proposal{}, ErrNoLeader
		}
		return Proposal{}, err
	}
	return Proposal{Leader: lid, Index: idx, ID: RequestID(id)}, nil
}

// ProposeConfAdd proposes a single-step voter add on the current leader.
func (c *Cluster) ProposeConfAdd(node NodeID, addr []byte) (ConfResult, error) {
	return c.proposeConf(ConfOpAdd, node, addr)
}

// ProposeConfRemove proposes a single-step voter remove on the current leader.
func (c *Cluster) ProposeConfRemove(node NodeID) (ConfResult, error) {
	return c.proposeConf(ConfOpRemove, node, nil)
}

func (c *Cluster) proposeConf(op ConfOp, node NodeID, addr []byte) (ConfResult, error) {
	lid, ok := c.Leader()
	if !ok {
		return ConfResult{}, ErrNoLeader
	}
	nd := c.nodes[lid]
	id := c.nextReqID
	c.nextReqID++
	idx, err := nd.ProposeConfChange(op, node, addr, LocalClient, RequestID(id))
	if err != nil {
		if errors.Is(err, ErrNotLeader) {
			return ConfResult{}, ErrNoLeader
		}
		return ConfResult{}, err
	}
	return ConfResult{Leader: lid, Index: idx}, nil
}

// JoinNode adds a node to the simulator as a NON-voter seeded with
// initialVoters (the live membership), persisting them before Node.open so
// the node opens without a self-vote and follows passively until a committed
// conf change admits it.
func (c *Cluster) JoinNode(id NodeID, initialVoters []Voter) error {
	if _, ok := c.nodes[id]; ok {
		return ErrAlreadyUp
	}
	delete(c.down, id)
	dirname := c.nodeDir(id)
	if err := os.MkdirAll(dirname, 0o755); err != nil {
		return err
	}
	_, existed := c.dirs[id]
	c.dirs[id] = dirname
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	store := kv.FromDB(db)
	if err := SaveVoters(store, 0, initialVoters); err != nil {
		_ = db.Close()
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	fsm, err := OpenFurnaceStateMachine(store)
	if err != nil {
		_ = db.Close()
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	peers := c.peerList(id)
	nd, err := OpenNode(id, peers, c.config, fsm.StateMachine(), store, c.seed+uint64(id), c.nowMs)
	if err != nil {
		fsm.Close()
		_ = db.Close()
		if !existed {
			delete(c.dirs, id)
		}
		return err
	}
	c.dbs[id] = db
	c.stores[id] = fsm
	c.nodes[id] = nd
	return nil
}

// CurrentVoters returns a sorted copy of the current leader's voter list.
func (c *Cluster) CurrentVoters() ([]Voter, error) {
	lid, ok := c.Leader()
	if !ok {
		return nil, ErrNoLeader
	}
	return c.nodes[lid].Voters(), nil
}

// WaitCommitted ticks until some live node has committed index (bounded).
func (c *Cluster) WaitCommitted(index Index, maxRounds int) error {
	for i := 0; i < maxRounds; i++ {
		for _, id := range c.sortedNodeIDs() {
			if !c.isUp(id) {
				continue
			}
			if c.nodes[id].Log.CommitIndex >= index {
				return nil
			}
		}
		if err := c.Tick(); err != nil {
			return err
		}
	}
	return ErrTimeout
}

// WaitApplied ticks until every voter of the leader's current config (at
// least a quorum, among live non-isolated nodes) has applied index.
func (c *Cluster) WaitApplied(index Index, maxRounds int) error {
	for i := 0; i < maxRounds; i++ {
		if lid, ok := c.Leader(); ok {
			ldr := c.nodes[lid]
			quorum := ldr.ClusterSize()/2 + 1
			checked := 0
			done := true
			for _, id := range c.sortedNodeIDs() {
				if !c.isUp(id) {
					continue
				}
				if _, iso := c.isolated[id]; iso {
					continue
				}
				if _, voter := ldr.VoterAddrs[id]; !voter {
					continue
				}
				checked++
				if c.nodes[id].AppliedIndex < index {
					done = false
				}
			}
			if checked >= quorum && done {
				return nil
			}
		}
		if err := c.Tick(); err != nil {
			return err
		}
	}
	return ErrTimeout
}

// ReadOnLeader performs a full linearizable read from the current leader
// (ReadIndex flow), bounded by maxRounds.
func (c *Cluster) ReadOnLeader(command []byte, maxRounds int) ([]byte, error) {
	lid, ok := c.Leader()
	if !ok {
		return nil, ErrNoLeader
	}
	nd := c.nodes[lid]
	id := c.nextReqID
	c.nextReqID++
	if err := nd.ClientRead(command, LocalClient, RequestID(id)); err != nil {
		if errors.Is(err, ErrNotLeader) {
			return nil, ErrNoLeader
		}
		return nil, err
	}
	const (
		outcomePending = iota
		outcomeOK
		outcomeAborted
		outcomeUnexpected
	)
	for i := 0; i < maxRounds; i++ {
		if err := c.Tick(); err != nil {
			return nil, err
		}
		outcome := outcomePending
		var out []byte
		for _, nid := range c.sortedNodeIDs() {
			if !c.isUp(nid) {
				continue
			}
			resps := c.nodes[nid].TakeResponses()
			for j := range resps {
				r := resps[j]
				if outcome != outcomePending || r.ID != RequestID(id) {
					continue
				}
				switch r.Response.Kind {
				case ResponseRead:
					out = clonePresent(r.Response.Data)
					outcome = outcomeOK
				case ResponseErr:
					outcome = outcomeAborted
				default:
					outcome = outcomeUnexpected
				}
			}
		}
		switch outcome {
		case outcomePending:
		case outcomeOK:
			return out, nil
		case outcomeAborted:
			return nil, ErrAborted
		case outcomeUnexpected:
			return nil, ErrUnexpectedResponse
		}
	}
	return nil, ErrTimeout
}

// Kill crashes a node: closes its live handles while keeping its on-disk
// directory for restart.
func (c *Cluster) Kill(id NodeID) error {
	nd, ok := c.nodes[id]
	if !ok {
		return ErrUnknownNode
	}
	delete(c.nodes, id)
	nd.Close()
	if fsm, ok := c.stores[id]; ok {
		fsm.Close()
		delete(c.stores, id)
	}
	if db, ok := c.dbs[id]; ok {
		_ = db.Close()
		delete(c.dbs, id)
	}
	c.down[id] = struct{}{}
	return nil
}

// Restart restarts a killed node from its persisted on-disk state.
func (c *Cluster) Restart(id NodeID) error {
	if _, ok := c.nodes[id]; ok {
		return ErrAlreadyUp
	}
	delete(c.down, id)
	dirname, ok := c.dirs[id]
	if !ok {
		return ErrUnknownNode
	}
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		return err
	}
	store := kv.FromDB(db)
	fsm, err := OpenFurnaceStateMachine(store)
	if err != nil {
		_ = db.Close()
		return err
	}
	peers := c.peerList(id)
	nd, err := OpenNode(id, peers, c.config, fsm.StateMachine(), store, c.seed+uint64(id), c.nowMs)
	if err != nil {
		fsm.Close()
		_ = db.Close()
		return err
	}
	c.dbs[id] = db
	c.stores[id] = fsm
	c.nodes[id] = nd
	return nil
}

// Isolate symmetrically partitions one node away (drops both directions).
func (c *Cluster) Isolate(id NodeID) {
	c.isolated[id] = struct{}{}
}

// Heal removes an isolation partition.
func (c *Cluster) Heal(id NodeID) {
	delete(c.isolated, id)
}

// TakeResponses drains one live node's completed client responses.
func (c *Cluster) TakeResponses(id NodeID) []ClientResponse {
	if !c.isUp(id) {
		return nil
	}
	return c.nodes[id].TakeResponses()
}

// ReadLocal performs a direct (possibly stale) read from one node's state
// machine.
func (c *Cluster) ReadLocal(id NodeID, command []byte) ([]byte, error) {
	if !c.isUp(id) {
		return nil, ErrUnknownNode
	}
	fsm := c.stores[id]
	if fsm == nil {
		return nil, ErrUnknownNode
	}
	return fsm.Read(command)
}

// NodeUp reports whether id is a known, live (not killed) node in the
// cluster. It satisfies replication.ClusterStatus.
func (c *Cluster) NodeUp(id NodeID) bool {
	return c.isUp(id)
}

// NodeAppliedIndex returns the applied log index of a live node, or 0 for an
// unknown or down node. It satisfies replication.ClusterStatus.
func (c *Cluster) NodeAppliedIndex(id NodeID) Index {
	if !c.isUp(id) {
		return 0
	}
	return c.nodes[id].AppliedIndex
}

// MaxCommitIndex returns the highest Log.CommitIndex over all live nodes, or
// 0 when none exist. It satisfies replication.ClusterStatus.
func (c *Cluster) MaxCommitIndex() Index {
	var max Index
	for id, nd := range c.nodes {
		if !c.isUp(id) {
			continue
		}
		if nd.Log.CommitIndex > max {
			max = nd.Log.CommitIndex
		}
	}
	return max
}

// MaxAppliedIndex returns the highest AppliedIndex over all live nodes, or 0
// when none exist. It satisfies replication.ClusterStatus.
func (c *Cluster) MaxAppliedIndex() Index {
	var max Index
	for id, nd := range c.nodes {
		if !c.isUp(id) {
			continue
		}
		if nd.AppliedIndex > max {
			max = nd.AppliedIndex
		}
	}
	return max
}

// sortedNodeIDs is a small deterministic-id helper for tests/diagnostics.
func (c *Cluster) sortedNodeIDs() []NodeID {
	ids := make([]NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
