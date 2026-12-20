package replication

// replication.go 对应 Zig: src/replication/replication.zig
//
// Primary-backup replication over the deterministic Raft cluster: the
// user-facing facade for roles, write routing, tiered reads (linearizable vs
// stale), replication-lag observability, bounded waits and failover with a
// hard receipt guarantee.

import (
	"errors"
	"fmt"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/raft"
)

// Index is a 1-based Raft log position (0 = "no entry").
type Index = raft.Index

// Cluster is an alias for the raft simulator cluster.
type Cluster = raft.Cluster

// Sentinel errors for the Raft-backed replication facade.
var (
	// ErrNoLeader reports that no single primary/leader exists right now.
	ErrNoLeader = errors.New("replication: no leader")
	// ErrTimeout reports that a bounded wait exhausted its rounds.
	ErrTimeout = errors.New("replication: timeout")
	// ErrStatusUnavailable reports that the concrete raft.Cluster lacks the
	// status surface needed for lag/sync queries (see ClusterStatus).
	ErrStatusUnavailable = errors.New("replication: raft cluster status unavailable")
)

// Role is the live primary-backup role of one node. Unknown/down nodes have
// no role (see Role's bool return).
type Role uint8

const (
	// RolePrimary is the node is the single live leader.
	RolePrimary Role = iota
	// RoleSecondary is the node is up but not the leader.
	RoleSecondary
)

// Receipt acknowledges a replicated write: Index is committed and applied
// on every reachable node, Primary served it.
type Receipt struct {
	Index   Index
	Primary NodeID
}

// ClusterStatus is the extended status surface the facade needs from the
// Raft cluster to report commit/applied indices and lag. The deterministic
// cluster is expected to satisfy it (NodeUp, NodeAppliedIndex,
// MaxCommitIndex, MaxAppliedIndex); the facade detects it at runtime so the
// base consensus API remains usable without it.
type ClusterStatus interface {
	// NodeUp reports whether id is a live node in the cluster.
	NodeUp(id NodeID) bool
	// NodeAppliedIndex returns the applied log index of id (0 when
	// unknown/down).
	NodeAppliedIndex(id NodeID) Index
	// MaxCommitIndex returns the highest commit index over live nodes (0 when
	// none).
	MaxCommitIndex() Index
	// MaxAppliedIndex returns the highest applied index over live nodes (0
	// when none).
	MaxAppliedIndex() Index
}

// Replication is a borrowing primary-backup handle over a live Raft cluster.
// The caller owns the cluster and must keep it alive.
type Replication struct {
	Cluster        *raft.Cluster
	statusOverride ClusterStatus // test seam / alternate status provider
	disableStatus  bool          // test seam: simulate a cluster without status
}

// NewReplication wraps a live cluster (borrowed; the cluster must outlive
// the handle).
func NewReplication(cluster *raft.Cluster) *Replication {
	return &Replication{Cluster: cluster}
}

// InitReplication is an alias for NewReplication.
func InitReplication(cluster *raft.Cluster) *Replication {
	return NewReplication(cluster)
}

func (r *Replication) status() (ClusterStatus, bool) {
	if r == nil {
		return nil, false
	}
	if r.disableStatus {
		return nil, false
	}
	if r.statusOverride != nil {
		return r.statusOverride, true
	}
	if r.Cluster == nil {
		return nil, false
	}
	s, ok := any(r.Cluster).(ClusterStatus)
	return s, ok
}

// nodeExists reports whether id is a live node in the cluster. When the
// cluster exposes ClusterStatus it is an O(1) liveness query; otherwise it
// falls back to a side-effect-free local read probe (ReadLocal returns
// ErrUnknownNode for down/unknown ids).
func (r *Replication) nodeExists(id NodeID) bool {
	if s, ok := r.status(); ok {
		return s.NodeUp(id)
	}
	if id == 0 {
		return false
	}
	_, err := r.Cluster.ReadLocal(id, raft.EncodeGet(nil))
	return err == nil
}

// Primary returns the live primary id, or 0 when there is no single leader
// (election, tie, or majority loss). Callers must treat 0 as a normal state,
// not an error.
func (r *Replication) Primary() NodeID {
	lid, ok := r.Cluster.Leader()
	if !ok {
		return 0
	}
	return lid
}

// Role returns the live role of id: RolePrimary iff it is the single leader,
// RoleSecondary iff it is up but not leader, and ok=false iff unknown/down.
// Roles are never cached; each call queries the live cluster state.
func (r *Replication) Role(id NodeID) (Role, bool) {
	if !r.nodeExists(id) {
		return 0, false
	}
	lid, ok := r.Cluster.Leader()
	if !ok {
		return RoleSecondary, true
	}
	if lid == id {
		return RolePrimary, true
	}
	return RoleSecondary, true
}

const writeWaitRounds = 200

func mapClusterErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, raft.ErrNoLeader):
		return ErrNoLeader
	case errors.Is(err, raft.ErrTimeout):
		return ErrTimeout
	case errors.Is(err, raft.ErrUnknownNode):
		return ErrUnknownNode
	case errors.Is(err, raft.ErrAlreadyUp):
		return ErrAlreadyUp
	}
	return fmt.Errorf("replication: raft: %w", err)
}

// Write proposes a replicated write on the primary, waits for commit, then
// waits until every reachable node applied it, and returns the receipt.
//
// Failure contract:
//   - ErrNoLeader: no single primary right now; nothing was proposed.
//   - ErrTimeout: commit/apply did not finish in 200 rounds; the entry may
//     still commit later, so retrying the same write is safe, but a receipt
//     is only returned for fully-synced writes.
func (r *Replication) Write(key, value []byte) (Receipt, error) {
	if isReserved(key) {
		return Receipt{}, ErrReservedKey
	}
	op := raft.EncodeSet(key, value)
	p, err := r.Cluster.Propose(op)
	if err != nil {
		return Receipt{}, mapClusterErr(err)
	}
	if err := r.Cluster.WaitCommitted(p.Index, writeWaitRounds); err != nil {
		return Receipt{}, mapClusterErr(err)
	}
	if err := r.Cluster.WaitApplied(p.Index, writeWaitRounds); err != nil {
		return Receipt{}, mapClusterErr(err)
	}
	return Receipt{Index: p.Index, Primary: p.Leader}, nil
}

// Delete proposes a replicated delete (tombstone replicated like any write).
func (r *Replication) Delete(key []byte) (Receipt, error) {
	if isReserved(key) {
		return Receipt{}, ErrReservedKey
	}
	op := raft.EncodeDel(key)
	p, err := r.Cluster.Propose(op)
	if err != nil {
		return Receipt{}, mapClusterErr(err)
	}
	if err := r.Cluster.WaitCommitted(p.Index, writeWaitRounds); err != nil {
		return Receipt{}, mapClusterErr(err)
	}
	if err := r.Cluster.WaitApplied(p.Index, writeWaitRounds); err != nil {
		return Receipt{}, mapClusterErr(err)
	}
	return Receipt{Index: p.Index, Primary: p.Leader}, nil
}

// Read performs a linearizable read routed to the primary via ReadIndex
// (sees every committed write). It fails with ErrNoLeader when there is no
// single primary. A nil value with nil error means absent.
func (r *Replication) Read(key []byte) ([]byte, error) {
	q := raft.EncodeGet(key)
	raw, err := r.Cluster.ReadOnLeader(q, writeWaitRounds)
	if err != nil {
		return nil, mapClusterErr(err)
	}
	return decodeRead(raw)
}

// ReadStale performs a possibly-stale read from one node (any role): cheap
// and quorum-free, but may lag the primary by Lag(id). It fails with
// ErrUnknownNode when id is down or never existed.
func (r *Replication) ReadStale(id NodeID, key []byte) ([]byte, error) {
	if !r.nodeExists(id) {
		return nil, ErrUnknownNode
	}
	q := raft.EncodeGet(key)
	raw, err := r.Cluster.ReadLocal(id, q)
	if err != nil {
		return nil, mapClusterErr(err)
	}
	return decodeRead(raw)
}

// decodeRead decodes a state-machine read result: 0 = absent,
// 1 ++ uvarint(len) ++ value. Malformed buffers fail with ErrCorruption.
func decodeRead(raw []byte) ([]byte, error) {
	if len(raw) < 1 {
		return nil, ErrCorruption
	}
	if raw[0] == 0 {
		return nil, nil
	}
	if raw[0] != 1 {
		return nil, ErrCorruption
	}
	vl, n, err := kv.DecodeUvarint(raw[1:])
	if err != nil {
		return nil, ErrCorruption
	}
	vs, err := kv.CheckedSlice(raw, 1+n, vl)
	if err != nil {
		return nil, ErrCorruption
	}
	if 1+n+len(vs) != len(raw) {
		return nil, ErrCorruption
	}
	return clonePresent(vs), nil
}

// CommitIndex returns the highest commit index over live nodes (0 when none).
// It returns 0 when the cluster does not expose ClusterStatus.
func (r *Replication) CommitIndex() Index {
	s, ok := r.status()
	if !ok {
		return 0
	}
	return s.MaxCommitIndex()
}

// AppliedIndex returns the applied index of one node (0 when unknown/down or
// when the cluster does not expose ClusterStatus).
func (r *Replication) AppliedIndex(id NodeID) Index {
	s, ok := r.status()
	if !ok {
		return 0
	}
	return s.NodeAppliedIndex(id)
}

// Lag returns the replication lag of id in log entries:
// CommitIndex - AppliedIndex, saturating (never underflows). ok is false when
// the node is unknown/down (a dead node is gone, not lagging) and also when
// the cluster lacks ClusterStatus.
func (r *Replication) Lag(id NodeID) (uint64, bool) {
	if !r.nodeExists(id) {
		return 0, false
	}
	s, ok := r.status()
	if !ok {
		return 0, false
	}
	ci := s.MaxCommitIndex()
	ai := s.NodeAppliedIndex(id)
	if ai > ci {
		return 0, true
	}
	return uint64(ci - ai), true
}

// WaitSynced ticks until id has applied index (bounded). It fails with
// ErrUnknownNode when down and ErrTimeout when it cannot catch up in time.
func (r *Replication) WaitSynced(id NodeID, index Index, maxRounds int) error {
	if !r.nodeExists(id) {
		return ErrUnknownNode
	}
	s, ok := r.status()
	if !ok {
		return ErrStatusUnavailable
	}
	for i := 0; i < maxRounds; i++ {
		if s.NodeAppliedIndex(id) >= index {
			return nil
		}
		if err := r.Cluster.Tick(); err != nil {
			return mapClusterErr(err)
		}
	}
	return ErrTimeout
}

// Failover crashes the current primary and waits until a new single primary
// emerges and the cluster settles, returning the new primary.
//
// Every write acked with a Receipt before failover stays readable afterwards
// (Raft commit rule). Uncommitted proposals without a receipt may be lost.
// The killed ex-primary keeps its disk state and can Restart later as a
// secondary.
func (r *Replication) Failover(maxRounds int) (NodeID, error) {
	old, ok := r.Cluster.Leader()
	if !ok {
		return 0, ErrNoLeader
	}
	s, ok := r.status()
	if !ok {
		// Without applied-index visibility the settle wait cannot run; fail
		// before killing anyone instead of silently skipping convergence.
		return 0, ErrStatusUnavailable
	}
	if err := r.Cluster.Kill(old); err != nil {
		return 0, mapClusterErr(err)
	}
	newID, err := r.Cluster.RunUntilLeader(maxRounds)
	if err != nil {
		return 0, mapClusterErr(err)
	}
	if newID == old {
		panic("replication: failover re-elected the killed leader")
	}
	n := maxRounds
	if n > 10 {
		n = 10
	}
	if err := r.Cluster.TickN(n); err != nil {
		return 0, mapClusterErr(err)
	}
	maxApplied := s.MaxAppliedIndex()
	if err := r.Cluster.WaitApplied(maxApplied, maxRounds); err != nil {
		return 0, mapClusterErr(err)
	}
	return newID, nil
}
