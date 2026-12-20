package replication

// ring.go 对应 Zig: src/replication/ring.zig

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sort"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/raft"
)

// Partition is a ring partition index.
type Partition = uint32

const (
	// MaxPartitions is the upper bound on ring partitions.
	MaxPartitions uint32 = 4096
	// DefaultPartitions is the default ring partition count.
	DefaultPartitions uint32 = 64
	// DefaultReplicas is the default replica count.
	DefaultReplicas uint8 = 3
	// MaxReplicas caps replica counts where quorum arithmetic stays meaningful.
	MaxReplicas uint8 = 32
)

// Sentinel errors for the ring control plane, handoff and migration.
var (
	// ErrEmptyMembership reports a voter set with no members.
	ErrEmptyMembership = errors.New("replication: empty membership")
	// ErrBadNodeID reports node id 0.
	ErrBadNodeID = errors.New("replication: bad node id")
	// ErrDuplicateNode reports a duplicated voter id.
	ErrDuplicateNode = errors.New("replication: duplicate node")
	// ErrBadPartitionCount reports a zero or oversized partition count.
	ErrBadPartitionCount = errors.New("replication: bad partition count")
	// ErrBadPartition reports an out-of-range partition index.
	ErrBadPartition = errors.New("replication: bad partition")
	// ErrEmptyPreference reports a zero-length preference-list buffer.
	ErrEmptyPreference = errors.New("replication: empty preference list")
	// ErrBadQuorum reports malformed quorum parameters or a zero replica count.
	ErrBadQuorum = errors.New("replication: bad quorum")
	// ErrWeakQuorum reports r+w <= n (read/write quorums do not overlap).
	ErrWeakQuorum = errors.New("replication: weak quorum")
	// ErrSmallBuffer reports a preference-list output buffer smaller than requested.
	ErrSmallBuffer = errors.New("replication: small buffer")
	// ErrNotEnoughOwners reports fewer distinct owners than requested.
	ErrNotEnoughOwners = errors.New("replication: not enough owners")
	// ErrNotEnoughReplicas reports fewer alive distinct owners than requested.
	ErrNotEnoughReplicas = errors.New("replication: not enough replicas")
	// ErrUnknownOwner reports an id that owns no partition on the ring.
	ErrUnknownOwner = errors.New("replication: unknown owner")
	// ErrRingMismatch reports comparing rings with different partition counts.
	ErrRingMismatch = errors.New("replication: ring mismatch")
	// ErrBadPrefix reports an empty quorum-policy override prefix.
	ErrBadPrefix = errors.New("replication: bad prefix")
	// ErrNotReplicated reports a handoff key absent at the destination.
	ErrNotReplicated = errors.New("replication: not replicated")
	// ErrMismatch reports a handoff key whose destination value differs.
	ErrMismatch = errors.New("replication: handoff value mismatch")
	// ErrBadLimit reports a zero paged-migration key limit.
	ErrBadLimit = errors.New("replication: bad limit")
)

func sortedVoters(voters []NodeID) ([]NodeID, error) {
	if len(voters) == 0 {
		return nil, ErrEmptyMembership
	}
	out := make([]NodeID, len(voters))
	copy(out, voters)
	for _, id := range out {
		if id == 0 {
			return nil, ErrBadNodeID
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	for i := 1; i < len(out); i++ {
		if out[i] == out[i-1] {
			return nil, ErrDuplicateNode
		}
	}
	return out, nil
}

func hashPartition(p Partition) uint64 {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], p)
	return kv.Wyhash(0, b[:])
}

// PartitionForKey returns the partition for key: the Wyhash64 of key modulo
// partitions. Empty keys still land somewhere deterministic.
func PartitionForKey(key []byte, partitions uint32) Partition {
	if partitions == 0 {
		panic("replication: PartitionForKey requires partitions > 0")
	}
	return Partition(kv.Wyhash(0, key) % uint64(partitions))
}

// Move is one ownership handoff: a (partition, old owner, new owner) triple.
// From == To never appears in a plan.
type Move struct {
	Partition Partition
	From      NodeID
	To        NodeID
}

// StagedPlan is a proposed owner table plus the moves it implies, computed
// without touching the live ring. See Ring.StageMembership / CommitPlan.
type StagedPlan struct {
	Partitions uint32
	Owners     []NodeID
	Moves      []Move
}

// Deinit is a compatibility no-op (Go manages memory).
func (p *StagedPlan) Deinit() {}

// Ring is the placement truth plus explicit liveness marks. Owners has
// exactly Partitions entries; Down holds explicitly marked-down members.
type Ring struct {
	Partitions uint32
	Owners     []NodeID
	Down       map[NodeID]bool
}

// BuildRing builds a fresh ring: every partition goes to a deterministic
// owner derived from the sorted voter set. The hash bootstrap is
// deterministic but not minimal-move; membership changes use
// SyncMembership/StageMembership to compute stable claims.
func BuildRing(partitions uint32, voters []NodeID) (*Ring, error) {
	if partitions == 0 || partitions > MaxPartitions {
		return nil, ErrBadPartitionCount
	}
	sorted, err := sortedVoters(voters)
	if err != nil {
		return nil, err
	}
	owners := make([]NodeID, partitions)
	n := uint64(len(sorted))
	for p := Partition(0); p < partitions; p++ {
		h := hashPartition(p)
		owners[p] = sorted[h%n]
	}
	return &Ring{
		Partitions: partitions,
		Owners:     owners,
		Down:       make(map[NodeID]bool),
	}, nil
}

// NewRing is an alias for BuildRing.
func NewRing(partitions uint32, voters []NodeID) (*Ring, error) {
	return BuildRing(partitions, voters)
}

// BuildRingFromVoters builds directly from Raft-confirmed voters. Addresses
// are opaque to placement.
func BuildRingFromVoters(partitions uint32, voters []raft.Voter) (*Ring, error) {
	ids := make([]NodeID, len(voters))
	for i, v := range voters {
		if v.ID == 0 {
			return nil, ErrBadNodeID
		}
		ids[i] = v.ID
	}
	return BuildRing(partitions, ids)
}

// Deinit is a compatibility no-op (Go manages memory).
func (r *Ring) Deinit() {}

// SyncMembership replaces the voter set, adopting a stable claim for the
// existing owners and returning the moves the handoff path must execute.
// The ring is untouched when this fails.
func (r *Ring) SyncMembership(voters []NodeID) ([]Move, error) {
	staged, err := r.StageMembership(voters)
	if err != nil {
		return nil, err
	}
	return r.CommitPlan(staged), nil
}

// StageMembership previews a membership change without touching the live
// ring. The returned plan owns the proposed owners and implied moves.
func (r *Ring) StageMembership(voters []NodeID) (*StagedPlan, error) {
	members, err := sortedVoters(voters)
	if err != nil {
		return nil, err
	}
	owners, err := claimOwners(r.Partitions, r.Owners, members)
	if err != nil {
		return nil, err
	}
	moves := make([]Move, 0)
	for p, from := range r.Owners {
		to := owners[p]
		if from != to {
			moves = append(moves, Move{
				Partition: Partition(p),
				From:      from,
				To:        to,
			})
		}
	}
	return &StagedPlan{
		Partitions: r.Partitions,
		Owners:     owners,
		Moves:      moves,
	}, nil
}

// CommitPlan adopts a staged plan: the live ring takes the proposed owners,
// down marks for departed members are pruned, and the plan's moves are
// returned for the handoff path. The plan is consumed.
func (r *Ring) CommitPlan(plan *StagedPlan) []Move {
	if plan.Partitions != r.Partitions || len(plan.Owners) != int(r.Partitions) {
		panic("replication: staged plan does not match ring shape")
	}
	r.Owners = plan.Owners
	plan.Owners = nil
	if r.Down == nil {
		r.Down = make(map[NodeID]bool)
	}
	for id := range r.Down {
		if !r.ContainsOwner(id) {
			delete(r.Down, id)
		}
	}
	moves := plan.Moves
	plan.Moves = nil
	return moves
}

// ContainsOwner reports whether id owns any partition on the ring.
func (r *Ring) ContainsOwner(id NodeID) bool {
	for _, o := range r.Owners {
		if o == id {
			return true
		}
	}
	return false
}

// Owner returns the owner of partition p, or ErrBadPartition when out of
// range.
func (r *Ring) Owner(p Partition) (NodeID, error) {
	if p >= r.Partitions {
		return 0, ErrBadPartition
	}
	return r.Owners[p], nil
}

// OwnerForKey returns the owner of the partition key hashes to.
func (r *Ring) OwnerForKey(key []byte) NodeID {
	return r.Owners[PartitionForKey(key, r.Partitions)]
}

// DistinctOwners returns the distinct owners in ascending order.
func (r *Ring) DistinctOwners() []NodeID {
	seen := make(map[NodeID]bool)
	out := make([]NodeID, 0)
	for _, o := range r.Owners {
		if !seen[o] {
			seen[o] = true
			out = append(out, o)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// PartitionsOwnedBy returns the partitions owned by id in ascending order.
// Unknown owners fail with ErrUnknownOwner.
func (r *Ring) PartitionsOwnedBy(id NodeID) ([]Partition, error) {
	if !r.ContainsOwner(id) {
		return nil, ErrUnknownOwner
	}
	out := make([]Partition, 0)
	for p, o := range r.Owners {
		if o == id {
			out = append(out, Partition(p))
		}
	}
	return out, nil
}

// PreferenceList fills out with the first distinct owners walking forward
// from key's partition (wrapping). It returns how many were written; fewer
// than len(out) means the ring has fewer distinct owners.
func (r *Ring) PreferenceList(key []byte, out []NodeID) (int, error) {
	if len(out) == 0 {
		return 0, ErrEmptyPreference
	}
	start := PartitionForKey(key, r.Partitions)
	p := start
	steps := uint32(0)
	count := 0
	for steps < r.Partitions && count < len(out) {
		o := r.Owners[p]
		found := false
		for i := 0; i < count; i++ {
			if out[i] == o {
				found = true
				break
			}
		}
		if !found {
			out[count] = o
			count++
		}
		p++
		if p >= r.Partitions {
			p = 0
		}
		steps++
	}
	return count, nil
}

// AlivePreferenceList is PreferenceList skipping explicitly-down members.
func (r *Ring) AlivePreferenceList(key []byte, out []NodeID) (int, error) {
	if len(out) == 0 {
		return 0, ErrEmptyPreference
	}
	start := PartitionForKey(key, r.Partitions)
	p := start
	steps := uint32(0)
	count := 0
	for steps < r.Partitions && count < len(out) {
		o := r.Owners[p]
		if r.Down[o] {
			p++
			if p >= r.Partitions {
				p = 0
			}
			steps++
			continue
		}
		found := false
		for i := 0; i < count; i++ {
			if out[i] == o {
				found = true
				break
			}
		}
		if !found {
			out[count] = o
			count++
		}
		p++
		if p >= r.Partitions {
			p = 0
		}
		steps++
	}
	return count, nil
}

// RequirePreferenceList returns exactly n distinct owners, or a loud error.
func (r *Ring) RequirePreferenceList(key []byte, n int, out []NodeID) ([]NodeID, error) {
	if n <= 0 {
		return nil, ErrBadQuorum
	}
	if len(out) < n {
		return nil, ErrSmallBuffer
	}
	got, err := r.PreferenceList(key, out[:n])
	if err != nil {
		return nil, err
	}
	if got < n {
		return nil, ErrNotEnoughOwners
	}
	return out[:n], nil
}

// RequireAliveTargets returns exactly n distinct alive owners, or a loud
// error.
func (r *Ring) RequireAliveTargets(key []byte, n int, out []NodeID) ([]NodeID, error) {
	if n <= 0 {
		return nil, ErrBadQuorum
	}
	if len(out) < n {
		return nil, ErrSmallBuffer
	}
	got, err := r.AlivePreferenceList(key, out[:n])
	if err != nil {
		return nil, err
	}
	if got < n {
		return nil, ErrNotEnoughReplicas
	}
	return out[:n], nil
}

// MarkDown marks a member explicitly down. Unknown ids fail with
// ErrUnknownNode.
func (r *Ring) MarkDown(id NodeID) error {
	if !r.ContainsOwner(id) {
		return ErrUnknownNode
	}
	if r.Down == nil {
		r.Down = make(map[NodeID]bool)
	}
	r.Down[id] = true
	return nil
}

// MarkUp clears a member's down mark. Unknown ids fail with ErrUnknownNode.
func (r *Ring) MarkUp(id NodeID) error {
	if !r.ContainsOwner(id) {
		return ErrUnknownNode
	}
	delete(r.Down, id)
	return nil
}

// IsUp reports whether id is an owner and not marked down.
func (r *Ring) IsUp(id NodeID) bool {
	return r.ContainsOwner(id) && !r.Down[id]
}

// Coverage is a full-ring scan order starting at a partition, wrapping so
// every partition is visited exactly once.
type Coverage struct {
	Partitions uint32
	Cursor     uint32
	Remaining  uint32
}

// NewCoverage returns a coverage iterator starting at start. Invalid shapes
// panic (programmer error; runtime inputs use validated constructors).
func NewCoverage(partitions, start uint32) *Coverage {
	if partitions == 0 {
		panic("replication: coverage requires partitions > 0")
	}
	if start >= partitions {
		panic("replication: coverage start out of range")
	}
	return &Coverage{Partitions: partitions, Cursor: start, Remaining: partitions}
}

// Next returns the next partition, or ok=false when exhausted.
func (c *Coverage) Next() (Partition, bool) {
	if c.Remaining == 0 {
		return 0, false
	}
	p := c.Cursor
	c.Cursor++
	if c.Cursor >= c.Partitions {
		c.Cursor = 0
	}
	c.Remaining--
	return p, true
}

// PlanHandoff returns the ownership moves between two same-shape rings:
// every partition whose owner differs, once, in ascending partition order.
// Different partition counts fail with ErrRingMismatch.
func PlanHandoff(old, new *Ring) ([]Move, error) {
	if old.Partitions != new.Partitions ||
		len(old.Owners) != int(old.Partitions) ||
		len(new.Owners) != int(new.Partitions) {
		return nil, ErrRingMismatch
	}
	out := make([]Move, 0)
	for p, from := range old.Owners {
		to := new.Owners[p]
		if from != to {
			out = append(out, Move{
				Partition: Partition(p),
				From:      from,
				To:        to,
			})
		}
	}
	return out, nil
}

// claimOwners computes a stable claim for a membership change: keep every
// owner that remains a member, hand orphaned partitions to the least-loaded
// members, then rebalance toward the canonical balance (first partitions%n
// members hold one extra). Deterministic in every tie-break (ascending
// member id, ascending partition).
func claimOwners(partitions uint32, oldOwners []NodeID, members []NodeID) ([]NodeID, error) {
	if len(members) == 0 {
		return nil, ErrEmptyMembership
	}
	np := int(partitions)
	if len(oldOwners) != np {
		return nil, ErrRingMismatch
	}
	n := len(members)
	owners := make([]NodeID, len(oldOwners))
	copy(owners, oldOwners)
	// Orphan partitions whose owner left. 0 is never a valid NodeID, so it
	// is a safe "unclaimed" sentinel inside this function only.
	for i, o := range owners {
		if indexOfNode(members, o) < 0 {
			owners[i] = 0
		}
	}
	base := np / n
	rem := np % n
	counts := make([]int, n)
	targets := make([]int, n)
	for i := 0; i < n; i++ {
		targets[i] = base
		if i < rem {
			targets[i]++
		}
	}
	for _, o := range owners {
		if o == 0 {
			continue
		}
		j := indexOfNode(members, o)
		if j >= 0 {
			counts[j]++
		}
	}
	// Orphans, ascending partition, to the least-loaded under-target
	// member (tie: lowest member).
	for i, o := range owners {
		if o != 0 {
			continue
		}
		best := -1
		for j := 0; j < n; j++ {
			if counts[j] >= targets[j] {
				continue
			}
			if best < 0 || counts[j] < counts[best] {
				best = j
			}
		}
		if best < 0 {
			panic("replication: orphan partition without deficit")
		}
		owners[i] = members[best]
		counts[best]++
	}
	// Rebalance over-target donors into under-target recipients. Donor and
	// recipient are re-picked every step; ties go to the lowest member id,
	// and the moved partition is always the donor's lowest-numbered one.
	for {
		donor := -1
		recip := -1
		for j := 0; j < n; j++ {
			if counts[j] > targets[j] && (donor < 0 || counts[j] > counts[donor]) {
				donor = j
			}
			if counts[j] < targets[j] && (recip < 0 || counts[j] < counts[recip]) {
				recip = j
			}
		}
		if donor < 0 || recip < 0 {
			break
		}
		q := 0
		for owners[q] != members[donor] {
			q++
		}
		owners[q] = members[recip]
		counts[donor]--
		counts[recip]++
	}
	return owners, nil
}

func indexOfNode(ids []NodeID, id NodeID) int {
	for i, v := range ids {
		if v == id {
			return i
		}
	}
	return -1
}

// Quorum holds riak_core-style N/R/W parameters: N replicas coordinate, W
// acks complete a write, R matching reads complete a read. R+W > N is
// required so every read quorum overlaps every write quorum.
type Quorum struct {
	N uint8
	R uint8
	W uint8
}

// NewQuorum validates and constructs a Quorum.
func NewQuorum(n, r, w uint8) (Quorum, error) {
	if n == 0 || n > MaxReplicas {
		return Quorum{}, ErrBadQuorum
	}
	if r == 0 || r > n || w == 0 || w > n {
		return Quorum{}, ErrBadQuorum
	}
	if uint16(r)+uint16(w) <= uint16(n) {
		return Quorum{}, ErrWeakQuorum
	}
	return Quorum{N: n, R: r, W: w}, nil
}

// AcksMet reports whether acks satisfy need. need <= 0 is a caller bug and
// counts as unmet.
func AcksMet(acks, need int) bool {
	if need <= 0 {
		return false
	}
	return acks >= need
}

// QuorumOverride is one per-prefix quorum override.
type QuorumOverride struct {
	Prefix []byte
	Quorum Quorum
}

// QuorumPolicy maps key prefixes (longest-prefix match) to quorum settings,
// falling back to Default.
type QuorumPolicy struct {
	Default   Quorum
	Overrides []QuorumOverride
}

// NewQuorumPolicy returns a policy with Default and no overrides.
func NewQuorumPolicy(def Quorum) *QuorumPolicy {
	return &QuorumPolicy{Default: def}
}

// Deinit is a compatibility no-op (Go manages memory).
func (q *QuorumPolicy) Deinit() {}

// Set installs or replaces the quorum for prefix. Empty prefixes fail with
// ErrBadPrefix.
func (q *QuorumPolicy) Set(prefix []byte, quorum Quorum) error {
	if len(prefix) == 0 {
		return ErrBadPrefix
	}
	for i := range q.Overrides {
		if bytes.Equal(q.Overrides[i].Prefix, prefix) {
			q.Overrides[i].Quorum = quorum
			return nil
		}
	}
	q.Overrides = append(q.Overrides, QuorumOverride{
		Prefix: clonePresent(prefix),
		Quorum: quorum,
	})
	return nil
}

// ForKey returns the quorum for key: longest-prefix override, else Default.
func (q *QuorumPolicy) ForKey(key []byte) Quorum {
	best := q.Default
	bestLen := 0
	for i := range q.Overrides {
		o := &q.Overrides[i]
		if len(o.Prefix) > bestLen && bytes.HasPrefix(key, o.Prefix) {
			best = o.Quorum
			bestLen = len(o.Prefix)
		}
	}
	return best
}

// FoldRing folds f over the whole ring in coverage order starting at start.
// f sees every (partition, owner) exactly once, threading an accumulator.
func FoldRing[Ctx any](ring *Ring, start Partition, ctx Ctx, f func(Ctx, Partition, NodeID) (Ctx, error)) (Ctx, error) {
	var zero Ctx
	if ring == nil || start >= ring.Partitions {
		return zero, ErrBadPartition
	}
	cov := NewCoverage(ring.Partitions, start)
	acc := ctx
	for {
		p, ok := cov.Next()
		if !ok {
			break
		}
		o, err := ring.Owner(p)
		if err != nil {
			return zero, err
		}
		acc, err = f(acc, p, o)
		if err != nil {
			return zero, err
		}
	}
	return acc, nil
}

// RingFingerprint returns the XOR of every partition digest over prefix.
func RingFingerprint(store kv.KvStore, ring *Ring, prefix []byte) (uint64, error) {
	var acc uint64
	for p := Partition(0); p < ring.Partitions; p++ {
		d, err := PartitionDigest(store, ring, p, prefix)
		if err != nil {
			return 0, err
		}
		acc ^= d
	}
	return acc, nil
}

func isReserved(key []byte) bool {
	return len(key) > 0 && key[0] == 0
}

// HandoffStats counts keys seen, collected and skipped during a handoff scan.
type HandoffStats struct {
	Scanned         int
	Collected       int
	SkippedReserved int
}

// HandoffBatch is an owned key set for one handoff destination.
type HandoffBatch struct {
	Keys  []kv.KV
	Stats HandoffStats
}

// Deinit is a compatibility no-op (Go manages memory).
func (b *HandoffBatch) Deinit() {}

// CollectHandoffKeys collects keys under prefix whose current owner is
// newOwner. Reserved keys are counted in SkippedReserved and left in place.
// Unknown owners fail with ErrUnknownOwner.
func CollectHandoffKeys(source kv.KvStore, ring *Ring, newOwner NodeID, prefix []byte) (*HandoffBatch, error) {
	if !ring.ContainsOwner(newOwner) {
		return nil, ErrUnknownOwner
	}
	all, err := source.Scan(prefix)
	if err != nil {
		return nil, err
	}
	out := make([]kv.KV, 0)
	stats := HandoffStats{Scanned: len(all)}
	for _, e := range all {
		if isReserved(e.Key) {
			stats.SkippedReserved++
			continue
		}
		if ring.OwnerForKey(e.Key) != newOwner {
			continue
		}
		out = append(out, kv.KV{
			Key:   clonePresent(e.Key),
			Value: clonePresent(e.Value),
		})
		stats.Collected++
	}
	return &HandoffBatch{Keys: out, Stats: stats}, nil
}

// ApplyHandoffKeys copies a batch to the destination in one atomic backend
// batch.
func ApplyHandoffKeys(dest kv.KvStore, batch *HandoffBatch) error {
	writes := make([]kv.Write, len(batch.Keys))
	for i, e := range batch.Keys {
		writes[i] = kv.Write{Key: e.Key, Value: e.Value}
	}
	return dest.Apply(writes)
}

// VerifyHandoffKeys verifies every batched key is present with identical
// bytes at the destination. First absence fails with ErrNotReplicated; first
// mismatch fails with ErrMismatch.
func VerifyHandoffKeys(dest kv.KvStore, batch *HandoffBatch) error {
	for _, e := range batch.Keys {
		got, err := dest.Get(e.Key)
		if err != nil {
			if errors.Is(err, kv.ErrNotFound) {
				return ErrNotReplicated
			}
			return err
		}
		if !bytes.Equal(got, e.Value) {
			return ErrMismatch
		}
	}
	return nil
}

// CollectPartitionKeys collects one partition's keys under prefix (same
// reserved-key skipping as CollectHandoffKeys). Repair uses this: copy and
// verify, no delete.
func CollectPartitionKeys(source kv.KvStore, ring *Ring, partition Partition, prefix []byte) (*HandoffBatch, error) {
	if partition >= ring.Partitions {
		return nil, ErrBadPartition
	}
	all, err := source.Scan(prefix)
	if err != nil {
		return nil, err
	}
	out := make([]kv.KV, 0)
	stats := HandoffStats{Scanned: len(all)}
	for _, e := range all {
		if isReserved(e.Key) {
			stats.SkippedReserved++
			continue
		}
		if PartitionForKey(e.Key, ring.Partitions) != partition {
			continue
		}
		out = append(out, kv.KV{
			Key:   clonePresent(e.Key),
			Value: clonePresent(e.Value),
		})
		stats.Collected++
	}
	return &HandoffBatch{Keys: out, Stats: stats}, nil
}

// PartitionDigest returns an order-free digest of one partition's live user
// keys under prefix: XOR of per-key Wyhash(key) ^ Wyhash(value). Reserved
// keys are excluded.
func PartitionDigest(store kv.KvStore, ring *Ring, partition Partition, prefix []byte) (uint64, error) {
	if partition >= ring.Partitions {
		return 0, ErrBadPartition
	}
	all, err := store.Scan(prefix)
	if err != nil {
		return 0, err
	}
	var acc uint64
	for _, e := range all {
		if isReserved(e.Key) {
			continue
		}
		if PartitionForKey(e.Key, ring.Partitions) != partition {
			continue
		}
		acc ^= kv.Wyhash(0, e.Key) ^ kv.Wyhash(0, e.Value)
	}
	return acc, nil
}

// DivergentPartitions returns the ascending partitions whose digests differ
// between two stores.
func DivergentPartitions(a, b kv.KvStore, ring *Ring, prefix []byte) ([]Partition, error) {
	out := make([]Partition, 0)
	for p := Partition(0); p < ring.Partitions; p++ {
		da, err := PartitionDigest(a, ring, p, prefix)
		if err != nil {
			return nil, err
		}
		db, err := PartitionDigest(b, ring, p, prefix)
		if err != nil {
			return nil, err
		}
		if da != db {
			out = append(out, p)
		}
	}
	return out, nil
}

// DeleteHandoffKeys deletes a verified batch from the source in one atomic
// backend batch.
func DeleteHandoffKeys(source kv.KvStore, batch *HandoffBatch) error {
	writes := make([]kv.Write, len(batch.Keys))
	for i, e := range batch.Keys {
		writes[i] = kv.Write{Key: e.Key, Value: nil}
	}
	return source.Apply(writes)
}

// PageLimit is the per-page budget for streaming migration: at most MaxKeys
// collected keys, and (when MaxBytes > 0) at most that many key+value bytes.
type PageLimit struct {
	MaxKeys  int
	MaxBytes int
}

// Validate rejects a zero/negative key limit.
func (l PageLimit) Validate() error {
	if l.MaxKeys <= 0 {
		return ErrBadLimit
	}
	if l.MaxBytes < 0 {
		return ErrBadLimit
	}
	return nil
}

// PagedBatch is one streaming-migration page: a batch plus the resume
// cursor. Next is non-nil when more keys may remain (even if it is an empty
// non-nil slice, which resumes after the empty key); nil means the stream is
// exhausted.
type PagedBatch struct {
	Batch HandoffBatch
	Next  []byte
}

// Deinit is a compatibility no-op (Go manages memory).
func (p *PagedBatch) Deinit() {}

func clonePreserveNil(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// CollectHandoffKeysPaged collects one page of newOwner's keys under prefix,
// resuming strictly after startAfter (nil starts at the beginning). Same
// ownership/filter rules as CollectHandoffKeys plus PageLimit caps.
func CollectHandoffKeysPaged(source kv.KvStore, ring *Ring, newOwner NodeID, prefix, startAfter []byte, limit PageLimit) (*PagedBatch, error) {
	if !ring.ContainsOwner(newOwner) {
		return nil, ErrUnknownOwner
	}
	if err := limit.Validate(); err != nil {
		return nil, err
	}
	after := clonePreserveNil(startAfter)
	out := make([]kv.KV, 0)
	stats := HandoffStats{}
	totalBytes := 0
	var next []byte

	scanLimit := limit.MaxKeys
	if scanLimit < 64 {
		scanLimit = 64
	}

	for len(out) < limit.MaxKeys && (limit.MaxBytes == 0 || totalBytes < limit.MaxBytes) {
		page, err := source.ScanPage(prefix, after, scanLimit)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		tookAny := false
		var lastTaken []byte
		for _, e := range page {
			if isReserved(e.Key) {
				stats.SkippedReserved++
				continue
			}
			if ring.OwnerForKey(e.Key) != newOwner {
				continue
			}
			if len(out) >= limit.MaxKeys || (limit.MaxBytes > 0 && totalBytes >= limit.MaxBytes) {
				break // limit hit: unexamined tail is revisited next page
			}
			k := clonePresent(e.Key)
			v := clonePresent(e.Value)
			out = append(out, kv.KV{Key: k, Value: v})
			totalBytes += len(k) + len(v)
			stats.Collected++
			tookAny = true
			lastTaken = k
		}
		stats.Scanned += len(page)
		cursorSrc := lastTaken
		if !tookAny {
			cursorSrc = page[len(page)-1].Key
		}
		after = clonePreserveNil(cursorSrc)
		if !tookAny {
			continue
		}
		if len(out) >= limit.MaxKeys || (limit.MaxBytes > 0 && totalBytes >= limit.MaxBytes) {
			next = clonePreserveNil(after)
			break
		}
	}
	return &PagedBatch{
		Batch: HandoffBatch{Keys: out, Stats: stats},
		Next:  next,
	}, nil
}

// MigrateStats holds totals across a streaming migration.
type MigrateStats struct {
	Pages int
	Keys  int
	Bytes int
}

// MigrateHandoffPaged migrates a whole namespace in bounded pages: per page,
// copy, verify, then delete. Completed pages are verified replicas; a
// verification failure aborts with the source intact for the failed page.
func MigrateHandoffPaged(dest, source kv.KvStore, ring *Ring, newOwner NodeID, prefix []byte, limit PageLimit) (MigrateStats, error) {
	var stats MigrateStats
	var after []byte
	for {
		page, err := CollectHandoffKeysPaged(source, ring, newOwner, prefix, after, limit)
		if err != nil {
			return stats, err
		}
		for _, e := range page.Batch.Keys {
			stats.Bytes += len(e.Key) + len(e.Value)
		}
		stats.Keys += len(page.Batch.Keys)
		stats.Pages++
		if err := ApplyHandoffKeys(dest, &page.Batch); err != nil {
			return stats, err
		}
		if err := VerifyHandoffKeys(dest, &page.Batch); err != nil {
			return stats, err
		}
		if err := DeleteHandoffKeys(source, &page.Batch); err != nil {
			return stats, err
		}
		if page.Next != nil {
			after = clonePreserveNil(page.Next)
		} else {
			break
		}
	}
	return stats, nil
}
