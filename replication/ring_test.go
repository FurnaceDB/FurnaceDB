package replication

// ring_test.go ports src/replication/ring.zig embedded tests and adds
// hostile/boundary coverage.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/raft"
)

func mustRing(t *testing.T, partitions uint32, voters []NodeID) *Ring {
	t.Helper()
	r, err := BuildRing(partitions, voters)
	if err != nil {
		t.Fatalf("BuildRing(%d, %v): %v", partitions, voters, err)
	}
	return r
}

func TestRingRejectsHostileShapes(t *testing.T) {
	if _, err := BuildRing(8, nil); !errors.Is(err, ErrEmptyMembership) {
		t.Fatalf("empty membership = %v, want ErrEmptyMembership", err)
	}
	if _, err := BuildRing(8, []NodeID{1, 0}); !errors.Is(err, ErrBadNodeID) {
		t.Fatalf("zero node = %v, want ErrBadNodeID", err)
	}
	if _, err := BuildRing(8, []NodeID{2, 1, 2}); !errors.Is(err, ErrDuplicateNode) {
		t.Fatalf("duplicate = %v, want ErrDuplicateNode", err)
	}
	if _, err := BuildRing(0, []NodeID{1}); !errors.Is(err, ErrBadPartitionCount) {
		t.Fatalf("zero partitions = %v, want ErrBadPartitionCount", err)
	}
	if _, err := BuildRing(MaxPartitions+1, []NodeID{1}); !errors.Is(err, ErrBadPartitionCount) {
		t.Fatalf("too many partitions = %v, want ErrBadPartitionCount", err)
	}
	r0 := mustRing(t, 8, []NodeID{1})
	if _, err := r0.Owner(8); !errors.Is(err, ErrBadPartition) {
		t.Fatalf("owner(8) = %v, want ErrBadPartition", err)
	}
	r := mustRing(t, 8, []NodeID{1})
	if _, err := r.PreferenceList([]byte("k"), nil); !errors.Is(err, ErrEmptyPreference) {
		t.Fatalf("empty preference buffer = %v, want ErrEmptyPreference", err)
	}
	if _, err := r.Owner(9); !errors.Is(err, ErrBadPartition) {
		t.Fatalf("owner(9) = %v, want ErrBadPartition", err)
	}
	if _, err := r.PartitionsOwnedBy(7); !errors.Is(err, ErrUnknownOwner) {
		t.Fatalf("partitionsOwnedBy(7) = %v, want ErrUnknownOwner", err)
	}
	if err := r.MarkDown(7); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("markDown(7) = %v, want ErrUnknownNode", err)
	}
	if err := r.MarkUp(7); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("markUp(7) = %v, want ErrUnknownNode", err)
	}
}

func TestRingBuildFromVotersMirrorsRaftMembership(t *testing.T) {
	voters := []raft.Voter{
		{ID: 3, Addr: []byte{}},
		{ID: 1, Addr: []byte{}},
		{ID: 2, Addr: []byte{}},
	}
	ring, err := BuildRingFromVoters(16, voters)
	if err != nil {
		t.Fatalf("BuildRingFromVoters: %v", err)
	}
	defer ring.Deinit()
	owners := ring.DistinctOwners()
	if len(owners) != 3 || owners[0] != 1 || owners[1] != 2 || owners[2] != 3 {
		t.Fatalf("distinct owners = %v, want [1 2 3]", owners)
	}
	bad := []raft.Voter{{ID: 0, Addr: []byte{}}}
	if _, err := BuildRingFromVoters(8, bad); !errors.Is(err, ErrBadNodeID) {
		t.Fatalf("bad voter id = %v, want ErrBadNodeID", err)
	}
	if _, err := BuildRingFromVoters(8, nil); !errors.Is(err, ErrEmptyMembership) {
		t.Fatalf("empty voters = %v, want ErrEmptyMembership", err)
	}
}

func TestPlacementIsDeterministicAndPreflistsWalkForward(t *testing.T) {
	voters := []NodeID{1, 2, 3}
	a := mustRing(t, 32, voters)
	defer a.Deinit()
	b := mustRing(t, 32, voters)
	defer b.Deinit()
	if !slicesEqual(a.Owners, b.Owners) {
		t.Fatal("placement owners are not deterministic")
	}
	keys := [][]byte{
		{},
		[]byte("k"),
		[]byte("user/1"),
		[]byte("user/2"),
		[]byte("a-very-long-key-xxxxxxxxxxxxxxxx"),
	}
	for _, k := range keys {
		o1 := a.OwnerForKey(k)
		o2 := b.OwnerForKey(k)
		if o1 != o2 {
			t.Fatalf("ownerForKey(%q) differs: %d vs %d", k, o1, o2)
		}
		if !a.ContainsOwner(o1) {
			t.Fatalf("owner %d not a voter", o1)
		}
		var buf [3]NodeID
		n, err := a.PreferenceList(k, buf[:])
		if err != nil || n != 3 {
			t.Fatalf("preferenceList(%q) = %d, %v; want 3", k, n, err)
		}
		if buf[0] != o1 {
			t.Fatalf("preflist[0] = %d, want owner %d", buf[0], o1)
		}
		if buf[0] == buf[1] || buf[1] == buf[2] || buf[0] == buf[2] {
			t.Fatalf("preflist not distinct: %v", buf)
		}
		strict, err := a.RequirePreferenceList(k, 3, buf[:])
		if err != nil || len(strict) != 3 {
			t.Fatalf("requirePreferenceList = %v, %v", strict, err)
		}
		var wide [4]NodeID
		if _, err := a.RequirePreferenceList(k, 4, wide[:]); !errors.Is(err, ErrNotEnoughOwners) {
			t.Fatalf("requirePreferenceList(4) = %v, want ErrNotEnoughOwners", err)
		}
		var small [2]NodeID
		if _, err := a.RequirePreferenceList(k, 3, small[:]); !errors.Is(err, ErrSmallBuffer) {
			t.Fatalf("requirePreferenceList(3, small) = %v, want ErrSmallBuffer", err)
		}
		if _, err := a.RequirePreferenceList(k, 0, small[:]); !errors.Is(err, ErrBadQuorum) {
			t.Fatalf("requirePreferenceList(0) = %v, want ErrBadQuorum", err)
		}
		if _, err := a.RequirePreferenceList(k, -1, small[:]); !errors.Is(err, ErrBadQuorum) {
			t.Fatalf("requirePreferenceList(-1) = %v, want ErrBadQuorum", err)
		}
	}
}

func TestSyncMembershipIsStableBalancedCompleteAndPrunes(t *testing.T) {
	ring := mustRing(t, 12, []NodeID{1, 2, 3})
	defer ring.Deinit()
	before := append([]NodeID(nil), ring.Owners...)
	if err := ring.MarkDown(2); err != nil {
		t.Fatalf("MarkDown(2): %v", err)
	}
	moves, err := ring.SyncMembership([]NodeID{1, 2, 3, 4})
	if err != nil {
		t.Fatalf("SyncMembership join: %v", err)
	}
	if len(moves) == 0 {
		t.Fatal("join produced no moves")
	}
	for _, m := range moves {
		if m.From == m.To {
			t.Fatalf("no-op move listed: %+v", m)
		}
		if m.From != 1 && m.From != 2 && m.From != 3 {
			t.Fatalf("move from unknown member: %+v", m)
		}
		if m.To != 1 && m.To != 2 && m.To != 3 && m.To != 4 {
			t.Fatalf("move to unknown member: %+v", m)
		}
		if before[m.Partition] != m.From {
			t.Fatalf("move source %d != before owner %d at p%d", m.From, before[m.Partition], m.Partition)
		}
	}
	staged, err := ring.StageMembership([]NodeID{1, 2, 3, 4})
	if err != nil {
		t.Fatalf("StageMembership repeat: %v", err)
	}
	defer staged.Deinit()
	if len(staged.Moves) != 0 {
		t.Fatalf("already applied stage has %d moves, want 0", len(staged.Moves))
	}
	var counts [4]int
	for _, o := range ring.Owners {
		counts[o-1]++
	}
	for i, c := range counts {
		if c != 3 {
			t.Fatalf("member %d holds %d partitions, want 3 (counts=%v)", i+1, c, counts)
		}
	}
	listed := 0
	for p, o := range before {
		if o != ring.Owners[p] {
			listed++
		}
	}
	if listed != len(moves) {
		t.Fatalf("plan completeness: %d changed, %d listed", listed, len(moves))
	}
	if !ring.Down[2] {
		t.Fatal("down mark for still-member 2 was lost")
	}
	mid := append([]NodeID(nil), ring.Owners...)
	moves2, err := ring.SyncMembership([]NodeID{1, 2, 4})
	if err != nil {
		t.Fatalf("SyncMembership leave: %v", err)
	}
	orphans := 0
	for p, o := range mid {
		if o != 3 {
			continue
		}
		orphans++
		found := false
		for _, m := range moves2 {
			if m.Partition == Partition(p) {
				found = true
				if m.From != 3 || m.To == 3 {
					t.Fatalf("orphan move bad: %+v", m)
				}
			}
		}
		if !found {
			t.Fatalf("orphan partition %d not listed in moves2", p)
		}
	}
	if orphans == 0 {
		t.Fatal("expected member 3 to own some partitions before leaving")
	}
	for _, m := range moves2 {
		o, err := ring.Owner(m.Partition)
		if err != nil || o != m.To {
			t.Fatalf("after commit owner(%d)=%d,%v want %d", m.Partition, o, err, m.To)
		}
	}
	if ring.Down[3] {
		t.Fatal("down mark for departed member 3 was not pruned")
	}
	var counts2 [5]int
	for _, o := range ring.Owners {
		counts2[o-1]++
	}
	if counts2[0] != 4 || counts2[1] != 4 || counts2[2] != 0 || counts2[3] != 4 {
		t.Fatalf("balance after leave = %v, want [4 4 0 4]", counts2)
	}
	other := mustRing(t, 16, []NodeID{1, 2})
	defer other.Deinit()
	if _, err := PlanHandoff(ring, other); !errors.Is(err, ErrRingMismatch) {
		t.Fatalf("PlanHandoff mismatch = %v, want ErrRingMismatch", err)
	}
}

func TestStagePreviewsWithoutTouchingCommitAdopts(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2})
	defer ring.Deinit()
	before := append([]NodeID(nil), ring.Owners...)
	staged, err := ring.StageMembership([]NodeID{1, 2, 3})
	if err != nil {
		t.Fatalf("StageMembership: %v", err)
	}
	defer staged.Deinit()
	if !slicesEqual(before, ring.Owners) {
		t.Fatal("stage mutated live ring")
	}
	if staged.Partitions != 8 || len(staged.Owners) != 8 {
		t.Fatalf("staged shape = %d/%d, want 8/8", staged.Partitions, len(staged.Owners))
	}
	for _, m := range staged.Moves {
		if before[m.Partition] != m.From {
			t.Fatalf("preview move from %d != live %d", m.From, before[m.Partition])
		}
	}
	wantMoves := len(staged.Moves)
	wantOwners := append([]NodeID(nil), staged.Owners...)
	moves := ring.CommitPlan(staged)
	if len(moves) != wantMoves {
		t.Fatalf("commit moves = %d, want %d", len(moves), wantMoves)
	}
	if !slicesEqual(wantOwners, ring.Owners) {
		t.Fatal("commit did not adopt staged owners")
	}
	for _, m := range moves {
		if ring.Owners[m.Partition] != m.To {
			t.Fatalf("move %+v disagrees with committed owners", m)
		}
	}
	staged2, err := ring.StageMembership([]NodeID{1, 2, 3})
	if err != nil {
		t.Fatalf("StageMembership repeat: %v", err)
	}
	defer staged2.Deinit()
	if len(staged2.Moves) != 0 {
		t.Fatalf("already applied stage has %d moves", len(staged2.Moves))
	}
	steady := append([]NodeID(nil), ring.Owners...)
	if _, err := ring.StageMembership(nil); !errors.Is(err, ErrEmptyMembership) {
		t.Fatalf("stage empty = %v, want ErrEmptyMembership", err)
	}
	if _, err := ring.StageMembership([]NodeID{1, 1}); !errors.Is(err, ErrDuplicateNode) {
		t.Fatalf("stage duplicate = %v, want ErrDuplicateNode", err)
	}
	if _, err := ring.StageMembership([]NodeID{1, 0}); !errors.Is(err, ErrBadNodeID) {
		t.Fatalf("stage zero id = %v, want ErrBadNodeID", err)
	}
	if !slicesEqual(steady, ring.Owners) {
		t.Fatal("hostile stage mutated live ring")
	}
}

func TestAlivePreflistsSkipDownMembersAndFailLoudlyWhenShort(t *testing.T) {
	ring := mustRing(t, 16, []NodeID{1, 2, 3})
	defer ring.Deinit()
	if err := ring.MarkDown(1); err != nil {
		t.Fatalf("MarkDown(1): %v", err)
	}
	if err := ring.MarkDown(2); err != nil {
		t.Fatalf("MarkDown(2): %v", err)
	}
	var buf [3]NodeID
	if _, err := ring.RequireAliveTargets([]byte("any-key"), 2, buf[:]); !errors.Is(err, ErrNotEnoughReplicas) {
		t.Fatalf("requireAliveTargets(2) = %v, want ErrNotEnoughReplicas", err)
	}
	one, err := ring.RequireAliveTargets([]byte("any-key"), 1, buf[:])
	if err != nil || len(one) != 1 || one[0] != 3 {
		t.Fatalf("requireAliveTargets(1) = %v, %v; want [3]", one, err)
	}
	if err := ring.MarkUp(1); err != nil {
		t.Fatalf("MarkUp(1): %v", err)
	}
	two, err := ring.RequireAliveTargets([]byte("any-key"), 2, buf[:])
	if err != nil || len(two) != 2 {
		t.Fatalf("requireAliveTargets(2) after heal = %v, %v", two, err)
	}
	if _, err := ring.RequireAliveTargets([]byte("any-key"), 0, buf[:]); !errors.Is(err, ErrBadQuorum) {
		t.Fatalf("requireAliveTargets(0) = %v, want ErrBadQuorum", err)
	}
	var small [1]NodeID
	if _, err := ring.RequireAliveTargets([]byte("any-key"), 2, small[:]); !errors.Is(err, ErrSmallBuffer) {
		t.Fatalf("requireAliveTargets small = %v, want ErrSmallBuffer", err)
	}
	if !ring.IsUp(1) || !ring.IsUp(3) || ring.IsUp(2) {
		t.Fatalf("IsUp mismatch: 1=%v 2=%v 3=%v", ring.IsUp(1), ring.IsUp(2), ring.IsUp(3))
	}
}

func TestQuorumParametersRejectWeakAndMalformedSettings(t *testing.T) {
	q, err := NewQuorum(3, 2, 2)
	if err != nil || q.N != 3 || q.R != 2 || q.W != 2 {
		t.Fatalf("NewQuorum(3,2,2) = %+v, %v", q, err)
	}
	if !AcksMet(2, 2) {
		t.Fatal("acksMet(2,2) false")
	}
	if AcksMet(1, 2) {
		t.Fatal("acksMet(1,2) true")
	}
	if AcksMet(5, 0) {
		t.Fatal("acksMet(5,0) true, want false")
	}
	cases := []struct {
		n, r, w uint8
		want    error
	}{
		{0, 1, 1, ErrBadQuorum},
		{3, 0, 3, ErrBadQuorum},
		{3, 4, 1, ErrBadQuorum},
		{3, 1, 1, ErrWeakQuorum},
		{2, 1, 1, ErrWeakQuorum},
		{MaxReplicas + 1, 1, 1, ErrBadQuorum},
		{3, 2, 0, ErrBadQuorum},
		{3, 2, 4, ErrBadQuorum},
	}
	for _, tc := range cases {
		if _, err := NewQuorum(tc.n, tc.r, tc.w); !errors.Is(err, tc.want) {
			t.Errorf("NewQuorum(%d,%d,%d) = %v, want %v", tc.n, tc.r, tc.w, err, tc.want)
		}
	}
	// Strict overlap boundary: r+w == n+1 is valid.
	if _, err := NewQuorum(3, 1, 3); err != nil {
		t.Fatalf("NewQuorum(3,1,3): %v", err)
	}
	if _, err := NewQuorum(3, 2, 2); err != nil {
		t.Fatalf("NewQuorum(3,2,2): %v", err)
	}
	if _, err := NewQuorum(2, 1, 2); err != nil {
		t.Fatalf("NewQuorum(2,1,2): %v", err)
	}
}

func TestQuorumPolicyMatchesLongestPrefixElseDefault(t *testing.T) {
	def, _ := NewQuorum(3, 2, 2)
	pol := NewQuorumPolicy(def)
	defer pol.Deinit()
	if got := pol.ForKey([]byte("cold/k")); got.R != 2 {
		t.Fatalf("default r = %d, want 2", got.R)
	}
	q5, _ := NewQuorum(5, 3, 3)
	if err := pol.Set([]byte("hot/"), q5); err != nil {
		t.Fatalf("Set hot/: %v", err)
	}
	qVip, _ := NewQuorum(5, 4, 4)
	if err := pol.Set([]byte("hot/vip/"), qVip); err != nil {
		t.Fatalf("Set hot/vip/: %v", err)
	}
	if got := pol.ForKey([]byte("hot/k")); got.W != 3 {
		t.Fatalf("hot/k w = %d, want 3", got.W)
	}
	if got := pol.ForKey([]byte("hot/vip/k")); got.R != 4 {
		t.Fatalf("hot/vip/k r = %d, want 4", got.R)
	}
	if got := pol.ForKey([]byte("cold/k")); got.W != 2 {
		t.Fatalf("cold/k w = %d, want 2", got.W)
	}
	if got := pol.ForKey([]byte("ho")); got.W != 2 {
		t.Fatalf("ho (no prefix match) w = %d, want 2", got.W)
	}
	// Replace, don't duplicate.
	q3, _ := NewQuorum(3, 2, 2)
	if err := pol.Set([]byte("hot/"), q3); err != nil {
		t.Fatalf("replace hot/: %v", err)
	}
	if got := pol.ForKey([]byte("hot/k")); got.W != 2 {
		t.Fatalf("hot/k replaced w = %d, want 2", got.W)
	}
	if len(pol.Overrides) != 2 {
		t.Fatalf("overrides = %d, want 2", len(pol.Overrides))
	}
	if err := pol.Set(nil, q3); !errors.Is(err, ErrBadPrefix) {
		t.Fatalf("Set empty = %v, want ErrBadPrefix", err)
	}
	if err := pol.Set([]byte{}, q3); !errors.Is(err, ErrBadPrefix) {
		t.Fatalf("Set empty slice = %v, want ErrBadPrefix", err)
	}
}

func TestFoldRingVisitsEveryPartitionOnceFingerprintAgreesIffConverged(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2})
	defer ring.Deinit()
	type ctx struct {
		count    int
		ownersOK bool
	}
	done, err := FoldRing(ring, 3, ctx{ownersOK: true}, func(c ctx, p Partition, o NodeID) (ctx, error) {
		return ctx{
			count:    c.count + 1,
			ownersOK: c.ownersOK && (o == 1 || o == 2) && p < 8,
		}, nil
	})
	if err != nil || done.count != 8 || !done.ownersOK {
		t.Fatalf("foldRing = %+v, %v", done, err)
	}
	if _, err := FoldRing(ring, 8, ctx{ownersOK: true}, func(c ctx, p Partition, o NodeID) (ctx, error) {
		return c, nil
	}); !errors.Is(err, ErrBadPartition) {
		t.Fatalf("foldRing bad start = %v, want ErrBadPartition", err)
	}
	ma := kv.NewMemStore()
	mb := kv.NewMemStore()
	if err := kv.StorePut(ma, []byte("u/k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := kv.StorePut(mb, []byte("u/k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	fa, err := RingFingerprint(ma, ring, []byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	fb, err := RingFingerprint(mb, ring, []byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	if fa != fb {
		t.Fatalf("fingerprints differ for converged stores: %x vs %x", fa, fb)
	}
	if err := kv.StorePut(mb, []byte("u/k1"), []byte("evil")); err != nil {
		t.Fatal(err)
	}
	fb, err = RingFingerprint(mb, ring, []byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	if fa == fb {
		t.Fatal("fingerprints agree after tamper")
	}
	// Reserved keys are excluded from partition digests/fingerprints.
	if err := kv.StorePut(ma, []byte("\x00__raft__/term"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	fa2, err := RingFingerprint(ma, ring, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fa != fa2 {
		t.Fatal("reserved key changed fingerprint")
	}
}

func TestFoldRingCallbackErrorAborts(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2})
	defer ring.Deinit()
	boom := errors.New("boom")
	calls := 0
	_, err := FoldRing(ring, 0, 0, func(acc int, p Partition, o NodeID) (int, error) {
		calls++
		if calls == 3 {
			return 0, boom
		}
		return acc + 1, nil
	})
	if !errors.Is(err, boom) {
		t.Fatalf("FoldRing callback error = %v, want boom", err)
	}
	if calls != 3 {
		t.Fatalf("FoldRing kept calling after error: calls=%d, want 3", calls)
	}
}

func TestPagedHandoffEmptyKeyCursorIsNonNil(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2, 3})
	defer ring.Deinit()
	src := kv.NewMemStore()
	if err := kv.StorePut(src, []byte{}, []byte("v")); err != nil {
		t.Fatal(err)
	}
	owner := ring.OwnerForKey(nil)
	page, err := CollectHandoffKeysPaged(src, ring, owner, nil, nil, PageLimit{MaxKeys: 1})
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if len(page.Batch.Keys) != 1 || len(page.Batch.Keys[0].Key) != 0 || string(page.Batch.Keys[0].Value) != "v" {
		t.Fatalf("first page keys = %+v, want one empty key with v", page.Batch.Keys)
	}
	// A page that took the empty key must still return a non-nil cursor so
	// the driver resumes strictly after it.
	if page.Next == nil || len(page.Next) != 0 {
		t.Fatalf("Next = %#v, want non-nil empty slice", page.Next)
	}
	page2, err := CollectHandoffKeysPaged(src, ring, owner, nil, page.Next, PageLimit{MaxKeys: 1})
	if err != nil {
		t.Fatalf("second page: %v", err)
	}
	if len(page2.Batch.Keys) != 0 || page2.Next != nil {
		t.Fatalf("second page keys=%d next=%#v, want exhausted", len(page2.Batch.Keys), page2.Next)
	}
}

func TestCoverageVisitsEveryPartitionExactlyOnce(t *testing.T) {
	c := NewCoverage(8, 5)
	var seen [8]bool
	count := 0
	wantOrder := []Partition{5, 6, 7, 0, 1, 2, 3, 4}
	for {
		p, ok := c.Next()
		if !ok {
			break
		}
		if seen[p] {
			t.Fatalf("partition %d visited twice", p)
		}
		if int(p) != int(wantOrder[count]) {
			t.Fatalf("visit %d = %d, want %d", count, p, wantOrder[count])
		}
		seen[p] = true
		count++
	}
	if count != 8 {
		t.Fatalf("count = %d, want 8", count)
	}
	for i, s := range seen {
		if !s {
			t.Fatalf("partition %d not visited", i)
		}
	}
	if p, ok := c.Next(); ok {
		t.Fatalf("exhausted coverage returned %d", p)
	}
}

func TestPagedMigrationMovesNamespaceInBoundedChunksWithResume(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2, 3})
	defer ring.Deinit()
	src := kv.NewMemStore()
	dst := kv.NewMemStore()
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("u/k%02d", i)
		v := fmt.Sprintf("v%02d", i)
		if err := kv.StorePut(src, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	first, err := CollectHandoffKeysPaged(src, ring, 2, []byte("u/"), nil, PageLimit{MaxKeys: 3})
	if err != nil {
		t.Fatalf("CollectHandoffKeysPaged: %v", err)
	}
	defer first.Deinit()
	if len(first.Batch.Keys) > 3 {
		t.Fatalf("first page has %d keys, cap 3", len(first.Batch.Keys))
	}
	if first.Next == nil {
		t.Fatal("first page Next nil, want resume cursor")
	}
	for _, e := range first.Batch.Keys {
		if ring.OwnerForKey(e.Key) != 2 {
			t.Fatalf("first page key %q owner %d != 2", e.Key, ring.OwnerForKey(e.Key))
		}
	}
	stats, err := MigrateHandoffPaged(dst, src, ring, 2, []byte("u/"), PageLimit{MaxKeys: 3})
	if err != nil {
		t.Fatalf("MigrateHandoffPaged: %v", err)
	}
	if stats.Pages < 1 {
		t.Fatalf("pages = %d, want >= 1", stats.Pages)
	}
	want := 0
	for j := 0; j < 20; j++ {
		k := fmt.Sprintf("u/k%02d", j)
		if ring.OwnerForKey([]byte(k)) == 2 {
			want++
		}
	}
	if stats.Keys != want {
		t.Fatalf("moved keys = %d, want %d", stats.Keys, want)
	}
	if want == 0 {
		t.Fatal("test data has no owner-2 keys")
	}
	rest, err := src.Scan([]byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range rest {
		if ring.OwnerForKey(e.Key) == 2 {
			t.Fatalf("source still holds owner-2 key %q", e.Key)
		}
	}
	atDst, err := dst.Scan([]byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	if len(atDst) != want {
		t.Fatalf("destination holds %d keys, want %d", len(atDst), want)
	}
	for _, e := range atDst {
		if ring.OwnerForKey(e.Key) != 2 {
			t.Fatalf("destination holds non-owner-2 key %q", e.Key)
		}
	}
	// Hostile limits and owners fail loudly.
	if _, err := CollectHandoffKeysPaged(src, ring, 2, []byte("u/"), nil, PageLimit{MaxKeys: 0}); !errors.Is(err, ErrBadLimit) {
		t.Fatalf("maxKeys 0 = %v, want ErrBadLimit", err)
	}
	if _, err := CollectHandoffKeysPaged(src, ring, 2, []byte("u/"), nil, PageLimit{MaxKeys: -1}); !errors.Is(err, ErrBadLimit) {
		t.Fatalf("maxKeys -1 = %v, want ErrBadLimit", err)
	}
	if _, err := CollectHandoffKeysPaged(src, ring, 9, []byte("u/"), nil, PageLimit{MaxKeys: 3}); !errors.Is(err, ErrUnknownOwner) {
		t.Fatalf("unknown owner = %v, want ErrUnknownOwner", err)
	}
}

func TestPagedMigrationByteBudgetAndResumeCursors(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2, 3})
	defer ring.Deinit()
	src := kv.NewMemStore()
	dst := kv.NewMemStore()
	// Generate enough keys owned by node 2 so paging has multiple pages.
	var keys []string
	for i := 0; len(keys) < 12 && i < 5000; i++ {
		k := fmt.Sprintf("u/b%04d", i)
		if ring.OwnerForKey([]byte(k)) == 2 {
			keys = append(keys, k)
		}
	}
	if len(keys) < 12 {
		t.Fatalf("could not generate enough owner-2 keys: %d", len(keys))
	}
	for i, k := range keys[:12] {
		if err := kv.StorePut(src, []byte(k), []byte(fmt.Sprintf("val-%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// Byte cap: each key+value is 4+6 = 10 bytes; cap 20 takes two keys.
	page, err := CollectHandoffKeysPaged(src, ring, 2, []byte("u/"), nil, PageLimit{MaxKeys: 100, MaxBytes: 20})
	if err != nil {
		t.Fatal(err)
	}
	defer page.Deinit()
	if len(page.Batch.Keys) != 2 {
		t.Fatalf("byte-capped page took %d keys, want 2", len(page.Batch.Keys))
	}
	if page.Next == nil {
		t.Fatal("byte-capped page Next nil")
	}
	if !bytes.Equal(page.Next, page.Batch.Keys[len(page.Batch.Keys)-1].Key) {
		t.Fatalf("next cursor %q != last taken %q", page.Next, page.Batch.Keys[len(page.Batch.Keys)-1].Key)
	}
	// Resume from the page cursor: strictly after the last taken key.
	page2, err := CollectHandoffKeysPaged(src, ring, 2, []byte("u/"), page.Next, PageLimit{MaxKeys: 100, MaxBytes: 20})
	if err != nil {
		t.Fatal(err)
	}
	defer page2.Deinit()
	if len(page2.Batch.Keys) == 0 {
		t.Fatal("resumed page empty")
	}
	for _, e := range page2.Batch.Keys {
		if bytes.Compare(e.Key, page.Next) <= 0 {
			t.Fatalf("resumed page key %q <= cursor %q", e.Key, page.Next)
		}
	}
	stats, err := MigrateHandoffPaged(dst, src, ring, 2, []byte("u/"), PageLimit{MaxKeys: 100, MaxBytes: 20})
	if err != nil {
		t.Fatalf("byte-budget migration: %v", err)
	}
	if stats.Keys != 12 || stats.Bytes != 156 {
		t.Fatalf("migration stats = %+v, want keys=12 bytes=156", stats)
	}
	if stats.Pages < 6 {
		t.Fatalf("byte-budget pages = %d, want >= 6", stats.Pages)
	}
	rest, err := src.Scan([]byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != 0 {
		t.Fatalf("source left %d keys", len(rest))
	}
}

func TestAntiEntropyFindsExactlyDivergentPartitionsAndRepairsThem(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2})
	defer ring.Deinit()
	a := kv.NewMemStore()
	b := kv.NewMemStore()
	for i := 0; i < 16; i++ {
		k := fmt.Sprintf("u/k%02d", i)
		v := fmt.Sprintf("v%02d", i)
		if err := kv.StorePut(a, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		if err := kv.StorePut(b, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	clean, err := DivergentPartitions(a, b, ring, []byte("u/"))
	if err != nil || len(clean) != 0 {
		t.Fatalf("clean divergent partitions = %v, %v", clean, err)
	}
	if err := kv.StorePut(b, []byte("u/k03"), []byte("evil")); err != nil {
		t.Fatal(err)
	}
	if err := kv.StoreDel(b, []byte("u/k07")); err != nil {
		t.Fatal(err)
	}
	bad, err := DivergentPartitions(a, b, ring, []byte("u/"))
	if err != nil {
		t.Fatalf("DivergentPartitions: %v", err)
	}
	p3 := PartitionForKey([]byte("u/k03"), 8)
	p7 := PartitionForKey([]byte("u/k07"), 8)
	if p3 == p7 {
		t.Fatalf("test keys hash to the same partition %d; pick different keys", p3)
	}
	want := []Partition{p3, p7}
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
	if !partitionsEqual(want, bad) {
		t.Fatalf("divergent partitions = %v, want %v", bad, want)
	}
	for _, p := range bad {
		batch, err := CollectPartitionKeys(a, ring, p, []byte("u/"))
		if err != nil {
			t.Fatalf("CollectPartitionKeys(%d): %v", p, err)
		}
		if err := ApplyHandoffKeys(b, batch); err != nil {
			t.Fatalf("ApplyHandoffKeys(%d): %v", p, err)
		}
		if err := VerifyHandoffKeys(b, batch); err != nil {
			t.Fatalf("VerifyHandoffKeys(%d): %v", p, err)
		}
		batch.Deinit()
	}
	clean2, err := DivergentPartitions(a, b, ring, []byte("u/"))
	if err != nil || len(clean2) != 0 {
		t.Fatalf("after repair divergent partitions = %v, %v", clean2, err)
	}
	if _, err := PartitionDigest(a, ring, 8, []byte("u/")); !errors.Is(err, ErrBadPartition) {
		t.Fatalf("PartitionDigest(8) = %v, want ErrBadPartition", err)
	}
	if _, err := CollectPartitionKeys(a, ring, 99, []byte("u/")); !errors.Is(err, ErrBadPartition) {
		t.Fatalf("CollectPartitionKeys(99) = %v, want ErrBadPartition", err)
	}
}

func TestOwnershipHandoffCopiesVerifiesThenDeletesOneNamespace(t *testing.T) {
	old := mustRing(t, 8, []NodeID{1, 2})
	defer old.Deinit()
	newRing := mustRing(t, 8, []NodeID{1, 2, 3})
	defer newRing.Deinit()
	moves, err := PlanHandoff(old, newRing)
	if err != nil || len(moves) == 0 {
		t.Fatalf("PlanHandoff = %v, %v; want non-empty", moves, err)
	}
	src := kv.NewMemStore()
	dst := kv.NewMemStore()
	for i := 0; i < 24; i++ {
		k := fmt.Sprintf("u/k%02d", i)
		v := fmt.Sprintf("v%02d", i)
		if err := kv.StorePut(src, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if err := kv.StorePut(src, []byte("\x00__raft__/term"), []byte("t")); err != nil {
		t.Fatal(err)
	}
	if err := kv.StorePut(src, []byte("other/k"), []byte("untouched")); err != nil {
		t.Fatal(err)
	}
	batch, err := CollectHandoffKeys(src, newRing, 3, []byte("u/"))
	if err != nil {
		t.Fatalf("CollectHandoffKeys: %v", err)
	}
	defer batch.Deinit()
	if batch.Stats.Collected == 0 {
		t.Fatal("collected nothing")
	}
	if batch.Stats.SkippedReserved != 0 {
		t.Fatalf("skipped_reserved = %d, want 0 (reserved key is outside prefix)", batch.Stats.SkippedReserved)
	}
	if err := ApplyHandoffKeys(dst, batch); err != nil {
		t.Fatalf("ApplyHandoffKeys: %v", err)
	}
	if err := VerifyHandoffKeys(dst, batch); err != nil {
		t.Fatalf("VerifyHandoffKeys: %v", err)
	}
	if err := DeleteHandoffKeys(src, batch); err != nil {
		t.Fatalf("DeleteHandoffKeys: %v", err)
	}
	rest, err := src.Scan([]byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range rest {
		if newRing.OwnerForKey(e.Key) == 3 {
			t.Fatalf("source still holds owner-3 key %q", e.Key)
		}
	}
	atDst, err := dst.Scan([]byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rest)+len(atDst) != 24 {
		t.Fatalf("namespace accounting: rest=%d dst=%d, want 24", len(rest), len(atDst))
	}
	for _, e := range atDst {
		if newRing.OwnerForKey(e.Key) != 3 {
			t.Fatalf("destination holds key %q owned by %d, want 3", e.Key, newRing.OwnerForKey(e.Key))
		}
	}
	term, err := src.Get([]byte("\x00__raft__/term"))
	if err != nil || string(term) != "t" {
		t.Fatalf("control key = %q, %v; want t", term, err)
	}
	other, err := src.Get([]byte("other/k"))
	if err != nil || string(other) != "untouched" {
		t.Fatalf("foreign namespace = %q, %v", other, err)
	}
}

func TestHandoffVerifyAndReservedCounting(t *testing.T) {
	ring := mustRing(t, 8, []NodeID{1, 2})
	defer ring.Deinit()
	src := kv.NewMemStore()
	dst := kv.NewMemStore()
	var key []byte
	for i := 0; i < 1000; i++ {
		cand := []byte(fmt.Sprintf("u/k%d", i))
		if ring.OwnerForKey(cand) == 2 {
			key = cand
			break
		}
	}
	if key == nil {
		t.Fatal("could not find an owner-2 key")
	}
	if err := kv.StorePut(src, key, []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := kv.StorePut(src, []byte("\x00__raft__/term"), []byte("t")); err != nil {
		t.Fatal(err)
	}
	// Empty prefix scans control state too: reserved keys are counted, not
	// collected or migrated.
	all, err := CollectHandoffKeys(src, ring, 2, nil)
	if err != nil {
		t.Fatalf("CollectHandoffKeys(nil prefix): %v", err)
	}
	if all.Stats.Scanned != 2 || all.Stats.SkippedReserved != 1 {
		t.Fatalf("stats = %+v, want scanned=2 skipped_reserved=1", all.Stats)
	}
	for _, e := range all.Keys {
		if len(e.Key) > 0 && e.Key[0] == 0 {
			t.Fatalf("reserved key %q collected", e.Key)
		}
	}
	if _, err := CollectHandoffKeys(src, ring, 9, nil); !errors.Is(err, ErrUnknownOwner) {
		t.Fatalf("unknown owner = %v, want ErrUnknownOwner", err)
	}
	// Missing key at destination fails with ErrNotReplicated.
	batch, err := CollectHandoffKeys(src, ring, 2, []byte("u/"))
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Keys) == 0 {
		t.Fatal("test key not owned by 2; use prefix scanning selection")
	}
	if err := VerifyHandoffKeys(dst, batch); !errors.Is(err, ErrNotReplicated) {
		t.Fatalf("verify missing = %v, want ErrNotReplicated", err)
	}
	// Apply correct then tamper with the destination: ErrMismatch.
	if err := ApplyHandoffKeys(dst, batch); err != nil {
		t.Fatal(err)
	}
	if err := VerifyHandoffKeys(dst, batch); err != nil {
		t.Fatalf("verify after apply: %v", err)
	}
	if err := kv.StorePut(dst, batch.Keys[0].Key, []byte("corrupt")); err != nil {
		t.Fatal(err)
	}
	if err := VerifyHandoffKeys(dst, batch); !errors.Is(err, ErrMismatch) {
		t.Fatalf("verify tampered = %v, want ErrMismatch", err)
	}
}

func TestPartitionHashingMatchesWyhashOverLittleEndianPartition(t *testing.T) {
	for p := Partition(0); p < 16; p++ {
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], p)
		if got, want := hashPartition(p), kv.Wyhash(0, b[:]); got != want {
			t.Fatalf("hashPartition(%d) = %x, want %x", p, got, want)
		}
	}
	for _, key := range [][]byte{nil, {}, []byte("a"), []byte("user/123")} {
		got := PartitionForKey(key, 8)
		if got >= 8 {
			t.Fatalf("PartitionForKey(%q) = %d out of range", key, got)
		}
		if again := PartitionForKey(key, 8); again != got {
			t.Fatalf("PartitionForKey(%q) unstable: %d vs %d", key, got, again)
		}
	}
}

func slicesEqual(a, b []NodeID) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func partitionsEqual(a, b []Partition) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
