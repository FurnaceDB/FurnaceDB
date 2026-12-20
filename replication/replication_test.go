package replication

// replication_test.go ports src/replication/replication.zig embedded tests
// and adds decode/hostile coverage.

import (
	"errors"
	"fmt"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/raft"
)

func openReplCluster(t *testing.T, seed uint64) *raft.Cluster {
	t.Helper()
	c, err := raft.OpenCluster(t.TempDir(), 3, raft.TestConfig(), seed)
	if err != nil {
		t.Fatalf("raft.OpenCluster: %v", err)
	}
	return c
}

// requireClusterStatus skips tests that need per-node applied/commit indices
// when the concrete raft.Cluster does not expose replication.ClusterStatus.
func requireClusterStatus(t *testing.T, r *Replication) {
	t.Helper()
	if _, ok := r.status(); !ok {
		t.Skip("raft.Cluster does not implement replication.ClusterStatus (NodeUp, NodeAppliedIndex, MaxCommitIndex, MaxAppliedIndex)")
	}
}

func TestReplicationPrimaryWritesSecondariesConverge(t *testing.T) {
	c := openReplCluster(t, 501)
	defer c.Close()
	r := NewReplication(c)
	requireClusterStatus(t, r)
	p0, err := c.RunUntilLeader(200)
	if err != nil {
		t.Fatalf("RunUntilLeader: %v", err)
	}
	if role, ok := r.Role(p0); !ok || role != RolePrimary {
		t.Fatalf("role(primary=%d) = %v, %v; want primary", p0, role, ok)
	}
	for id := NodeID(1); id <= 3; id++ {
		if id == p0 {
			continue
		}
		if role, ok := r.Role(id); !ok || role != RoleSecondary {
			t.Fatalf("role(%d) = %v, %v; want secondary", id, role, ok)
		}
	}
	var last Index
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("rk%03d", i)
		v := fmt.Sprintf("rv%d", i)
		rcpt, err := r.Write([]byte(k), []byte(v))
		if err != nil {
			t.Fatalf("Write(%q): %v", k, err)
		}
		if rcpt.Primary != p0 {
			t.Fatalf("receipt primary = %d, want %d", rcpt.Primary, p0)
		}
		last = rcpt.Index
	}
	for id := NodeID(1); id <= 3; id++ {
		if err := r.WaitSynced(id, last, 200); err != nil {
			t.Fatalf("WaitSynced(%d): %v", id, err)
		}
		if lag, ok := r.Lag(id); !ok || lag != 0 {
			t.Fatalf("Lag(%d) = %d, %v; want 0, true", id, lag, ok)
		}
	}
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("rk%03d", i)
		want := fmt.Sprintf("rv%d", i)
		lin, err := r.Read([]byte(k))
		if err != nil || lin == nil || string(lin) != want {
			t.Fatalf("Read(%q) = %q, %v; want %q", k, lin, err, want)
		}
		for id := NodeID(1); id <= 3; id++ {
			st, err := r.ReadStale(id, []byte(k))
			if err != nil || st == nil || string(st) != want {
				t.Fatalf("ReadStale(%d,%q) = %q, %v; want %q", id, k, st, err, want)
			}
		}
	}
}

func TestReplicationStaleLagsLinearizableDoesNot(t *testing.T) {
	c := openReplCluster(t, 502)
	defer c.Close()
	r := NewReplication(c)
	requireClusterStatus(t, r)
	p0, err := c.RunUntilLeader(200)
	if err != nil {
		t.Fatalf("RunUntilLeader: %v", err)
	}
	sec := NodeID(1)
	if p0 == 1 {
		sec = 2
	}
	if _, err := r.Write([]byte("sk"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := r.WaitSynced(sec, r.CommitIndex(), 200); err != nil {
		t.Fatalf("initial WaitSynced: %v", err)
	}
	c.Isolate(sec)
	if _, err := r.Write([]byte("sk"), []byte("v2")); err != nil {
		t.Fatalf("majority write: %v", err)
	}
	lag, ok := r.Lag(sec)
	if !ok || lag == 0 {
		t.Fatalf("isolated Lag(%d) = %d, %v; want >0", sec, lag, ok)
	}
	stale, err := r.ReadStale(sec, []byte("sk"))
	if err != nil || string(stale) != "v1" {
		t.Fatalf("ReadStale isolated = %q, %v; want v1", stale, err)
	}
	lin, err := r.Read([]byte("sk"))
	if err != nil || string(lin) != "v2" {
		t.Fatalf("Read linearizable = %q, %v; want v2", lin, err)
	}
	c.Heal(sec)
	if err := r.WaitSynced(sec, r.CommitIndex(), 200); err != nil {
		t.Fatalf("healed WaitSynced: %v", err)
	}
	if lag, ok := r.Lag(sec); !ok || lag != 0 {
		t.Fatalf("healed Lag = %d, %v; want 0, true", lag, ok)
	}
	stale2, err := r.ReadStale(sec, []byte("sk"))
	if err != nil || string(stale2) != "v2" {
		t.Fatalf("ReadStale healed = %q, %v; want v2", stale2, err)
	}
}

func TestReplicationFailoverKeepsCommittedWrites(t *testing.T) {
	c := openReplCluster(t, 503)
	defer c.Close()
	r := NewReplication(c)
	requireClusterStatus(t, r)
	p0, err := c.RunUntilLeader(200)
	if err != nil {
		t.Fatalf("RunUntilLeader: %v", err)
	}
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("fk%03d", i)
		v := fmt.Sprintf("fv%d", i)
		if _, err := r.Write([]byte(k), []byte(v)); err != nil {
			t.Fatalf("Write(%q): %v", k, err)
		}
	}
	p1, err := r.Failover(300)
	if err != nil {
		t.Fatalf("Failover: %v", err)
	}
	if p1 == p0 {
		t.Fatalf("failover returned same primary %d", p0)
	}
	if role, ok := r.Role(p1); !ok || role != RolePrimary {
		t.Fatalf("new primary role = %v, %v; want primary", role, ok)
	}
	if _, ok := r.Role(p0); ok {
		t.Fatal("killed ex-primary still has a role")
	}
	if _, ok := r.Lag(p0); ok {
		t.Fatal("killed ex-primary still reports lag")
	}
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("fk%03d", i)
		want := fmt.Sprintf("fv%d", i)
		got, err := r.Read([]byte(k))
		if err != nil || got == nil || string(got) != want {
			t.Fatalf("Read(%q) after failover = %q, %v; want %q", k, got, err, want)
		}
	}
	if err := c.Restart(p0); err != nil {
		t.Fatalf("Restart(%d): %v", p0, err)
	}
	if role, ok := r.Role(p0); !ok || role != RoleSecondary {
		t.Fatalf("restarted ex-primary role = %v, %v; want secondary", role, ok)
	}
	if err := r.WaitSynced(p0, r.CommitIndex(), 300); err != nil {
		t.Fatalf("WaitSynced(restarted): %v", err)
	}
	if lag, ok := r.Lag(p0); !ok || lag != 0 {
		t.Fatalf("restarted lag = %d, %v; want 0, true", lag, ok)
	}
	st, err := r.ReadStale(p0, []byte("fk000"))
	if err != nil || string(st) != "fv0" {
		t.Fatalf("ReadStale(restarted) = %q, %v; want fv0", st, err)
	}
	if _, err := r.Write([]byte("fk010"), []byte("fv10")); err != nil {
		t.Fatalf("Write after failover: %v", err)
	}
	got, err := r.Read([]byte("fk010"))
	if err != nil || string(got) != "fv10" {
		t.Fatalf("Read(fk010) = %q, %v; want fv10", got, err)
	}
}

func TestReplicationChaosKeepsReceiptsRolesAndLagHonest(t *testing.T) {
	runReplicationChaos(t, 0xBEEC40C5)
}

func runReplicationChaos(t *testing.T, rngSeed uint64) {
	c := openReplCluster(t, 505)
	defer c.Close()
	r := NewReplication(c)
	requireClusterStatus(t, r)
	rng := xorshiftPrng{s: rngSeed}
	expected := make(map[string]string) // "" value marks receipted delete
	touched := make(map[string]bool)
	var down [3]bool
	downCount := 0
	var isolated [3]bool
	cursor := 0
	var lastCommit Index

	checkRoles := func() {
		t.Helper()
		primaries := 0
		for id := NodeID(1); id <= 3; id++ {
			role, ok := r.Role(id)
			if !ok {
				if _, lagOK := r.Lag(id); lagOK {
					t.Fatalf("down node %d reports lag", id)
				}
				continue
			}
			if role == RolePrimary {
				primaries++
			}
		}
		if primaries > 1 {
			t.Fatalf("multiple primary roles: %d", primaries)
		}
		if p := r.Primary(); p != 0 {
			role, ok := r.Role(p)
			if !ok || role != RolePrimary {
				t.Fatalf("Primary(%d) disagrees with Role(%v,%v)", p, role, ok)
			}
		}
	}

	if _, err := c.RunUntilLeader(200); err != nil {
		t.Fatalf("RunUntilLeader: %v", err)
	}
	for round := 0; round < 100; round++ {
		// Two deterministic failovers; receipts must survive both.
		if round == 40 || round == 75 {
			if r.Primary() != 0 && downCount == 0 {
				if _, err := r.Failover(300); err != nil {
					t.Fatalf("round %d Failover: %v", round, err)
				}
			}
		}
		op := rng.below(100)
		switch {
		case op < 35:
			k := fmt.Sprintf("qk%05d", cursor)
			v := fmt.Sprintf("qv%d", cursor)
			cursor++
			if _, err := r.Write([]byte(k), []byte(v)); err != nil {
				touched[k] = true
				if err := c.TickN(2); err != nil {
					t.Fatalf("round %d TickN: %v", round, err)
				}
				continue
			}
			expected[k] = v
			touched[k] = true
			got, err := r.Read([]byte(k))
			if err != nil || got == nil || string(got) != v {
				t.Fatalf("round %d read-your-receipt %q = %q, %v; want %q", round, k, got, err, v)
			}
			if err := c.TickN(2); err != nil {
				t.Fatalf("round %d TickN: %v", round, err)
			}
		case op < 45:
			k := fmt.Sprintf("qk%05d", cursor)
			cursor++
			if _, err := r.Delete([]byte(k)); err != nil {
				touched[k] = true
				if err := c.TickN(2); err != nil {
					t.Fatalf("round %d TickN: %v", round, err)
				}
				continue
			}
			expected[k] = ""
			touched[k] = true
			if err := c.TickN(2); err != nil {
				t.Fatalf("round %d TickN: %v", round, err)
			}
		case op < 55:
			if downCount > 0 {
				if err := c.TickN(2); err != nil {
					t.Fatalf("round %d TickN: %v", round, err)
				}
				continue
			}
			id := NodeID(rng.below(3) + 1)
			if !r.nodeExists(id) {
				if err := c.TickN(2); err != nil {
					t.Fatalf("round %d TickN: %v", round, err)
				}
				continue
			}
			if err := c.Kill(id); err != nil {
				if err := c.TickN(2); err != nil {
					t.Fatalf("round %d TickN: %v", round, err)
				}
				continue
			}
			down[id-1] = true
			downCount++
			if err := c.TickN(3); err != nil {
				t.Fatalf("round %d TickN: %v", round, err)
			}
		case op < 65:
			var id NodeID
			for i := 0; i < 3; i++ {
				if down[i] {
					id = NodeID(i + 1)
					break
				}
			}
			if id != 0 {
				_ = c.Restart(id)
				down[id-1] = false
				downCount--
			}
			if err := c.TickN(3); err != nil {
				t.Fatalf("round %d TickN: %v", round, err)
			}
		case op < 75:
			cands := make([]NodeID, 0, 3)
			for i := 0; i < 3; i++ {
				nid := NodeID(i + 1)
				if !down[i] && !isolated[i] && r.nodeExists(nid) {
					cands = append(cands, nid)
				}
			}
			if len(cands) > 0 {
				pick := cands[rng.below(len(cands))]
				c.Isolate(pick)
				isolated[pick-1] = true
			}
			if err := c.TickN(3); err != nil {
				t.Fatalf("round %d TickN: %v", round, err)
			}
		case op < 85:
			cands := make([]NodeID, 0, 3)
			for i := 0; i < 3; i++ {
				if isolated[i] {
					cands = append(cands, NodeID(i+1))
				}
			}
			if len(cands) > 0 {
				pick := cands[rng.below(len(cands))]
				c.Heal(pick)
				isolated[pick-1] = false
			}
			if err := c.TickN(5); err != nil {
				t.Fatalf("round %d TickN: %v", round, err)
			}
		default:
			if err := c.TickN(3); err != nil {
				t.Fatalf("round %d TickN: %v", round, err)
			}
		}
		checkRoles()
		ci := r.CommitIndex()
		if ci < lastCommit {
			t.Fatalf("round %d commitIndex regressed: %d < %d", round, ci, lastCommit)
		}
		lastCommit = ci
	}
	// Heal + restart everything, elect, settle.
	for i := 0; i < 3; i++ {
		nid := NodeID(i + 1)
		if isolated[i] {
			c.Heal(nid)
			isolated[i] = false
		}
		if down[i] {
			_ = c.Restart(nid)
			down[i] = false
			downCount--
		}
	}
	if _, err := c.RunUntilLeader(300); err != nil {
		t.Fatalf("final RunUntilLeader: %v", err)
	}
	var maxApplied Index
	for id := NodeID(1); id <= 3; id++ {
		if a := r.AppliedIndex(id); a > maxApplied {
			maxApplied = a
		}
	}
	if err := c.WaitApplied(maxApplied, 300); err != nil {
		t.Fatalf("final WaitApplied: %v", err)
	}
	for k, want := range expected {
		got, err := r.Read([]byte(k))
		if err != nil {
			t.Fatalf("final Read(%q): %v", k, err)
		}
		if want == "" {
			if got != nil {
				t.Fatalf("final Read(%q) = %q; want absent", k, got)
			}
		} else if got == nil || string(got) != want {
			t.Fatalf("final Read(%q) = %q, %v; want %q", k, got, err, want)
		}
	}
	for k := range touched {
		first, err := r.ReadStale(1, []byte(k))
		if err != nil {
			t.Fatalf("final ReadStale(1,%q): %v", k, err)
		}
		for id := NodeID(2); id <= 3; id++ {
			got, err := r.ReadStale(id, []byte(k))
			if err != nil {
				t.Fatalf("final ReadStale(%d,%q): %v", id, k, err)
			}
			if first != nil {
				if got == nil || string(got) != string(first) {
					t.Fatalf("touched key %q diverged: node1=%q node%d=%q", k, first, id, got)
				}
			} else if got != nil {
				t.Fatalf("touched key %q diverged: node1 absent node%d=%q", k, id, got)
			}
		}
	}
	for id := NodeID(1); id <= 3; id++ {
		lag, ok := r.Lag(id)
		if !ok || lag != 0 {
			t.Fatalf("final Lag(%d) = %d, %v; want 0, true", id, lag, ok)
		}
	}
	checkRoles()
	if r.Primary() == 0 {
		t.Fatal("no primary at rest")
	}
}

func TestReplicationWriteFailsWithoutMajority(t *testing.T) {
	c := openReplCluster(t, 504)
	defer c.Close()
	r := NewReplication(c)
	requireClusterStatus(t, r)
	if _, err := c.RunUntilLeader(200); err != nil {
		t.Fatalf("RunUntilLeader: %v", err)
	}
	if _, err := r.Write([]byte("qk"), []byte("v1")); err != nil {
		t.Fatalf("initial Write: %v", err)
	}
	if err := c.Kill(1); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(2); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Role(1); ok {
		t.Fatal("Role(1) ok after kill, want unknown")
	}
	if _, ok := r.Lag(2); ok {
		t.Fatal("Lag(2) ok after kill, want unknown")
	}
	if _, err := r.ReadStale(1, []byte("qk")); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("ReadStale(1) = %v, want ErrUnknownNode", err)
	}
	if err := r.WaitSynced(2, 1, 10); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("WaitSynced(2) = %v, want ErrUnknownNode", err)
	}
	if _, err := r.Write([]byte("qk"), []byte("v2")); err == nil {
		t.Fatal("Write without majority was acked")
	}
}

// TestReplicationFacadeBaseClusterAPI exercises the facade paths available
// even when the raft cluster lacks the extended ClusterStatus surface.
func TestReplicationFacadeBaseClusterAPI(t *testing.T) {
	c := openReplCluster(t, 601)
	defer c.Close()
	r := NewReplication(c)
	p0, err := c.RunUntilLeader(200)
	if err != nil {
		t.Fatalf("RunUntilLeader: %v", err)
	}
	if r.Primary() != p0 {
		t.Fatalf("Primary = %d, want %d", r.Primary(), p0)
	}
	if role, ok := r.Role(p0); !ok || role != RolePrimary {
		t.Fatalf("Role(primary) = %v, %v", role, ok)
	}
	for id := NodeID(1); id <= 3; id++ {
		if id == p0 {
			continue
		}
		if role, ok := r.Role(id); !ok || role != RoleSecondary {
			t.Fatalf("Role(%d) = %v, %v; want secondary", id, role, ok)
		}
	}
	if _, ok := r.Role(99); ok {
		t.Fatal("Role(99) ok, want unknown")
	}
	if _, err := r.ReadStale(99, []byte("k")); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("ReadStale(99) = %v, want ErrUnknownNode", err)
	}
	rcpt, err := r.Write([]byte("a"), []byte("1"))
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if rcpt.Primary != p0 || rcpt.Index == 0 {
		t.Fatalf("receipt = %+v", rcpt)
	}
	got, err := r.Read([]byte("a"))
	if err != nil || string(got) != "1" {
		t.Fatalf("Read(a) = %q, %v; want 1", got, err)
	}
	for id := NodeID(1); id <= 3; id++ {
		if st, err := r.ReadStale(id, []byte("a")); err != nil || string(st) != "1" {
			t.Fatalf("ReadStale(%d,a) = %q, %v; want 1", id, st, err)
		}
	}
	if _, err := r.Delete([]byte("a")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	got, err = r.Read([]byte("a"))
	if err != nil || got != nil {
		t.Fatalf("Read(a deleted) = %q, %v; want nil, nil", got, err)
	}
	if _, err := r.Write([]byte("b"), []byte("2")); err != nil {
		t.Fatalf("Write(b): %v", err)
	}
	p1, err := r.Failover(300)
	if err != nil {
		t.Fatalf("Failover: %v", err)
	}
	if p1 == p0 {
		t.Fatalf("failover kept primary %d", p0)
	}
	if role, ok := r.Role(p1); !ok || role != RolePrimary {
		t.Fatalf("new primary role = %v, %v", role, ok)
	}
	got, err = r.Read([]byte("b"))
	if err != nil || string(got) != "2" {
		t.Fatalf("Read(b) after failover = %q, %v; want 2", got, err)
	}
	if _, ok := r.Role(p0); ok {
		t.Fatal("killed ex-primary still has role")
	}
	// Killing the rest leaves no single leader: new writes and linearizable
	// reads fail loudly, never a receipt.
	third := NodeID(6) - p0 - p1
	if err := c.Kill(p1); err != nil {
		t.Fatalf("Kill(new primary): %v", err)
	}
	if err := c.Kill(third); err != nil {
		t.Fatalf("Kill(third): %v", err)
	}
	if _, err := r.Write([]byte("c"), []byte("3")); err == nil {
		t.Fatal("Write with no leader unexpectedly acked")
	} else if !errors.Is(err, ErrNoLeader) && !errors.Is(err, ErrTimeout) {
		t.Fatalf("Write with no leader = %v, want ErrNoLeader/ErrTimeout", err)
	}
	if _, err := r.Read([]byte("b")); err == nil {
		t.Fatal("Read with no leader unexpectedly succeeded")
	} else if !errors.Is(err, ErrNoLeader) && !errors.Is(err, ErrTimeout) {
		t.Fatalf("Read with no leader = %v, want ErrNoLeader/ErrTimeout", err)
	}
	if _, ok := r.Role(p1); ok {
		t.Fatal("killed primary still has role")
	}
}

func TestReplicationNoLeaderBeforeElection(t *testing.T) {
	c := openReplCluster(t, 602)
	defer c.Close()
	r := NewReplication(c)
	if r.Primary() != 0 {
		t.Fatalf("Primary before election = %d, want 0", r.Primary())
	}
	if _, ok := r.Role(1); !ok {
		t.Fatal("Role(1) unknown before election; live node should be secondary")
	} else if role, _ := r.Role(1); role != RoleSecondary {
		t.Fatalf("Role(1) = %v, want secondary", role)
	}
	if _, err := r.Write([]byte("k"), []byte("v")); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("Write before election = %v, want ErrNoLeader", err)
	}
	if _, err := r.Read([]byte("k")); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("Read before election = %v, want ErrNoLeader", err)
	}
	if _, err := r.Failover(10); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("Failover before election = %v, want ErrNoLeader", err)
	}
}

func TestDecodeReadStrict(t *testing.T) {
	if v, err := decodeRead([]byte{0}); err != nil || v != nil {
		t.Fatalf("decodeRead(absent) = %#v, %v; want nil, nil", v, err)
	}
	if _, err := decodeRead(nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("decodeRead(nil) = %v, want ErrCorruption", err)
	}
	if _, err := decodeRead([]byte{2}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("decodeRead(tag 2) = %v, want ErrCorruption", err)
	}
	empty := append([]byte{1}, kv.AppendUvarint(nil, 0)...)
	v, err := decodeRead(empty)
	if err != nil || v == nil || len(v) != 0 {
		t.Fatalf("decodeRead(empty present) = %#v, %v; want non-nil empty", v, err)
	}
	raw := append([]byte{1}, kv.AppendUvarint(nil, 3)...)
	raw = append(raw, "abc"...)
	v, err = decodeRead(raw)
	if err != nil || string(v) != "abc" {
		t.Fatalf("decodeRead(abc) = %q, %v", v, err)
	}
	// Trailing garbage after the value is corruption.
	extra := append(append([]byte(nil), raw...), 'x')
	if _, err := decodeRead(extra); !errors.Is(err, ErrCorruption) {
		t.Fatalf("decodeRead(trailing) = %v, want ErrCorruption", err)
	}
	// Truncated varint.
	if _, err := decodeRead([]byte{1, 0x80}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("decodeRead(truncated varint) = %v, want ErrCorruption", err)
	}
	// Declared length beyond the buffer.
	short := append([]byte{1}, kv.AppendUvarint(nil, 5)...)
	short = append(short, "ab"...)
	if _, err := decodeRead(short); !errors.Is(err, ErrCorruption) {
		t.Fatalf("decodeRead(short value) = %v, want ErrCorruption", err)
	}
}

type fakeClusterStatus struct {
	up      map[NodeID]bool
	applied map[NodeID]Index
	maxCom  Index
	maxAppl Index
}

func (f *fakeClusterStatus) NodeUp(id NodeID) bool { return f.up[id] }
func (f *fakeClusterStatus) NodeAppliedIndex(id NodeID) Index {
	return f.applied[id]
}
func (f *fakeClusterStatus) MaxCommitIndex() Index  { return f.maxCom }
func (f *fakeClusterStatus) MaxAppliedIndex() Index { return f.maxAppl }

func TestReplicationStatusMathAndUnavailable(t *testing.T) {
	c := openReplCluster(t, 603)
	defer c.Close()
	r := NewReplication(c)
	r.statusOverride = &fakeClusterStatus{
		up:      map[NodeID]bool{1: true, 2: true, 3: true},
		applied: map[NodeID]Index{1: 7, 2: 10, 3: 12},
		maxCom:  10,
		maxAppl: 12,
	}
	if got := r.CommitIndex(); got != 10 {
		t.Fatalf("CommitIndex = %d, want 10", got)
	}
	if got := r.AppliedIndex(1); got != 7 {
		t.Fatalf("AppliedIndex(1) = %d, want 7", got)
	}
	if lag, ok := r.Lag(1); !ok || lag != 3 {
		t.Fatalf("Lag(1) = %d, %v; want 3, true", lag, ok)
	}
	if lag, ok := r.Lag(2); !ok || lag != 0 {
		t.Fatalf("Lag(2) = %d, %v; want 0, true", lag, ok)
	}
	// Saturating: applied ahead of max commit never underflows.
	if lag, ok := r.Lag(3); !ok || lag != 0 {
		t.Fatalf("Lag(3) = %d, %v; want 0, true (saturating)", lag, ok)
	}
	if _, ok := r.Lag(4); ok {
		t.Fatal("Lag(4) ok for unknown node")
	}
	if _, ok := r.Role(4); ok {
		t.Fatal("Role(4) ok for unknown node")
	}
	if err := r.WaitSynced(1, 7, 5); err != nil {
		t.Fatalf("WaitSynced(1,7) = %v, want nil", err)
	}
	if err := r.WaitSynced(1, 8, 2); !errors.Is(err, ErrTimeout) {
		t.Fatalf("WaitSynced(1,8,2) = %v, want ErrTimeout", err)
	}
	if err := r.WaitSynced(4, 1, 5); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("WaitSynced(4) = %v, want ErrUnknownNode", err)
	}

	// With no status surface, stats stay zero/unavailable and waits fail
	// loudly instead of pretending the node is synced.
	r2 := NewReplication(c)
	r2.disableStatus = true
	if r2.CommitIndex() != 0 || r2.AppliedIndex(1) != 0 {
		t.Fatal("missing status surface returned non-zero indices")
	}
	if _, ok := r2.Lag(1); ok {
		t.Fatal("missing status surface reported a lag")
	}
	if err := r2.WaitSynced(1, 1, 5); !errors.Is(err, ErrStatusUnavailable) {
		t.Fatalf("WaitSynced without status = %v, want ErrStatusUnavailable", err)
	}
}

func TestMapClusterErr(t *testing.T) {
	cases := []struct {
		in   error
		want error
	}{
		{nil, nil},
		{raft.ErrNoLeader, ErrNoLeader},
		{raft.ErrTimeout, ErrTimeout},
		{raft.ErrUnknownNode, ErrUnknownNode},
		{raft.ErrAlreadyUp, ErrAlreadyUp},
	}
	for _, tc := range cases {
		got := mapClusterErr(tc.in)
		if tc.want == nil {
			if got != nil {
				t.Errorf("mapClusterErr(nil) = %v", got)
			}
			continue
		}
		if !errors.Is(got, tc.want) {
			t.Errorf("mapClusterErr(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
	other := errors.New("boom")
	if got := mapClusterErr(other); !errors.Is(got, other) {
		t.Errorf("mapClusterErr(other) = %v, want wrapping other", got)
	}
}
