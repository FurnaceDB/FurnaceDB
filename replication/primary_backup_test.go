package replication

// primary_backup_test.go ports src/replication/primary_backup.zig embedded
// tests and adds hostile/edge coverage.

import (
	"errors"
	"fmt"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func openTestPB(t *testing.T, policy AckPolicy) *PBCluster {
	t.Helper()
	c, err := OpenPBCluster(t.TempDir(), policy)
	if err != nil {
		t.Fatalf("OpenPBCluster(%v): %v", policy, err)
	}
	return c
}

// xorshiftPrng mirrors the Zig test PRNG (wrapping u64 arithmetic).
type xorshiftPrng struct {
	s uint64
}

func (r *xorshiftPrng) below(n int) int {
	x := r.s
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	r.s = x
	return int((x * 2685821657736338717) % uint64(n))
}

func TestPBAllWritesHitEveryNodePrimaryReads(t *testing.T) {
	c := openTestPB(t, AckPolicyAll)
	defer c.Close()
	if c.LivePrimary() != 1 {
		t.Fatalf("live primary = %d, want 1", c.LivePrimary())
	}
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("pk%03d", i)
		v := fmt.Sprintf("pv%d", i)
		rcpt, err := c.Write([]byte(k), []byte(v))
		if err != nil {
			t.Fatalf("Write(%q): %v", k, err)
		}
		if rcpt.Seq != Seq(i+1) || rcpt.Primary != 1 {
			t.Fatalf("receipt = %+v, want seq=%d primary=1", rcpt, i+1)
		}
		for id := NodeID(1); id <= 3; id++ {
			if a := c.AppliedIndex(id); a != Seq(i+1) {
				t.Fatalf("appliedIndex(%d) = %d, want %d", id, a, i+1)
			}
			st, err := c.ReadStale(id, []byte(k))
			if err != nil || string(st) != v {
				t.Fatalf("ReadStale(%d,%q) = %q, %v; want %q", id, k, st, err, v)
			}
		}
	}
	if _, err := c.Delete([]byte("pk000")); err != nil {
		t.Fatal(err)
	}
	gone, err := c.Read([]byte("pk000"))
	if err != nil || gone != nil {
		t.Fatalf("Read deleted = %q, %v; want nil, nil", gone, err)
	}
}

func TestPBAllBlocksOnDownBackupUntilRejoin(t *testing.T) {
	c := openTestPB(t, AckPolicyAll)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); !errors.Is(err, ErrNodeDown) {
		t.Fatalf("Write with down backup = %v, want ErrNodeDown", err)
	}
	if a := c.AppliedIndex(1); a != 1 {
		t.Fatalf("primary applied = %d, want 1 (atomic refusal)", a)
	}
	if s := c.Journal.LastSeq(); s != 1 {
		t.Fatalf("journal lastSeq = %d, want 1 (atomic refusal)", s)
	}
	if err := c.Rejoin(3); err != nil {
		t.Fatalf("Rejoin(3): %v", err)
	}
	if a := c.AppliedIndex(3); a != 1 {
		t.Fatalf("rejoined applied = %d, want 1", a)
	}
	if _, err := c.Write([]byte("k"), []byte("v3")); err != nil {
		t.Fatalf("Write after rejoin: %v", err)
	}
	got, err := c.ReadStale(3, []byte("k"))
	if err != nil || string(got) != "v3" {
		t.Fatalf("ReadStale(3,k) = %q, %v; want v3", got, err)
	}
}

func TestPBMajoritySurvivesOneFailureFailoverKeepsAckedWrites(t *testing.T) {
	c := openTestPB(t, AckPolicyMajority)
	defer c.Close()
	for i := 0; i < 6; i++ {
		k := fmt.Sprintf("mk%03d", i)
		v := fmt.Sprintf("mv%d", i)
		if _, err := c.Write([]byte(k), []byte(v)); err != nil {
			t.Fatalf("Write(%q): %v", k, err)
		}
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("mk006"), []byte("mv6")); err != nil {
		t.Fatalf("majority write with one backup down: %v", err)
	}
	if err := c.Kill(1); err != nil {
		t.Fatal(err)
	}
	if c.LivePrimary() != 0 {
		t.Fatalf("live primary after kill = %d, want 0", c.LivePrimary())
	}
	p1, err := c.Failover(2)
	if err != nil {
		t.Fatalf("Failover(2): %v", err)
	}
	if p1 != 2 {
		t.Fatalf("failover winner = %d, want 2 (node 2 saw everything)", p1)
	}
	for j := 0; j < 7; j++ {
		k := fmt.Sprintf("mk%03d", j)
		want := fmt.Sprintf("mv%d", j)
		got, err := c.Read([]byte(k))
		if err != nil || got == nil || string(got) != want {
			t.Fatalf("Read(%q) = %q, %v; want %q", k, got, err, want)
		}
	}
	if err := c.Rejoin(1); err != nil {
		t.Fatalf("Rejoin(1): %v", err)
	}
	if err := c.Rejoin(3); err != nil {
		t.Fatalf("Rejoin(3): %v", err)
	}
	if c.AppliedIndex(2) != c.AppliedIndex(1) || c.AppliedIndex(2) != c.AppliedIndex(3) {
		t.Fatalf("rejoined applied indices differ: %d/%d/%d",
			c.AppliedIndex(1), c.AppliedIndex(2), c.AppliedIndex(3))
	}
}

func TestPBChaosReceiptsSurviveFaultsUnderMajority(t *testing.T) {
	// Fixed seed matches the Zig test's seed==0 deterministic path.
	runPBChaos(t, 0x9BAC0A05)
}

func runPBChaos(t *testing.T, seed uint64) {
	t.Helper()
	c := openTestPB(t, AckPolicyMajority)
	defer c.Close()
	rng := xorshiftPrng{s: seed * 0x9e3779b97f4a7c15}
	if seed == 0 {
		rng.s = 0x9BAC0A05
	}
	expected := make(map[string]string) // "" value marks an acked delete
	touched := make(map[string]bool)
	downCount := 0
	cursor := 0
	for round := 0; round < 80; round++ {
		// Scripted double fault at round 50: primary + backup down, the
		// write must fail LOUDLY (no partial ack), then both rejoin.
		if round == 50 {
			if err := c.Kill(1); err != nil {
				t.Fatalf("round 50 Kill(1): %v", err)
			}
			if err := c.Kill(3); err != nil {
				t.Fatalf("round 50 Kill(3): %v", err)
			}
			downCount = 2
			k := fmt.Sprintf("qk%05d", cursor)
			cursor++
			if _, err := c.Write([]byte(k), []byte("doomed")); err == nil {
				t.Fatalf("round 50 write to down primary/backup unexpectedly acked")
			}
			touched[k] = true
			if err := c.Rejoin(1); err != nil {
				t.Fatalf("round 50 Rejoin(1): %v", err)
			}
			if err := c.Rejoin(3); err != nil {
				t.Fatalf("round 50 Rejoin(3): %v", err)
			}
			downCount = 0
			continue
		}
		// Two deterministic failovers; receipts must survive. Generations
		// strictly increase.
		if round == 30 || round == 65 {
			if c.LivePrimary() != 0 {
				epoch := uint64(2)
				if round == 65 {
					epoch = 3
				}
				if _, err := c.Failover(epoch); err != nil {
					t.Fatalf("round %d Failover(%d): %v", round, epoch, err)
				}
			}
		}
		op := rng.below(100)
		switch {
		case op < 40:
			k := fmt.Sprintf("qk%05d", cursor)
			v := fmt.Sprintf("qv%d", cursor)
			cursor++
			if _, err := c.Write([]byte(k), []byte(v)); err != nil {
				touched[k] = true
				continue
			}
			expected[k] = v
			touched[k] = true
			// Read-your-receipt on the primary.
			got, err := c.Read([]byte(k))
			if err != nil || got == nil || string(got) != v {
				t.Fatalf("round %d Read(%q) = %q, %v; want %q", round, k, got, err, v)
			}
		case op < 50:
			k := fmt.Sprintf("qk%05d", cursor)
			cursor++
			if _, err := c.Delete([]byte(k)); err != nil {
				touched[k] = true
				continue
			}
			expected[k] = ""
			touched[k] = true
		case op < 60:
			if downCount > 0 {
				continue
			}
			id := NodeID(rng.below(3) + 1)
			if c.DBs[id] == nil {
				continue
			}
			if err := c.Kill(id); err != nil {
				continue
			}
			downCount++
		case op < 75:
			var id NodeID
			for i := NodeID(1); i <= 3; i++ {
				if c.Down[i] {
					id = i
					break
				}
			}
			if id != 0 {
				if err := c.Rejoin(id); err != nil {
					continue
				}
				downCount--
			}
		case op < 85:
			id := NodeID(rng.below(3) + 1)
			if c.DBs[id] != nil && !c.Down[id] {
				if c.AppliedIndex(id) > c.Journal.LastSeq() {
					t.Fatalf("round %d appliedIndex(%d) > journal tail", round, id)
				}
			}
		}
		// Primary honesty: livePrimary agrees with the primary field.
		if p := c.LivePrimary(); p != 0 {
			if c.Primary != p {
				t.Fatalf("round %d livePrimary %d != primary field %d", round, p, c.Primary)
			}
		} else if c.Primary == 0 || !c.Down[c.Primary] {
			t.Fatalf("round %d no live primary but primary field %d not marked down", round, c.Primary)
		}
	}
	// Rejoin stragglers, then verify everything.
	for id := NodeID(1); id <= 3; id++ {
		if c.Down[id] {
			if err := c.Rejoin(id); err != nil {
				t.Fatalf("final Rejoin(%d): %v", id, err)
			}
		}
	}
	for k, want := range expected {
		got, err := c.Read([]byte(k))
		if err != nil {
			t.Fatalf("final Read(%q): %v", k, err)
		}
		if want == "" {
			if got != nil {
				t.Fatalf("final Read(%q) = %q, want absent", k, got)
			}
		} else if got == nil || string(got) != want {
			t.Fatalf("final Read(%q) = %q, %v; want %q", k, got, err, want)
		}
	}
	for k := range touched {
		first, err := c.ReadStale(1, []byte(k))
		if err != nil {
			t.Fatalf("final ReadStale(1,%q): %v", k, err)
		}
		for id := NodeID(2); id <= 3; id++ {
			got, err := c.ReadStale(id, []byte(k))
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
}

func TestPBFailoverFencesGenerationForward(t *testing.T) {
	c := openTestPB(t, AckPolicyMajority)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(1); err != nil {
		t.Fatal(err)
	}
	p, err := c.Failover(2)
	if err != nil {
		t.Fatalf("Failover(2): %v", err)
	}
	if p != 2 && p != 3 {
		t.Fatalf("failover winner = %d, want 2 or 3", p)
	}
	for id := NodeID(1); id <= 3; id++ {
		if c.Down[id] {
			continue
		}
		db := c.DBs[id]
		epoch, err := ReadEpoch(kv.FromDB(db))
		if err != nil || epoch != 2 {
			t.Fatalf("live node %d epoch = %d, %v; want 2", id, epoch, err)
		}
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); err != nil {
		t.Fatalf("Write after fenced failover: %v", err)
	}
	back, err := c.Read([]byte("k"))
	if err != nil || string(back) != "v2" {
		t.Fatalf("Read(k) = %q, %v; want v2", back, err)
	}
	if _, err := c.Failover(2); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("repeat Failover(2) = %v, want ErrEpochRegression", err)
	}
	if _, err := c.Failover(1); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("regressing Failover(1) = %v, want ErrEpochRegression", err)
	}
}

func TestPBHostileNoPrimaryNoCandidateNoQuorum(t *testing.T) {
	c := openTestPB(t, AckPolicyMajority)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(1); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read([]byte("k")); !errors.Is(err, ErrNoPrimary) {
		t.Fatalf("Read with dead primary = %v, want ErrNoPrimary", err)
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); !errors.Is(err, ErrNoPrimary) {
		t.Fatalf("Write with dead primary = %v, want ErrNoPrimary", err)
	}
	if _, err := c.Delete([]byte("k")); !errors.Is(err, ErrNoPrimary) {
		t.Fatalf("Delete with dead primary = %v, want ErrNoPrimary", err)
	}
	if err := c.Kill(2); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Failover(2); !errors.Is(err, ErrNoCandidate) {
		t.Fatalf("Failover with no live backup = %v, want ErrNoCandidate", err)
	}
}

func TestPBMajorityWriteWithoutBackupLeavesNoQuorumReceipt(t *testing.T) {
	c := openTestPB(t, AckPolicyMajority)
	defer c.Close()
	if err := c.Kill(2); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("k"), []byte("v")); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("Write with no live backup = %v, want ErrNoQuorum", err)
	}
	// Primary applied and journaled before the ack failed; rejoined backups
	// converge via replay (documented behavior).
	if c.AppliedIndex(1) != 1 || c.Journal.LastSeq() != 1 {
		t.Fatalf("journal/primary state = %d/%d, want 1/1", c.AppliedIndex(1), c.Journal.LastSeq())
	}
	if err := c.Rejoin(2); err != nil {
		t.Fatal(err)
	}
	if err := c.Rejoin(3); err != nil {
		t.Fatal(err)
	}
	for id := NodeID(1); id <= 3; id++ {
		if c.AppliedIndex(id) != 1 {
			t.Fatalf("node %d applied = %d, want 1", id, c.AppliedIndex(id))
		}
	}
	got, err := c.Read([]byte("k"))
	if err != nil || string(got) != "v" {
		t.Fatalf("Read(k) = %q, %v; want v", got, err)
	}
}

func TestPBRejoinFutureGenerationAndHostile(t *testing.T) {
	c := openTestPB(t, AckPolicyMajority)
	defer c.Close()
	if err := c.Rejoin(1); !errors.Is(err, ErrAlreadyUp) {
		t.Fatalf("Rejoin(live) = %v, want ErrAlreadyUp", err)
	}
	if err := c.Rejoin(99); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("Rejoin(99) = %v, want ErrUnknownNode", err)
	}
	if err := c.Kill(99); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("Kill(99) = %v, want ErrUnknownNode", err)
	}
	if _, err := c.ReadStale(99, []byte("k")); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("ReadStale(99) = %v, want ErrUnknownNode", err)
	}
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	dirname := c.nodeDirName(3)
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteEpoch(kv.FromDB(db), 99); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Rejoin(3); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("Rejoin future disk = %v, want ErrEpochRegression", err)
	}
	if c.DBs[3] != nil {
		t.Fatal("failed rejoin left node 3 open")
	}
	if _, err := c.ReadStale(3, []byte("k")); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("ReadStale after failed rejoin = %v, want ErrUnknownNode", err)
	}
}
