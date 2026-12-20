package replication

// chain_test.go ports src/replication/chain.zig embedded tests and adds
// hostile/edge coverage.

import (
	"errors"
	"fmt"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func openTestChain(t *testing.T, n int) *ChainCluster {
	t.Helper()
	c, err := OpenChainCluster(t.TempDir(), n)
	if err != nil {
		t.Fatalf("OpenChainCluster(n=%d): %v", n, err)
	}
	return c
}

func TestChainBasicHeadWritesTailReadsPrefixInvariant(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if c.Head() != 1 || c.Tail() != 3 {
		t.Fatalf("head/tail = %d/%d, want 1/3", c.Head(), c.Tail())
	}
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("ck%03d", i)
		v := fmt.Sprintf("cv%d", i)
		rcpt, err := c.Write([]byte(k), []byte(v))
		if err != nil {
			t.Fatalf("Write(%q): %v", k, err)
		}
		if rcpt.Seq != Seq(i+1) || rcpt.Tail != 3 {
			t.Fatalf("receipt = %+v, want seq=%d tail=3", rcpt, i+1)
		}
		prev := ^Seq(0)
		for _, id := range c.Order {
			a := c.AppliedIndex(id)
			if a > prev {
				t.Fatalf("prefix invariant violated: applied[%d]=%d > prev=%d", id, a, prev)
			}
			prev = a
		}
		got, err := c.Read([]byte(k))
		if err != nil || got == nil || string(got) != v {
			t.Fatalf("Read(%q) = %q, %v; want %q", k, got, err, v)
		}
	}
	if _, err := c.Delete([]byte("ck000")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	gone, err := c.Read([]byte("ck000"))
	if err != nil || gone != nil {
		t.Fatalf("Read deleted = %q, %v; want nil, nil", gone, err)
	}
}

func TestChainDownMemberBlocksWritesUntilReconfigure(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(2); err != nil {
		t.Fatalf("Kill(2): %v", err)
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); !errors.Is(err, ErrNodeDown) {
		t.Fatalf("Write with down member = %v, want ErrNodeDown", err)
	}
	// Atomic refusal: head applied nothing and journal is untouched.
	if got := c.AppliedIndex(1); got != 1 {
		t.Fatalf("head applied = %d, want 1", got)
	}
	if got := c.Journal.LastSeq(); got != 1 {
		t.Fatalf("journal lastSeq = %d, want 1", got)
	}
	h, err := c.ReadStale(1, []byte("k"))
	if err != nil || string(h) != "v1" {
		t.Fatalf("ReadStale(1,k) = %q, %v; want v1", h, err)
	}
	if c.IsMember(2) {
		t.Fatal("killed node 2 still member")
	}
	if err := c.Reconfigure(2); err != nil {
		t.Fatalf("Reconfigure(2): %v", err)
	}
	if len(c.Order) != 2 {
		t.Fatalf("order len = %d, want 2 (%v)", len(c.Order), c.Order)
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); err != nil {
		t.Fatalf("Write after reconfigure: %v", err)
	}
	got, err := c.Read([]byte("k"))
	if err != nil || string(got) != "v2" {
		t.Fatalf("Read = %q, %v; want v2", got, err)
	}
	if err := c.Rejoin(2); err != nil {
		t.Fatalf("Rejoin(2): %v", err)
	}
	if c.Tail() != 2 {
		t.Fatalf("tail after rejoin = %d, want 2", c.Tail())
	}
	back, err := c.ReadStale(2, []byte("k"))
	if err != nil || string(back) != "v2" {
		t.Fatalf("ReadStale(2,k) = %q, %v; want v2", back, err)
	}
}

// TestChainReadWithDownTailBlocksWrites covers the head/tail read error
// path separately from the middle-member blocking test above.
func TestChainReadWithDownTailReturnsNodeDown(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read([]byte("k")); !errors.Is(err, ErrNodeDown) {
		t.Fatalf("Read with dead tail = %v, want ErrNodeDown", err)
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); !errors.Is(err, ErrNodeDown) {
		t.Fatalf("Write with dead tail = %v, want ErrNodeDown", err)
	}
}

func TestChainHeadAndTailFailover(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if _, err := c.Write([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(1); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconfigure(2); err != nil {
		t.Fatalf("Reconfigure(2): %v", err)
	}
	if c.Head() != 2 {
		t.Fatalf("head after failover = %d, want 2", c.Head())
	}
	a, err := c.Read([]byte("a"))
	if err != nil || string(a) != "1" {
		t.Fatalf("Read(a) = %q, %v; want 1", a, err)
	}
	if _, err := c.Write([]byte("c"), []byte("3")); err != nil {
		t.Fatalf("Write(c): %v", err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconfigure(3); err != nil {
		t.Fatalf("Reconfigure(3): %v", err)
	}
	if c.Tail() != 2 {
		t.Fatalf("tail after second failover = %d, want 2", c.Tail())
	}
	cc, err := c.Read([]byte("c"))
	if err != nil || string(cc) != "3" {
		t.Fatalf("Read(c) = %q, %v; want 3", cc, err)
	}
	if err := c.Rejoin(1); err != nil {
		t.Fatalf("Rejoin(1): %v", err)
	}
	if err := c.Rejoin(3); err != nil {
		t.Fatalf("Rejoin(3): %v", err)
	}
	if len(c.Order) != 3 {
		t.Fatalf("order len = %d, want 3 (%v)", len(c.Order), c.Order)
	}
	b, err := c.ReadStale(3, []byte("b"))
	if err != nil || string(b) != "2" {
		t.Fatalf("ReadStale(3,b) = %q, %v; want 2", b, err)
	}
}

func TestChainRejoinConvergesAcrossGenerations(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconfigure(2); err != nil {
		t.Fatalf("Reconfigure(2): %v", err)
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := c.Rejoin(3); err != nil {
		t.Fatalf("Rejoin(3): %v", err)
	}
	back, err := c.ReadStale(3, []byte("k"))
	if err != nil || string(back) != "v2" {
		t.Fatalf("ReadStale(3,k) = %q, %v; want v2", back, err)
	}
	db3 := c.DBs[3]
	if db3 == nil {
		t.Fatal("node 3 not in DBs after rejoin")
	}
	epoch, err := ReadEpoch(kv.FromDB(db3))
	if err != nil || epoch != 2 {
		t.Fatalf("node3 epoch = %d, %v; want 2", epoch, err)
	}
	if c.Journal.Epoch != 2 {
		t.Fatalf("journal epoch = %d, want 2", c.Journal.Epoch)
	}
	// Regressing the generation is an operator bug: loud.
	if err := c.Reconfigure(2); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("Reconfigure(2) repeat = %v, want ErrEpochRegression", err)
	}
	if err := c.Reconfigure(1); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("Reconfigure(1) = %v, want ErrEpochRegression", err)
	}
}

func TestChainRejoinRejectsFutureGenerationDisks(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	// Simulate moved disks / operator error: the dead node's store claims a
	// generation from the future.
	dirname := c.nodeDirName(3)
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		t.Fatalf("reopen dead node dir: %v", err)
	}
	if err := WriteEpoch(kv.FromDB(db), 99); err != nil {
		_ = db.Close()
		t.Fatalf("write future epoch: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close dead node dir: %v", err)
	}
	if err := c.Rejoin(3); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("Rejoin(3) = %v, want ErrEpochRegression", err)
	}
	if c.DBs[3] != nil {
		t.Fatal("failed rejoin left node 3 in DBs")
	}
	if c.Down[3] {
		t.Fatal("failed rejoin left node 3 marked down (matches Zig fetchRemove-before-open)")
	}
}

func TestChainReconfigureFencesStaleGenerationZombieOp(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(3); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconfigure(2); err != nil {
		t.Fatalf("Reconfigure(2): %v", err)
	}
	// A zombie ex-member forges the coincidentally-right next seq under the
	// old generation: the live survivor must reject it, not fork state.
	zombie := &Op{
		Seq:   3,
		Kind:  OpKindSet,
		Key:   []byte("k"),
		Value: []byte("evil"),
		Epoch: 1,
	}
	if err := ApplyOp(kv.FromDB(c.DBs[1]), zombie); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("ApplyOp(zombie on fence) = %v, want ErrStaleEpoch", err)
	}
	for id := NodeID(1); id <= 2; id++ {
		got, err := c.ReadStale(id, []byte("k"))
		if err != nil || string(got) != "v2" {
			t.Fatalf("survivor %d k = %q, %v; want v2", id, got, err)
		}
		if c.AppliedIndex(id) != 2 {
			t.Fatalf("survivor %d applied = %d, want 2", id, c.AppliedIndex(id))
		}
	}
}

func TestChainHostileRejoinAndEmptyChain(t *testing.T) {
	c := openTestChain(t, 2)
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
	if err := c.Kill(1); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(2); err != nil {
		t.Fatal(err)
	}
	if err := c.Reconfigure(2); !errors.Is(err, ErrEmptyChain) {
		t.Fatalf("Reconfigure all dead = %v, want ErrEmptyChain", err)
	}
	if c.Head() != 0 || c.Tail() != 0 {
		t.Fatalf("head/tail after empty = %d/%d, want 0/0", c.Head(), c.Tail())
	}
	if _, err := c.Read([]byte("k")); !errors.Is(err, ErrEmptyChain) {
		t.Fatalf("Read empty chain = %v, want ErrEmptyChain", err)
	}
	if _, err := c.Write([]byte("k"), []byte("v")); !errors.Is(err, ErrEmptyChain) {
		t.Fatalf("Write empty chain = %v, want ErrEmptyChain", err)
	}
}
