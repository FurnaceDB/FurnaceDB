package replication

import (
	"errors"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func TestApplyOpRejectsReservedKeysAtomically(t *testing.T) {
	store := kv.NewMemStore()
	if err := WriteEpoch(store, 5); err != nil {
		t.Fatal(err)
	}
	j := NewJournal()
	for _, tc := range []struct {
		op  *Op
		key string
	}{
		{j.AppendSet([]byte(AppliedPrefix+"epoch"), make([]byte, 8)), "set epoch"},
		{j.AppendDel([]byte(AppliedPrefix + "epoch")), "del epoch"},
		{j.AppendSet([]byte(AppliedPrefix+"applied"), []byte{0, 0, 0, 0, 0, 0, 0, 0}), "set applied"},
		{j.AppendSet([]byte(HintPrefix+"x"), []byte("v")), "hint prefix"},
	} {
		if err := ApplyOp(store, tc.op); !errors.Is(err, ErrReservedKey) {
			t.Fatalf("%s: ApplyOp err = %v, want ErrReservedKey", tc.key, err)
		}
		if a, err := ReadApplied(store); err != nil || a != 0 {
			t.Fatalf("%s: applied = %d, %v; want 0", tc.key, a, err)
		}
		if e, err := ReadEpoch(store); err != nil || e != 5 {
			t.Fatalf("%s: epoch = %d, %v; want 5", tc.key, e, err)
		}
	}
}

func TestChainAndPrimaryBackupRejectReservedKeysBeforeJournaling(t *testing.T) {
	cc := openTestChain(t, 3)
	defer cc.Close()
	ckey := []byte(AppliedPrefix + "epoch")
	if _, err := cc.Write(ckey, []byte("evil")); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("chain Write reserved = %v, want ErrReservedKey", err)
	}
	if _, err := cc.Delete(ckey); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("chain Delete reserved = %v, want ErrReservedKey", err)
	}
	if cc.Journal.LastSeq() != 0 {
		t.Fatalf("chain journal mutated by reserved key: lastSeq=%d", cc.Journal.LastSeq())
	}

	pc, err := OpenPBCluster(t.TempDir(), AckPolicyAll)
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	if _, err := pc.Write(ckey, []byte("evil")); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("pb Write reserved = %v, want ErrReservedKey", err)
	}
	if _, err := pc.Delete(ckey); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("pb Delete reserved = %v, want ErrReservedKey", err)
	}
	if pc.Journal.LastSeq() != 0 {
		t.Fatalf("pb journal mutated by reserved key: lastSeq=%d", pc.Journal.LastSeq())
	}
}

func TestReplicationFacadeRejectsReservedKeys(t *testing.T) {
	c := openReplCluster(t, 701)
	defer c.Close()
	r := NewReplication(c)
	if _, err := r.Write([]byte(AppliedPrefix+"x"), []byte("v")); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("facade Write reserved = %v, want ErrReservedKey", err)
	}
	if _, err := r.Delete([]byte(AppliedPrefix + "x")); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("facade Delete reserved = %v, want ErrReservedKey", err)
	}
}

func TestChainKillRejoinWithoutReconfigureKeepsUniqueOrder(t *testing.T) {
	c := openTestChain(t, 3)
	defer c.Close()
	if _, err := c.Write([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(2); err != nil {
		t.Fatal(err)
	}
	if err := c.Rejoin(2); err != nil {
		t.Fatalf("Rejoin(2): %v", err)
	}
	seen := map[NodeID]int{}
	for _, id := range c.Order {
		seen[id]++
	}
	if len(c.Order) != 3 || seen[1] != 1 || seen[2] != 1 || seen[3] != 1 {
		t.Fatalf("Order after kill+rejoin = %v, want unique permutation of 3", c.Order)
	}
	if c.Tail() != 2 {
		t.Fatalf("tail after rejoin = %d, want 2", c.Tail())
	}
	if _, err := c.Write([]byte("k"), []byte("v2")); err != nil {
		t.Fatalf("Write after kill+rejoin: %v", err)
	}
	for _, id := range c.Order {
		if got := c.AppliedIndex(id); got != 2 {
			t.Fatalf("node %d applied = %d, want 2", id, got)
		}
	}
	got, err := c.Read([]byte("k"))
	if err != nil || string(got) != "v2" {
		t.Fatalf("Read = %q, %v; want v2", got, err)
	}
}

func TestFailoverRequiresStatusBeforeKillingPrimary(t *testing.T) {
	c := openReplCluster(t, 702)
	defer c.Close()
	lid, err := c.RunUntilLeader(200)
	if err != nil {
		t.Fatal(err)
	}
	r := NewReplication(c)
	r.disableStatus = true
	if _, err := r.Failover(50); !errors.Is(err, ErrStatusUnavailable) {
		t.Fatalf("Failover without status = %v, want ErrStatusUnavailable", err)
	}
	if got, ok := c.Leader(); !ok || got != lid {
		t.Fatalf("leader changed after failed precheck: got %d ok=%v want %d", got, ok, lid)
	}
}
