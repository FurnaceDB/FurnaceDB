package replication

// repl_core_test.go ports src/replication/repl_core.zig embedded tests and
// adds hostile-payload coverage.

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func TestJournalAppendGetSequencing(t *testing.T) {
	j := NewJournal()
	if j.LastSeq() != 0 {
		t.Fatalf("empty journal last seq = %d, want 0", j.LastSeq())
	}
	if j.Get(1) != nil {
		t.Fatal("empty journal Get(1) != nil")
	}
	a := j.AppendSet([]byte("k"), []byte("v"))
	if a.Seq != 1 {
		t.Fatalf("first append seq = %d, want 1", a.Seq)
	}
	b := j.AppendDel([]byte("k"))
	if b.Seq != 2 {
		t.Fatalf("second append seq = %d, want 2", b.Seq)
	}
	if j.LastSeq() != 2 {
		t.Fatalf("last seq = %d, want 2", j.LastSeq())
	}
	got := j.Get(1)
	if got == nil || string(got.Key) != "k" || string(got.Value) != "v" || got.Kind != OpKindSet {
		t.Fatalf("Get(1) = %+v, want set k=v", got)
	}
	if j.Get(3) != nil {
		t.Fatal("Get(3) beyond tail != nil")
	}
	if j.Get(0) != nil {
		t.Fatal("Get(0) != nil")
	}
	if b.Kind != OpKindDel || len(b.Value) != 0 || b.Epoch != 1 {
		t.Fatalf("delete op = %+v", b)
	}
}

func TestJournalOwnsCopies(t *testing.T) {
	j := NewJournal()
	k := []byte("key")
	v := []byte("value")
	op := j.AppendSet(k, v)
	k[0] = 'X'
	v[0] = 'X'
	if string(op.Key) != "key" || string(op.Value) != "value" {
		t.Fatalf("journal aliased caller slices: %q=%q", op.Key, op.Value)
	}
}

func TestApplyOpStrictlyInOrderWithAtomicAppliedIndex(t *testing.T) {
	store := kv.NewMemStore()
	j := NewJournal()
	a := j.AppendSet([]byte("k"), []byte("v1"))
	b := j.AppendSet([]byte("k"), []byte("v2"))
	// Skipping ahead is rejected, never reordered.
	if err := ApplyOp(store, b); !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("ApplyOp(b) error = %v, want ErrOutOfOrder", err)
	}
	if err := ApplyOp(store, a); err != nil {
		t.Fatalf("ApplyOp(a): %v", err)
	}
	if got, err := ReadApplied(store); err != nil || got != 1 {
		t.Fatalf("ReadApplied = %d, %v; want 1, nil", got, err)
	}
	// Re-applying the same op is rejected (no silent double-apply).
	if err := ApplyOp(store, a); !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("re-ApplyOp(a) error = %v, want ErrOutOfOrder", err)
	}
	if err := ApplyOp(store, b); err != nil {
		t.Fatalf("ApplyOp(b): %v", err)
	}
	got, err := ReadLocal(store, []byte("k"))
	if err != nil || got == nil || string(got) != "v2" {
		t.Fatalf("ReadLocal(k) = %q, %v; want v2", got, err)
	}
	// Reserved keys are invisible to reads.
	if v, err := ReadLocal(store, []byte(AppliedPrefix+"applied")); err != nil || v != nil {
		t.Fatalf("ReadLocal(reserved) = %q, %v; want nil, nil", v, err)
	}
}

func TestApplyOpEmptyValueAndDelete(t *testing.T) {
	store := kv.NewMemStore()
	j := NewJournal()
	setEmpty := j.AppendSet([]byte("e"), []byte{})
	if err := ApplyOp(store, setEmpty); err != nil {
		t.Fatalf("apply empty set: %v", err)
	}
	v, err := ReadLocal(store, []byte("e"))
	if err != nil || v == nil || len(v) != 0 {
		t.Fatalf("ReadLocal(empty) = %#v, %v; want non-nil empty", v, err)
	}
	del := j.AppendDel([]byte("e"))
	if err := ApplyOp(store, del); err != nil {
		t.Fatalf("apply del: %v", err)
	}
	v, err = ReadLocal(store, []byte("e"))
	if err != nil || v != nil {
		t.Fatalf("ReadLocal(deleted) = %#v, %v; want nil, nil", v, err)
	}
}

func TestReplayConvergesFreshStoreToJournal(t *testing.T) {
	store := kv.NewMemStore()
	j := NewJournal()
	j.AppendSet([]byte("a"), []byte("1"))
	j.AppendSet([]byte("b"), []byte("2"))
	j.AppendDel([]byte("a"))
	if err := Replay(store, j, 0); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if v, err := ReadLocal(store, []byte("a")); err != nil || v != nil {
		t.Fatalf("a = %q, %v; want absent", v, err)
	}
	v, err := ReadLocal(store, []byte("b"))
	if err != nil || string(v) != "2" {
		t.Fatalf("b = %q, %v; want 2", v, err)
	}
	if got, err := ReadApplied(store); err != nil || got != 3 {
		t.Fatalf("ReadApplied = %d, %v; want 3, nil", got, err)
	}
	// Replaying the suffix from the real position is a no-op.
	if err := Replay(store, j, 3); err != nil {
		t.Fatalf("Replay suffix: %v", err)
	}
	if got, err := ReadApplied(store); err != nil || got != 3 {
		t.Fatalf("ReadApplied after suffix = %d, %v; want 3, nil", got, err)
	}
}

func TestProtocolParseFailsOpenToRaft(t *testing.T) {
	cases := []struct {
		in   string
		want Protocol
	}{
		{"repl.Raft", ProtocolRaft},
		{"repl.ChainReplication", ProtocolChain},
		{"repl.PrimaryBackup", ProtocolPrimaryBackup},
		{"bogus", ProtocolRaft},
		{"", ProtocolRaft},
	}
	for _, tc := range cases {
		if got := ParseProtocol(tc.in); got != tc.want {
			t.Errorf("ParseProtocol(%q) = %v, want %v", tc.in, got, tc.want)
		}
		if got := (Protocol(0)).Parse(tc.in); got != tc.want {
			t.Errorf("Protocol.Parse(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	if ProtocolChain.Name() != "repl.ChainReplication" {
		t.Fatalf("chain name = %q", ProtocolChain.Name())
	}
	if ProtocolPrimaryBackup.Name() != "repl.PrimaryBackup" {
		t.Fatalf("primary-backup name = %q", ProtocolPrimaryBackup.Name())
	}
	if ProtocolRaft.Name() != "repl.Raft" {
		t.Fatalf("raft name = %q", ProtocolRaft.Name())
	}
}

func TestProtocolTryParseIsStrict(t *testing.T) {
	if p, ok := TryParseProtocol("repl.ChainReplication"); !ok || p != ProtocolChain {
		t.Fatalf("TryParse chain = %v, %v", p, ok)
	}
	if p, ok := (Protocol(0)).TryParse("repl.PrimaryBackup"); !ok || p != ProtocolPrimaryBackup {
		t.Fatalf("method TryParse primary-backup = %v, %v", p, ok)
	}
	if _, ok := TryParseProtocol("bogus"); ok {
		t.Fatal("TryParse(bogus) ok=true, want false")
	}
	if _, ok := TryParseProtocol(""); ok {
		t.Fatal("TryParse(empty) ok=true, want false")
	}
}

func TestStaleGenerationOpsAreRejectedNeverMerged(t *testing.T) {
	store := kv.NewMemStore()
	j := NewJournal()
	a := j.AppendSet([]byte("k"), []byte("v1"))
	if err := ApplyOp(store, a); err != nil {
		t.Fatalf("apply a: %v", err)
	}
	if err := j.BumpEpoch(2); err != nil {
		t.Fatalf("bumpEpoch: %v", err)
	}
	b := j.AppendSet([]byte("k"), []byte("v2"))
	if err := ApplyOp(store, b); err != nil {
		t.Fatalf("apply b: %v", err)
	}
	// Forged zombie op: right next seq (3), wrong (old) generation.
	zombie := &Op{
		Seq:   3,
		Kind:  OpKindSet,
		Key:   []byte("k"),
		Value: []byte("evil"),
		Epoch: 1,
	}
	if err := ApplyOp(store, zombie); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("ApplyOp(zombie) = %v, want ErrStaleEpoch", err)
	}
	// No fork: converged value untouched, positions unmoved.
	v, err := ReadLocal(store, []byte("k"))
	if err != nil || string(v) != "v2" {
		t.Fatalf("k = %q, %v; want v2", v, err)
	}
	if got, err := ReadApplied(store); err != nil || got != 2 {
		t.Fatalf("ReadApplied = %d, %v; want 2, nil", got, err)
	}
	if got, err := ReadEpoch(store); err != nil || got != 2 {
		t.Fatalf("ReadEpoch = %d, %v; want 2, nil", got, err)
	}
}

func TestEpochGenerationsOnlyMoveForward(t *testing.T) {
	store := kv.NewMemStore()
	j := NewJournal()
	if j.Epoch != 1 {
		t.Fatalf("fresh journal epoch = %d, want 1", j.Epoch)
	}
	if err := j.BumpEpoch(1); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("BumpEpoch(1) = %v, want ErrEpochRegression", err)
	}
	if err := j.BumpEpoch(0); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("BumpEpoch(0) = %v, want ErrEpochRegression", err)
	}
	if err := j.BumpEpoch(2); err != nil {
		t.Fatalf("BumpEpoch(2): %v", err)
	}
	if j.Epoch != 2 {
		t.Fatalf("epoch = %d, want 2", j.Epoch)
	}
	// Admin write path is monotonic too.
	if err := WriteEpoch(store, 2); err != nil {
		t.Fatalf("WriteEpoch(2): %v", err)
	}
	if err := WriteEpoch(store, 1); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("WriteEpoch(1) = %v, want ErrEpochRegression", err)
	}
	if err := WriteEpoch(store, 0); !errors.Is(err, ErrInvalidEpoch) {
		t.Fatalf("WriteEpoch(0) = %v, want ErrInvalidEpoch", err)
	}
	if got, err := ReadEpoch(store); err != nil || got != 2 {
		t.Fatalf("ReadEpoch = %d, %v; want 2, nil", got, err)
	}
	// Same-epoch write is a no-op.
	if err := WriteEpoch(store, 2); err != nil {
		t.Fatalf("WriteEpoch(2) again: %v", err)
	}
}

func TestCorruptPersistedMetadataFailsLoudly(t *testing.T) {
	store := kv.NewMemStore()
	if err := kv.StorePut(store, epochKey(), []byte{1, 2, 3}); err != nil {
		t.Fatalf("put corrupt epoch: %v", err)
	}
	if _, err := ReadEpoch(store); !errors.Is(err, ErrCorruption) {
		t.Fatalf("ReadEpoch(corrupt) = %v, want ErrCorruption", err)
	}
	if err := WriteEpoch(store, 5); !errors.Is(err, ErrCorruption) {
		t.Fatalf("WriteEpoch over corrupt = %v, want ErrCorruption", err)
	}

	store2 := kv.NewMemStore()
	if err := kv.StorePut(store2, appliedKey(), []byte{9}); err != nil {
		t.Fatalf("put corrupt applied: %v", err)
	}
	if _, err := ReadApplied(store2); !errors.Is(err, ErrCorruption) {
		t.Fatalf("ReadApplied(corrupt) = %v, want ErrCorruption", err)
	}
	j := NewJournal()
	if err := ApplyOp(store2, j.AppendSet([]byte("k"), []byte("v"))); !errors.Is(err, ErrCorruption) {
		t.Fatalf("ApplyOp over corrupt applied = %v, want ErrCorruption", err)
	}
}

func TestReadLocalPreservesEmptyPresentValue(t *testing.T) {
	store := kv.NewMemStore()
	if err := kv.StorePut(store, []byte("empty"), []byte{}); err != nil {
		t.Fatalf("put empty: %v", err)
	}
	v, err := ReadLocal(store, []byte("empty"))
	if err != nil {
		t.Fatalf("ReadLocal(empty): %v", err)
	}
	if v == nil || len(v) != 0 {
		t.Fatalf("ReadLocal(empty) = %#v, want non-nil empty", v)
	}
	v, err = ReadLocal(store, []byte("missing"))
	if err != nil || v != nil {
		t.Fatalf("ReadLocal(missing) = %#v, %v; want nil, nil", v, err)
	}
}

func TestNewerGenerationAdoptedForwardAtomically(t *testing.T) {
	store := kv.NewMemStore()
	j := NewJournal()
	op := j.AppendSet([]byte("k"), []byte("v"))
	op.Epoch = 7
	if err := ApplyOp(store, op); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
	got, err := ReadEpoch(store)
	if err != nil || got != 7 {
		t.Fatalf("ReadEpoch = %d, %v; want 7, nil", got, err)
	}
	// Applied marker is little-endian u64.
	raw, err := store.Get([]byte(AppliedPrefix + "applied"))
	if err != nil || len(raw) != 8 || binary.LittleEndian.Uint64(raw) != 1 {
		t.Fatalf("applied raw = %x, %v", raw, err)
	}
	rawEpoch, err := store.Get([]byte(AppliedPrefix + "epoch"))
	if err != nil || len(rawEpoch) != 8 || binary.LittleEndian.Uint64(rawEpoch) != 7 {
		t.Fatalf("epoch raw = %x, %v", rawEpoch, err)
	}
}

func TestApplyOpRejectsInvalidKind(t *testing.T) {
	store := kv.NewMemStore()
	op := &Op{Seq: 1, Kind: OpKind(99), Key: []byte("k"), Epoch: 1}
	if err := ApplyOp(store, op); !errors.Is(err, ErrCorruption) {
		t.Fatalf("ApplyOp(invalid kind) = %v, want ErrCorruption", err)
	}
	if applied, err := ReadApplied(store); err != nil || applied != 0 {
		t.Fatalf("invalid op partially applied: applied=%d err=%v", applied, err)
	}
}
