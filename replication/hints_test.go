package replication

// hints_test.go ports src/replication/hints.zig embedded tests and adds
// generation/limit/corruption coverage.

import (
	"errors"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func TestHintStashHandbackAndStaleGenerations(t *testing.T) {
	stash := kv.NewMemStore()
	dest := kv.NewMemStore()
	if err := StashHint(stash, []byte("u/a"), []byte("va"), 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("u/b"), []byte("vb"), 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("u/c"), nil, 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 3 {
		t.Fatalf("hintCount = %d, %v; want 3", n, err)
	}
	// Restash overwrites (last write wins), it does not duplicate.
	if err := StashHint(stash, []byte("u/a"), []byte("va2"), 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 3 {
		t.Fatalf("hintCount after overwrite = %d, %v; want 3", n, err)
	}
	hb, err := HandbackHints(dest, stash, 2, 5, 100)
	if err != nil {
		t.Fatalf("HandbackHints: %v", err)
	}
	if hb.Applied != 3 || hb.Stale != 0 {
		t.Fatalf("handback stats = %+v, want applied=3 stale=0", hb)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 0 {
		t.Fatalf("hintCount after handback = %d, %v; want 0", n, err)
	}
	va, err := dest.Get([]byte("u/a"))
	if err != nil || string(va) != "va2" {
		t.Fatalf("dest u/a = %q, %v; want va2", va, err)
	}
	if vc, err := dest.Get([]byte("u/c")); err == nil || vc != nil {
		t.Fatalf("dest u/c = %q, %v; want absent", vc, err)
	}
	// Stale generation: left in place, counted, never applied.
	if err := StashHint(stash, []byte("u/d"), []byte("vd"), 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	hb2, err := HandbackHints(dest, stash, 2, 7, 100)
	if err != nil {
		t.Fatalf("HandbackHints stale: %v", err)
	}
	if hb2.Applied != 0 || hb2.Stale != 1 {
		t.Fatalf("stale handback stats = %+v, want applied=0 stale=1", hb2)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 1 {
		t.Fatalf("hintCount after stale = %d, %v; want 1", n, err)
	}
	if vd, err := dest.Get([]byte("u/d")); err == nil || vd != nil {
		t.Fatalf("dest u/d = %q, %v; want absent (stale not applied)", vd, err)
	}
	// Operator discard clears it loudly (with a count).
	if n, err := DiscardHints(stash, 2); err != nil || n != 1 {
		t.Fatalf("discardHints = %d, %v; want 1", n, err)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 0 {
		t.Fatalf("hintCount after discard = %d, %v; want 0", n, err)
	}
}

func TestHintStashRejectsHostileInputsAndFullStashes(t *testing.T) {
	stash := kv.NewMemStore()
	dest := kv.NewMemStore()
	if err := StashHint(stash, []byte("k"), []byte("v"), 0, 1, 8); !errors.Is(err, ErrBadNode) {
		t.Fatalf("dest 0 = %v, want ErrBadNode", err)
	}
	if err := StashHint(stash, []byte("k"), []byte("v"), 2, 0, 8); !errors.Is(err, ErrBadEpoch) {
		t.Fatalf("epoch 0 = %v, want ErrBadEpoch", err)
	}
	if err := StashHint(stash, []byte("\x00__raft__/x"), []byte("v"), 2, 1, 8); !errors.Is(err, ErrReservedKey) {
		t.Fatalf("reserved key = %v, want ErrReservedKey", err)
	}
	if err := StashHint(stash, []byte("k"), []byte("v"), 2, 1, 0); !errors.Is(err, ErrBadLimit) {
		t.Fatalf("limit 0 = %v, want ErrBadLimit", err)
	}
	if _, err := HandbackHints(dest, stash, 0, 1, 8); !errors.Is(err, ErrBadNode) {
		t.Fatalf("handback dest 0 = %v, want ErrBadNode", err)
	}
	if _, err := HandbackHints(dest, stash, 2, 0, 8); !errors.Is(err, ErrBadEpoch) {
		t.Fatalf("handback epoch 0 = %v, want ErrBadEpoch", err)
	}
	if _, err := HandbackHints(dest, stash, 2, 1, 0); !errors.Is(err, ErrBadLimit) {
		t.Fatalf("handback limit 0 = %v, want ErrBadLimit", err)
	}
	if _, err := DiscardHints(stash, 0); !errors.Is(err, ErrBadNode) {
		t.Fatalf("discard dest 0 = %v, want ErrBadNode", err)
	}
	// Full stash: the (cap+1)-th DISTINCT key fails; restashing an existing
	// key still succeeds.
	if err := StashHint(stash, []byte("k1"), []byte("v"), 2, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("k2"), []byte("v"), 2, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("k3"), []byte("v"), 2, 1, 2); !errors.Is(err, ErrHintsFull) {
		t.Fatalf("full stash = %v, want ErrHintsFull", err)
	}
	if err := StashHint(stash, []byte("k1"), []byte("v2"), 2, 1, 2); err != nil {
		t.Fatalf("overwrite existing in full stash: %v", err)
	}
	// Fullness is per-destination.
	if err := StashHint(stash, []byte("k3"), []byte("v"), 3, 1, 2); err != nil {
		t.Fatalf("other dest stash: %v", err)
	}
	// Corrupt hint payloads fail closed on handback.
	if err := kv.StorePut(stash, hintKey(2, []byte("k9")), []byte("short")); err != nil {
		t.Fatal(err)
	}
	if _, err := HandbackHints(dest, stash, 2, 1, 100); !errors.Is(err, ErrCorruption) {
		t.Fatalf("handback corrupt = %v, want ErrCorruption", err)
	}
}

func TestHintHandbackLimitAndTombstoneAndEmptyValue(t *testing.T) {
	stash := kv.NewMemStore()
	dest := kv.NewMemStore()
	if err := kv.StorePut(dest, []byte("u/b"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("u/a"), []byte("v1"), 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("u/b"), nil, 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("u/c"), []byte("v3"), 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("u/empty"), []byte{}, 2, 5, DefaultMaxHintsPerDest); err != nil {
		t.Fatal(err)
	}
	// Scan order is lexicographic by user key after the destination prefix.
	hb, err := HandbackHints(dest, stash, 2, 5, 2)
	if err != nil {
		t.Fatalf("limited handback: %v", err)
	}
	if hb.Applied != 2 || hb.Stale != 0 {
		t.Fatalf("limited handback stats = %+v, want applied=2", hb)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 2 {
		t.Fatalf("remaining hints = %d, %v; want 2", n, err)
	}
	if v, err := dest.Get([]byte("u/a")); err != nil || string(v) != "v1" {
		t.Fatalf("u/a = %q, %v", v, err)
	}
	if v, err := dest.Get([]byte("u/b")); err == nil || v != nil {
		t.Fatalf("tombstone did not delete u/b: %q, %v", v, err)
	}
	hb2, err := HandbackHints(dest, stash, 2, 5, 100)
	if err != nil {
		t.Fatalf("second handback: %v", err)
	}
	if hb2.Applied != 2 || hb2.Stale != 0 {
		t.Fatalf("second handback stats = %+v, want applied=2", hb2)
	}
	if v, err := dest.Get([]byte("u/c")); err != nil || string(v) != "v3" {
		t.Fatalf("u/c = %q, %v", v, err)
	}
	v, err := dest.Get([]byte("u/empty"))
	if err != nil || v == nil || len(v) != 0 {
		t.Fatalf("u/empty = %#v, %v; want present empty", v, err)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 0 {
		t.Fatalf("remaining hints after full handback = %d, %v; want 0", n, err)
	}
}

func TestHintHandbackStaleConsumesLimit(t *testing.T) {
	stash := kv.NewMemStore()
	dest := kv.NewMemStore()
	if err := StashHint(stash, []byte("u/a"), []byte("old-gen"), 2, 5, 16); err != nil {
		t.Fatal(err)
	}
	if err := StashHint(stash, []byte("u/b"), []byte("new-gen"), 2, 7, 16); err != nil {
		t.Fatal(err)
	}
	// Limit counts hints examined; scan order puts u/a first.
	hb, err := HandbackHints(dest, stash, 2, 7, 1)
	if err != nil {
		t.Fatal(err)
	}
	if hb.Applied != 0 || hb.Stale != 1 {
		t.Fatalf("stats = %+v, want stale=1 applied=0", hb)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 2 {
		t.Fatalf("hints after stale-limited = %d, %v; want 2", n, err)
	}
	if v, err := dest.Get([]byte("u/b")); err == nil || v != nil {
		t.Fatalf("u/b applied despite limit: %q, %v", v, err)
	}
	hb2, err := HandbackHints(dest, stash, 2, 7, 16)
	if err != nil {
		t.Fatal(err)
	}
	if hb2.Applied != 1 || hb2.Stale != 1 {
		t.Fatalf("stats2 = %+v, want stale=1 applied=1", hb2)
	}
	if n, err := HintCount(stash, 2); err != nil || n != 1 {
		t.Fatalf("stale hint should remain: count=%d, %v", n, err)
	}
	if v, err := dest.Get([]byte("u/a")); err == nil || v != nil {
		t.Fatalf("stale u/a applied: %q, %v", v, err)
	}
}

func TestHintDecodeCorruptionVariants(t *testing.T) {
	cases := [][]byte{
		{},                             // short
		{1, 2, 3, 4, 5, 6, 7, 8},       // missing tombstone byte
		make([]byte, 9),                // epoch 0
		{1, 0, 0, 0, 0, 0, 0, 0, 2},    // bad tombstone tag
		{1, 0, 0, 0, 0, 0, 0, 0, 1, 9}, // tombstone with trailing body
	}
	for i, raw := range cases {
		stash := kv.NewMemStore()
		dest := kv.NewMemStore()
		if err := kv.StorePut(stash, hintKey(2, []byte("u/k")), raw); err != nil {
			t.Fatal(err)
		}
		if _, err := HandbackHints(dest, stash, 2, 1, 10); !errors.Is(err, ErrCorruption) {
			t.Errorf("case %d raw=%x: %v, want ErrCorruption", i, raw, err)
		}
		if n, err := HintCount(stash, 2); err != nil || n != 1 {
			t.Errorf("case %d: corrupt hint not left in place: count=%d err=%v", i, n, err)
		}
		if v, err := dest.Get([]byte("u/k")); err == nil || v != nil {
			t.Errorf("case %d: corrupt hint applied: %q, %v", i, v, err)
		}
	}
}

func TestHintStashEncodingKeyLayout(t *testing.T) {
	stash := kv.NewMemStore()
	if err := StashHint(stash, []byte("u/k"), []byte("v"), 0x0102030405060708, 9, 4); err != nil {
		t.Fatal(err)
	}
	all, err := stash.Scan([]byte(HintPrefix))
	if err != nil || len(all) != 1 {
		t.Fatalf("scan hints = %d, %v", len(all), err)
	}
	wantKey := append(hintDestPrefix(0x0102030405060708), []byte("u/k")...)
	if string(all[0].Key) != string(wantKey) {
		t.Fatalf("hint key = %x, want %x", all[0].Key, wantKey)
	}
	if len(all[0].Value) != 9+1 {
		t.Fatalf("hint value len = %d, want 10", len(all[0].Value))
	}
	if all[0].Value[8] != 0 || string(all[0].Value[9:]) != "v" {
		t.Fatalf("hint value body = %x", all[0].Value)
	}
	// Tombstone encodes as overhead with tag 1.
	if err := StashHint(stash, []byte("u/t"), nil, NodeID(0x0102030405060708), 9, 4); err != nil {
		t.Fatal(err)
	}
	all, err = stash.Scan([]byte(HintPrefix))
	if err != nil || len(all) != 2 {
		t.Fatalf("scan hints = %d, %v", len(all), err)
	}
	for _, e := range all {
		userKey := e.Key[len(hintDestPrefix(0x0102030405060708)):]
		if string(userKey) == "u/t" {
			if len(e.Value) != 9 || e.Value[8] != 1 {
				t.Fatalf("bad tombstone encoding: %x", e.Value)
			}
		}
	}
	if n, err := HintCount(stash, 0x0102030405060708); err != nil || n != 2 {
		t.Fatalf("hintCount = %d, %v; want 2", n, err)
	}
	if n, err := DiscardHints(stash, 0x0102030405060708); err != nil || n != 2 {
		t.Fatalf("discard = %d, %v; want 2", n, err)
	}
	if _, err := HintCount(stash, 2); err != nil {
		t.Fatalf("count after discard other dest: %v", err)
	}
}
