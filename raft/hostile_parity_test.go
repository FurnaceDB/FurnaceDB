package raft

import (
	"testing"
)

// TestStoreRejectsHostileOpBytes ports the Zig hostile-op battery: no
// malformed command may execute a write or advance the applied index.
func TestStoreRejectsHostileOpBytes(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	defer fsm.Close()
	sm := fsm.StateMachine()

	applyFail := func(desc string, cmd []byte) {
		t.Helper()
		if res, err := sm.Apply(&Entry{Index: 1, Term: 1, Command: cmd}); err == nil {
			t.Fatalf("%s: hostile command executed: res=%v", desc, res)
		}
		if got := sm.GetAppliedIndex(); got != 0 {
			t.Fatalf("%s: applied index advanced to %d", desc, got)
		}
	}
	for kind := 0; kind < 256; kind++ {
		applyFail("single byte", []byte{byte(kind)})
	}
	good := EncodeSet([]byte("hk"), []byte("hv"))
	for cut := 0; cut < len(good); cut++ {
		applyFail("strict prefix", good[:cut])
	}
	applyFail("trailing junk", append(append([]byte{}, good...), 0xAA))
	evil := []byte{1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F}
	applyFail("uvarint overflow", evil)
	if _, err := sm.Read(EncodeGet([]byte("hk"))); err != nil {
		t.Fatalf("read after failures: %v", err)
	}
}
