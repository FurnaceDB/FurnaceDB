package raft

// 对应 Zig: embedded unit tests in src/raft/raft_types.zig, raft_log.zig,
// raft_message.zig, raft_persist.zig, raft_store.zig, plus node smoke tests.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func coreNewStore() kv.KvStore {
	return kv.NewMemStore()
}

func coreOpenFSM(t *testing.T, store kv.KvStore) *FurnaceStateMachine {
	t.Helper()
	fsm, err := OpenFurnaceStateMachine(store)
	if err != nil {
		t.Fatalf("OpenFurnaceStateMachine: %v", err)
	}
	return fsm
}

func coreNodeIDPtr(v NodeID) *NodeID {
	return &v
}

func TestEntryCloneRoundtrip(t *testing.T) {
	e := Entry{Index: 7, Term: 3, Command: []byte("op")}
	c := e.Clone()
	if c.Index != 7 || c.Term != 3 {
		t.Fatalf("clone index/term = (%d,%d), want (7,3)", c.Index, c.Term)
	}
	if !bytes.Equal(c.Command, []byte("op")) {
		t.Fatalf("clone command = %q, want op", c.Command)
	}
	if c.Conf != nil {
		t.Fatalf("clone conf = %+v, want nil", c.Conf)
	}
	// Deep copy: mutating the clone must not touch the original.
	c.Command[0] = 'X'
	if !bytes.Equal(e.Command, []byte("op")) {
		t.Fatalf("clone shares command backing: original = %q", e.Command)
	}

	n := Entry{Index: 1, Term: 1}
	n2 := n.Clone()
	if n2.Command != nil {
		t.Fatalf("noop clone command = %v, want nil", n2.Command)
	}
}

func TestConfChangeCodecRoundtripsWithValidation(t *testing.T) {
	c := ConfChange{Op: ConfOpAdd, Node: 4, Addr: []byte("127.0.0.1:9004")}
	enc, err := c.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	back, err := DecodeConfChange(enc)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if back.Op != ConfOpAdd || back.Node != 4 || !bytes.Equal(back.Addr, []byte("127.0.0.1:9004")) {
		t.Fatalf("roundtrip = %+v", back)
	}

	// Empty addr on add, node 0, unknown op: all corruption.
	badAdd := ConfChange{Op: ConfOpAdd, Node: 1, Addr: []byte{}}
	if _, err := badAdd.Encode(); !errors.Is(err, ErrCorruption) {
		t.Fatalf("encode bad add: err = %v, want ErrCorruption", err)
	}
	badCases := [][]byte{
		{},
		{1},
		{9, 1, 0, 0, 0, 0, 0, 0, 0, 0},
		{1, 0, 0, 0, 0, 0, 0, 0, 0, 0},
	}
	for i, tc := range badCases {
		if _, err := DecodeConfChange(tc); !errors.Is(err, ErrCorruption) {
			t.Errorf("bad case %d: err = %v, want ErrCorruption", i, err)
		}
	}
	// Truncated address and trailing garbage both fail closed.
	trunc := []byte{1, 2, 0, 0, 0, 0, 0, 0, 0, 5, 'a', 'b'}
	if _, err := DecodeConfChange(trunc); !errors.Is(err, ErrCorruption) {
		t.Errorf("truncated: err = %v, want ErrCorruption", err)
	}
	trailing := append(append([]byte{}, enc...), 'z', 'z')
	if _, err := DecodeConfChange(trailing); !errors.Is(err, ErrCorruption) {
		t.Errorf("trailing: err = %v, want ErrCorruption", err)
	}

	// Entry arms are exclusive.
	both := Entry{
		Index:   1,
		Term:    1,
		Command: []byte("x"),
		Conf:    &ConfChange{Op: ConfOpAdd, Node: 2, Addr: []byte("a")},
	}
	if err := both.Validate(); !errors.Is(err, ErrCorruption) {
		t.Errorf("both arms: err = %v, want ErrCorruption", err)
	}
	ok := Entry{Index: 1, Term: 1, Conf: &ConfChange{Op: ConfOpRemove, Node: 2, Addr: []byte{}}}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid conf entry: %v", err)
	}
	kc := ok.Clone()
	if kc.Conf == nil || kc.Conf.Op != ConfOpRemove {
		t.Fatalf("cloned conf = %+v", kc.Conf)
	}
	// Conf must be deep-copied.
	add := Entry{Index: 2, Term: 1, Conf: &ConfChange{Op: ConfOpAdd, Node: 3, Addr: []byte("abc")}}
	addClone := add.Clone()
	addClone.Conf.Addr[0] = 'Z'
	if string(add.Conf.Addr) != "abc" {
		t.Fatalf("clone shares conf addr: original = %q", add.Conf.Addr)
	}
}

func TestLogAppendGetHasBasics(t *testing.T) {
	var log RaftLog
	if log.LastIndex() != 0 {
		t.Fatalf("empty LastIndex = %d, want 0", log.LastIndex())
	}
	if !log.Has(0, 99) {
		t.Fatal("Has(0, any) must be true (null index always matches)")
	}
	idx1 := log.Append(1, []byte("a"))
	idx2 := log.Append(1, nil)
	if idx1 != 1 || idx2 != 2 {
		t.Fatalf("append indices = (%d,%d), want (1,2)", idx1, idx2)
	}
	if log.LastTerm() != 1 {
		t.Fatalf("LastTerm = %d, want 1", log.LastTerm())
	}
	if !log.Has(1, 1) || log.Has(1, 2) || log.Has(9, 1) {
		t.Fatal("Has results mismatch")
	}
	if e := log.Get(1); e == nil || string(e.Command) != "a" {
		t.Fatalf("Get(1) = %+v", e)
	}
	log.Commit(1)
	if log.CommitIndex != 1 {
		t.Fatalf("CommitIndex = %d, want 1", log.CommitIndex)
	}
	log.Commit(1) // idempotent, never regresses
	if log.CommitIndex != 1 {
		t.Fatalf("CommitIndex after re-commit = %d, want 1", log.CommitIndex)
	}
}

func TestLogSpliceReplacesDivergentTail(t *testing.T) {
	var log RaftLog
	log.Append(1, []byte("a"))
	log.Append(1, []byte("b"))
	log.Append(2, []byte("c"))
	log.Commit(1)
	// Identical prefix is skipped; divergent suffix overwrites.
	incoming := []Entry{
		{Index: 2, Term: 1, Command: []byte("b")},
		{Index: 3, Term: 3, Command: []byte("c2")},
		{Index: 4, Term: 3},
	}
	log.Splice(2, incoming)
	if log.LastIndex() != 4 || log.LastTerm() != 3 {
		t.Fatalf("after splice last = (%d,%d), want (4,3)", log.LastIndex(), log.LastTerm())
	}
	if got := log.Get(3); got == nil || string(got.Command) != "c2" {
		t.Fatalf("Get(3) = %+v, want c2", got)
	}
	if got := log.Get(4); got == nil || got.Command != nil {
		t.Fatalf("Get(4) = %+v, want noop", got)
	}
	if got := log.Get(1); got == nil || string(got.Command) != "a" {
		t.Fatalf("committed entry changed: %+v", got)
	}
}

func TestLogSpliceDeepCopiesConfEntries(t *testing.T) {
	var log RaftLog
	log.Append(1, nil)
	incoming := []Entry{
		{Index: 2, Term: 1, Conf: &ConfChange{Op: ConfOpAdd, Node: 7, Addr: []byte("10.0.0.7:1")}},
	}
	log.Splice(2, incoming)
	// Mutating the source must not affect the stored entry.
	incoming[0].Conf.Addr[0] = 'X'
	stored := log.Get(2)
	if stored == nil || stored.Conf == nil {
		t.Fatalf("stored = %+v, want conf entry", stored)
	}
	if stored.Conf.Op != ConfOpAdd || stored.Conf.Node != 7 {
		t.Fatalf("stored conf = %+v", stored.Conf)
	}
	if string(stored.Conf.Addr) != "10.0.0.7:1" {
		t.Fatalf("stored conf addr = %q, want 10.0.0.7:1", stored.Conf.Addr)
	}
	if stored.Command != nil {
		t.Fatalf("stored command = %q, want nil", stored.Command)
	}
	// Redundant re-splice is a no-op.
	again := []Entry{
		{Index: 2, Term: 1, Conf: &ConfChange{Op: ConfOpAdd, Node: 7, Addr: []byte("10.0.0.7:1")}},
	}
	log.Splice(2, again)
	if log.LastIndex() != 2 {
		t.Fatalf("LastIndex after redundant splice = %d, want 2", log.LastIndex())
	}
}

func TestLogCompactAdvancesBase(t *testing.T) {
	var log RaftLog
	log.Append(1, []byte("a"))
	log.Append(2, []byte("b"))
	log.Append(2, []byte("c"))
	log.Commit(2)
	log.Compact(2, 2)
	if log.BaseIndex != 2 || log.BaseTerm != 2 {
		t.Fatalf("base = (%d,%d), want (2,2)", log.BaseIndex, log.BaseTerm)
	}
	if log.Get(1) != nil || log.Get(2) != nil {
		t.Fatal("compacted-away entries must not be visible")
	}
	if !log.Has(2, 2) || log.Has(2, 1) {
		t.Fatal("base match semantics wrong")
	}
	if got := log.Get(3); got == nil || string(got.Command) != "c" {
		t.Fatalf("Get(3) = %+v, want c", got)
	}
	if idx := log.Append(2, []byte("d")); idx != 4 {
		t.Fatalf("append after compact = %d, want 4", idx)
	}
}

func TestEnvelopeMessageNamesAndPayloads(t *testing.T) {
	entries := []Entry{{Index: 1, Term: 1, Command: []byte("cmd")}}
	env := Envelope{
		From: 1,
		To:   2,
		Term: 3,
		Message: Message{Append: &AppendMessage{
			BaseIndex: 0,
			BaseTerm:  0,
			Entries:   entries,
		}},
	}
	if env.Message.Name() != "append" {
		t.Fatalf("name = %q, want append", env.Message.Name())
	}
	names := []struct {
		name string
		msg  Message
	}{
		{"campaign", Message{Campaign: &CampaignMessage{}}},
		{"campaign_response", Message{CampaignResponse: &CampaignResponseMessage{}}},
		{"heartbeat", Message{Heartbeat: &HeartbeatMessage{}}},
		{"heartbeat_response", Message{HeartbeatResponse: &HeartbeatResponseMessage{}}},
		{"append", Message{Append: &AppendMessage{}}},
		{"append_response", Message{AppendResponse: &AppendResponseMessage{}}},
		{"read", Message{Read: &ReadMessage{}}},
		{"read_response", Message{ReadResponse: &ReadResponseMessage{}}},
		{"snapshot", Message{Snapshot: &SnapshotMessage{}}},
		{"snapshot_response", Message{SnapshotResponse: &SnapshotResponseMessage{}}},
		{"client_request", Message{ClientRequest: &ClientRequestMessage{}}},
		{"client_response", Message{ClientResponse: &ClientResponseMessage{}}},
	}
	for _, tc := range names {
		if got := tc.msg.Name(); got != tc.name {
			t.Errorf("Name() = %q, want %q", got, tc.name)
		}
	}
	if empty := (Message{}); empty.Name() != "" {
		t.Errorf("empty Name() = %q, want empty", empty.Name())
	}
}

func TestRequestResponseClone(t *testing.T) {
	req := Request{Kind: RequestWrite, Command: []byte("op")}
	dup := req.Clone()
	if dup.Kind != RequestWrite || !bytes.Equal(dup.Command, []byte("op")) {
		t.Fatalf("request clone = %+v", dup)
	}
	dup.Command[0] = 'X'
	if !bytes.Equal(req.Command, []byte("op")) {
		t.Fatalf("request clone shares command: original = %q", req.Command)
	}

	resp := ClientResponse{ID: 9, Response: Response{Kind: ResponseErr, Err: ClientErrorAbort}}
	if resp.ID != 9 || resp.Response.Kind != ResponseErr || resp.Response.Err != ClientErrorAbort {
		t.Fatalf("client response = %+v", resp)
	}
	readResp := Response{Kind: ResponseRead, Data: []byte("data")}
	readClone := readResp.Clone()
	if readClone.Kind != ResponseRead || !bytes.Equal(readClone.Data, []byte("data")) {
		t.Fatalf("response clone = %+v", readClone)
	}
	readClone.Data[0] = 'Z'
	if !bytes.Equal(readResp.Data, []byte("data")) {
		t.Fatalf("response clone shares data: original = %q", readResp.Data)
	}
	statusResp := Response{Kind: ResponseStatus, Status: Status{Leader: 3, Term: 4, CommitIndex: 5, AppliedIndex: 6}}
	statusClone := statusResp.Clone()
	if statusClone.Kind != ResponseStatus || statusClone.Status != statusResp.Status {
		t.Fatalf("status clone = %+v", statusClone)
	}
}

func TestHardStateRoundtrip(t *testing.T) {
	store := coreNewStore()
	hs, err := LoadHardState(store)
	if err != nil {
		t.Fatalf("load fresh hard state: %v", err)
	}
	if hs.Term != 0 || hs.VotedFor != nil {
		t.Fatalf("fresh hard state = %+v", hs)
	}
	if err := SaveHardState(store, 7, coreNodeIDPtr(3)); err != nil {
		t.Fatalf("save: %v", err)
	}
	hs, err = LoadHardState(store)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if hs.Term != 7 || hs.VotedFor == nil || *hs.VotedFor != 3 {
		t.Fatalf("hard state = %+v, want term 7 voted 3", hs)
	}
	if err := SaveHardState(store, 8, nil); err != nil {
		t.Fatalf("save nil vote: %v", err)
	}
	hs, err = LoadHardState(store)
	if err != nil {
		t.Fatalf("load nil vote: %v", err)
	}
	if hs.Term != 8 || hs.VotedFor != nil {
		t.Fatalf("hard state = %+v, want term 8 no vote", hs)
	}
}

func TestLogEntriesRoundtripWithTruncation(t *testing.T) {
	store := coreNewStore()
	e1 := Entry{Index: 1, Term: 1, Command: []byte("a")}
	e2 := Entry{Index: 2, Term: 1}
	e3 := Entry{Index: 3, Term: 2, Command: []byte("b")}
	if err := WriteLogEntries(store, []Entry{e1, e2, e3}); err != nil {
		t.Fatalf("write: %v", err)
	}
	last, err := LoadLastIndex(store)
	if err != nil || last != 3 {
		t.Fatalf("last index = %d, err %v, want 3", last, err)
	}
	loaded, err := LoadLogEntries(store, 2)
	if err != nil {
		t.Fatalf("load entries: %v", err)
	}
	if len(loaded) != 2 {
		t.Fatalf("loaded %d entries, want 2", len(loaded))
	}
	if loaded[0].Command != nil {
		t.Fatalf("loaded[0].Command = %q, want nil", loaded[0].Command)
	}
	if string(loaded[1].Command) != "b" {
		t.Fatalf("loaded[1].Command = %q, want b", loaded[1].Command)
	}
	if err := DeleteLogRange(store, 3, 3); err != nil {
		t.Fatalf("delete range: %v", err)
	}
	last, err = LoadLastIndex(store)
	if err != nil || last != 2 {
		t.Fatalf("last index after delete = %d, err %v, want 2", last, err)
	}
	if err := SaveCommit(store, 2, 1); err != nil {
		t.Fatalf("save commit: %v", err)
	}
	c, err := LoadCommit(store)
	if err != nil {
		t.Fatalf("load commit: %v", err)
	}
	if c.Index != 2 || c.Term != 1 {
		t.Fatalf("commit = %+v, want {2 1}", c)
	}
	snap := Snapshot{LastIndex: 2, LastTerm: 1, Data: []byte("snapdata")}
	if err := SaveSnapshot(store, &snap); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}
	loadedSnap, err := LoadSnapshot(store)
	if err != nil || loadedSnap == nil {
		t.Fatalf("load snapshot: %v, %v", loadedSnap, err)
	}
	if string(loadedSnap.Data) != "snapdata" {
		t.Fatalf("snapshot data = %q, want snapdata", loadedSnap.Data)
	}
}

func TestVotersStateRoundtripsAndSnapshotsCarryMembership(t *testing.T) {
	store := coreNewStore()
	vs, err := LoadVoters(store)
	if err != nil {
		t.Fatalf("load voters fresh: %v", err)
	}
	if vs != nil {
		t.Fatalf("fresh voters = %+v, want nil", vs)
	}
	voters := []Voter{
		{ID: 2, Addr: []byte("10.0.0.2:9001")},
		{ID: 5, Addr: []byte{}},
	}
	if err := SaveVoters(store, 42, voters); err != nil {
		t.Fatalf("save voters: %v", err)
	}
	loaded, err := LoadVoters(store)
	if err != nil || loaded == nil {
		t.Fatalf("load voters: %v, %v", loaded, err)
	}
	if loaded.VotersIndex != 42 || len(loaded.Voters) != 2 {
		t.Fatalf("loaded voters = %+v", loaded)
	}
	if loaded.Voters[0].ID != 2 || string(loaded.Voters[0].Addr) != "10.0.0.2:9001" {
		t.Fatalf("loaded voter 0 = %+v", loaded.Voters[0])
	}
	if loaded.Voters[1].ID != 5 || len(loaded.Voters[1].Addr) != 0 {
		t.Fatalf("loaded voter 1 = %+v", loaded.Voters[1])
	}

	snap := Snapshot{
		LastIndex:   9,
		LastTerm:    3,
		Data:        []byte("img"),
		Voters:      cloneVoters(voters),
		VotersIndex: 7,
	}
	if err := SaveSnapshot(store, &snap); err != nil {
		t.Fatalf("save snapshot with voters: %v", err)
	}
	back, err := LoadSnapshot(store)
	if err != nil || back == nil {
		t.Fatalf("load snapshot with voters: %v, %v", back, err)
	}
	if back.LastIndex != 9 || back.VotersIndex != 7 || len(back.Voters) != 2 {
		t.Fatalf("snapshot back = %+v", back)
	}
	if string(back.Voters[0].Addr) != "10.0.0.2:9001" {
		t.Fatalf("snapshot voter addr = %q", back.Voters[0].Addr)
	}

	// Legacy image (no voter section) decodes as empty.
	legacyRaw := []byte{
		1, 0, 0, 0, 0, 0, 0, 0, // last_index = 1
		1, 0, 0, 0, 0, 0, 0, 0, // last_term = 1
		1, 0, 0, 0, 0, 0, 0, 0, // data len = 1
		'x',
	}
	if err := store.Apply([]kv.Write{{Key: []byte(Prefix + "snap"), Value: legacyRaw}}); err != nil {
		t.Fatalf("write legacy snapshot: %v", err)
	}
	legacy, err := LoadSnapshot(store)
	if err != nil || legacy == nil {
		t.Fatalf("load legacy snapshot: %v, %v", legacy, err)
	}
	if len(legacy.Voters) != 0 || legacy.VotersIndex != 0 {
		t.Fatalf("legacy voters = %d/%d, want 0/0", len(legacy.Voters), legacy.VotersIndex)
	}
	if string(legacy.Data) != "x" {
		t.Fatalf("legacy data = %q, want x", legacy.Data)
	}
}

func TestMalformedLogKeysFailLoudly(t *testing.T) {
	store := coreNewStore()
	if err := store.Apply([]kv.Write{{Key: []byte(Prefix + "log/not-an-index"), Value: []byte("junk")}}); err != nil {
		t.Fatalf("seed malformed key: %v", err)
	}
	if _, err := LoadLogEntries(store, 0); !errors.Is(err, ErrCorruption) {
		t.Errorf("LoadLogEntries err = %v, want ErrCorruption", err)
	}
	if _, err := LoadLastIndex(store); !errors.Is(err, ErrCorruption) {
		t.Errorf("LoadLastIndex err = %v, want ErrCorruption", err)
	}
	if err := DeleteLogRange(store, 0, 99); !errors.Is(err, ErrCorruption) {
		t.Errorf("DeleteLogRange err = %v, want ErrCorruption", err)
	}
}

func TestStoreApplyReadRoundtrip(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	defer fsm.Close()
	sm := fsm.StateMachine()
	if sm.GetAppliedIndex() != 0 {
		t.Fatalf("fresh applied = %d, want 0", sm.GetAppliedIndex())
	}
	op := EncodeSet([]byte("k"), []byte("v"))
	res, err := sm.Apply(&Entry{Index: 1, Term: 1, Command: op})
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(res) != 8 || Index(binary.LittleEndian.Uint64(res)) != 1 {
		t.Fatalf("apply result = %v, want u64 1", res)
	}
	if sm.GetAppliedIndex() != 1 {
		t.Fatalf("applied = %d, want 1", sm.GetAppliedIndex())
	}
	got, err := sm.Read(EncodeGet([]byte("k")))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(got) < 1 || got[0] != 1 {
		t.Fatalf("read result = %v, want found", got)
	}
	if !bytes.Equal(got, []byte{1, 1, 'v'}) {
		t.Fatalf("read result = %v, want [1 1 v]", got)
	}
	// Noop advances without touching data.
	if _, err := sm.Apply(&Entry{Index: 2, Term: 1}); err != nil {
		t.Fatalf("apply noop: %v", err)
	}
	if sm.GetAppliedIndex() != 2 {
		t.Fatalf("applied after noop = %d, want 2", sm.GetAppliedIndex())
	}
}

func TestStoreSnapshotInstallRoundtrip(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	defer fsm.Close()
	sm := fsm.StateMachine()
	if _, err := sm.Apply(&Entry{Index: 1, Term: 1, Command: EncodeSet([]byte("a"), []byte("1"))}); err != nil {
		t.Fatalf("apply 1: %v", err)
	}
	if _, err := sm.Apply(&Entry{Index: 2, Term: 1, Command: EncodeSet([]byte("b"), []byte("2"))}); err != nil {
		t.Fatalf("apply 2: %v", err)
	}
	snap, err := sm.TakeSnapshot()
	if err != nil {
		t.Fatalf("take snapshot: %v", err)
	}
	// Diverge, then restore.
	if _, err := sm.Apply(&Entry{Index: 3, Term: 1, Command: EncodeSet([]byte("c"), []byte("3"))}); err != nil {
		t.Fatalf("apply 3: %v", err)
	}
	if err := sm.InstallSnapshot(snap); err != nil {
		t.Fatalf("install snapshot: %v", err)
	}
	if sm.GetAppliedIndex() != 2 {
		t.Fatalf("applied after install = %d, want 2", sm.GetAppliedIndex())
	}
	got, err := sm.Read(EncodeGet([]byte("c")))
	if err != nil {
		t.Fatalf("read c: %v", err)
	}
	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("read c after restore = %v, want absent", got)
	}
	gotA, err := sm.Read(EncodeGet([]byte("a")))
	if err != nil {
		t.Fatalf("read a: %v", err)
	}
	if !bytes.Equal(gotA, []byte{1, 1, '1'}) {
		t.Fatalf("read a after restore = %v", gotA)
	}
}

func TestStoreRejectsReservedPrefixWrites(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	defer fsm.Close()
	sm := fsm.StateMachine()
	evil := EncodeSet([]byte(Prefix+"hs"), []byte("evil"))
	if _, err := sm.Apply(&Entry{Index: 1, Term: 1, Command: evil}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("apply reserved key: err = %v, want ErrCorruption", err)
	}
	if sm.GetAppliedIndex() != 0 {
		t.Fatalf("applied = %d, want 0", sm.GetAppliedIndex())
	}
	hs, err := LoadHardState(store)
	if err != nil {
		t.Fatalf("load hard state: %v", err)
	}
	if hs.Term != 0 || hs.VotedFor != nil {
		t.Fatalf("hard state mutated: %+v", hs)
	}
	// Reserved keys are invisible to client reads.
	got, err := sm.Read(EncodeGet([]byte(Prefix + "hs")))
	if err != nil {
		t.Fatalf("read reserved: %v", err)
	}
	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("read reserved = %v, want absent", got)
	}
}

func TestStoreRejectsCorruptSnapshotImagesWithoutMutatingData(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	defer fsm.Close()
	sm := fsm.StateMachine()
	if _, err := sm.Apply(&Entry{Index: 1, Term: 1, Command: EncodeSet([]byte("a"), []byte("1"))}); err != nil {
		t.Fatalf("apply: %v", err)
	}
	// Truncated image (header claims 1 record, body empty) fails with
	// ErrTruncated.
	bad := make([]byte, 12)
	binary.LittleEndian.PutUint64(bad[0:8], 1)
	binary.LittleEndian.PutUint32(bad[8:12], 1)
	if err := sm.InstallSnapshot(bad); !errors.Is(err, ErrTruncated) {
		t.Fatalf("install truncated snapshot: err = %v, want ErrTruncated", err)
	}
	// Trailing garbage fails with ErrCorruption.
	snap, err := sm.TakeSnapshot()
	if err != nil {
		t.Fatalf("take snapshot: %v", err)
	}
	evil := append(append([]byte{}, snap...), 0xFF)
	if err := sm.InstallSnapshot(evil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("install trailing garbage: err = %v, want ErrCorruption", err)
	}
	// Good data is still there in both cases.
	got, err := sm.Read(EncodeGet([]byte("a")))
	if err != nil {
		t.Fatalf("read a: %v", err)
	}
	if len(got) < 1 || got[0] != 1 {
		t.Fatalf("read a = %v, want present", got)
	}
	if sm.GetAppliedIndex() != 1 {
		t.Fatalf("applied = %d, want 1", sm.GetAppliedIndex())
	}
}

func TestNodeOpenConfigValidation(t *testing.T) {
	// Default config opens fine.
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	nd, err := OpenNode(1, nil, DefaultConfig(), fsm.StateMachine(), store, 1, 0)
	if err != nil {
		t.Fatalf("open with default config: %v", err)
	}
	nd.Close()

	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"max<=min", func(c *Config) { c.ElectionTimeoutMaxMs = c.ElectionTimeoutMinMs }},
		{"min<3*heartbeat", func(c *Config) { c.ElectionTimeoutMinMs = c.HeartbeatIntervalMs * 2 }},
		{"append budget < command cap", func(c *Config) { c.MaxAppendBytes = c.MaxCommandBytes - 1 }},
		{"snapshot retry zero", func(c *Config) { c.SnapshotRetryMs = 0 }},
		{"dedup capacity zero", func(c *Config) { c.DedupCapacity = 0 }},
		{"client timeout zero", func(c *Config) { c.ClientTimeoutMs = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mutate(&cfg)
			mem := coreNewStore()
			fsm := coreOpenFSM(t, mem)
			if _, err := OpenNode(1, nil, cfg, fsm.StateMachine(), mem, 1, 0); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func coreRunUntilLeader(t *testing.T, nd *Node, cfg Config, now *int64) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if nd.IsLeader() {
			return
		}
		*now += int64(cfg.TickMs)
		if err := nd.Tick(*now); err != nil {
			t.Fatalf("tick: %v", err)
		}
	}
	t.Fatalf("node %d did not become leader", nd.ID)
}

func TestNodeSingleNodeWriteReadDedupAndAdmission(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	cfg := TestConfig()
	cfg.MaxCommandBytes = 1024 // smaller cap for admission tests
	nd, err := OpenNode(1, nil, cfg, fsm.StateMachine(), store, 11, 0)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer nd.Close()
	var now int64
	coreRunUntilLeader(t, nd, cfg, &now)
	if nd.LeaderID() != 1 || nd.Term == 0 {
		t.Fatalf("leader setup: id=%d term=%d", nd.LeaderID(), nd.Term)
	}

	// Write commits and applies synchronously on a single node.
	op := EncodeSet([]byte("k"), []byte("v"))
	idx, err := nd.Propose(op, LocalClient, 1)
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	resps := nd.TakeResponses()
	if len(resps) != 1 {
		t.Fatalf("responses after propose = %d, want 1", len(resps))
	}
	if resps[0].ID != 1 || resps[0].Response.Kind != ResponseWrite {
		t.Fatalf("propose response = %+v", resps[0])
	}
	if got := Index(binary.LittleEndian.Uint64(resps[0].Response.Data)); got != idx {
		t.Fatalf("response index = %d, want %d", got, idx)
	}

	// Retry with the same id replays the cached result, appends nothing.
	lastBefore := nd.Log.LastIndex()
	retryOp := EncodeSet([]byte("k2"), []byte("nope"))
	idx2, err := nd.Propose(retryOp, LocalClient, 1)
	if err != nil {
		t.Fatalf("retry propose: %v", err)
	}
	if idx2 != idx || nd.Log.LastIndex() != lastBefore {
		t.Fatalf("retry: idx=%d/%d last=%d/%d", idx2, idx, nd.Log.LastIndex(), lastBefore)
	}
	resps = nd.TakeResponses()
	if len(resps) != 1 || resps[0].ID != 1 || resps[0].Response.Kind != ResponseWrite {
		t.Fatalf("retry response = %+v", resps)
	}
	if nd.Metrics.RequestsDeduped < 1 {
		t.Fatalf("requests_deduped = %d, want >= 1", nd.Metrics.RequestsDeduped)
	}
	// The retried command was not applied.
	got, err := fsm.Read(EncodeGet([]byte("k2")))
	if err != nil {
		t.Fatalf("read k2: %v", err)
	}
	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("k2 = %v, want absent", got)
	}

	// ReadIndex read on a single node is served synchronously.
	if err := nd.ClientRead(EncodeGet([]byte("k")), LocalClient, 2); err != nil {
		t.Fatalf("client read: %v", err)
	}
	resps = nd.TakeResponses()
	if len(resps) != 1 || resps[0].ID != 2 || resps[0].Response.Kind != ResponseRead {
		t.Fatalf("read response = %+v", resps)
	}
	if !bytes.Equal(resps[0].Response.Data, []byte{1, 1, 'v'}) {
		t.Fatalf("read data = %v, want [1 1 v]", resps[0].Response.Data)
	}
	if nd.Metrics.ReadsServed < 1 {
		t.Fatalf("reads_served = %d, want >= 1", nd.Metrics.ReadsServed)
	}

	// Admission: oversized and reserved-prefix commands are rejected loudly
	// with nothing appended.
	before := nd.Log.LastIndex()
	big := make([]byte, cfg.MaxCommandBytes+1)
	if _, err := nd.Propose(big, LocalClient, 3); !errors.Is(err, ErrCommandTooLarge) {
		t.Fatalf("oversized err = %v, want ErrCommandTooLarge", err)
	}
	forged := []byte{ReservedCmdByte, 1, 2, 3}
	if _, err := nd.Propose(forged, LocalClient, 4); !errors.Is(err, ErrReservedCommand) {
		t.Fatalf("reserved err = %v, want ErrReservedCommand", err)
	}
	if nd.Log.LastIndex() != before {
		t.Fatalf("rejected commands appended: last = %d, want %d", nd.Log.LastIndex(), before)
	}
}

func TestNodeSnapshotAndRestartRecovery(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	cfg := TestConfig()
	cfg.SnapshotThreshold = 2
	nd, err := OpenNode(1, nil, cfg, fsm.StateMachine(), store, 5, 0)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	var now int64
	coreRunUntilLeader(t, nd, cfg, &now)
	for i := 0; i < 3; i++ {
		key := []byte{'k', byte('0' + i)}
		val := []byte{'v', byte('0' + i)}
		if _, err := nd.Propose(EncodeSet(key, val), LocalClient, RequestID(10+i)); err != nil {
			t.Fatalf("propose %d: %v", i, err)
		}
		_ = nd.TakeResponses()
	}
	if nd.Log.BaseIndex == 0 {
		t.Fatal("expected snapshot to advance log base")
	}
	base := nd.Log.BaseIndex
	nd.Close()

	// Reopen against the same store: snapshot base, applied state, and
	// applied index are recovered.
	fsm2 := coreOpenFSM(t, store)
	nd2, err := OpenNode(1, nil, cfg, fsm2.StateMachine(), store, 5, now)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer nd2.Close()
	if nd2.Log.BaseIndex != base {
		t.Fatalf("recovered base = %d, want %d", nd2.Log.BaseIndex, base)
	}
	if nd2.AppliedIndex < base {
		t.Fatalf("recovered applied = %d, want >= %d", nd2.AppliedIndex, base)
	}
	got, err := fsm2.Read(EncodeGet([]byte("k2")))
	if err != nil {
		t.Fatalf("read k2 after restart: %v", err)
	}
	if !bytes.Equal(got, []byte{1, 2, 'v', '2'}) {
		t.Fatalf("k2 after restart = %v", got)
	}
}
