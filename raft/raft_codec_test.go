package raft

// 对应 Zig: embedded tests in src/raft/raft_codec.zig

import (
	"bytes"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func codecRoundtrip(t *testing.T, env Envelope) Envelope {
	t.Helper()
	encoded, err := EncodeEnvelope(&env)
	if err != nil {
		t.Fatalf("encode %s: %v", env.Message.Name(), err)
	}
	back, err := DecodeEnvelope(encoded)
	if err != nil {
		t.Fatalf("decode %s: %v", env.Message.Name(), err)
	}
	if env.From != back.From || env.To != back.To || env.Term != back.Term {
		t.Fatalf("header roundtrip = (%d,%d,%d), want (%d,%d,%d)",
			back.From, back.To, back.Term, env.From, env.To, env.Term)
	}
	if env.Message.Name() != back.Message.Name() {
		t.Fatalf("message name = %q, want %q", back.Message.Name(), env.Message.Name())
	}
	return back
}

func TestChunkFramesReassembleByteExact(t *testing.T) {
	snap := make([]byte, 9000)
	for i := range snap {
		snap[i] = byte(i * 31 % 251)
	}
	env := Envelope{
		From: 1,
		To:   2,
		Term: 4,
		Message: Message{Snapshot: &SnapshotMessage{
			LastIndex:   5,
			LastTerm:    3,
			Data:        snap,
			Voters:      []Voter{},
			VotersIndex: 5,
		}},
	}
	encoded, err := EncodeEnvelope(&env)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	frames, err := ChunkEncode(encoded, 1000)
	if err != nil {
		t.Fatalf("chunkEncode: %v", err)
	}
	if len(frames) <= 2 {
		t.Fatalf("frames = %d, want > 2", len(frames))
	}
	var reasm Assembler
	for i := 0; i < len(frames)-1; i++ {
		whole, err := reasm.Feed(frames[i])
		if err != nil {
			t.Fatalf("feed %d: %v", i, err)
		}
		if whole != nil {
			t.Fatalf("feed %d completed early", i)
		}
	}
	whole, err := reasm.Feed(frames[len(frames)-1])
	if err != nil {
		t.Fatalf("feed final: %v", err)
	}
	if whole == nil {
		t.Fatal("final chunk did not complete transfer")
	}
	if !bytes.Equal(whole, encoded) {
		t.Fatalf("reassembled %d bytes, want %d byte-exact", len(whole), len(encoded))
	}
	back, err := DecodeEnvelope(whole)
	if err != nil {
		t.Fatalf("decode reassembled: %v", err)
	}
	if back.Message.Name() != "snapshot" || !bytes.Equal(back.Message.Snapshot.Data, snap) {
		t.Fatalf("reassembled snapshot mismatch: %+v", back.Message.Snapshot)
	}

	// Gap / overlap / size lie all fail closed.
	var bad Assembler
	if _, err := bad.Feed(frames[1]); !errors.Is(err, ErrCorruption) {
		t.Fatalf("gap on inactive assembler err = %v, want ErrCorruption", err)
	}
	var overlap Assembler
	if _, err := overlap.Feed(frames[0]); err != nil {
		t.Fatalf("first frame: %v", err)
	}
	if _, err := overlap.Feed(frames[0]); !errors.Is(err, ErrCorruption) {
		t.Fatalf("overlap feed err = %v, want ErrCorruption", err)
	}
	// After abort the assembler can start a fresh transfer cleanly.
	if _, err := overlap.Feed(frames[0]); err != nil {
		t.Fatalf("restart after abort: %v", err)
	}

	// Size lie: header claims a different total.
	lie := append([]byte(nil), frames[0]...)
	lie[1] = byte(lie[1] + 1)
	var lieAsm Assembler
	if _, err := lieAsm.Feed(frames[0]); err != nil {
		t.Fatalf("lie setup feed: %v", err)
	}
	if _, err := lieAsm.Feed(lie); !errors.Is(err, ErrCorruption) {
		t.Fatalf("size lie feed err = %v, want ErrCorruption", err)
	}

	// Header-only / wrong tag are rejected; over-cap total is rejected.
	if _, err := reasm.Feed([]byte{ChunkTag}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("short chunk err = %v, want ErrCorruption", err)
	}
	var over Assembler
	overFrame := make([]byte, ChunkHeaderLen+1)
	overFrame[0] = ChunkTag
	overFrame[1] = 1
	// total = 1<<30 + 1
	overFrame[8] = 0x40 // little-endian byte 3 -> 0x40000000
	if _, err := over.Feed(overFrame); !errors.Is(err, ErrCorruption) {
		t.Fatalf("over-cap chunk err = %v, want ErrCorruption", err)
	}
	if _, err := ChunkEncode(nil, 10); !errors.Is(err, ErrCorruption) {
		t.Fatalf("empty chunkEncode err = %v, want ErrCorruption", err)
	}
}

func TestChunkFrameGoldenHeader(t *testing.T) {
	frames, err := ChunkEncode([]byte("abcdefghij"), 4)
	if err != nil {
		t.Fatalf("chunkEncode: %v", err)
	}
	if len(frames) != 3 {
		t.Fatalf("frames = %d, want 3", len(frames))
	}
	wantFirst := append([]byte{ChunkTag}, []byte{
		10, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0, 0,
	}...)
	wantFirst = append(wantFirst, []byte("abcd")...)
	if !bytes.Equal(frames[0], wantFirst) {
		t.Fatalf("frame 0 = %x, want %x", frames[0], wantFirst)
	}
	wantLastPrefix := []byte{ChunkTag, 10, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0}
	if !bytes.Equal(frames[2][:ChunkHeaderLen], wantLastPrefix) || string(frames[2][ChunkHeaderLen:]) != "ij" {
		t.Fatalf("frame 2 = %x, want header %x + ij", frames[2], wantLastPrefix)
	}
}

func TestCodecRoundtripsEveryVariant(t *testing.T) {
	entries := []Entry{
		{Index: 1, Term: 1, Command: []byte("a")},
		{Index: 2, Term: 1},
	}
	envs := []Envelope{
		{From: 1, To: 2, Term: 3, Message: Message{Campaign: &CampaignMessage{LastIndex: 9, LastTerm: 2}}},
		{From: 2, To: 1, Term: 3, Message: Message{CampaignResponse: &CampaignResponseMessage{Vote: true}}},
		{From: 2, To: 1, Term: 3, Message: Message{CampaignResponse: &CampaignResponseMessage{Vote: false}}},
		{From: 1, To: 2, Term: 4, Message: Message{Heartbeat: &HeartbeatMessage{LastIndex: 9, CommitIndex: 7, ReadSeq: 42}}},
		{From: 2, To: 1, Term: 4, Message: Message{HeartbeatResponse: &HeartbeatResponseMessage{MatchIndex: 9, ReadSeq: 42}}},
		{From: 1, To: 2, Term: 4, Message: Message{Append: &AppendMessage{BaseIndex: 7, BaseTerm: 4, Entries: entries}}},
		{From: 2, To: 1, Term: 4, Message: Message{AppendResponse: &AppendResponseMessage{MatchIndex: 9, RejectIndex: 0}}},
		{From: 1, To: 2, Term: 4, Message: Message{Read: &ReadMessage{Seq: 11}}},
		{From: 2, To: 1, Term: 4, Message: Message{ReadResponse: &ReadResponseMessage{Seq: 11}}},
		{From: 1, To: 2, Term: 4, Message: Message{Snapshot: &SnapshotMessage{LastIndex: 5, LastTerm: 3, Data: []byte("snap-image"), Voters: []Voter{}, VotersIndex: 5}}},
		{From: 2, To: 1, Term: 4, Message: Message{SnapshotResponse: &SnapshotResponseMessage{OK: true}}},
		{From: 0, To: 1, Term: 4, Message: Message{ClientRequest: &ClientRequestMessage{ReplyTo: 0, ID: 77, Request: Request{Kind: RequestWrite, Command: []byte("op-bytes")}}}},
		{From: 1, To: 0, Term: 4, Message: Message{ClientResponse: &ClientResponseMessage{ReplyTo: 0, ID: 77, Response: Response{Kind: ResponseErr, Err: ClientErrorNotLeader}}}},
	}
	for _, env := range envs {
		back := codecRoundtrip(t, env)
		if !reflect.DeepEqual(env, back) {
			t.Fatalf("%s roundtrip mismatch:\n got %#v\nwant %#v", env.Message.Name(), back, env)
		}
	}

	// Status-carrying variants.
	st := Envelope{From: 1, To: 0, Term: 4, Message: Message{ClientResponse: &ClientResponseMessage{
		ReplyTo: 0,
		ID:      78,
		Response: Response{Kind: ResponseStatus, Status: Status{
			Leader: 1, Term: 4, CommitIndex: 9, AppliedIndex: 9,
		}},
	}}}
	if back := codecRoundtrip(t, st); !reflect.DeepEqual(st, back) {
		t.Fatalf("status response roundtrip mismatch: got %#v want %#v", back, st)
	}
	rd := Envelope{From: 0, To: 1, Term: 4, Message: Message{ClientRequest: &ClientRequestMessage{
		ReplyTo: 0, ID: 79, Request: Request{Kind: RequestStatus},
	}}}
	if back := codecRoundtrip(t, rd); !reflect.DeepEqual(rd, back) {
		t.Fatalf("status request roundtrip mismatch: got %#v want %#v", back, rd)
	}
	readReq := Envelope{From: 0, To: 1, Term: 4, Message: Message{ClientRequest: &ClientRequestMessage{
		ReplyTo: 2, ID: 80, Request: Request{Kind: RequestRead, Command: []byte("get-k")},
	}}}
	if back := codecRoundtrip(t, readReq); !reflect.DeepEqual(readReq, back) {
		t.Fatalf("read request roundtrip mismatch: got %#v want %#v", back, readReq)
	}
	readResp := Envelope{From: 1, To: 0, Term: 4, Message: Message{ClientResponse: &ClientResponseMessage{
		ReplyTo: 0, ID: 80, Response: Response{Kind: ResponseRead, Data: []byte{1, 2, 3}},
	}}}
	if back := codecRoundtrip(t, readResp); !reflect.DeepEqual(readResp, back) {
		t.Fatalf("read response roundtrip mismatch: got %#v want %#v", back, readResp)
	}
	writeResp := Envelope{From: 0, To: 1, Term: 4, Message: Message{ClientResponse: &ClientResponseMessage{
		ReplyTo: 0, ID: 81, Response: Response{Kind: ResponseWrite, Data: []byte{9, 0, 0, 0, 0, 0, 0, 0}},
	}}}
	if back := codecRoundtrip(t, writeResp); !reflect.DeepEqual(writeResp, back) {
		t.Fatalf("write response roundtrip mismatch: got %#v want %#v", back, writeResp)
	}
	abortResp := Envelope{From: 0, To: 1, Term: 4, Message: Message{ClientResponse: &ClientResponseMessage{
		ReplyTo: 0, ID: 82, Response: Response{Kind: ResponseErr, Err: ClientErrorAbort},
	}}}
	if back := codecRoundtrip(t, abortResp); !reflect.DeepEqual(abortResp, back) {
		t.Fatalf("abort response roundtrip mismatch: got %#v want %#v", back, abortResp)
	}

	// Membership-change entries and non-empty voter lists.
	confEnv := Envelope{From: 1, To: 2, Term: 5, Message: Message{Append: &AppendMessage{
		BaseIndex: 3,
		BaseTerm:  2,
		Entries: []Entry{
			{Index: 4, Term: 2, Conf: &ConfChange{Op: ConfOpAdd, Node: 4, Addr: []byte("127.0.0.1:9004")}},
			{Index: 5, Term: 2, Command: []byte{}},
		},
	}}}
	back := codecRoundtrip(t, confEnv)
	if !reflect.DeepEqual(confEnv, back) {
		t.Fatalf("conf append roundtrip mismatch: got %#v want %#v", back, confEnv)
	}
	// Empty-but-present commands stay non-nil across the wire.
	if back.Message.Append.Entries[1].Command == nil || len(back.Message.Append.Entries[1].Command) != 0 {
		t.Fatalf("empty command lost presence: %#v", back.Message.Append.Entries[1].Command)
	}
	if back.Message.Append.Entries[0].Conf == nil || back.Message.Append.Entries[0].Command != nil {
		t.Fatalf("conf entry arms wrong: %#v", back.Message.Append.Entries[0])
	}

	voterEnv := Envelope{From: 2, To: 1, Term: 6, Message: Message{Snapshot: &SnapshotMessage{
		LastIndex: 12,
		LastTerm:  6,
		Data:      []byte("state"),
		Voters: []Voter{
			{ID: 1, Addr: []byte{}},
			{ID: 2, Addr: []byte("10.0.0.2:9002")},
		},
		VotersIndex: 9,
	}}}
	if back := codecRoundtrip(t, voterEnv); !reflect.DeepEqual(voterEnv, back) {
		t.Fatalf("voter snapshot roundtrip mismatch: got %#v want %#v", back, voterEnv)
	}
}

func TestCodecWireBytesGolden(t *testing.T) {
	env := Envelope{From: 1, To: 2, Term: 3, Message: Message{Campaign: &CampaignMessage{LastIndex: 9, LastTerm: 2}}}
	got, err := EncodeEnvelope(&env)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	wantHex := "020100000000000000020000000000000003000000000000000109000000000000000200000000000000"
	want, _ := hex.DecodeString(wantHex)
	if !bytes.Equal(got, want) {
		t.Fatalf("campaign bytes = %x\nwant             %x", got, want)
	}

	appendEnv := Envelope{From: 1, To: 2, Term: 4, Message: Message{Append: &AppendMessage{
		BaseIndex: 3,
		BaseTerm:  2,
		Entries:   []Entry{{Index: 4, Term: 2, Command: []byte("a")}},
	}}}
	got, err = EncodeEnvelope(&appendEnv)
	if err != nil {
		t.Fatalf("encode append: %v", err)
	}
	wantHex = "0201000000000000000200000000000000040000000000000005030000000000000002000000000000000104000000000000000200000000000000010161"
	want, err = hex.DecodeString(wantHex)
	if err != nil {
		t.Fatalf("bad golden hex: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("append bytes = %x\nwant           %x", got, want)
	}
}

func TestCodecRejectsHostileInputs(t *testing.T) {
	env := Envelope{
		From: 1,
		To:   2,
		Term: 9,
		Message: Message{Append: &AppendMessage{
			BaseIndex: 3,
			BaseTerm:  2,
			Entries:   []Entry{{Index: 4, Term: 2, Command: []byte("payload-123")}},
		}},
	}
	encoded, err := EncodeEnvelope(&env)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	// Every strict prefix fails cleanly (never panics, never decodes).
	for cut := 0; cut < len(encoded); cut++ {
		back, err := DecodeEnvelope(encoded[:cut])
		if err == nil {
			t.Fatalf("strict prefix len %d decoded: %+v", cut, back)
		}
	}
	// Trailing garbage, bad version, bad tag: all corruption.
	tainted := append([]byte(nil), encoded...)
	tainted[0] = 99
	if _, err := DecodeEnvelope(tainted); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad version err = %v, want ErrCorruption", err)
	}
	trailing := append(append([]byte(nil), encoded...), 0xAA)
	if _, err := DecodeEnvelope(trailing); !errors.Is(err, ErrCorruption) {
		t.Fatalf("trailing bytes err = %v, want ErrCorruption", err)
	}
	if _, err := DecodeEnvelope([]byte{1, 2, 3}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("short junk err = %v, want ErrCorruption", err)
	}
	if _, err := DecodeEnvelope(nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("empty err = %v, want ErrCorruption", err)
	}

	// Unknown message tag.
	badTag := append([]byte(nil), encoded...)
	badTag[25] = 0
	if _, err := DecodeEnvelope(badTag); !errors.Is(err, ErrCorruption) {
		t.Fatalf("tag 0 err = %v, want ErrCorruption", err)
	}
	badTag[25] = 13
	if _, err := DecodeEnvelope(badTag); !errors.Is(err, ErrCorruption) {
		t.Fatalf("tag 13 err = %v, want ErrCorruption", err)
	}

	// Unknown entry `has` arm.
	badHas := append([]byte(nil), encoded...)
	// header 25 + tag 5 + base 8 + term 8 + count(1) + index 8 + term 8 = 59
	badHas[59] = 3
	if _, err := DecodeEnvelope(badHas); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad entry has err = %v, want ErrCorruption", err)
	}

	// Append count above the absurd-batch cap fails before allocating.
	raw := []byte{WireVersion}
	raw = wirePutU64(raw, 1)
	raw = wirePutU64(raw, 2)
	raw = wirePutU64(raw, 1)
	raw = append(raw, 5)
	raw = wirePutU64(raw, 0)
	raw = wirePutU64(raw, 0)
	raw = kv.AppendUvarint(raw, maxAppendEntriesPerMessage+1)
	if _, err := DecodeEnvelope(raw); !errors.Is(err, ErrCorruption) {
		t.Fatalf("absurd batch err = %v, want ErrCorruption", err)
	}
	// A huge declared batch with no body fails cleanly (no giant allocation).
	raw = []byte{WireVersion}
	raw = wirePutU64(raw, 1)
	raw = wirePutU64(raw, 2)
	raw = wirePutU64(raw, 1)
	raw = append(raw, 5)
	raw = wirePutU64(raw, 0)
	raw = wirePutU64(raw, 0)
	raw = kv.AppendUvarint(raw, 1000000)
	if _, err := DecodeEnvelope(raw); !errors.Is(err, ErrCorruption) {
		t.Fatalf("truncated giant batch err = %v, want ErrCorruption", err)
	}

	// Request/response unknown kinds and client errors.
	reqEnv := Envelope{From: 0, To: 1, Term: 1, Message: Message{ClientRequest: &ClientRequestMessage{
		ReplyTo: 0, ID: 5, Request: Request{Kind: RequestWrite, Command: []byte("x")},
	}}}
	reqBytes, err := EncodeEnvelope(&reqEnv)
	if err != nil {
		t.Fatalf("encode request: %v", err)
	}
	badKind := append([]byte(nil), reqBytes...)
	badKind[25+1+8+8] = 9
	if _, err := DecodeEnvelope(badKind); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad request kind err = %v, want ErrCorruption", err)
	}
	respEnv := Envelope{From: 1, To: 0, Term: 1, Message: Message{ClientResponse: &ClientResponseMessage{
		ReplyTo: 0, ID: 5, Response: Response{Kind: ResponseErr, Err: ClientErrorAbort},
	}}}
	respBytes, err := EncodeEnvelope(&respEnv)
	if err != nil {
		t.Fatalf("encode response: %v", err)
	}
	badResp := append([]byte(nil), respBytes...)
	badResp[25+1+8+8+1] = 7
	if _, err := DecodeEnvelope(badResp); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad response err code err = %v, want ErrCorruption", err)
	}
	badRespTag := append([]byte(nil), respBytes...)
	badRespTag[25+1+8+8] = 9
	if _, err := DecodeEnvelope(badRespTag); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad response kind err = %v, want ErrCorruption", err)
	}

	// Wire voter-list cap.
	vs := []byte{WireVersion}
	vs = wirePutU64(vs, 1)
	vs = wirePutU64(vs, 2)
	vs = wirePutU64(vs, 1)
	vs = append(vs, 9)
	vs = wirePutU64(vs, 1)
	vs = wirePutU64(vs, 1)
	vs = wirePutBytes(vs, nil)
	vs = kv.AppendUvarint(vs, maxWireVoters+1)
	if _, err := DecodeEnvelope(vs); !errors.Is(err, ErrCorruption) {
		t.Fatalf("too many voters err = %v, want ErrCorruption", err)
	}

	// Invalid arms/values on encode fail loudly, never panic.
	both := []Entry{{Index: 1, Term: 1, Command: []byte("x"), Conf: &ConfChange{Op: ConfOpAdd, Node: 2, Addr: []byte("a")}}}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: Message{Append: &AppendMessage{Entries: both}}}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("both entry arms err = %v, want ErrCorruption", err)
	}
	badConf := []Entry{{Index: 1, Term: 1, Conf: &ConfChange{Op: ConfOpAdd, Node: 0, Addr: []byte("a")}}}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: Message{Append: &AppendMessage{Entries: badConf}}}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("invalid conf err = %v, want ErrCorruption", err)
	}
	badVoter := []Voter{{ID: 0, Addr: []byte("a")}}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: Message{Snapshot: &SnapshotMessage{Voters: badVoter}}}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("invalid voter err = %v, want ErrCorruption", err)
	}
	longAddr := make([]byte, MaxConfAddr+1)
	bigVoter := []Voter{{ID: 1, Addr: longAddr}}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: Message{Snapshot: &SnapshotMessage{Voters: bigVoter}}}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("oversized voter addr err = %v, want ErrCorruption", err)
	}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("empty message arms err = %v, want ErrCorruption", err)
	}
	multi := Message{
		Campaign:  &CampaignMessage{},
		Heartbeat: &HeartbeatMessage{},
	}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: multi}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("multi message arms err = %v, want ErrCorruption", err)
	}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: Message{ClientRequest: &ClientRequestMessage{Request: Request{Kind: RequestKind(9)}}}}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad request kind encode err = %v, want ErrCorruption", err)
	}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: Message{ClientResponse: &ClientResponseMessage{Response: Response{Kind: ResponseKind(9)}}}}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad response kind encode err = %v, want ErrCorruption", err)
	}
	if _, err := EncodeEnvelope(&Envelope{From: 1, To: 2, Term: 1, Message: Message{ClientResponse: &ClientResponseMessage{Response: Response{Kind: ResponseErr, Err: ClientError(9)}}}}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad client error encode err = %v, want ErrCorruption", err)
	}
	if _, err := EncodeEnvelope(nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("nil envelope err = %v, want ErrCorruption", err)
	}
}
