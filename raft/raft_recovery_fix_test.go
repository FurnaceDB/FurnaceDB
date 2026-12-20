package raft

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/summer-boythink/furnacedb/kv"
)

func TestFollowerAppendPersistsOverwrittenSuffix(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	cfg := DefaultConfig()
	nd, err := OpenNode(2, []NodeID{1, 3}, cfg, fsm.StateMachine(), store, 7, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Term 1 entries [1:a, 2:b] from leader 1.
	nd.Receive(Envelope{From: 1, To: 2, Term: 1, Message: Message{Append: &AppendMessage{
		BaseIndex: 0,
		BaseTerm:  0,
		Entries: []Entry{
			{Index: 1, Term: 1, Command: []byte("a")},
			{Index: 2, Term: 1, Command: []byte("b")},
		},
	}}})
	if err := nd.Tick(1); err != nil {
		t.Fatal(err)
	}
	// New leader 3 in term 2 replaces entry 2 and appends entry 3.
	nd.Receive(Envelope{From: 3, To: 2, Term: 2, Message: Message{Append: &AppendMessage{
		BaseIndex: 1,
		BaseTerm:  1,
		Entries: []Entry{
			{Index: 2, Term: 2, Command: []byte("c")},
			{Index: 3, Term: 2, Command: []byte("d")},
		},
	}}})
	if err := nd.Tick(2); err != nil {
		t.Fatal(err)
	}
	nd.Close()

	// Reopen against the same durable store: rewritten entry 2 must be term2:c.
	fsm2 := coreOpenFSM(t, store)
	nd2, err := OpenNode(2, []NodeID{1, 3}, cfg, fsm2.StateMachine(), store, 7, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer nd2.Close()
	if e := nd2.Log.Get(2); e == nil || e.Term != 2 || string(e.Command) != "c" {
		t.Fatalf("persisted entry 2 = %+v, want term2 c", e)
	}
	if e := nd2.Log.Get(3); e == nil || e.Term != 2 || string(e.Command) != "d" {
		t.Fatalf("persisted entry 3 = %+v, want term2 d", e)
	}
	if e := nd2.Log.Get(1); e == nil || e.Term != 1 || string(e.Command) != "a" {
		t.Fatalf("persisted entry 1 = %+v, want term1 a", e)
	}
}

func TestOpenNodeRestoresCommitAndReplaysApplied(t *testing.T) {
	store := coreNewStore()
	entries := []Entry{
		{Index: 1, Term: 1, Command: EncodeSet([]byte("k"), []byte("v"))},
		{Index: 2, Term: 1, Command: nil}, // noop
	}
	if err := WriteLogEntries(store, entries); err != nil {
		t.Fatal(err)
	}
	if err := SaveCommit(store, 2, 1); err != nil {
		t.Fatal(err)
	}
	if err := SaveHardState(store, 1, nil); err != nil {
		t.Fatal(err)
	}
	fsm := coreOpenFSM(t, store)
	nd, err := OpenNode(1, nil, DefaultConfig(), fsm.StateMachine(), store, 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer nd.Close()
	if nd.Log.CommitIndex != 2 || nd.CommitIndex != 2 {
		t.Fatalf("recovered commit log=%d node=%d, want 2", nd.Log.CommitIndex, nd.CommitIndex)
	}
	if nd.AppliedIndex != 2 {
		t.Fatalf("recovered applied = %d, want 2 after replay", nd.AppliedIndex)
	}
	got, err := fsm.Read(EncodeGet([]byte("k")))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte{1, 1, 'v'}) {
		t.Fatalf("read after recovery = %v, want found v", got)
	}
}

func TestAppendBaseIndexZeroRejectedOnCompactedFollower(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	nd, err := OpenNode(2, nil, DefaultConfig(), fsm.StateMachine(), store, 9, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer nd.Close()
	// Simulate a snapshot-compacted follower (base 10, term 1) receiving a
	// hostile/legacy leader Append with BaseIndex=0 and entry 11.
	nd.Term = 1
	nd.Log.BaseIndex = 10
	nd.Log.BaseTerm = 1
	nd.Log.CommitIndex = 10
	nd.AppliedIndex = 10
	env := Envelope{From: 1, To: 2, Term: 1, Message: Message{Append: &AppendMessage{
		BaseIndex: 0,
		BaseTerm:  0,
		Entries:   []Entry{{Index: 11, Term: 1, Command: []byte("x")}},
	}}}
	if err := nd.onMessage(&env); err != nil {
		t.Fatalf("hostile append returned error instead of rejecting: %v", err)
	}
	if len(nd.Log.Entries) != 0 || nd.Log.LastIndex() != 10 {
		t.Fatalf("hostile append mutated log: %+v last=%d", nd.Log.Entries, nd.Log.LastIndex())
	}
	if len(nd.Outbox) != 1 || nd.Outbox[0].Message.AppendResponse == nil {
		t.Fatalf("outbox = %+v, want append rejection", nd.Outbox)
	}
	resp := nd.Outbox[0].Message.AppendResponse
	if resp.MatchIndex != 0 || resp.RejectIndex != 11 {
		t.Fatalf("reject response = %+v, want match=0 reject=11", resp)
	}
	// A valid append at the compacted base is still accepted.
	nd.Outbox = nil
	okEnv := Envelope{From: 1, To: 2, Term: 1, Message: Message{Append: &AppendMessage{
		BaseIndex: 10,
		BaseTerm:  1,
		Entries:   []Entry{{Index: 11, Term: 1, Command: []byte("x")}},
	}}}
	if err := nd.onMessage(&okEnv); err != nil {
		t.Fatal(err)
	}
	if e := nd.Log.Get(11); e == nil || string(e.Command) != "x" {
		t.Fatalf("entry 11 = %+v, want x", e)
	}
	// Persisted log entries should be rewritable/readable too.
	loaded, err := LoadLogEntries(store, 11)
	if err != nil || len(loaded) != 1 || loaded[0].Index != 11 {
		t.Fatalf("loaded log from store = %+v err=%v", loaded, err)
	}
}

func TestInstallSnapshotRejectsReservedKeysBeforeMutation(t *testing.T) {
	store := coreNewStore()
	fsm := coreOpenFSM(t, store)
	sm := fsm.StateMachine()
	if _, err := sm.Apply(&Entry{Index: 1, Term: 1, Command: EncodeSet([]byte("a"), []byte("1"))}); err != nil {
		t.Fatal(err)
	}
	// Craft a syntactically valid image that tries to write a raft control key.
	img := make([]byte, 0, 64)
	var hdr [12]byte
	binary.LittleEndian.PutUint64(hdr[0:8], 5)
	binary.LittleEndian.PutUint32(hdr[8:12], 1)
	img = append(img, hdr[:]...)
	badKey := []byte(Prefix + "hs")
	badVal := []byte("EVIL")
	img = kv.AppendUvarint(img, uint64(len(badKey)))
	img = append(img, badKey...)
	img = kv.AppendUvarint(img, uint64(len(badVal)))
	img = append(img, badVal...)
	if err := sm.InstallSnapshot(img); !errors.Is(err, ErrCorruption) {
		t.Fatalf("InstallSnapshot(reserved) = %v, want ErrCorruption", err)
	}
	if sm.GetAppliedIndex() != 1 {
		t.Fatalf("applied index changed to %d after rejected snapshot", sm.GetAppliedIndex())
	}
	got, err := sm.Read(EncodeGet([]byte("a")))
	if err != nil || !bytes.Equal(got, []byte{1, 1, '1'}) {
		t.Fatalf("existing user key after rejected snapshot = %v err=%v", got, err)
	}
	raw, err := store.Get([]byte(Prefix + "hs"))
	if err == nil && len(raw) != 0 {
		t.Fatalf("reserved hard-state key written: %q", raw)
	}
}

func TestDialerDoesNotHoldPeersLockWhileDialing(t *testing.T) {
	dir := t.TempDir()
	n, err := OpenNetNode(2, dir, 0, 0, map[NodeID]string{1: "127.0.0.1:1"}, netTestConfig(), 5)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 1)
	n.dialContext = func(ctx context.Context, addr string) (net.Conn, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := n.Start(); err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("dialLoop never attempted the peer")
	}
	got := make(chan bool, 1)
	go func() { got <- n.HasPeer(1) }()
	select {
	case ok := <-got:
		if !ok {
			t.Fatal("peer missing from transport map")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("HasPeer blocked while a peer dial was in flight")
	}
}

func TestClientRequestDeadlineBoundsStalledPeer(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan struct{})
	release := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			close(accepted)
			return
		}
		close(accepted)
		<-release
		_ = conn.Close()
	}()
	c, err := OpenClient(ln.Addr().String(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.attemptTimeout = 50 * time.Millisecond
	start := time.Now()
	_, err = c.Request(ClientKindStatus, nil, 1)
	elapsed := time.Since(start)
	close(release)
	<-accepted
	if !errors.Is(err, ErrClientExhausted) {
		t.Fatalf("Request stalled peer err = %v, want ErrClientExhausted", err)
	}
	if elapsed > time.Second {
		t.Fatalf("Request took %v, deadline did not bound stalled read", elapsed)
	}
}

func TestClusterStatePersistsAcrossProcessRestartOnDisk(t *testing.T) {
	base := t.TempDir()
	cfg := TestConfig()
	seed := uint64(4242)
	c, err := OpenCluster(base, 3, cfg, seed)
	if err != nil {
		t.Fatal(err)
	}
	lid, err := c.RunUntilLeader(200)
	if err != nil {
		c.Close()
		t.Fatal(err)
	}
	p, err := c.Propose(EncodeSet([]byte("persist"), []byte("disk")))
	if err != nil {
		c.Close()
		t.Fatal(err)
	}
	if err := c.WaitCommitted(p.Index, 200); err != nil {
		c.Close()
		t.Fatal(err)
	}
	if err := c.WaitApplied(p.Index, 200); err != nil {
		c.Close()
		t.Fatal(err)
	}
	c.Close()
	if _, err := os.Stat(filepath.Join(base, "n1", "MANIFEST")); err != nil {
		t.Fatalf("node dir not persisted on disk: %v", err)
	}
	c2, err := OpenCluster(base, 3, cfg, seed)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	for id := NodeID(1); id <= 3; id++ {
		got, err := c2.ReadLocal(id, EncodeGet([]byte("persist")))
		if err != nil {
			t.Fatalf("node %d ReadLocal: %v", id, err)
		}
		if len(got) < 1 || got[0] != 1 || string(got[1:]) != "\x04disk" {
			t.Fatalf("node %d reopened read = %v, want found disk", id, got)
		}
	}
	// A fresh leader after reopen must be able to commit new writes.
	lid2, err := c2.RunUntilLeader(200)
	if err != nil {
		t.Fatalf("reopen election: %v", err)
	}
	_ = lid
	p2, err := c2.Propose(EncodeSet([]byte("after"), []byte("reopen")))
	if err != nil {
		t.Fatalf("propose after reopen (was %d): %v", lid2, err)
	}
	if err := c2.WaitApplied(p2.Index, 200); err != nil {
		t.Fatalf("apply after reopen: %v", err)
	}
	got, err := c2.ReadLocal(lid2, EncodeGet([]byte("after")))
	if err != nil || len(got) < 1 || got[0] != 1 {
		t.Fatalf("read after reopen = %v err=%v", got, err)
	}
}

func TestNetClusterStatePersistsAcrossCloseAndReopen(t *testing.T) {
	base := t.TempDir()
	portBase := uint16(TestPortBase + 271)
	c, err := OpenNetCluster(base, 3, portBase, netTestConfig(), 1234)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.RunUntilLeader(30000); err != nil {
		c.Close()
		t.Fatal(err)
	}
	p, err := c.Propose(EncodeSet([]byte("netpersist"), []byte("ondisk")))
	if err != nil {
		c.Close()
		t.Fatal(err)
	}
	if err := c.WaitCommitted(p.Index, 30000); err != nil {
		c.Close()
		t.Fatal(err)
	}
	if err := c.WaitApplied(p.Index, 30000); err != nil {
		c.Close()
		t.Fatal(err)
	}
	c.Close()
	c2, err := OpenNetCluster(base, 3, portBase, netTestConfig(), 1234)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if _, err := c2.RunUntilLeader(30000); err != nil {
		t.Fatalf("reopen net cluster election: %v", err)
	}
	got, err := c2.ReadOnLeader(EncodeGet([]byte("netpersist")), 30000)
	if err != nil {
		t.Fatalf("read on reopened leader: %v", err)
	}
	if len(got) < 1 || got[0] != 1 || string(got[1:]) != "\x06ondisk" {
		t.Fatalf("reopened read = %v, want found ondisk", got)
	}
}
