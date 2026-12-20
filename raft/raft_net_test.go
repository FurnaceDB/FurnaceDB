package raft

// 对应 Zig: embedded tests in src/raft/raft_net.zig

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/summer-boythink/furnacedb/kv"
)

func netTestConfig() Config {
	cfg := TestConfig()
	cfg.ClientTimeoutMs = 500
	return cfg
}

func openTestNetCluster(t *testing.T, n int, portBase uint16) *NetCluster {
	t.Helper()
	c, err := OpenNetCluster(filepath.Join(t.TempDir(), "net"), n, portBase, netTestConfig(), 9000)
	if err != nil {
		t.Fatalf("OpenNetCluster: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func netDecodeFound(data []byte) ([]byte, bool) {
	if len(data) < 1 || data[0] == 0 {
		return nil, false
	}
	vl, n, err := kv.DecodeUvarint(data[1:])
	if err != nil {
		return nil, false
	}
	s, err := kv.CheckedSlice(data, 1+n, vl)
	if err != nil {
		return nil, false
	}
	return clonePresent(s), true
}

func netReadLocalValue(t *testing.T, c *NetCluster, id NodeID, key string) ([]byte, bool) {
	t.Helper()
	raw, err := c.ReadLocal(id, EncodeGet([]byte(key)))
	if err != nil {
		t.Fatalf("readLocal node %d: %v", id, err)
	}
	return netDecodeFound(raw)
}

func TestNetDialBackoffScheduleIsExponentialAndCapped(t *testing.T) {
	cases := []struct {
		fails uint32
		want  uint64
	}{
		{0, 100},
		{1, 200},
		{2, 400},
		{5, 3200},
		{6, 5000},
		{100, 5000},
		{^uint32(0), 5000},
	}
	for _, tc := range cases {
		if got := DialBackoffMs(tc.fails); got != tc.want {
			t.Fatalf("DialBackoffMs(%d) = %d, want %d", tc.fails, got, tc.want)
		}
	}
	// Full jitter stays inside [0, backoff] for a sweep of inputs.
	for i := uint32(0); i < 8; i++ {
		capMs := DialBackoffMs(i)
		for r := uint64(0); r < 50; r++ {
			s := DialSleepMs(i, r*0x9E3779B97F4A7C15+uint64(i))
			if s > capMs {
				t.Fatalf("DialSleepMs(%d, %d) = %d > cap %d", i, r, s, capMs)
			}
		}
	}
	// Zero-rand edge: sleep 0 is legal.
	if got := DialSleepMs(0, 0); got != 0 {
		t.Fatalf("DialSleepMs(0,0) = %d, want 0", got)
	}
}

func TestNetSendQueueFIFOAndCloseSemantics(t *testing.T) {
	q := newSendQueue(3, 1<<20)
	defer q.deinit()
	for _, s := range []string{"a", "bb", "ccc"} {
		if dropped := q.push([]byte(s)); dropped != 0 {
			t.Fatalf("push %q dropped %d, want 0", s, dropped)
		}
	}
	// Full by count: oldest ("a") shed, newcomer kept.
	if dropped := q.push([]byte("dddd")); dropped != 1 {
		t.Fatalf("push dddd dropped %d, want 1", dropped)
	}
	q.close()
	var got []string
	for {
		b := q.pop()
		if b == nil {
			break
		}
		got = append(got, string(b))
	}
	want := []string{"bb", "ccc", "dddd"}
	if len(got) != len(want) {
		t.Fatalf("popped %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("popped %v, want %v", got, want)
		}
	}
	// Closed queue reports input dropped, then pops nil.
	if dropped := q.push([]byte("x")); dropped != 1 {
		t.Fatalf("push after close dropped %d, want 1", dropped)
	}
	q.close() // idempotent
	if q.pop() != nil {
		t.Fatal("pop after close should return nil")
	}
	q.drain() // idempotent, empty
}

func TestNetSendQueueByteCapShedsOldest(t *testing.T) {
	q := newSendQueue(1024, 10)
	defer q.deinit()
	if dropped := q.push([]byte("12345")); dropped != 0 {
		t.Fatalf("push first dropped %d, want 0", dropped)
	}
	// 5 + 8 > 10 bytes: oldest shed even though count allows more.
	if dropped := q.push([]byte("12345678")); dropped != 1 {
		t.Fatalf("push second dropped %d, want 1", dropped)
	}
	first := q.pop()
	if string(first) != "12345678" {
		t.Fatalf("popped %q, want 12345678", first)
	}
	q.close()
	if q.pop() != nil {
		t.Fatal("pop after close should return nil")
	}
}

func TestParsePeerAddr(t *testing.T) {
	good := map[string]string{
		"127.0.0.1:9004": "127.0.0.1:9004",
		"10.0.0.2:1":     "10.0.0.2:1",
		"::1:9004":       "[::1]:9004",
	}
	for in, want := range good {
		got, err := parsePeerAddr(in)
		if err != nil {
			t.Fatalf("parsePeerAddr(%q) err = %v", in, err)
		}
		if got != want {
			t.Fatalf("parsePeerAddr(%q) = %q, want %q", in, got, want)
		}
	}
	bad := []string{"", "host:9004", "127.0.0.1:", ":9004", "127.0.0.1:abc", "127.0.0.1:99999", "127.0.0.1"}
	for _, in := range bad {
		if _, err := parsePeerAddr(in); !errors.Is(err, ErrInvalidPeerAddr) {
			t.Fatalf("parsePeerAddr(%q) err = %v, want ErrInvalidPeerAddr", in, err)
		}
	}
}

func TestClientFrameHelpers(t *testing.T) {
	for _, kind := range []ClientKind{ClientKindRead, ClientKindWrite, ClientKindStatus} {
		for _, body := range [][]byte{nil, {}, []byte("payload")} {
			frame, err := clientRequestFrame(42, kind, body)
			if err != nil {
				t.Fatalf("clientRequestFrame: %v", err)
			}
			view, ok := parseClientRequest(frame)
			if !ok || view.id != 42 || view.kind != kind || !bytes.Equal(view.body, body) {
				t.Fatalf("parseClientRequest = %+v ok=%v, want id 42 kind %d body %q", view, ok, kind, body)
			}
			if len(frame) != ClientHeaderLen+len(body) {
				t.Fatalf("request frame len = %d, want %d", len(frame), ClientHeaderLen+len(body))
			}
		}
	}
	if _, err := clientRequestFrame(1, ClientKind(9), nil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad kind frame err = %v, want ErrCorruption", err)
	}
	reqFrame, _ := clientRequestFrame(7, ClientKindWrite, []byte("ab"))
	badTag := append([]byte(nil), reqFrame...)
	badTag[0] = 0
	if _, ok := parseClientRequest(badTag); ok {
		t.Fatal("parseClientRequest accepted bad tag")
	}
	badKind := append([]byte(nil), reqFrame...)
	badKind[9] = 3
	if _, ok := parseClientRequest(badKind); ok {
		t.Fatal("parseClientRequest accepted bad kind")
	}
	badLen := append([]byte(nil), reqFrame...)
	badLen[10]++
	if _, ok := parseClientRequest(badLen); ok {
		t.Fatal("parseClientRequest accepted mismatched length")
	}
	if _, ok := parseClientRequest(reqFrame[:ClientHeaderLen-1]); ok {
		t.Fatal("parseClientRequest accepted short frame")
	}

	respFrame, err := clientResponseFrame(99, 1, []byte{2})
	if err != nil {
		t.Fatalf("clientResponseFrame: %v", err)
	}
	rv, ok := parseClientResponse(respFrame)
	if !ok || rv.id != 99 || rv.result != 1 || !bytes.Equal(rv.body, []byte{2}) {
		t.Fatalf("parseClientResponse = %+v ok=%v", rv, ok)
	}
	badResult := append([]byte(nil), respFrame...)
	badResult[9] = 2
	if _, ok := parseClientResponse(badResult); ok {
		t.Fatal("parseClientResponse accepted bad result")
	}
}

func TestNetThreeNodesElectReplicateAndRead(t *testing.T) {
	c := openTestNetCluster(t, 3, TestPortBase+1)
	lid, err := c.RunUntilLeader(30000)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	if lid < 1 || lid > 3 {
		t.Fatalf("leader id = %d, want 1..3", lid)
	}
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("nk%03d", i)
		v := fmt.Sprintf("nv%d", i)
		op := EncodeSet([]byte(k), []byte(v))
		p, err := c.Propose(op)
		if err != nil {
			t.Fatalf("propose %s: %v", k, err)
		}
		if err := c.WaitCommitted(p.Index, 30000); err != nil {
			t.Fatalf("waitCommitted %s: %v", k, err)
		}
		if err := c.WaitApplied(p.Index, 30000); err != nil {
			t.Fatalf("waitApplied %s: %v", k, err)
		}
		got, err := c.ReadOnLeader(EncodeGet([]byte(k)), 30000)
		if err != nil {
			t.Fatalf("readOnLeader %s: %v", k, err)
		}
		if len(got) < 1 || got[0] != 1 {
			t.Fatalf("read %s = %v, want found", k, got)
		}
		val, ok := netDecodeFound(got)
		if !ok || string(val) != v {
			t.Fatalf("read %s value = %q ok=%v, want %q", k, val, ok, v)
		}
	}
}

func TestNetLeaderKillFailsOverWithoutLosingCommittedWrites(t *testing.T) {
	c := openTestNetCluster(t, 3, TestPortBase+101)
	p0, err := c.RunUntilLeader(30000)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	op := EncodeSet([]byte("fk"), []byte("fv"))
	p, err := c.Propose(op)
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	if err := c.WaitCommitted(p.Index, 30000); err != nil {
		t.Fatalf("waitCommitted: %v", err)
	}
	if err := c.WaitApplied(p.Index, 30000); err != nil {
		t.Fatalf("waitApplied: %v", err)
	}
	if err := c.Kill(p0); err != nil {
		t.Fatalf("kill: %v", err)
	}
	p1, err := c.RunUntilLeader(30000)
	if err != nil {
		t.Fatalf("runUntilLeader after kill: %v", err)
	}
	if p1 == p0 {
		t.Fatal("killed leader still leader")
	}
	got, err := c.ReadOnLeader(EncodeGet([]byte("fk")), 30000)
	if err != nil {
		t.Fatalf("readOnLeader: %v", err)
	}
	if len(got) < 1 || got[0] != 1 {
		t.Fatalf("committed write lost: %v", got)
	}
	if val, ok := netDecodeFound(got); !ok || string(val) != "fv" {
		t.Fatalf("fk = %q ok=%v, want fv", val, ok)
	}
	if err := c.Restart(p0); err != nil {
		t.Fatalf("restart: %v", err)
	}
	p2, err := c.RunUntilLeader(30000)
	if err != nil {
		t.Fatalf("runUntilLeader after restart: %v", err)
	}
	if p2 != p1 {
		t.Fatalf("leader after restart = %d, want %d", p2, p1)
	}
}

func TestNetConfChangeAddsVoterOverTheWire(t *testing.T) {
	portBase := uint16(TestPortBase + 201)
	c := openTestNetCluster(t, 3, portBase)
	if _, err := c.RunUntilLeader(30000); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	p, err := c.Propose(EncodeSet([]byte("mk"), []byte("mv")))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	if err := c.WaitCommitted(p.Index, 30000); err != nil {
		t.Fatalf("waitCommitted: %v", err)
	}
	if err := c.WaitApplied(p.Index, 30000); err != nil {
		t.Fatalf("waitApplied: %v", err)
	}
	voters, err := c.CurrentVoters()
	if err != nil {
		t.Fatalf("currentVoters: %v", err)
	}
	if err := c.JoinNode(4, voters); err != nil {
		t.Fatalf("joinNode: %v", err)
	}
	joiner := c.nodes[4]
	if joiner.node.IsVoter() {
		t.Fatal("joining node opened as voter")
	}
	addr := fmt.Sprintf("127.0.0.1:%d", portBase+4)
	add, err := c.ProposeConfAdd(4, []byte(addr))
	if err != nil {
		t.Fatalf("proposeConfAdd: %v", err)
	}
	if err := c.WaitCommitted(add.Index, 30000); err != nil {
		t.Fatalf("waitCommitted add: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for !joiner.node.IsVoter() && time.Now().Before(deadline) {
		if err := c.PumpAll(); err != nil {
			t.Fatalf("pumpAll: %v", err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !joiner.node.IsVoter() {
		t.Fatal("joiner did not become a voter")
	}
	p2, err := c.Propose(EncodeSet([]byte("mk2"), []byte("mv2")))
	if err != nil {
		t.Fatalf("propose mk2: %v", err)
	}
	if err := c.WaitCommitted(p2.Index, 30000); err != nil {
		t.Fatalf("waitCommitted mk2: %v", err)
	}
	if err := c.WaitApplied(p2.Index, 30000); err != nil {
		t.Fatalf("waitApplied mk2: %v", err)
	}
	got, err := c.ReadLocal(4, EncodeGet([]byte("mk2")))
	if err != nil {
		t.Fatalf("readLocal 4: %v", err)
	}
	if len(got) < 1 || got[0] != 1 {
		t.Fatalf("node 4 mk2 = %v, want found", got)
	}
	if err := c.Kill(4); err != nil {
		t.Fatalf("kill 4: %v", err)
	}
	if err := c.Restart(4); err != nil {
		t.Fatalf("restart 4: %v", err)
	}
	if _, err := c.RunUntilLeader(30000); err != nil {
		t.Fatalf("runUntilLeader after restart 4: %v", err)
	}
	if !c.nodes[4].node.IsVoter() {
		t.Fatal("membership did not survive restart")
	}
}

func TestNetConfChangeRemovesVoterTearsDownTransport(t *testing.T) {
	c := openTestNetCluster(t, 3, TestPortBase+221)
	lid, err := c.RunUntilLeader(30000)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	fid := firstNodeNot(c.size, lid)
	rm, err := c.ProposeConfRemove(fid)
	if err != nil {
		t.Fatalf("proposeConfRemove: %v", err)
	}
	if err := c.WaitCommitted(rm.Index, 30000); err != nil {
		t.Fatalf("waitCommitted rm: %v", err)
	}
	if err := c.WaitApplied(rm.Index, 30000); err != nil {
		t.Fatalf("waitApplied rm: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		lid2, ok := c.Leader()
		if !ok {
			t.Fatal("no leader after removal")
		}
		ldr := c.nodes[lid2]
		if !ldr.HasPeer(fid) {
			break
		}
		if err := c.PumpAll(); err != nil {
			t.Fatalf("pumpAll: %v", err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	lid2, ok := c.Leader()
	if !ok {
		t.Fatal("no leader")
	}
	ldr := c.nodes[lid2]
	if ldr.HasPeer(fid) {
		t.Fatalf("removed voter %d still has a transport peer", fid)
	}
	p, err := c.Propose(EncodeSet([]byte("rk"), []byte("rv")))
	if err != nil {
		t.Fatalf("propose after removal: %v", err)
	}
	if err := c.WaitCommitted(p.Index, 30000); err != nil {
		t.Fatalf("waitCommitted after removal: %v", err)
	}
	if err := c.WaitApplied(p.Index, 30000); err != nil {
		t.Fatalf("waitApplied after removal: %v", err)
	}
	if err := c.Kill(fid); err != nil {
		t.Fatalf("kill removed voter: %v", err)
	}
	if _, ok := c.Leader(); !ok {
		t.Fatal("leader missing after decommissioning removed node")
	}
}

func TestNetNodeLifecycleStartsPumpsStopsCleanly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "n1")
	n, err := OpenNetNode(1, dir, TestPortBase+191, 0, map[NodeID]string{}, netTestConfig(), 777)
	if err != nil {
		t.Fatalf("OpenNetNode: %v", err)
	}
	defer n.Close()
	if err := n.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	for i := 0; i < 50; i++ {
		if err := n.Pump(); err != nil {
			t.Fatalf("pump %d: %v", i, err)
		}
	}
}

func TestNetClientPortServesReadsWritesStatusWithForwarding(t *testing.T) {
	c := openTestNetCluster(t, 3, TestPortBase+241)
	lid, err := c.RunUntilLeader(30000)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	fid := firstNodeNot(c.size, lid)
	leadAddr := c.ClientAddr(lid)
	followAddr := c.ClientAddr(fid)
	// The test goroutine blocks in client I/O, so a pump goroutine drives the
	// cluster from here on (exclusive with harness mutators/readers).
	c.StartPumps()
	defer c.StopPumps()

	leadCli, err := OpenClient(leadAddr, uint64(nowMs()))
	if err != nil {
		t.Fatalf("OpenClient leader: %v", err)
	}
	defer leadCli.Close()
	set := EncodeSet([]byte("ck"), []byte("cv"))
	w, err := leadCli.Request(ClientKindWrite, set, 200)
	if err != nil {
		t.Fatalf("client write: %v", err)
	}
	if idx, ok := WriteResponseIndex(&w); !ok || idx == 0 {
		t.Fatalf("write response = %+v, want index > 0", w)
	}
	r, err := leadCli.Request(ClientKindRead, EncodeGet([]byte("ck")), 200)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if r.Kind != ResponseRead || len(r.Data) < 1 || r.Data[0] != 1 {
		t.Fatalf("read response = %+v, want found", r)
	}
	if val, ok := netDecodeFound(r.Data); !ok || string(val) != "cv" {
		t.Fatalf("client read ck = %q ok=%v, want cv", val, ok)
	}
	st, err := leadCli.Request(ClientKindStatus, nil, 200)
	if err != nil {
		t.Fatalf("client status: %v", err)
	}
	if st.Kind != ResponseStatus || st.Status.Leader != lid {
		t.Fatalf("status response = %+v, want leader %d", st, lid)
	}

	// A follower's client port forwards through Raft.
	fcli, err := OpenClient(followAddr, uint64(nowMs())^0xA5A5A5A5A5A5A5A5)
	if err != nil {
		t.Fatalf("OpenClient follower: %v", err)
	}
	defer fcli.Close()
	set2 := EncodeSet([]byte("fk2"), []byte("fv2"))
	w2, err := fcli.Request(ClientKindWrite, set2, 200)
	if err != nil {
		t.Fatalf("follower client write: %v", err)
	}
	if _, ok := WriteResponseIndex(&w2); !ok {
		t.Fatalf("follower write response = %+v, want index", w2)
	}
	r2, err := fcli.Request(ClientKindRead, EncodeGet([]byte("fk2")), 200)
	if err != nil {
		t.Fatalf("follower client read: %v", err)
	}
	if r2.Kind != ResponseRead || len(r2.Data) < 1 || r2.Data[0] != 1 {
		t.Fatalf("follower read response = %+v, want found", r2)
	}
	if val, ok := netDecodeFound(r2.Data); !ok || string(val) != "fv2" {
		t.Fatalf("follower read fk2 = %q ok=%v, want fv2", val, ok)
	}
}

func TestNetOpenClientValidation(t *testing.T) {
	if _, err := OpenClient("127.0.0.1:1", 0); !errors.Is(err, ErrInvalidClientID) {
		t.Fatalf("zero id base err = %v, want ErrInvalidClientID", err)
	}
	cli, err := OpenClient("127.0.0.1:1", 7)
	if err != nil {
		t.Fatalf("OpenClient: %v", err)
	}
	defer cli.Close()
	if _, err := cli.Request(ClientKindRead, nil, 0); !errors.Is(err, ErrInvalidAttempts) {
		t.Fatalf("zero attempts err = %v, want ErrInvalidAttempts", err)
	}
	if _, err := cli.Request(ClientKind(9), nil, 1); !errors.Is(err, ErrCorruption) {
		t.Fatalf("bad kind err = %v, want ErrCorruption", err)
	}
}
