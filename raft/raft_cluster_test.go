package raft

// 对应 Zig: embedded tests in src/raft/raft_cluster.zig

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
)

func openTestCluster(t *testing.T, n int, seed uint64) *Cluster {
	t.Helper()
	return openTestClusterCfg(t, n, TestConfig(), seed)
}

func openTestClusterCfg(t *testing.T, n int, cfg Config, seed uint64) *Cluster {
	t.Helper()
	base := filepath.Join(t.TempDir(), "cluster")
	c, err := OpenCluster(base, n, cfg, seed)
	if err != nil {
		t.Fatalf("OpenCluster: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func clusterWriteKeys(t *testing.T, c *Cluster, start, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		k := fmt.Sprintf("k%03d", start+i)
		v := fmt.Sprintf("v%d", start+i)
		op := EncodeSet([]byte(k), []byte(v))
		p, err := c.Propose(op)
		if err != nil {
			t.Fatalf("propose %s: %v", k, err)
		}
		if err := c.WaitCommitted(p.Index, 200); err != nil {
			t.Fatalf("wait committed %s: %v", k, err)
		}
		if err := c.WaitApplied(p.Index, 200); err != nil {
			t.Fatalf("wait applied %s: %v", k, err)
		}
	}
}

// clusterReadKey returns the decoded value, or nil when absent.
func clusterReadKey(t *testing.T, c *Cluster, id NodeID, key string) []byte {
	t.Helper()
	raw, err := c.ReadLocal(id, EncodeGet([]byte(key)))
	if err != nil {
		t.Fatalf("read local node %d key %q: %v", id, key, err)
	}
	if len(raw) < 1 || raw[0] == 0 {
		return nil
	}
	vl, n, err := kv.DecodeUvarint(raw[1:])
	if err != nil {
		t.Fatalf("decode read value length: %v", err)
	}
	s, err := kv.CheckedSlice(raw, 1+n, vl)
	if err != nil {
		t.Fatalf("checked slice read value: %v", err)
	}
	return clonePresent(s)
}

func requireClusterValue(t *testing.T, c *Cluster, id NodeID, key, want string) {
	t.Helper()
	got := clusterReadKey(t, c, id, key)
	if got == nil || string(got) != want {
		t.Fatalf("node %d key %q = %q (nil=%v), want %q", id, key, string(got), got == nil, want)
	}
}

func clusterLeaderID(t *testing.T, c *Cluster) NodeID {
	t.Helper()
	lid, ok := c.Leader()
	if !ok {
		t.Fatal("expected a leader")
	}
	return lid
}

func firstNodeNot(size int, id NodeID) NodeID {
	for nid := NodeID(1); nid <= NodeID(size); nid++ {
		if nid != id {
			return nid
		}
	}
	return 0
}

func equalNullable(a, b []byte) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return bytes.Equal(a, b)
}

func TestClusterSingleNodeElectsAndServes(t *testing.T) {
	c := openTestCluster(t, 1, 11)
	lid, err := c.RunUntilLeader(60)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	if lid != 1 {
		t.Fatalf("leader = %d, want 1", lid)
	}
	op := EncodeSet([]byte("hello"), []byte("world"))
	p, err := c.Propose(op)
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	if err := c.WaitCommitted(p.Index, 100); err != nil {
		t.Fatalf("waitCommitted: %v", err)
	}
	if err := c.WaitApplied(p.Index, 100); err != nil {
		t.Fatalf("waitApplied: %v", err)
	}
	got, err := c.ReadOnLeader(EncodeGet([]byte("hello")), 100)
	if err != nil {
		t.Fatalf("readOnLeader: %v", err)
	}
	if len(got) < 2 || got[0] != 1 || string(got[2:]) != "world" {
		t.Fatalf("read result = %v, want [1 len world]", got)
	}
	node := c.nodes[lid]
	if err := node.ClientStatus(LocalClient, 999); err != nil {
		t.Fatalf("clientStatus: %v", err)
	}
	if err := c.TickN(5); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	resps := c.TakeResponses(lid)
	if len(resps) != 1 {
		t.Fatalf("responses = %d, want 1", len(resps))
	}
	if resps[0].Response.Kind != ResponseStatus || resps[0].Response.Status.Leader != lid {
		t.Fatalf("status response = %+v", resps[0])
	}
	m := c.RaftMetrics()
	if m.ElectionsWon != 1 {
		t.Fatalf("elections_won = %d, want 1", m.ElectionsWon)
	}
	if m.ElectionsStarted < 1 {
		t.Fatalf("elections_started = %d, want >= 1", m.ElectionsStarted)
	}
	if m.EntriesApplied < 2 {
		t.Fatalf("entries_applied = %d, want >= 2", m.EntriesApplied)
	}
	if m.ReadsServed != 1 {
		t.Fatalf("reads_served = %d, want 1", m.ReadsServed)
	}
}

func TestClusterThreeNodesElectOneLeader(t *testing.T) {
	c := openTestCluster(t, 3, 22)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	leaders := 0
	var term Term
	for nid := NodeID(1); nid <= 3; nid++ {
		nd := c.nodes[nid]
		if nd.IsLeader() {
			leaders++
		}
		if term == 0 {
			term = nd.Term
		} else if nd.Term != term {
			t.Fatalf("terms disagree: node %d term %d, want %d", nid, nd.Term, term)
		}
	}
	if leaders != 1 {
		t.Fatalf("leaders = %d, want 1", leaders)
	}
	if err := c.TickN(8); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	lid, ok := c.Leader()
	if !ok {
		t.Fatal("expected a leader")
	}
	for nid := NodeID(1); nid <= 3; nid++ {
		nd := c.nodes[nid]
		if nd.IsLeader() {
			continue
		}
		if nd.LeaderID() != lid {
			t.Fatalf("follower %d leader_id = %d, want %d", nid, nd.LeaderID(), lid)
		}
	}
}

func TestClusterReplicatesToAllNodes(t *testing.T) {
	c := openTestCluster(t, 3, 33)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 10)
	for nid := NodeID(1); nid <= 3; nid++ {
		requireClusterValue(t, c, nid, "k007", "v7")
	}
}

func TestClusterForwardsFollowerClientRequests(t *testing.T) {
	c := openTestCluster(t, 3, 44)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	if err := c.TickN(8); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	fid := firstNodeNot(c.size, lid)
	follower := c.nodes[fid]
	if follower.LeaderID() == 0 {
		t.Fatal("follower did not learn the leader")
	}
	op := EncodeSet([]byte("fw"), []byte("1"))
	follower.Receive(Envelope{
		From: LocalClient,
		To:   fid,
		Term: follower.Term,
		Message: Message{ClientRequest: &ClientRequestMessage{
			ReplyTo: LocalClient,
			ID:      4242,
			Request: Request{Kind: RequestWrite, Command: op},
		}},
	})
	done := false
	for i := 0; i < 200 && !done; i++ {
		if err := c.Tick(); err != nil {
			t.Fatalf("tick: %v", err)
		}
		resps := c.TakeResponses(fid)
		for j := range resps {
			if resps[j].ID == 4242 {
				if resps[j].Response.Kind != ResponseWrite {
					t.Fatalf("response = %+v, want write", resps[j])
				}
				done = true
			}
		}
	}
	if !done {
		t.Fatal("forwarded request did not complete")
	}
	requireClusterValue(t, c, lid, "fw", "1")
}

func TestClusterReelectsAfterLeaderKillAndHealsOnRestart(t *testing.T) {
	c := openTestCluster(t, 3, 55)
	lid1, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 5)
	if err := c.Kill(lid1); err != nil {
		t.Fatalf("kill: %v", err)
	}
	lid2, err := c.RunUntilLeader(150)
	if err != nil {
		t.Fatalf("runUntilLeader after kill: %v", err)
	}
	if lid2 == lid1 {
		t.Fatal("leader did not change after kill")
	}
	clusterWriteKeys(t, c, 5, 5)
	if err := c.Restart(lid1); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if err := c.TickN(120); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	for nid := NodeID(1); nid <= 3; nid++ {
		requireClusterValue(t, c, nid, "k009", "v9")
	}
	if _, ok := c.Leader(); !ok {
		t.Fatal("expected exactly one leader")
	}
}

func TestClusterMinorityStallsWhileMajorityProceeds(t *testing.T) {
	c := openTestCluster(t, 3, 66)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 3)
	fid := firstNodeNot(c.size, lid)
	c.Isolate(fid)
	clusterWriteKeys(t, c, 3, 4)
	if stale := clusterReadKey(t, c, fid, "k006"); stale != nil {
		t.Fatalf("isolated node unexpectedly has k006 = %q", stale)
	}
	c.Heal(fid)
	if err := c.TickN(150); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	requireClusterValue(t, c, fid, "k006", "v6")
	if _, ok := c.Leader(); !ok {
		t.Fatal("expected a leader after heal")
	}
}

func TestClusterSnapshotTransfersToLaggingFollower(t *testing.T) {
	cfg := TestConfig()
	cfg.SnapshotThreshold = 8
	c := openTestClusterCfg(t, 3, cfg, 77)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 5)
	fid := firstNodeNot(c.size, lid)
	c.Isolate(fid)
	clusterWriteKeys(t, c, 5, 40)
	leader := c.nodes[clusterLeaderID(t, c)]
	if leader.Log.BaseIndex == 0 {
		t.Fatal("leader did not compact its log via snapshots")
	}
	c.Heal(fid)
	if err := c.TickN(300); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	for nid := NodeID(1); nid <= 3; nid++ {
		requireClusterValue(t, c, nid, "k044", "v44")
	}
	healed := c.nodes[fid]
	if healed.Log.BaseIndex == 0 {
		t.Fatal("healed follower did not install snapshot")
	}
	lid3, ok := c.Leader()
	if !ok {
		t.Fatal("expected leader before kill")
	}
	if err := c.Kill(lid3); err != nil {
		t.Fatalf("kill: %v", err)
	}
	if err := c.Restart(lid3); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if err := c.TickN(200); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	if _, ok := c.Leader(); !ok {
		t.Fatal("expected a leader after restart")
	}
	rebooted := c.nodes[lid3]
	if rebooted.Log.BaseIndex == 0 {
		t.Fatal("snapshot state did not survive restart")
	}
	for nid := NodeID(1); nid <= 3; nid++ {
		requireClusterValue(t, c, nid, "k044", "v44")
	}
}

func TestClusterConfChangeAddsVoterEndToEnd(t *testing.T) {
	c := openTestCluster(t, 3, 31)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 3)
	voters, err := c.CurrentVoters()
	if err != nil {
		t.Fatalf("currentVoters: %v", err)
	}
	if err := c.JoinNode(4, voters); err != nil {
		t.Fatalf("joinNode: %v", err)
	}
	joined := c.nodes[4]
	if joined.IsVoter() {
		t.Fatal("joining node opened as a voter")
	}
	add, err := c.ProposeConfAdd(4, []byte("10.0.0.4:9004"))
	if err != nil {
		t.Fatalf("proposeConfAdd: %v", err)
	}
	if err := c.WaitCommitted(add.Index, 300); err != nil {
		t.Fatalf("waitCommitted add: %v", err)
	}
	if err := c.WaitApplied(add.Index, 300); err != nil {
		t.Fatalf("waitApplied add: %v", err)
	}
	spins := 0
	for !joined.IsVoter() && spins < 300 {
		spins++
		if err := c.Tick(); err != nil {
			t.Fatalf("tick: %v", err)
		}
	}
	if !joined.IsVoter() {
		t.Fatal("joined node did not become a voter")
	}
	leader := c.nodes[clusterLeaderID(t, c)]
	if leader.ClusterSize() != 4 {
		t.Fatalf("cluster size = %d, want 4", leader.ClusterSize())
	}
	clusterWriteKeys(t, c, 3, 3)
	requireClusterValue(t, c, 4, "k005", "v5")
	if err := c.Kill(4); err != nil {
		t.Fatalf("kill 4: %v", err)
	}
	if err := c.Restart(4); err != nil {
		t.Fatalf("restart 4: %v", err)
	}
	if err := c.TickN(60); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	rebooted := c.nodes[4]
	if !rebooted.IsVoter() {
		t.Fatal("membership did not survive restart")
	}
	requireClusterValue(t, c, 4, "k005", "v5")
}

func TestClusterConfChangeRemovesFollower(t *testing.T) {
	c := openTestCluster(t, 3, 41)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 3)
	fid := firstNodeNot(c.size, lid)
	rm, err := c.ProposeConfRemove(fid)
	if err != nil {
		t.Fatalf("proposeConfRemove: %v", err)
	}
	if err := c.WaitCommitted(rm.Index, 300); err != nil {
		t.Fatalf("waitCommitted rm: %v", err)
	}
	if err := c.WaitApplied(rm.Index, 300); err != nil {
		t.Fatalf("waitApplied rm: %v", err)
	}
	leader := c.nodes[lid]
	if leader.ClusterSize() != 2 {
		t.Fatalf("cluster size = %d, want 2", leader.ClusterSize())
	}
	if _, ok := leader.VoterAddrs[fid]; ok {
		t.Fatalf("removed node %d still in voter table", fid)
	}
	if err := c.Kill(fid); err != nil {
		t.Fatalf("kill removed node: %v", err)
	}
	if err := c.TickN(120); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	if _, ok := c.Leader(); !ok {
		t.Fatal("expected a leader after removing follower")
	}
	clusterWriteKeys(t, c, 3, 2)
}

func TestClusterLeaderRemovingItselfHandsOff(t *testing.T) {
	c := openTestCluster(t, 3, 51)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 3)
	rm, err := c.ProposeConfRemove(lid)
	if err != nil {
		t.Fatalf("proposeConfRemove self: %v", err)
	}
	if err := c.WaitCommitted(rm.Index, 300); err != nil {
		t.Fatalf("waitCommitted rm: %v", err)
	}
	if err := c.TickN(120); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	old := c.nodes[lid]
	if old.IsLeader() || old.IsVoter() {
		t.Fatalf("removed leader still leader=%v voter=%v", old.IsLeader(), old.IsVoter())
	}
	lid2, err := c.RunUntilLeader(300)
	if err != nil {
		t.Fatalf("runUntilLeader after self removal: %v", err)
	}
	if lid2 == lid {
		t.Fatal("removed leader re-elected")
	}
	if sz := c.nodes[lid2].ClusterSize(); sz != 2 {
		t.Fatalf("cluster size = %d, want 2", sz)
	}
	clusterWriteKeys(t, c, 3, 2)
}

func TestClusterSnapshotInstallCarriesMembership(t *testing.T) {
	cfg := TestConfig()
	cfg.SnapshotThreshold = 8
	c := openTestClusterCfg(t, 3, cfg, 61)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	clusterWriteKeys(t, c, 0, 3)
	voters, err := c.CurrentVoters()
	if err != nil {
		t.Fatalf("currentVoters: %v", err)
	}
	if err := c.JoinNode(4, voters); err != nil {
		t.Fatalf("joinNode: %v", err)
	}
	add, err := c.ProposeConfAdd(4, []byte("127.0.0.1:9004"))
	if err != nil {
		t.Fatalf("proposeConfAdd: %v", err)
	}
	if err := c.WaitCommitted(add.Index, 300); err != nil {
		t.Fatalf("waitCommitted add: %v", err)
	}
	if err := c.WaitApplied(add.Index, 300); err != nil {
		t.Fatalf("waitApplied add: %v", err)
	}
	if err := c.Kill(4); err != nil {
		t.Fatalf("kill 4: %v", err)
	}
	clusterWriteKeys(t, c, 3, 40)
	leader := c.nodes[clusterLeaderID(t, c)]
	if leader.Log.BaseIndex <= add.Index {
		t.Fatalf("leader base index = %d, want > %d", leader.Log.BaseIndex, add.Index)
	}
	if err := c.Restart(4); err != nil {
		t.Fatalf("restart 4: %v", err)
	}
	if err := c.TickN(600); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	joiner := c.nodes[4]
	if !joiner.IsVoter() {
		t.Fatal("snapshot install did not carry membership to joiner")
	}
	requireClusterValue(t, c, 4, "k042", "v42")
}

func TestClusterDedupsRetriedClientWrites(t *testing.T) {
	c := openTestCluster(t, 3, 71)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	leader := c.nodes[lid]
	op := EncodeSet([]byte("dk"), []byte("dv"))
	idx, err := leader.Propose(op, LocalClient, 9001)
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	if _, err := leader.Propose(op, LocalClient, 9001); !errors.Is(err, ErrRequestInFlight) {
		t.Fatalf("retry in flight err = %v, want ErrRequestInFlight", err)
	}
	if err := c.WaitCommitted(idx, 200); err != nil {
		t.Fatalf("waitCommitted: %v", err)
	}
	if err := c.WaitApplied(idx, 200); err != nil {
		t.Fatalf("waitApplied: %v", err)
	}
	_ = leader.TakeResponses() // discard the answer like a lost response
	op2 := EncodeSet([]byte("dk2"), []byte("nope"))
	lastBefore := leader.Log.LastIndex()
	idx2, err := leader.Propose(op2, LocalClient, 9001)
	if err != nil {
		t.Fatalf("retry done: %v", err)
	}
	if idx2 != idx {
		t.Fatalf("retry idx = %d, want %d", idx2, idx)
	}
	if leader.Log.LastIndex() != lastBefore {
		t.Fatalf("retry appended: last = %d, want %d", leader.Log.LastIndex(), lastBefore)
	}
	resps := leader.TakeResponses()
	if len(resps) != 1 || resps[0].ID != 9001 || resps[0].Response.Kind != ResponseWrite {
		t.Fatalf("retry responses = %+v", resps)
	}
	if leader.Metrics.RequestsDeduped < 2 {
		t.Fatalf("requests_deduped = %d, want >= 2", leader.Metrics.RequestsDeduped)
	}
}

func TestClusterDedupsRetriedForwardedRequests(t *testing.T) {
	c := openTestCluster(t, 3, 81)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	fid := firstNodeNot(c.size, lid)
	follower := c.nodes[fid]
	leader := c.nodes[lid]
	lastBefore := leader.Log.LastIndex()
	for copies := 0; copies < 2; copies++ {
		follower.Receive(Envelope{
			From: LocalClient,
			To:   fid,
			Term: follower.Term,
			Message: Message{ClientRequest: &ClientRequestMessage{
				ReplyTo: LocalClient,
				ID:      777,
				Request: Request{Kind: RequestWrite, Command: EncodeSet([]byte("fk"), []byte("fv"))},
			}},
		})
	}
	if err := c.TickN(300); err != nil {
		t.Fatalf("tickN: %v", err)
	}
	if leader.Log.LastIndex() != lastBefore+1 {
		t.Fatalf("leader last = %d, want %d", leader.Log.LastIndex(), lastBefore+1)
	}
	resps := follower.TakeResponses()
	if len(resps) != 1 || resps[0].ID != 777 {
		t.Fatalf("follower responses = %+v", resps)
	}
	if leader.Metrics.RequestsDeduped+follower.Metrics.RequestsDeduped < 1 {
		t.Fatal("expected a deduped duplicate request")
	}
	requireClusterValue(t, c, fid, "fk", "fv")
}

func TestClusterLinearizableReadsSeeCommittedWrites(t *testing.T) {
	c := openTestCluster(t, 3, 88)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	op := EncodeSet([]byte("rk"), []byte("rv"))
	p, err := c.Propose(op)
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	if err := c.WaitCommitted(p.Index, 200); err != nil {
		t.Fatalf("waitCommitted: %v", err)
	}
	got, err := c.ReadOnLeader(EncodeGet([]byte("rk")), 200)
	if err != nil {
		t.Fatalf("readOnLeader: %v", err)
	}
	if len(got) < 2 || got[0] != 1 || string(got[2:]) != "rv" {
		t.Fatalf("read result = %v, want [1 len rv]", got)
	}
}

func TestClusterUncommittedWriteLostOnLeaderFailover(t *testing.T) {
	c := openTestCluster(t, 3, 101)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	if _, err := c.Propose(EncodeSet([]byte("q"), []byte("1"))); err != nil {
		t.Fatalf("propose: %v", err)
	}
	if err := c.Kill(lid); err != nil {
		t.Fatalf("kill: %v", err)
	}
	lid2, err := c.RunUntilLeader(150)
	if err != nil {
		t.Fatalf("runUntilLeader after kill: %v", err)
	}
	if lid2 == lid {
		t.Fatal("killed leader re-elected")
	}
	got, err := c.ReadOnLeader(EncodeGet([]byte("q")), 200)
	if err != nil {
		t.Fatalf("readOnLeader: %v", err)
	}
	if len(got) < 1 || got[0] != 0 {
		t.Fatalf("uncommitted write visible: %v", got)
	}
}

func TestClusterTwoNodesCommitOnlyWithBoth(t *testing.T) {
	c := openTestCluster(t, 2, 102)
	lid, err := c.RunUntilLeader(100)
	if err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	p, err := c.Propose(EncodeSet([]byte("q"), []byte("1")))
	if err != nil {
		t.Fatalf("propose: %v", err)
	}
	if err := c.WaitCommitted(p.Index, 200); err != nil {
		t.Fatalf("waitCommitted: %v", err)
	}
	if err := c.WaitApplied(p.Index, 200); err != nil {
		t.Fatalf("waitApplied: %v", err)
	}
	other := NodeID(1)
	if lid == 1 {
		other = 2
	}
	requireClusterValue(t, c, other, "q", "1")
	c.Isolate(other)
	p2, err := c.Propose(EncodeSet([]byte("q"), []byte("2")))
	if err != nil {
		t.Fatalf("propose 2: %v", err)
	}
	for i := 0; i < 30; i++ {
		if err := c.Tick(); err != nil {
			t.Fatalf("tick: %v", err)
		}
	}
	leader := c.nodes[clusterLeaderID(t, c)]
	if leader.Log.CommitIndex >= p2.Index {
		t.Fatalf("commit_index = %d, want < %d with follower isolated", leader.Log.CommitIndex, p2.Index)
	}
	c.Heal(other)
	if err := c.WaitCommitted(p2.Index, 200); err != nil {
		t.Fatalf("waitCommitted after heal: %v", err)
	}
}

func TestClusterChaosConvergesWithMetrics(t *testing.T) {
	cfg := TestConfig()
	cfg.SnapshotThreshold = 16
	seed := chaosTestSeed()
	clusterSeed := seed
	if clusterSeed == 0 {
		clusterSeed = 20240
	}
	c := openTestClusterCfg(t, 3, cfg, clusterSeed)

	type prng struct{ s uint64 }
	below := func(p *prng, n int) int {
		x := p.s
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		p.s = x
		return int((x * 2685821657736338717) % uint64(n))
	}
	rng := prng{s: 0xC0FFEE}
	if seed != 0 {
		rng.s = seed * 0x9e3779b97f4a7c15
	}
	expected := make(map[string]string)
	touched := make(map[string]struct{})
	noteTouched := func(key string) {
		touched[key] = struct{}{}
	}
	var down [3]bool
	downCount := 0
	var isolated [3]bool
	ver := 0

	// Phase 1: elect, then 10 acked writes.
	if _, err := c.RunUntilLeader(200); err != nil {
		t.Fatalf("phase1 runUntilLeader: %v", err)
	}
	for kidx := 0; kidx < 10; kidx++ {
		ver++
		k := fmt.Sprintf("ck%03d", kidx)
		v := fmt.Sprintf("v%d", ver)
		p, err := c.Propose(EncodeSet([]byte(k), []byte(v)))
		if err != nil {
			t.Fatalf("phase1 propose %s: %v", k, err)
		}
		if err := c.WaitCommitted(p.Index, 200); err != nil {
			t.Fatalf("phase1 waitCommitted %s: %v", k, err)
		}
		if err := c.WaitApplied(p.Index, 200); err != nil {
			t.Fatalf("phase1 waitApplied %s: %v", k, err)
		}
		expected[k] = v
		noteTouched(k)
	}

	// Phase 2: 120 seeded chaos rounds over a disjoint key range.
	keyCursor := 100
	const nkeys = 20
	for round := 0; round < 120; round++ {
		if round == 60 {
			if lid, ok := c.Leader(); ok && downCount == 0 {
				if err := c.Kill(lid); err == nil {
					down[lid-1] = true
					downCount++
				}
			}
		}
		r := below(&rng, 100)
		switch {
		case r < 30:
			kidx := 100 + (keyCursor % nkeys)
			keyCursor++
			ver++
			ks := fmt.Sprintf("ck%03d", kidx)
			vs := fmt.Sprintf("v%d", ver)
			p, err := c.Propose(EncodeSet([]byte(ks), []byte(vs)))
			if err != nil {
				noteTouched(ks)
				_ = c.TickN(2)
				continue
			}
			noteTouched(ks)
			if err := c.WaitApplied(p.Index, 25); err != nil {
				_ = c.TickN(2)
				continue
			}
			expected[ks] = vs
			_ = c.TickN(2)
		case r < 40:
			if downCount > 0 {
				_ = c.TickN(2)
				continue
			}
			id := NodeID(below(&rng, 3) + 1)
			if _, ok := c.nodes[id]; !ok {
				_ = c.TickN(2)
				continue
			}
			if err := c.Kill(id); err != nil {
				_ = c.TickN(2)
				continue
			}
			down[id-1] = true
			downCount++
			_ = c.TickN(3)
		case r < 50:
			id := NodeID(0)
			for i := 0; i < 3; i++ {
				if down[i] {
					id = NodeID(i + 1)
					break
				}
			}
			if id != 0 {
				_ = c.Restart(id)
				down[id-1] = false
				downCount--
			}
			_ = c.TickN(3)
		case r < 60:
			var cands [3]NodeID
			nc := 0
			for i := 0; i < 3; i++ {
				nid := NodeID(i + 1)
				if !down[i] && !isolated[i] {
					if _, ok := c.nodes[nid]; ok {
						cands[nc] = nid
						nc++
					}
				}
			}
			if nc > 0 {
				pick := cands[below(&rng, nc)]
				c.Isolate(pick)
				isolated[pick-1] = true
			}
			_ = c.TickN(3)
		case r < 70:
			var cands [3]NodeID
			nc := 0
			for i := 0; i < 3; i++ {
				if isolated[i] {
					cands[nc] = NodeID(i + 1)
					nc++
				}
			}
			if nc > 0 {
				pick := cands[below(&rng, nc)]
				c.Heal(pick)
				isolated[pick-1] = false
			}
			_ = c.TickN(5)
		default:
			_ = c.TickN(3)
		}
	}

	// Phase 3: heal + restart everything, elect, settle.
	for i := 0; i < 3; i++ {
		nid := NodeID(i + 1)
		if isolated[i] {
			c.Heal(nid)
			isolated[i] = false
		}
		if down[i] {
			_ = c.Restart(nid)
			down[i] = false
			downCount--
		}
	}
	if _, err := c.RunUntilLeader(300); err != nil {
		t.Fatalf("phase3 runUntilLeader: %v", err)
	}

	// Phase 2.5: deterministic snapshot drill.
	{
		lid, ok := c.Leader()
		if !ok {
			t.Fatal("no leader before snapshot drill")
		}
		lagger := firstNodeNot(c.size, lid)
		if lagger == 0 {
			t.Fatal("no lagger")
		}
		c.Isolate(lagger)
		isolated[lagger-1] = true
		for w := 0; w < 30; w++ {
			ver++
			k := fmt.Sprintf("ck%03d", 200+w)
			v := fmt.Sprintf("v%d", ver)
			noteTouched(k)
			p, err := c.Propose(EncodeSet([]byte(k), []byte(v)))
			if err != nil {
				t.Fatalf("drill propose %s: %v", k, err)
			}
			if err := c.WaitCommitted(p.Index, 300); err != nil {
				t.Fatalf("drill waitCommitted %s: %v", k, err)
			}
			if err := c.WaitApplied(p.Index, 300); err != nil {
				t.Fatalf("drill waitApplied %s: %v", k, err)
			}
			expected[k] = v
		}
		c.Heal(lagger)
		isolated[lagger-1] = false
		_ = c.TickN(5)
	}

	for f := 0; f < 5; f++ {
		ver++
		k := fmt.Sprintf("ck%03d", 30+f)
		v := fmt.Sprintf("v%d", ver)
		p, err := c.Propose(EncodeSet([]byte(k), []byte(v)))
		if err != nil {
			t.Fatalf("final propose %s: %v", k, err)
		}
		if err := c.WaitCommitted(p.Index, 200); err != nil {
			t.Fatalf("final waitCommitted %s: %v", k, err)
		}
		if err := c.WaitApplied(p.Index, 200); err != nil {
			t.Fatalf("final waitApplied %s: %v", k, err)
		}
		expected[k] = v
		noteTouched(k)
	}

	got, err := c.ReadOnLeader(EncodeGet([]byte("ck000")), 200)
	if err != nil {
		t.Fatalf("final readOnLeader: %v", err)
	}
	if len(got) < 1 || got[0] != 1 {
		t.Fatalf("final read ck000 = %v, want found", got)
	}

	// Quiesce: every node applies everything anyone applied.
	{
		var maxApplied Index
		for i := NodeID(1); i <= 3; i++ {
			if a := c.nodes[i].AppliedIndex; a > maxApplied {
				maxApplied = a
			}
		}
		if err := c.WaitApplied(maxApplied, 300); err != nil {
			t.Fatalf("quiesce waitApplied: %v", err)
		}
	}
	// Settle until applied indexes stop moving entirely.
	{
		quiet := 0
		rounds := 0
		var prev [3]Index
		first := true
		for quiet < 3 && rounds < 200 {
			rounds++
			if err := c.TickN(10); err != nil {
				t.Fatalf("settle tick: %v", err)
			}
			var cur [3]Index
			for i := NodeID(1); i <= 3; i++ {
				cur[i-1] = c.nodes[i].AppliedIndex
			}
			if !first && prev == cur {
				quiet++
			} else {
				quiet = 0
			}
			prev = cur
			first = false
		}
		if quiet != 3 {
			t.Fatalf("cluster did not settle: quiet=%d after %d rounds", quiet, rounds)
		}
	}

	// Full convergence over every touched key.
	{
		mismatches := 0
		for k := range touched {
			v1 := clusterReadKey(t, c, 1, k)
			v2 := clusterReadKey(t, c, 2, k)
			v3 := clusterReadKey(t, c, 3, k)
			if !equalNullable(v1, v2) || !equalNullable(v1, v3) {
				mismatches++
				t.Logf("MISMATCH key=%s n1=%q n2=%q n3=%q applied=%d,%d,%d",
					k, v1, v2, v3, c.nodes[1].AppliedIndex, c.nodes[2].AppliedIndex, c.nodes[3].AppliedIndex)
			}
		}
		if mismatches != 0 {
			t.Fatalf("convergence mismatches: %d", mismatches)
		}
	}
	// Exact values for acked writes.
	for k, want := range expected {
		got := clusterReadKey(t, c, 1, k)
		if got == nil || string(got) != want {
			t.Fatalf("acked key %s = %q (nil=%v), want %q", k, string(got), got == nil, want)
		}
	}
	// Metrics moved on every axis.
	{
		m := c.RaftMetrics()
		if m.ElectionsWon < 2 {
			t.Fatalf("elections_won = %d, want >= 2", m.ElectionsWon)
		}
		if m.ElectionsStarted < m.ElectionsWon {
			t.Fatalf("elections_started = %d < elections_won %d", m.ElectionsStarted, m.ElectionsWon)
		}
		if m.HeartbeatsSent == 0 {
			t.Fatal("heartbeats_sent = 0")
		}
		if m.AppendsSent == 0 {
			t.Fatal("appends_sent = 0")
		}
		if m.EntriesApplied < 15 {
			t.Fatalf("entries_applied = %d, want >= 15", m.EntriesApplied)
		}
		if m.ReadsServed < 1 {
			t.Fatalf("reads_served = %d, want >= 1", m.ReadsServed)
		}
		if m.SnapshotsSent+m.SnapshotsInstalled < 1 {
			t.Fatalf("snapshots sent/installed = %d/%d, want >= 1", m.SnapshotsSent, m.SnapshotsInstalled)
		}
	}
}

func chaosTestSeed() uint64 {
	s := os.Getenv("FURNACE_SEED")
	if s == "" {
		return 0
	}
	v, err := strconv.ParseUint(s, 0, 64)
	if err != nil {
		return 0
	}
	return v
}

func TestClusterSplitsBatchesByByteBudget(t *testing.T) {
	cfg := TestConfig()
	cfg.MaxAppendEntries = 100
	cfg.MaxCommandBytes = 256
	cfg.MaxAppendBytes = 300
	c := openTestClusterCfg(t, 3, cfg, 92)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("bk%03d", i)
		vb := bytes.Repeat([]byte{byte('a' + i)}, 200)
		p, err := c.Propose(EncodeSet([]byte(k), vb))
		if err != nil {
			t.Fatalf("propose bk%d: %v", i, err)
		}
		if err := c.WaitCommitted(p.Index, 500); err != nil {
			t.Fatalf("waitCommitted bk%d: %v", i, err)
		}
		if err := c.WaitApplied(p.Index, 500); err != nil {
			t.Fatalf("waitApplied bk%d: %v", i, err)
		}
	}
	for nid := NodeID(1); nid <= 3; nid++ {
		v := clusterReadKey(t, c, nid, "bk009")
		if len(v) != 200 {
			t.Fatalf("node %d bk009 len = %d, want 200", nid, len(v))
		}
	}
}

func TestClusterOpenRejectsIncoherentSizeConfig(t *testing.T) {
	cfg := TestConfig()
	cfg.MaxCommandBytes = 1 << 20
	cfg.MaxAppendBytes = 1 << 10
	_, err := OpenCluster(filepath.Join(t.TempDir(), "base"), 1, cfg, 93)
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("OpenCluster err = %v, want ErrInvalidConfig", err)
	}
}

func TestClusterRejectsOversizedAndReservedCommands(t *testing.T) {
	cfg := TestConfig()
	cfg.MaxCommandBytes = 1024
	c := openTestClusterCfg(t, 3, cfg, 91)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	big := make([]byte, 1025)
	for i := range big {
		big[i] = 'x'
	}
	if _, err := c.Propose(big); !errors.Is(err, ErrCommandTooLarge) {
		t.Fatalf("oversized propose err = %v, want ErrCommandTooLarge", err)
	}
	forged := []byte{ReservedCmdByte, 1, 2, 3}
	if _, err := c.Propose(forged); !errors.Is(err, ErrReservedCommand) {
		t.Fatalf("reserved propose err = %v, want ErrReservedCommand", err)
	}
	clusterWriteKeys(t, c, 0, 3)
}

func TestClusterAdmitsExactlyAtCapCommands(t *testing.T) {
	cfg := TestConfig()
	c := openTestClusterCfg(t, 1, cfg, 94)
	if _, err := c.RunUntilLeader(100); err != nil {
		t.Fatalf("runUntilLeader: %v", err)
	}
	capBytes := cfg.MaxCommandBytes
	key := "edge"
	valueLen := capBytes - 2 - len(key) - 4
	val := bytes.Repeat([]byte{'y'}, valueLen)
	op := EncodeSet([]byte(key), val)
	if len(op) != capBytes {
		t.Fatalf("encoded op len = %d, want %d", len(op), capBytes)
	}
	lid, ok := c.Leader()
	if !ok {
		t.Fatal("no leader")
	}
	idx, err := c.nodes[lid].Propose(op, LocalClient, 9001)
	if err != nil {
		t.Fatalf("propose at cap: %v", err)
	}
	if err := c.WaitCommitted(idx, 200); err != nil {
		t.Fatalf("waitCommitted: %v", err)
	}
	if err := c.WaitApplied(idx, 200); err != nil {
		t.Fatalf("waitApplied: %v", err)
	}
	back := clusterReadKey(t, c, 1, key)
	if len(back) != valueLen {
		t.Fatalf("read back len = %d, want %d", len(back), valueLen)
	}
}
