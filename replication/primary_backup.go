package replication

// primary_backup.go 对应 Zig: src/replication/primary_backup.zig

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/summer-boythink/furnacedb/kv"
)

// Sentinel errors for synchronous primary-backup replication.
var (
	// ErrNoPrimary reports no live primary (until failover).
	ErrNoPrimary = errors.New("replication: no primary")
	// ErrNoQuorum reports fewer applied acks than the ack policy requires.
	ErrNoQuorum = errors.New("replication: no quorum")
	// ErrNoCandidate reports failover with no live backup candidate.
	ErrNoCandidate = errors.New("replication: no failover candidate")
)

// AckPolicy chooses when a primary-backup write is acknowledged. The policy
// is fixed at open for the cluster lifetime.
type AckPolicy uint8

const (
	// AckPolicyAll requires every member to apply (a down member blocks
	// writes with ErrNodeDown).
	AckPolicyAll AckPolicy = iota
	// AckPolicyMajority requires primary + majority of 3 (2 of 3) applied.
	AckPolicyMajority
)

// BackupReceipt acknowledges a primary-backup write, durable per the ack
// policy.
type BackupReceipt struct {
	Seq     Seq
	Primary NodeID
}

// PBCluster is a synchronous primary-backup cluster of 3 replicas. It owns
// the DBs, directories and journal.
type PBCluster struct {
	BaseDir string
	Primary NodeID // 0 means no primary
	DBs     map[NodeID]*kv.DB
	Dirs    map[NodeID]string
	Down    map[NodeID]bool
	Policy  AckPolicy
	Journal *Journal
}

// OpenPBCluster opens 3 replicas (ids 1..3, primary=1) under baseDir.
func OpenPBCluster(baseDir string, policy AckPolicy) (*PBCluster, error) {
	c := &PBCluster{
		BaseDir: baseDir,
		Primary: 1,
		DBs:     make(map[NodeID]*kv.DB),
		Dirs:    make(map[NodeID]string),
		Down:    make(map[NodeID]bool),
		Policy:  policy,
		Journal: NewJournal(),
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	for id := NodeID(1); id <= 3; id++ {
		if err := c.addNode(id); err != nil {
			c.closeParts()
			return nil, err
		}
	}
	return c, nil
}

func (c *PBCluster) nodeDirName(id NodeID) string {
	return filepath.Join(c.BaseDir, fmt.Sprintf("n%d", id))
}

func (c *PBCluster) addNode(id NodeID) error {
	dirname := c.nodeDirName(id)
	if err := os.MkdirAll(dirname, 0o755); err != nil {
		return err
	}
	c.Dirs[id] = dirname
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		delete(c.Dirs, id)
		return err
	}
	c.DBs[id] = db
	return nil
}

func (c *PBCluster) closeParts() {
	for _, db := range c.DBs {
		if db != nil {
			_ = db.Close()
		}
	}
	c.DBs = nil
	c.Dirs = nil
	c.Down = nil
	c.Journal = nil
}

// Close closes every replica DB. The disk directories are kept.
func (c *PBCluster) Close() {
	c.closeParts()
}

// LivePrimary returns the live primary id, or 0 after the primary is killed
// until Failover.
func (c *PBCluster) LivePrimary() NodeID {
	p := c.Primary
	if p == 0 {
		return 0
	}
	if c.Down[p] {
		return 0
	}
	if c.DBs[p] == nil {
		return 0
	}
	return p
}

// AppliedIndex returns the applied seq of one node (0 when down/unknown).
func (c *PBCluster) AppliedIndex(id NodeID) Seq {
	db := c.DBs[id]
	if db == nil || c.Down[id] {
		return 0
	}
	applied, err := ReadApplied(kv.FromDB(db))
	if err != nil {
		return 0
	}
	return applied
}

// liveBackups returns the live backup ids (excluding primary and down
// nodes), ascending.
func (c *PBCluster) liveBackups() []NodeID {
	out := make([]NodeID, 0, 3)
	for id := NodeID(1); id <= 3; id++ {
		if c.Primary != 0 && id == c.Primary {
			continue
		}
		if c.Down[id] {
			continue
		}
		if c.DBs[id] == nil {
			continue
		}
		out = append(out, id)
	}
	return out
}

// checkPolicy is the policy gate checked before journaling: a refused write
// leaves no trace anywhere.
func (c *PBCluster) checkPolicy() (NodeID, error) {
	p := c.LivePrimary()
	if p == 0 {
		return 0, ErrNoPrimary
	}
	if c.Policy == AckPolicyAll {
		for id := NodeID(1); id <= 3; id++ {
			if c.Down[id] {
				return 0, ErrNodeDown
			}
		}
	}
	return p, nil
}

func (c *PBCluster) replicate(op *Op, p NodeID) error {
	if err := ApplyOp(kv.FromDB(c.DBs[p]), op); err != nil {
		return err
	}
	acked := 1 // primary applied
	for _, id := range c.liveBackups() {
		db := c.DBs[id]
		if db == nil {
			continue
		}
		if err := ApplyOp(kv.FromDB(db), op); err != nil {
			return err
		}
		acked++
	}
	need := 2
	if c.Policy == AckPolicyAll {
		need = 3
	}
	if acked < need {
		return ErrNoQuorum
	}
	return nil
}

// Write replicates a write: the primary applies first, then live backups in
// order; ack per policy. Down backups (majority policy) miss the op and
// catch up via Rejoin replay.
func (c *PBCluster) Write(key, value []byte) (BackupReceipt, error) {
	if isReserved(key) {
		return BackupReceipt{}, ErrReservedKey
	}
	p, err := c.checkPolicy()
	if err != nil {
		return BackupReceipt{}, err
	}
	op := c.Journal.AppendSet(key, value)
	if err := c.replicate(op, p); err != nil {
		return BackupReceipt{}, err
	}
	return BackupReceipt{Seq: op.Seq, Primary: p}, nil
}

// Delete replicates a delete.
func (c *PBCluster) Delete(key []byte) (BackupReceipt, error) {
	if isReserved(key) {
		return BackupReceipt{}, ErrReservedKey
	}
	p, err := c.checkPolicy()
	if err != nil {
		return BackupReceipt{}, err
	}
	op := c.Journal.AppendDel(key)
	if err := c.replicate(op, p); err != nil {
		return BackupReceipt{}, err
	}
	return BackupReceipt{Seq: op.Seq, Primary: p}, nil
}

// Read performs a linearizable read from the live primary (stable-primary
// assumption). A nil value with nil error means absent.
func (c *PBCluster) Read(key []byte) ([]byte, error) {
	p := c.LivePrimary()
	if p == 0 {
		return nil, ErrNoPrimary
	}
	db := c.DBs[p]
	if db == nil {
		return nil, ErrNoPrimary
	}
	return ReadLocal(kv.FromDB(db), key)
}

// ReadStale performs a possibly-stale read from any live node.
func (c *PBCluster) ReadStale(id NodeID, key []byte) ([]byte, error) {
	if c.Down[id] {
		return nil, ErrUnknownNode
	}
	db := c.DBs[id]
	if db == nil {
		return nil, ErrUnknownNode
	}
	return ReadLocal(kv.FromDB(db), key)
}

// Kill crashes a node (disk kept for Rejoin).
func (c *PBCluster) Kill(id NodeID) error {
	db := c.DBs[id]
	if db == nil {
		return ErrUnknownNode
	}
	delete(c.DBs, id)
	_ = db.Close()
	if c.Down == nil {
		c.Down = make(map[NodeID]bool)
	}
	c.Down[id] = true
	return nil
}

// Failover promotes the live backup with the highest applied seq, fencing
// the generation forward first. newEpoch must strictly exceed the journal's
// current generation (else ErrEpochRegression).
func (c *PBCluster) Failover(newEpoch uint64) (NodeID, error) {
	if err := c.Journal.BumpEpoch(newEpoch); err != nil {
		return 0, err
	}
	for id := NodeID(1); id <= 3; id++ {
		db := c.DBs[id]
		if c.Down[id] || db == nil {
			continue
		}
		if err := WriteEpoch(kv.FromDB(db), newEpoch); err != nil {
			return 0, err
		}
	}
	best := NodeID(0)
	bestApplied := Seq(0)
	for id := NodeID(1); id <= 3; id++ {
		if c.Primary != 0 && id == c.Primary {
			continue
		}
		if c.Down[id] || c.DBs[id] == nil {
			continue
		}
		a := c.AppliedIndex(id)
		if best == 0 || a > bestApplied {
			best = id
			bestApplied = a
		}
	}
	if best == 0 {
		return 0, ErrNoCandidate
	}
	c.Primary = best
	return best, nil
}

// Rejoin reopens a killed node and replays the missed journal suffix in
// order. A disk claiming a newer generation than the journal fails with
// ErrEpochRegression.
func (c *PBCluster) Rejoin(id NodeID) error {
	if c.DBs[id] != nil {
		return ErrAlreadyUp
	}
	delete(c.Down, id)
	dirname, ok := c.Dirs[id]
	if !ok {
		return ErrUnknownNode
	}
	db, err := kv.Open(dirname, kv.TestOptions())
	if err != nil {
		return err
	}
	c.DBs[id] = db
	success := false
	defer func() {
		if !success {
			delete(c.DBs, id)
			_ = db.Close()
		}
	}()
	store := kv.FromDB(db)
	from, err := ReadApplied(store)
	if err != nil {
		return err
	}
	storedEpoch, err := ReadEpoch(store)
	if err != nil {
		return err
	}
	if storedEpoch > c.Journal.Epoch {
		return ErrEpochRegression
	}
	if err := Replay(store, c.Journal, from); err != nil {
		return err
	}
	success = true
	return nil
}
