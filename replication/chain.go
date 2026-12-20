package replication

// chain.go 对应 Zig: src/replication/chain.zig

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/summer-boythink/furnacedb/kv"
)

// Sentinel errors for chain replication.
var (
	// ErrEmptyChain reports an operation that needs at least one live member.
	ErrEmptyChain = errors.New("replication: empty chain")
	// ErrNodeDown reports a chain write blocked by a down member.
	ErrNodeDown = errors.New("replication: node down")
)

// ChainReceipt acknowledges a chain write: it was applied end-to-end through
// the tail.
type ChainReceipt struct {
	Seq  Seq
	Tail NodeID
}

// ChainCluster is a chain of furnace-backed replicas (head -> ... -> tail).
// It owns the DBs, directories and journal. Writes enter at the head and are
// acked only after the tail applied; reads go to the tail (linearizable) or
// any live member (possibly stale).
type ChainCluster struct {
	BaseDir string
	Order   []NodeID // head -> tail, live members only
	DBs     map[NodeID]*kv.DB
	Dirs    map[NodeID]string
	Down    map[NodeID]bool
	Journal *Journal
}

// OpenChainCluster opens n replicas (ids 1..n, head=1, tail=n) under
// baseDir.
func OpenChainCluster(baseDir string, n int) (*ChainCluster, error) {
	if n < 1 {
		panic("replication: OpenChainCluster requires n >= 1")
	}
	c := &ChainCluster{
		BaseDir: baseDir,
		Order:   make([]NodeID, 0, n),
		DBs:     make(map[NodeID]*kv.DB),
		Dirs:    make(map[NodeID]string),
		Down:    make(map[NodeID]bool),
		Journal: NewJournal(),
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	for id := NodeID(1); id <= NodeID(n); id++ {
		if err := c.addNode(id); err != nil {
			c.closeParts()
			return nil, err
		}
		c.Order = append(c.Order, id)
	}
	return c, nil
}

func (c *ChainCluster) nodeDirName(id NodeID) string {
	return filepath.Join(c.BaseDir, fmt.Sprintf("n%d", id))
}

func (c *ChainCluster) addNode(id NodeID) error {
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

func (c *ChainCluster) closeParts() {
	for _, db := range c.DBs {
		if db != nil {
			_ = db.Close()
		}
	}
	c.DBs = nil
	c.Dirs = nil
	c.Order = nil
	c.Down = nil
	c.Journal = nil
}

// Close closes every replica DB. The disk directories are kept.
func (c *ChainCluster) Close() {
	c.closeParts()
}

// Head returns the live head id, or 0 when the chain is empty.
func (c *ChainCluster) Head() NodeID {
	if len(c.Order) > 0 {
		return c.Order[0]
	}
	return 0
}

// Tail returns the live tail id, or 0 when the chain is empty.
func (c *ChainCluster) Tail() NodeID {
	if len(c.Order) == 0 {
		return 0
	}
	return c.Order[len(c.Order)-1]
}

// IsMember reports whether id is a live chain member right now.
func (c *ChainCluster) IsMember(id NodeID) bool {
	if c.Down[id] {
		return false
	}
	return c.DBs[id] != nil
}

// AppliedIndex returns the applied seq of one node (0 when down/unknown).
func (c *ChainCluster) AppliedIndex(id NodeID) Seq {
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

// checkLive is the whole-chain liveness gate, called before journaling so a
// failed write leaves no trace.
func (c *ChainCluster) checkLive() error {
	if len(c.Order) == 0 {
		return ErrEmptyChain
	}
	for _, id := range c.Order {
		if !c.IsMember(id) {
			return ErrNodeDown
		}
	}
	return nil
}

func (c *ChainCluster) propagate(op *Op) error {
	for _, id := range c.Order {
		db := c.DBs[id]
		if db == nil {
			return ErrNodeDown
		}
		if err := ApplyOp(kv.FromDB(db), op); err != nil {
			return err
		}
	}
	return nil
}

// Write writes through the head; it is acked after the tail applied it.
func (c *ChainCluster) Write(key, value []byte) (ChainReceipt, error) {
	if isReserved(key) {
		return ChainReceipt{}, ErrReservedKey
	}
	if err := c.checkLive(); err != nil {
		return ChainReceipt{}, err
	}
	op := c.Journal.AppendSet(key, value)
	if err := c.propagate(op); err != nil {
		return ChainReceipt{}, err
	}
	return ChainReceipt{Seq: op.Seq, Tail: c.Tail()}, nil
}

// Delete deletes through the head (a tombstone walks the chain like any op).
func (c *ChainCluster) Delete(key []byte) (ChainReceipt, error) {
	if isReserved(key) {
		return ChainReceipt{}, ErrReservedKey
	}
	if err := c.checkLive(); err != nil {
		return ChainReceipt{}, err
	}
	op := c.Journal.AppendDel(key)
	if err := c.propagate(op); err != nil {
		return ChainReceipt{}, err
	}
	return ChainReceipt{Seq: op.Seq, Tail: c.Tail()}, nil
}

// Read performs a linearizable read from the tail (sees every acked write).
// A nil value with nil error means absent.
func (c *ChainCluster) Read(key []byte) ([]byte, error) {
	t := c.Tail()
	if t == 0 {
		return nil, ErrEmptyChain
	}
	if !c.IsMember(t) {
		return nil, ErrNodeDown
	}
	db := c.DBs[t]
	if db == nil {
		return nil, ErrNodeDown
	}
	return ReadLocal(kv.FromDB(db), key)
}

// ReadStale performs a possibly-stale read from any live member.
func (c *ChainCluster) ReadStale(id NodeID, key []byte) ([]byte, error) {
	if !c.IsMember(id) {
		return nil, ErrUnknownNode
	}
	db := c.DBs[id]
	if db == nil {
		return nil, ErrUnknownNode
	}
	return ReadLocal(kv.FromDB(db), key)
}

// Kill crashes a member (disk kept for Rejoin). Down members block writes
// until Reconfigure or Rejoin.
func (c *ChainCluster) Kill(id NodeID) error {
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

// Reconfigure excises down members from the chain (head/tail move as needed)
// and fences the generation forward. newEpoch must strictly exceed the
// journal's current generation (else ErrEpochRegression).
func (c *ChainCluster) Reconfigure(newEpoch uint64) error {
	if err := c.Journal.BumpEpoch(newEpoch); err != nil {
		return err
	}
	ids := make([]NodeID, 0, len(c.DBs))
	for id := range c.DBs {
		if !c.Down[id] {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		db := c.DBs[id]
		if db == nil {
			continue
		}
		if err := WriteEpoch(kv.FromDB(db), newEpoch); err != nil {
			return err
		}
	}
	kept := make([]NodeID, 0, len(c.Order))
	for _, id := range c.Order {
		if !c.Down[id] {
			kept = append(kept, id)
		}
	}
	c.Order = kept
	if len(c.Order) == 0 {
		return ErrEmptyChain
	}
	return nil
}

// Rejoin reopens a killed node at the tail and replays the journal suffix
// it missed, in order. A node whose disk claims a newer generation than the
// journal fails with ErrEpochRegression instead of silently merging.
func (c *ChainCluster) Rejoin(id NodeID) error {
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
	// Rejoin always places the node at the tail. If it was killed without
	// an intervening Reconfigure, its old slot is still in Order; remove it
	// first so Order never contains duplicates (which would apply ops twice
	// and trip ErrOutOfOrder after already journaling the op).
	order := make([]NodeID, 0, len(c.Order)+1)
	for _, existing := range c.Order {
		if existing != id {
			order = append(order, existing)
		}
	}
	c.Order = append(order, id)
	success = true
	return nil
}
