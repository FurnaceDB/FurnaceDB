package replication

// repl_core.go 对应 Zig: src/replication/repl_core.zig

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/raft"
)

// NodeID identifies a replica (never 0), matching raft.NodeID.
type NodeID = raft.NodeID

// Seq is a 1-based journal sequence number.
type Seq = uint64

// AppliedPrefix is the reserved key prefix for replication control state
// (never valid user data).
const AppliedPrefix = "\x00__repl__/"

// Sentinel errors for the shared journal/fencing substrate.
var (
	// ErrEpochRegression reports an attempt to move a generation backwards
	// or repeat the current generation on an operator-driven failover path.
	ErrEpochRegression = errors.New("replication: epoch regression")
	// ErrInvalidEpoch reports a zero fencing generation.
	ErrInvalidEpoch = errors.New("replication: invalid epoch")
	// ErrCorruption reports malformed persisted replication state.
	ErrCorruption = errors.New("replication: corruption")
	// ErrOutOfOrder reports an op that is not exactly the next expected seq.
	ErrOutOfOrder = errors.New("replication: out of order apply")
	// ErrStaleEpoch reports an op from a superseded generation.
	ErrStaleEpoch = errors.New("replication: stale epoch")
	// ErrUnknownNode reports an unknown or down node id.
	ErrUnknownNode = errors.New("replication: unknown node")
	// ErrAlreadyUp reports a rejoin of a node that is already open.
	ErrAlreadyUp = errors.New("replication: already up")
)

// OpKind is the replicated operation kind.
type OpKind uint8

const (
	// OpKindSet writes a value.
	OpKindSet OpKind = 1
	// OpKindDel deletes a key.
	OpKindDel OpKind = 2
)

// Op is one totally-ordered journal operation. Seq starts at 1 per cluster;
// Value is empty for deletes. Epoch is the fencing generation stamped at
// append; ops never change generation in flight.
type Op struct {
	Seq   Seq
	Kind  OpKind
	Key   []byte
	Value []byte
	Epoch uint64
}

// Deinit is a compatibility no-op (Go manages memory).
func (o *Op) Deinit() {}

// Journal is an in-memory totally-ordered op journal (the source of truth for
// replay). Epoch is the current fencing generation; every appended op is
// stamped with it and generations only move forward.
type Journal struct {
	ops   []*Op
	Epoch uint64
}

// NewJournal returns an empty journal fenced at generation 1.
func NewJournal() *Journal {
	return &Journal{Epoch: 1}
}

// Deinit is a compatibility no-op (Go manages memory).
func (j *Journal) Deinit() {}

// LastSeq returns the highest assigned seq (0 when empty).
func (j *Journal) LastSeq() Seq {
	return Seq(len(j.ops))
}

func clonePresent(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// AppendSet appends a set op, assigning the next seq and stamping the
// current epoch. It returns the stored op.
func (j *Journal) AppendSet(key, value []byte) *Op {
	seq := Seq(len(j.ops) + 1)
	o := &Op{
		Seq:   seq,
		Kind:  OpKindSet,
		Key:   clonePresent(key),
		Value: clonePresent(value),
		Epoch: j.Epoch,
	}
	j.ops = append(j.ops, o)
	return o
}

// AppendDel appends a delete op, assigning the next seq and stamping the
// current epoch. It returns the stored op.
func (j *Journal) AppendDel(key []byte) *Op {
	seq := Seq(len(j.ops) + 1)
	o := &Op{
		Seq:   seq,
		Kind:  OpKindDel,
		Key:   clonePresent(key),
		Value: []byte{},
		Epoch: j.Epoch,
	}
	j.ops = append(j.ops, o)
	return o
}

// BumpEpoch moves to a fencing generation strictly ahead of the current one.
// Regressing or repeating a generation fails with ErrEpochRegression.
func (j *Journal) BumpEpoch(next uint64) error {
	if next <= j.Epoch {
		return ErrEpochRegression
	}
	j.Epoch = next
	return nil
}

// Get returns the op by 1-based seq, or nil when beyond the tail (or seq 0).
func (j *Journal) Get(seq Seq) *Op {
	if seq == 0 || seq > Seq(len(j.ops)) {
		return nil
	}
	return j.ops[seq-1]
}

func appliedKey() []byte {
	return []byte(AppliedPrefix + "applied")
}

func epochKey() []byte {
	return []byte(AppliedPrefix + "epoch")
}

func storeGetOptional(store kv.KvStore, key []byte) ([]byte, bool, error) {
	v, err := store.Get(key)
	if err != nil {
		if errors.Is(err, kv.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return v, true, nil
}

// ReadEpoch returns the persisted fencing generation (0 when never fenced).
func ReadEpoch(store kv.KvStore) (uint64, error) {
	v, ok, err := storeGetOptional(store, epochKey())
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	if len(v) != 8 {
		return 0, ErrCorruption
	}
	return binary.LittleEndian.Uint64(v), nil
}

// WriteEpoch persists a fencing generation. Writing 0 fails with
// ErrInvalidEpoch; regressing a persisted generation fails with
// ErrEpochRegression; writing the same generation is a no-op.
func WriteEpoch(store kv.KvStore, epoch uint64) error {
	if epoch == 0 {
		return ErrInvalidEpoch
	}
	cur, err := ReadEpoch(store)
	if err != nil {
		return err
	}
	if epoch < cur {
		return ErrEpochRegression
	}
	if epoch == cur {
		return nil
	}
	var eb [8]byte
	binary.LittleEndian.PutUint64(eb[:], epoch)
	return kv.StorePut(store, epochKey(), eb[:])
}

// ReadApplied returns the applied seq persisted in store (0 when never
// applied).
func ReadApplied(store kv.KvStore) (Seq, error) {
	v, ok, err := storeGetOptional(store, appliedKey())
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	if len(v) != 8 {
		return 0, ErrCorruption
	}
	return Seq(binary.LittleEndian.Uint64(v)), nil
}

// ApplyOp applies one op to store iff it is exactly the next expected seq,
// advancing the persisted applied index atomically in the same batch.
// An op from an older generation than the store's is rejected with
// ErrStaleEpoch; a newer generation is adopted forward atomically with the
// write. A fresh store (epoch 0) adopts the first generation it applies.
func ApplyOp(store kv.KvStore, op *Op) error {
	if op == nil {
		return ErrCorruption
	}
	if len(op.Key) > 0 && op.Key[0] == 0 {
		return ErrReservedKey
	}
	cur, err := ReadApplied(store)
	if err != nil {
		return err
	}
	if op.Seq != cur+1 {
		return ErrOutOfOrder
	}
	ce, err := ReadEpoch(store)
	if err != nil {
		return err
	}
	if op.Epoch < ce {
		return ErrStaleEpoch
	}
	adopt := op.Epoch > ce
	ak := appliedKey()
	var ab [8]byte
	binary.LittleEndian.PutUint64(ab[:], op.Seq)

	writes := make([]kv.Write, 0, 3)
	switch op.Kind {
	case OpKindSet:
		v := op.Value
		if v == nil {
			v = []byte{}
		}
		writes = append(writes, kv.Write{Key: op.Key, Value: v})
	case OpKindDel:
		writes = append(writes, kv.Write{Key: op.Key, Value: nil})
	default:
		return ErrCorruption
	}
	writes = append(writes, kv.Write{Key: ak, Value: ab[:]})
	if adopt {
		ek := epochKey()
		var eb [8]byte
		binary.LittleEndian.PutUint64(eb[:], op.Epoch)
		writes = append(writes, kv.Write{Key: ek, Value: eb[:]})
	}
	return store.Apply(writes)
}

// Replay replays journal suffix (fromSeq, lastSeq] onto store in order.
func Replay(store kv.KvStore, journal *Journal, fromSeq Seq) error {
	if fromSeq == ^Seq(0) {
		return nil
	}
	for s := fromSeq + 1; ; s++ {
		op := journal.Get(s)
		if op == nil {
			return nil
		}
		if err := ApplyOp(store, op); err != nil {
			return err
		}
	}
}

// ReadLocal reads a user key from store, skipping reserved replication keys
// (returning nil, nil for them). It returns (nil, nil) when the key is absent
// and a non-nil slice (possibly empty) when present.
func ReadLocal(store kv.KvStore, key []byte) ([]byte, error) {
	if bytes.HasPrefix(key, []byte(AppliedPrefix)) {
		return nil, nil
	}
	v, ok, err := storeGetOptional(store, key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	if v == nil {
		return []byte{}, nil
	}
	return v, nil
}

// Protocol selects the replication protocol. Unknown names fail open to Raft
// in Parse; use TryParse for strict parsing.
type Protocol uint8

const (
	// ProtocolRaft is the Raft replication protocol.
	ProtocolRaft Protocol = iota
	// ProtocolChain is Chain Replication.
	ProtocolChain
	// ProtocolPrimaryBackup is synchronous primary-backup.
	ProtocolPrimaryBackup
)

// Name returns the canonical protocol name.
func (p Protocol) Name() string {
	switch p {
	case ProtocolRaft:
		return "repl.Raft"
	case ProtocolChain:
		return "repl.ChainReplication"
	case ProtocolPrimaryBackup:
		return "repl.PrimaryBackup"
	default:
		return "repl.Raft"
	}
}

// ParseProtocol parses a protocol name, failing open to ProtocolRaft on
// unknown names.
func ParseProtocol(s string) Protocol {
	if p, ok := TryParseProtocol(s); ok {
		return p
	}
	return ProtocolRaft
}

// TryParseProtocol strictly parses a protocol name, returning ok=false on
// unknown names.
func TryParseProtocol(s string) (Protocol, bool) {
	switch s {
	case "repl.Raft":
		return ProtocolRaft, true
	case "repl.ChainReplication":
		return ProtocolChain, true
	case "repl.PrimaryBackup":
		return ProtocolPrimaryBackup, true
	default:
		return ProtocolRaft, false
	}
}

// Parse parses a protocol name, failing open to ProtocolRaft.
func (p Protocol) Parse(s string) Protocol {
	return ParseProtocol(s)
}

// TryParse strictly parses a protocol name.
func (p Protocol) TryParse(s string) (Protocol, bool) {
	return TryParseProtocol(s)
}
