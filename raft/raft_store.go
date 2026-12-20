package raft

// 对应 Zig: src/raft/raft_store.zig

import (
	"bytes"
	"encoding/binary"

	"github.com/summer-boythink/furnacedb/kv"
)

// OpKind is the leading kind byte of a state-machine command.
//
// Op encoding (always >= 1 byte, so empty command bytes unambiguously mean
// the leader-election noop):
//   - write: kind u8 (1=set, 2=del) + key_len uvarint + key + [val_len + value]
//   - read:  kind u8 (0=get) + key_len uvarint + key
//
// Write results carry the applied index as u64LE; read results carry a
// found byte (0/1) followed by [val] when found.
type OpKind uint8

const (
	// OpKindGet is a point read command.
	OpKindGet OpKind = 0
	// OpKindSet is a point write command.
	OpKindSet OpKind = 1
	// OpKindDel is a point delete command.
	OpKindDel OpKind = 2
)

// EncodeSet encodes a point write op.
func EncodeSet(key, value []byte) []byte {
	out := make([]byte, 0, 1+len(key)+len(value)+10)
	out = append(out, byte(OpKindSet))
	out = kv.AppendUvarint(out, uint64(len(key)))
	out = append(out, key...)
	out = kv.AppendUvarint(out, uint64(len(value)))
	out = append(out, value...)
	return out
}

// EncodeDel encodes a point delete op.
func EncodeDel(key []byte) []byte {
	out := make([]byte, 0, 1+len(key)+5)
	out = append(out, byte(OpKindDel))
	out = kv.AppendUvarint(out, uint64(len(key)))
	out = append(out, key...)
	return out
}

// EncodeGet encodes a point read command.
func EncodeGet(key []byte) []byte {
	out := make([]byte, 0, 1+len(key)+5)
	out = append(out, byte(OpKindGet))
	out = kv.AppendUvarint(out, uint64(len(key)))
	out = append(out, key...)
	return out
}

type decodedOp struct {
	kind  OpKind
	key   []byte // borrowed
	value []byte // borrowed (empty/nil for del/get)
}

// decodeUvarint64 decodes one LEB128 unsigned varint (matching kv/util.zig):
// Truncated on end of buffer, Overflow on an 11th byte or a 10th byte
// carrying bits past u64.
func decodeUvarint64(buf []byte) (uint64, int, error) {
	var x uint64
	var s uint
	for i, b := range buf {
		if i >= 10 {
			return 0, 0, ErrOverflow
		}
		if b < 0x80 {
			if i == 9 && b > 1 {
				return 0, 0, ErrOverflow
			}
			x |= uint64(b) << s
			return x, i + 1, nil
		}
		if i == 9 {
			return 0, 0, ErrOverflow
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, 0, ErrTruncated
}

// checkedSliceUint bounds-checks a u64 length against the remaining buffer
// without integer overflow.
func checkedSliceUint(data []byte, pos int, length uint64) ([]byte, error) {
	if pos < 0 || pos > len(data) || length > uint64(len(data)-pos) {
		return nil, ErrCorruption
	}
	n := int(length)
	return data[pos : pos+n], nil
}

// decodeOp decodes a state-machine op from cmd. Returned key/value slices
// borrow from cmd.
func decodeOp(cmd []byte) (decodedOp, error) {
	if len(cmd) < 1 {
		return decodedOp{}, ErrCorruption
	}
	kind := OpKind(cmd[0])
	if kind != OpKindGet && kind != OpKindSet && kind != OpKindDel {
		return decodedOp{}, ErrCorruption
	}
	pos := 1
	kl, n, err := decodeUvarint64(cmd[pos:])
	if err != nil {
		return decodedOp{}, err
	}
	pos += n
	key, err := checkedSliceUint(cmd, pos, kl)
	if err != nil {
		return decodedOp{}, err
	}
	pos += len(key)
	var value []byte
	if kind == OpKindSet {
		vl, n, err := decodeUvarint64(cmd[pos:])
		if err != nil {
			return decodedOp{}, err
		}
		pos += n
		value, err = checkedSliceUint(cmd, pos, vl)
		if err != nil {
			return decodedOp{}, err
		}
		pos += len(value)
		if pos != len(cmd) {
			return decodedOp{}, ErrCorruption
		}
	} else if pos != len(cmd) {
		return decodedOp{}, ErrCorruption
	}
	return decodedOp{kind: kind, key: key, value: value}, nil
}

// appliedKey returns the applied-index key under the raft prefix.
func appliedKey() []byte {
	return metaKey("applied")
}

// StateMachine is the state-machine boundary. Apply must be deterministic;
// on error the entry still counts as applied (toydb semantics) and the
// client gets an abort reply.
type StateMachine interface {
	// GetAppliedIndex returns the highest applied log index.
	GetAppliedIndex() Index
	// Apply applies one committed log entry and returns the client result.
	Apply(entry *Entry) ([]byte, error)
	// Read executes a read-only command against the applied state.
	Read(command []byte) ([]byte, error)
	// TakeSnapshot returns an opaque image of the applied state.
	TakeSnapshot() ([]byte, error)
	// InstallSnapshot replaces the applied state from an image.
	InstallSnapshot(data []byte) error
}

// FurnaceStateMachine applies replicated KV ops to a borrowed key-value
// store. The applied index is persisted under the raft prefix atomically
// with each apply batch, so replays after a crash are idempotent and safe.
type FurnaceStateMachine struct {
	store        kv.KvStore
	appliedIndex Index
}

// Store is an alias for FurnaceStateMachine.
type Store = FurnaceStateMachine

// OpenFurnaceStateMachine opens a state machine against an existing store,
// recovering the persisted applied index.
func OpenFurnaceStateMachine(store kv.KvStore) (*FurnaceStateMachine, error) {
	self := &FurnaceStateMachine{store: store}
	k := appliedKey()
	v, ok, err := storeGet(store, k)
	if err != nil {
		return nil, err
	}
	if ok {
		if len(v) != 8 {
			return nil, ErrCorruption
		}
		self.appliedIndex = Index(binary.LittleEndian.Uint64(v[0:8]))
	}
	return self, nil
}

// OpenStore is an alias for OpenFurnaceStateMachine.
func OpenStore(store kv.KvStore) (*Store, error) {
	return OpenFurnaceStateMachine(store)
}

// Close releases the state machine handle; it is a no-op in Go.
func (s *FurnaceStateMachine) Close() {}

// StateMachine returns the StateMachine interface backed by s.
func (s *FurnaceStateMachine) StateMachine() StateMachine {
	return s
}

// GetAppliedIndex returns the highest applied log index.
func (s *FurnaceStateMachine) GetAppliedIndex() Index {
	return s.appliedIndex
}

// Apply applies one committed entry (noop or set/del op) and persists the
// applied index atomically with the write.
func (s *FurnaceStateMachine) Apply(entry *Entry) ([]byte, error) {
	// Noop (leader-election marker): just advance.
	if entry.Command == nil {
		if err := s.setApplied(entry.Index); err != nil {
			return nil, err
		}
		return []byte{}, nil
	}
	op, err := decodeOp(entry.Command)
	if err != nil {
		return nil, err
	}
	// Raft's own reserved keys are never valid user data: a replicated
	// write targeting them would corrupt hard state, log or snapshots.
	if bytes.HasPrefix(op.key, []byte(Prefix)) {
		return nil, ErrCorruption
	}
	// Atomic with the op: crash replay re-applies idempotently.
	ak := appliedKey()
	var ab [8]byte
	binary.LittleEndian.PutUint64(ab[:], uint64(entry.Index))
	switch op.kind {
	case OpKindSet:
		err = s.store.Apply([]kv.Write{
			{Key: op.key, Value: op.value},
			{Key: ak, Value: ab[:]},
		})
	case OpKindDel:
		err = s.store.Apply([]kv.Write{
			{Key: op.key, Value: nil},
			{Key: ak, Value: ab[:]},
		})
	case OpKindGet:
		return nil, ErrCorruption // reads must never replicate
	default:
		return nil, ErrCorruption
	}
	if err != nil {
		return nil, err
	}
	s.appliedIndex = entry.Index
	out := make([]byte, 8)
	binary.LittleEndian.PutUint64(out, uint64(entry.Index))
	return out, nil
}

func (s *FurnaceStateMachine) setApplied(index Index) error {
	ak := appliedKey()
	var ab [8]byte
	binary.LittleEndian.PutUint64(ab[:], uint64(index))
	if err := s.store.Apply([]kv.Write{{Key: ak, Value: ab[:]}}); err != nil {
		return err
	}
	s.appliedIndex = index
	return nil
}

// Read executes a point-get read command against the applied state.
// Reserved raft keys are invisible to client reads (absent result).
func (s *FurnaceStateMachine) Read(command []byte) ([]byte, error) {
	op, err := decodeOp(command)
	if err != nil {
		return nil, err
	}
	if op.kind != OpKindGet {
		return nil, ErrCorruption
	}
	if bytes.HasPrefix(op.key, []byte(Prefix)) {
		return []byte{0}, nil
	}
	v, ok, err := storeGet(s.store, op.key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return []byte{0}, nil
	}
	out := make([]byte, 0, 1+len(v)+5)
	out = append(out, 1)
	out = kv.AppendUvarint(out, uint64(len(v)))
	out = append(out, v...)
	return out, nil
}

// TakeSnapshot returns an opaque snapshot image: applied u64LE + count u32LE
// + klen/key/vlen/value records. Only non-raft-prefixed user keys are
// included.
func (s *FurnaceStateMachine) TakeSnapshot() ([]byte, error) {
	kvs, err := s.store.Scan([]byte{})
	if err != nil {
		return nil, err
	}
	prefix := []byte(Prefix)
	var n uint32
	for i := range kvs {
		if !bytes.HasPrefix(kvs[i].Key, prefix) {
			n++
		}
	}
	out := make([]byte, 12, 12+len(kvs)*8)
	binary.LittleEndian.PutUint64(out[0:8], uint64(s.appliedIndex))
	binary.LittleEndian.PutUint32(out[8:12], n)
	for i := range kvs {
		if bytes.HasPrefix(kvs[i].Key, prefix) {
			continue
		}
		out = kv.AppendUvarint(out, uint64(len(kvs[i].Key)))
		out = append(out, kvs[i].Key...)
		out = kv.AppendUvarint(out, uint64(len(kvs[i].Value)))
		out = append(out, kvs[i].Value...)
	}
	return out, nil
}

// InstallSnapshot replaces the state from an image. The image is validated
// completely before storage is touched; then all current user keys are
// deleted and the image installed atomically with the applied index.
func (s *FurnaceStateMachine) InstallSnapshot(data []byte) error {
	if len(data) < 12 {
		return ErrCorruption
	}
	applied := Index(binary.LittleEndian.Uint64(data[0:8]))
	n := binary.LittleEndian.Uint32(data[8:12])
	// Validate the image BEFORE touching storage.
	pos := 12
	for i := uint32(0); i < n; i++ {
		kl, l, err := decodeUvarint64(data[pos:])
		if err != nil {
			return err
		}
		pos += l
		k, err := checkedSliceUint(data, pos, kl)
		if err != nil {
			return err
		}
		// A snapshot image must never inject raft's own control keys
		// (hard state, log, commit, voters, snapshots).
		if bytes.HasPrefix(k, []byte(Prefix)) {
			return ErrCorruption
		}
		pos += len(k)
		vl, l, err := decodeUvarint64(data[pos:])
		if err != nil {
			return err
		}
		pos += l
		v, err := checkedSliceUint(data, pos, vl)
		if err != nil {
			return err
		}
		pos += len(v)
	}
	if pos != len(data) {
		return ErrCorruption
	}
	// Delete all current user keys first, then install the image,
	// atomically with the applied index.
	cur, err := s.store.Scan([]byte{})
	if err != nil {
		return err
	}
	writes := make([]kv.Write, 0, len(cur)+int(n)+1)
	prefix := []byte(Prefix)
	for i := range cur {
		if !bytes.HasPrefix(cur[i].Key, prefix) {
			writes = append(writes, kv.Write{Key: cur[i].Key, Value: nil})
		}
	}
	pos = 12
	for i := uint32(0); i < n; i++ {
		kl, l, err := decodeUvarint64(data[pos:])
		if err != nil {
			return err
		}
		pos += l
		k, err := checkedSliceUint(data, pos, kl)
		if err != nil {
			return err
		}
		pos += len(k)
		vl, l, err := decodeUvarint64(data[pos:])
		if err != nil {
			return err
		}
		pos += l
		v, err := checkedSliceUint(data, pos, vl)
		if err != nil {
			return err
		}
		pos += len(v)
		writes = append(writes, kv.Write{Key: k, Value: v})
	}
	ak := appliedKey()
	var ab [8]byte
	binary.LittleEndian.PutUint64(ab[:], uint64(applied))
	writes = append(writes, kv.Write{Key: ak, Value: ab[:]})
	if err := s.store.Apply(writes); err != nil {
		return err
	}
	s.appliedIndex = applied
	return nil
}
