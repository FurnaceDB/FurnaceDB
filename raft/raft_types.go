package raft

// 对应 Zig: src/raft/raft_types.zig

import (
	"encoding/binary"
	"errors"
)

// NodeID is the address of a cluster member (1..=cluster_size).
type NodeID uint64

// LocalClient is the reserved pseudo-ID meaning "the local test client",
// used as reply_to for client requests injected directly into a node.
// Real nodes never have this ID.
const LocalClient NodeID = 0

// Term is a monotonic term number (0 = pre-vote).
type Term uint64

// Index is a 1-based log position (0 = "no entry / null index").
type Index uint64

// ReadSequence is a read-index sequence number for linearizable reads.
type ReadSequence uint64

// RequestID is a client request identifier assigned by the harness.
type RequestID uint64

// ConfOp is a membership-change operation: exactly one voter per entry
// (etcd-style single-step; overlapping changes are rejected at propose time
// because concurrent majorities can elect two leaders).
type ConfOp uint8

const (
	// ConfOpAdd adds one voter with a non-empty address.
	ConfOpAdd ConfOp = 1
	// ConfOpRemove removes one voter (address must be empty).
	ConfOpRemove ConfOp = 2
)

// MaxConfAddr is the maximum address bytes in a conf change (operator-provided
// "ip:port" text, opaque to consensus; the transport validates parseability).
// It caps log bloat from a malicious/buggy leader stuffing addresses.
const MaxConfAddr = 256

// ReservedCmdByte is the reserved first byte for client-submitted commands.
// The persisted Raft log uses this prefix for internal records (membership
// changes); a client command starting with it would be misread after a
// restart, so propose rejects such commands loudly at admission.
// It is never valid in user traffic (the KV codecs emit leading kinds 0/1/2).
const ReservedCmdByte byte = 0xFF

// ConfChange is one membership change.
//
// Serialized forms (wire has=2, persist magic row) share this layout:
// op u8 ++ node u64 LE ++ addrlen uvarint ++ addr. Validation is strict on
// both ends: add requires a non-empty address, remove requires an empty one,
// and node 0 is never valid.
type ConfChange struct {
	// Op is the membership operation (add or remove).
	Op ConfOp
	// Node is the member being added or removed (never 0).
	Node NodeID
	// Addr is the dial address; meaningful (non-empty) only for add.
	Addr []byte
}

// Clone returns a deep copy of the conf change.
func (c *ConfChange) Clone() ConfChange {
	return ConfChange{Op: c.Op, Node: c.Node, Addr: cloneBytes(c.Addr)}
}

// Encode returns the owned encoded bytes for wire/persist payloads.
func (c *ConfChange) Encode() ([]byte, error) {
	if c.Op != ConfOpAdd && c.Op != ConfOpRemove {
		return nil, ErrCorruption
	}
	if c.Node == 0 {
		return nil, ErrCorruption
	}
	if len(c.Addr) > MaxConfAddr {
		return nil, ErrCorruption
	}
	if c.Op == ConfOpAdd && len(c.Addr) == 0 {
		return nil, ErrCorruption
	}
	if c.Op == ConfOpRemove && len(c.Addr) != 0 {
		return nil, ErrCorruption
	}
	out := make([]byte, 0, 1+8+2+len(c.Addr))
	out = append(out, byte(c.Op))
	var nb [8]byte
	binary.LittleEndian.PutUint64(nb[:], uint64(c.Node))
	out = append(out, nb[:]...)
	out = appendUvarint32(out, uint64(len(c.Addr)))
	out = append(out, c.Addr...)
	return out, nil
}

// DecodeConfChange decodes and validates one ConfChange from buf.
func DecodeConfChange(buf []byte) (ConfChange, error) {
	if len(buf) < 10 {
		return ConfChange{}, ErrCorruption
	}
	op := ConfOp(buf[0])
	if op != ConfOpAdd && op != ConfOpRemove {
		return ConfChange{}, ErrCorruption
	}
	node := NodeID(binary.LittleEndian.Uint64(buf[1:9]))
	if node == 0 {
		return ConfChange{}, ErrCorruption
	}
	pos := 9
	var alen uint64
	var shift uint
	for {
		if pos >= len(buf) {
			return ConfChange{}, ErrCorruption
		}
		b := buf[pos]
		pos++
		alen |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		if shift == 28 {
			return ConfChange{}, ErrCorruption
		}
		shift += 7
	}
	if alen > MaxConfAddr {
		return ConfChange{}, ErrCorruption
	}
	if uint64(pos)+alen != uint64(len(buf)) {
		return ConfChange{}, ErrCorruption
	}
	if op == ConfOpAdd && alen == 0 {
		return ConfChange{}, ErrCorruption
	}
	if op == ConfOpRemove && alen != 0 {
		return ConfChange{}, ErrCorruption
	}
	addr := cloneBytes(buf[pos:])
	return ConfChange{Op: op, Node: node, Addr: addr}, nil
}

// Voter is one voting member plus its dial address (opaque to consensus).
type Voter struct {
	// ID is the member's node ID (never 0).
	ID NodeID
	// Addr is the member's dial address; empty in the in-process simulator.
	Addr []byte
}

// Clone returns a deep copy of the voter.
func (v *Voter) Clone() Voter {
	return Voter{ID: v.ID, Addr: cloneBytes(v.Addr)}
}

// Entry is one replicated log entry. Exactly one payload arm is set: noop
// (Command nil and Conf nil), op (non-nil Command), or membership change
// (Conf non-nil). Validate runs at append/decode boundaries so no invalid
// combination travels. Empty-but-present commands keep their legacy meaning:
// they flow to the state machine, which rejects them loudly.
type Entry struct {
	// Index is the entry's 1-based log position.
	Index Index
	// Term is the term in which the entry was appended.
	Term Term
	// Command is the client command payload; nil means noop (when Conf is
	// also nil). A non-nil empty slice is a present-but-empty command.
	Command []byte
	// Conf is the membership change payload, or nil.
	Conf *ConfChange
}

// Validate checks that the entry's payload arms are exclusive. Both arms set
// is a bug (noop/op/conf are exclusive); it runs at append/decode boundaries.
func (e *Entry) Validate() error {
	if e.Command != nil && e.Conf != nil {
		return ErrCorruption
	}
	return nil
}

// IsConf reports whether this is a membership-change entry.
func (e *Entry) IsConf() bool {
	return e.Conf != nil
}

// Clone returns a deep copy of the entry.
func (e *Entry) Clone() Entry {
	out := Entry{Index: e.Index, Term: e.Term}
	if e.Command != nil {
		out.Command = cloneBytes(e.Command)
	}
	if e.Conf != nil {
		cf := e.Conf.Clone()
		out.Conf = &cf
	}
	return out
}

// cloneBytes returns a deep copy preserving nil vs non-nil empty.
func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// cloneVoters returns a deep copy of voters.
func cloneVoters(vs []Voter) []Voter {
	out := make([]Voter, len(vs))
	for i := range vs {
		out[i] = Voter{ID: vs[i].ID, Addr: cloneBytes(vs[i].Addr)}
	}
	return out
}

// appendUvarint32 appends a bounded (max 5 byte, 35-bit) LEB128 uvarint,
// matching raft_persist/ConfChange's local encoder.
func appendUvarint32(dst []byte, v uint64) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v&0x7f)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

// Errors shared by the raft package's persisted/decoded formats.
var (
	// ErrCorruption reports malformed persisted or wire-independent data.
	ErrCorruption = errors.New("raft: corruption")
	// ErrTruncated reports a varint or record cut off at the buffer end.
	ErrTruncated = errors.New("raft: truncated")
	// ErrOverflow reports a varint carrying more bits than its target size.
	ErrOverflow = errors.New("raft: varint overflow")
)
