package raft

// 对应 Zig: src/raft/raft_persist.zig

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/summer-boythink/furnacedb/kv"
)

// Prefix is the reserved key prefix isolating Raft internals from user data.
// Layout under it:
//   - "hs":      term u64LE + voted flag u8 + voted_for u64LE
//   - "commit":  index u64LE + term u64LE
//   - "log/<20-digit index>": term u64LE + command bytes (empty = noop),
//     or term u64LE + 0xFF + conf payload
//   - "snap":    last_index u64LE + last_term u64LE + len u64LE + data
//     [+ voter section: count + {id, addr} + voters_index]
//   - "voters":  voters_index u64LE + voter section (current set)
const Prefix = "\x00__raft__/"

// ConfMagic is the first payload byte marking a membership-change log row.
// Valid op commands never start with it (KV codecs emit leading kinds 0/1/2,
// and raw client commands with this prefix are rejected at admission), so old
// rows decode byte-identically and only conf rows take this path.
const ConfMagic byte = 0xFF

// Snapshot is the snapshot metadata plus opaque state bytes and membership as
// of LastIndex. The voters ride along because a follower installing this
// snapshot may have compacted away the conf entries that produced them.
type Snapshot struct {
	// LastIndex is the snapshot's last included log index.
	LastIndex Index
	// LastTerm is the term of LastIndex.
	LastTerm Term
	// Data is the opaque state machine image.
	Data []byte
	// Voters is the sorted voter list that produced the image.
	Voters []Voter
	// VotersIndex is the log index that produced Voters (0 = initial).
	VotersIndex Index
}

// HardState is the durable hard state: current term plus this term's vote.
type HardState struct {
	// Term is the persisted current term.
	Term Term
	// VotedFor is the node voted for in Term, or nil if none.
	VotedFor *NodeID
}

// CommitState is a persisted commit point.
type CommitState struct {
	// Index is the persisted commit index.
	Index Index
	// Term is the persisted commit term.
	Term Term
}

// VotersState is the current voter set plus the log index that produced it.
type VotersState struct {
	// VotersIndex is the log index that produced Voters.
	VotersIndex Index
	// Voters is the current voter set (includes self when voter).
	Voters []Voter
}

// FreeVoters is a no-op retained for API symmetry with the Zig allocator
// helper; Go voters are garbage collected.
func FreeVoters(voters []Voter) {}

// storeGet reads key from store, mapping kv.ErrNotFound to absent.
func storeGet(store kv.KvStore, key []byte) ([]byte, bool, error) {
	v, err := store.Get(key)
	if err != nil {
		if errors.Is(err, kv.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return v, true, nil
}

// storePut writes one key/value pair as one atomic write batch.
func storePut(store kv.KvStore, key, value []byte) error {
	return store.Apply([]kv.Write{{Key: key, Value: value}})
}

// encodeUvarint32 appends the bounded LEB128 uvarint used by persisted
// records (max 5 bytes, mirroring decodeUvarintAt).
func encodeUvarint32(dst []byte, v uint64) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v&0x7f)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

// decodeUvarintAt decodes the bounded (max 5 byte / 35-bit) LEB128 uvarint
// used by persisted records, advancing *pos. Truncation or a continuation
// past the 5th byte is ErrCorruption.
func decodeUvarintAt(buf []byte, pos *int) (int, error) {
	var out uint64
	var shift uint
	for {
		if *pos >= len(buf) {
			return 0, ErrCorruption
		}
		b := buf[*pos]
		*pos = *pos + 1
		out |= uint64(b&0x7f) << shift
		if b < 0x80 {
			return int(out), nil
		}
		if shift == 28 {
			return 0, ErrCorruption
		}
		shift += 7
	}
}

// checkedSliceAt returns the next n bytes at *pos, advancing *pos, or
// ErrCorruption.
func checkedSliceAt(buf []byte, pos *int, n int) ([]byte, error) {
	if *pos < 0 || *pos > len(buf) || n < 0 || n > len(buf)-*pos {
		return nil, ErrCorruption
	}
	s := buf[*pos : *pos+n]
	*pos += n
	return s, nil
}

// metaKey builds Prefix+name.
func metaKey(name string) []byte {
	out := make([]byte, 0, len(Prefix)+len(name))
	out = append(out, Prefix...)
	out = append(out, name...)
	return out
}

// logKey builds Prefix+"log/"+zero-padded 20-digit index.
func logKey(index Index) []byte {
	return []byte(fmt.Sprintf("%slog/%020d", Prefix, uint64(index)))
}

// parseLogIndex parses a persisted log key, or reports false.
func parseLogIndex(key []byte) (Index, bool) {
	const tail = "log/"
	if !strings.HasPrefix(string(key), Prefix) {
		return 0, false
	}
	rest := key[len(Prefix):]
	if !strings.HasPrefix(string(rest), tail) {
		return 0, false
	}
	digits := rest[len(tail):]
	if len(digits) != 20 {
		return 0, false
	}
	v, err := strconv.ParseUint(string(digits), 10, 64)
	if err != nil {
		return 0, false
	}
	return Index(v), true
}

// SaveHardState persists term + vote (always synced, mirroring toydb's
// unconditional flush).
func SaveHardState(store kv.KvStore, term Term, votedFor *NodeID) error {
	k := metaKey("hs")
	var v [17]byte
	binary.LittleEndian.PutUint64(v[0:8], uint64(term))
	if votedFor != nil {
		v[8] = 1
		binary.LittleEndian.PutUint64(v[9:17], uint64(*votedFor))
	} else {
		v[8] = 0
		binary.LittleEndian.PutUint64(v[9:17], 0)
	}
	return storePut(store, k, v[:])
}

// LoadHardState loads hard state; absent keys read as a fresh {0, nil}.
func LoadHardState(store kv.KvStore) (HardState, error) {
	k := metaKey("hs")
	v, ok, err := storeGet(store, k)
	if err != nil {
		return HardState{}, err
	}
	if !ok {
		return HardState{}, nil
	}
	if len(v) != 17 {
		return HardState{}, ErrCorruption
	}
	voted := v[8] == 1
	var votedFor *NodeID
	if voted {
		id := NodeID(binary.LittleEndian.Uint64(v[9:17]))
		votedFor = &id
	}
	return HardState{
		Term:     Term(binary.LittleEndian.Uint64(v[0:8])),
		VotedFor: votedFor,
	}, nil
}

// encodeLogValue encodes one log value: term ++ payload, where payload is
// empty (noop), raw command bytes (op, legacy layout), or magic ++ conf
// payload.
func encodeLogValue(entry *Entry) ([]byte, error) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(entry.Term))
	out := make([]byte, 0, 8+len(entry.Command))
	out = append(out, buf[:]...)
	if entry.Conf != nil {
		if entry.Command != nil {
			return nil, ErrCorruption
		}
		out = append(out, ConfMagic)
		payload, err := entry.Conf.Encode()
		if err != nil {
			return nil, err
		}
		out = append(out, payload...)
	} else if entry.Command != nil {
		out = append(out, entry.Command...)
	}
	return out, nil
}

// decodeLogValue decodes one log value into an owned entry (index supplied
// by the key).
func decodeLogValue(index Index, raw []byte) (Entry, error) {
	if len(raw) < 8 {
		return Entry{}, ErrCorruption
	}
	term := Term(binary.LittleEndian.Uint64(raw[0:8]))
	if len(raw) == 8 {
		return Entry{Index: index, Term: term}, nil
	}
	if raw[8] == ConfMagic {
		cf, err := DecodeConfChange(raw[9:])
		if err != nil {
			return Entry{}, err
		}
		return Entry{Index: index, Term: term, Conf: &cf}, nil
	}
	return Entry{
		Index:   index,
		Term:    term,
		Command: cloneBytes(raw[8:]),
	}, nil
}

// WriteLogEntry persists one log entry (term + command; empty command =
// noop).
func WriteLogEntry(store kv.KvStore, entry *Entry) error {
	k := logKey(entry.Index)
	buf, err := encodeLogValue(entry)
	if err != nil {
		return err
	}
	return storePut(store, k, buf)
}

// WriteLogEntries atomically persists a contiguous entry range.
func WriteLogEntries(store kv.KvStore, entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	writes := make([]kv.Write, 0, len(entries))
	for i := range entries {
		k := logKey(entries[i].Index)
		buf, err := encodeLogValue(&entries[i])
		if err != nil {
			return err
		}
		writes = append(writes, kv.Write{Key: k, Value: buf})
	}
	return store.Apply(writes)
}

// DeleteLogRange deletes persisted log entries in [fromIncl, toIncl]. It is
// a no-op when empty; unparseable keys under the log prefix fail closed with
// ErrCorruption rather than being silently skipped.
func DeleteLogRange(store kv.KvStore, fromIncl Index, toIncl Index) error {
	if toIncl < fromIncl {
		return nil
	}
	logPrefix := metaKey("log/")
	kvs, err := store.Scan(logPrefix)
	if err != nil {
		return err
	}
	writes := make([]kv.Write, 0)
	for i := range kvs {
		idx, ok := parseLogIndex(kvs[i].Key)
		if !ok {
			return ErrCorruption
		}
		if idx >= fromIncl && idx <= toIncl {
			writes = append(writes, kv.Write{Key: kvs[i].Key, Value: nil})
		}
	}
	if len(writes) > 0 {
		return store.Apply(writes)
	}
	return nil
}

// LoadLogEntries loads persisted entries with index >= from, in ascending
// order (Scan already returns ascending order).
func LoadLogEntries(store kv.KvStore, from Index) ([]Entry, error) {
	logPrefix := metaKey("log/")
	kvs, err := store.Scan(logPrefix)
	if err != nil {
		return nil, err
	}
	out := make([]Entry, 0, len(kvs))
	for i := range kvs {
		idx, ok := parseLogIndex(kvs[i].Key)
		if !ok {
			return nil, ErrCorruption
		}
		if idx < from {
			continue
		}
		e, err := decodeLogValue(idx, kvs[i].Value)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// LoadLastIndex returns the highest persisted log index (0 when the log is
// empty). It linearly scans the log prefix.
func LoadLastIndex(store kv.KvStore) (Index, error) {
	logPrefix := metaKey("log/")
	kvs, err := store.Scan(logPrefix)
	if err != nil {
		return 0, err
	}
	if len(kvs) == 0 {
		return 0, nil
	}
	idx, ok := parseLogIndex(kvs[len(kvs)-1].Key)
	if !ok {
		return 0, ErrCorruption
	}
	return idx, nil
}

// SaveCommit persists the commit index + term (best-effort durable;
// recoverable via quorum).
func SaveCommit(store kv.KvStore, index Index, term Term) error {
	k := metaKey("commit")
	var v [16]byte
	binary.LittleEndian.PutUint64(v[0:8], uint64(index))
	binary.LittleEndian.PutUint64(v[8:16], uint64(term))
	return storePut(store, k, v[:])
}

// LoadCommit loads the commit point; absent reads as zero.
func LoadCommit(store kv.KvStore) (CommitState, error) {
	k := metaKey("commit")
	v, ok, err := storeGet(store, k)
	if err != nil {
		return CommitState{}, err
	}
	if !ok {
		return CommitState{}, nil
	}
	if len(v) != 16 {
		return CommitState{}, ErrCorruption
	}
	return CommitState{
		Index: Index(binary.LittleEndian.Uint64(v[0:8])),
		Term:  Term(binary.LittleEndian.Uint64(v[8:16])),
	}, nil
}

// EncodeVoters encodes an owned voter list: count uvarint ++ per voter
// {id u64 LE, addrlen uvarint, addr}. Shared by the voters key and snapshot
// images.
func EncodeVoters(voters []Voter) ([]byte, error) {
	out := make([]byte, 0, 1+len(voters)*10)
	out = encodeUvarint32(out, uint64(len(voters)))
	for i := range voters {
		v := &voters[i]
		if v.ID == 0 {
			return nil, ErrCorruption
		}
		if len(v.Addr) > MaxConfAddr {
			return nil, ErrCorruption
		}
		var ib [8]byte
		binary.LittleEndian.PutUint64(ib[:], uint64(v.ID))
		out = append(out, ib[:]...)
		out = encodeUvarint32(out, uint64(len(v.Addr)))
		out = append(out, v.Addr...)
	}
	return out, nil
}

// DecodeVoters decodes a voter list from buf at *pos with full validation.
// maxVoters bounds allocation (membership sanity, not a protocol limit on
// honest peers).
func DecodeVoters(buf []byte, pos *int, maxVoters int) ([]Voter, error) {
	if pos == nil || *pos < 0 || *pos > len(buf) {
		return nil, ErrCorruption
	}
	n, err := decodeUvarintAt(buf, pos)
	if err != nil {
		return nil, err
	}
	if n > maxVoters {
		return nil, ErrCorruption
	}
	out := make([]Voter, 0, n)
	for i := 0; i < n; i++ {
		if len(buf)-*pos < 8 {
			return nil, ErrCorruption
		}
		id := NodeID(binary.LittleEndian.Uint64(buf[*pos : *pos+8]))
		*pos += 8
		if id == 0 {
			return nil, ErrCorruption
		}
		al, err := decodeUvarintAt(buf, pos)
		if err != nil {
			return nil, err
		}
		if al > MaxConfAddr {
			return nil, ErrCorruption
		}
		ab, err := checkedSliceAt(buf, pos, al)
		if err != nil {
			return nil, err
		}
		out = append(out, Voter{ID: id, Addr: cloneBytes(ab)})
	}
	return out, nil
}

// SaveVoters persists the voter set and the index that produced it
// (overwrites, atomic single-key write).
func SaveVoters(store kv.KvStore, votersIndex Index, voters []Voter) error {
	k := metaKey("voters")
	var hb [8]byte
	binary.LittleEndian.PutUint64(hb[:], uint64(votersIndex))
	enc, err := EncodeVoters(voters)
	if err != nil {
		return err
	}
	buf := make([]byte, 0, 8+len(enc))
	buf = append(buf, hb[:]...)
	buf = append(buf, enc...)
	return storePut(store, k, buf)
}

// LoadVoters loads the persisted voter set, or nil when never persisted.
func LoadVoters(store kv.KvStore) (*VotersState, error) {
	k := metaKey("voters")
	v, ok, err := storeGet(store, k)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	if len(v) < 8 {
		return nil, ErrCorruption
	}
	votersIndex := Index(binary.LittleEndian.Uint64(v[0:8]))
	pos := 8
	voters, err := DecodeVoters(v, &pos, 4096)
	if err != nil {
		return nil, err
	}
	if pos != len(v) {
		return nil, ErrCorruption
	}
	return &VotersState{VotersIndex: votersIndex, Voters: voters}, nil
}

// SaveSnapshot persists a snapshot (overwrites any previous one).
func SaveSnapshot(store kv.KvStore, snap *Snapshot) error {
	k := metaKey("snap")
	var hb [24]byte
	binary.LittleEndian.PutUint64(hb[0:8], uint64(snap.LastIndex))
	binary.LittleEndian.PutUint64(hb[8:16], uint64(snap.LastTerm))
	binary.LittleEndian.PutUint64(hb[16:24], uint64(len(snap.Data)))
	buf := make([]byte, 0, 24+len(snap.Data)+1+len(snap.Voters)*10+8)
	buf = append(buf, hb[:]...)
	buf = append(buf, snap.Data...)
	// Voter section rides last (absent in pre-membership images, which
	// decode with empty voters).
	venc, err := EncodeVoters(snap.Voters)
	if err != nil {
		return err
	}
	buf = append(buf, venc...)
	var vb [8]byte
	binary.LittleEndian.PutUint64(vb[:], uint64(snap.VotersIndex))
	buf = append(buf, vb[:]...)
	return storePut(store, k, buf)
}

// LoadSnapshot loads the snapshot, or nil when none was taken.
func LoadSnapshot(store kv.KvStore) (*Snapshot, error) {
	k := metaKey("snap")
	v, ok, err := storeGet(store, k)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	if len(v) < 24 {
		return nil, ErrCorruption
	}
	dataLen := binary.LittleEndian.Uint64(v[16:24])
	if dataLen > uint64(len(v)-24) {
		return nil, ErrCorruption
	}
	pos := 24 + int(dataLen)
	var voters []Voter
	var votersIndex Index
	if pos < len(v) {
		voters, err = DecodeVoters(v, &pos, 4096)
		if err != nil {
			return nil, err
		}
		if len(v)-pos < 8 {
			return nil, ErrCorruption
		}
		votersIndex = Index(binary.LittleEndian.Uint64(v[pos : pos+8]))
		pos += 8
	}
	if pos != len(v) {
		return nil, ErrCorruption
	}
	return &Snapshot{
		LastIndex:   Index(binary.LittleEndian.Uint64(v[0:8])),
		LastTerm:    Term(binary.LittleEndian.Uint64(v[8:16])),
		Data:        cloneBytes(v[24 : 24+int(dataLen)]),
		Voters:      voters,
		VotersIndex: votersIndex,
	}, nil
}
