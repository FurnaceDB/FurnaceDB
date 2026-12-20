package replication

// hints.go 对应 Zig: src/replication/hints.zig

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/summer-boythink/furnacedb/kv"
)

// HintPrefix is the reserved hint prefix: control-space keys are never user
// data, never migrated and never user-visible.
const HintPrefix = "\x00__ring__/hint/"

// DefaultMaxHintsPerDest is the default per-destination stash bound.
const DefaultMaxHintsPerDest = 1024

const encodedHintOverhead = 8 + 1 // epoch u64LE + tombstone u8

// Sentinel errors for hinted handoff.
var (
	// ErrBadNode reports node id 0.
	ErrBadNode = errors.New("replication: bad node")
	// ErrBadEpoch reports epoch 0.
	ErrBadEpoch = errors.New("replication: bad epoch")
	// ErrReservedKey reports a control-space key passed where user data is required.
	ErrReservedKey = errors.New("replication: reserved key")
	// ErrHintsFull reports a destination stash at its configured bound.
	ErrHintsFull = errors.New("replication: hints full")
)

func hintKey(dest NodeID, key []byte) []byte {
	out := hintDestPrefix(dest)
	out = append(out, key...)
	return out
}

func hintDestPrefix(dest NodeID) []byte {
	out := make([]byte, 0, len(HintPrefix)+8)
	out = append(out, HintPrefix...)
	var db [8]byte
	binary.LittleEndian.PutUint64(db[:], uint64(dest))
	out = append(out, db[:]...)
	return out
}

func encodeHint(epoch uint64, value []byte) []byte {
	bodyLen := 0
	tomb := byte(1)
	if value != nil {
		bodyLen = len(value)
		tomb = 0
	}
	out := make([]byte, encodedHintOverhead+bodyLen)
	binary.LittleEndian.PutUint64(out[0:8], epoch)
	out[8] = tomb
	if value != nil {
		copy(out[encodedHintOverhead:], value)
	}
	return out
}

func decodeHint(buf []byte) (epoch uint64, tombstone bool, value []byte, err error) {
	if len(buf) < encodedHintOverhead {
		return 0, false, nil, ErrCorruption
	}
	epoch = binary.LittleEndian.Uint64(buf[0:8])
	if epoch == 0 {
		return 0, false, nil, ErrCorruption
	}
	tomb := buf[8]
	if tomb != 0 && tomb != 1 {
		return 0, false, nil, ErrCorruption
	}
	if tomb == 1 && len(buf) != encodedHintOverhead {
		return 0, false, nil, ErrCorruption
	}
	return epoch, tomb == 1, buf[encodedHintOverhead:], nil
}

// StashHint stashes one hint for dest: the value written to a fallback
// replica while dest was down (a nil value records a delete). It overwrites
// any earlier hint for the same key. Reserved keys, zero dest/epoch, and
// full stashes fail loudly.
func StashHint(stash kv.KvStore, key, value []byte, dest NodeID, epoch uint64, maxPerDest int) error {
	if dest == 0 {
		return ErrBadNode
	}
	if epoch == 0 {
		return ErrBadEpoch
	}
	if len(key) > 0 && key[0] == 0 {
		return ErrReservedKey
	}
	if maxPerDest <= 0 {
		return ErrBadLimit
	}
	prefix := hintDestPrefix(dest)
	existing, err := stash.Scan(prefix)
	if err != nil {
		return err
	}
	already := false
	for _, e := range existing {
		if len(e.Key) == len(prefix)+len(key) &&
			bytes.Equal(e.Key[len(prefix):], key) {
			already = true
			break
		}
	}
	if !already && len(existing) >= maxPerDest {
		return ErrHintsFull
	}
	hk := hintKey(dest, key)
	hv := encodeHint(epoch, value)
	return kv.StorePut(stash, hk, hv)
}

// HintCount returns the number of stashed hints for dest.
func HintCount(stash kv.KvStore, dest NodeID) (int, error) {
	if dest == 0 {
		return 0, ErrBadNode
	}
	prefix := hintDestPrefix(dest)
	existing, err := stash.Scan(prefix)
	if err != nil {
		return 0, err
	}
	return len(existing), nil
}

// HandbackStats counts applied and stale hints during one handback.
type HandbackStats struct {
	Applied int
	Stale   int
}

// HandbackHints replays up to limit hints for a recovered dest onto
// destStore, then deletes exactly the applied ones. Only hints matching
// expectedEpoch apply; others remain stashed and count as stale.
func HandbackHints(destStore, stash kv.KvStore, dest NodeID, expectedEpoch uint64, limit int) (HandbackStats, error) {
	if dest == 0 {
		return HandbackStats{}, ErrBadNode
	}
	if expectedEpoch == 0 {
		return HandbackStats{}, ErrBadEpoch
	}
	if limit <= 0 {
		return HandbackStats{}, ErrBadLimit
	}
	prefix := hintDestPrefix(dest)
	all, err := stash.Scan(prefix)
	if err != nil {
		return HandbackStats{}, err
	}
	var stats HandbackStats
	appliedKeys := make([][]byte, 0)
	n := limit
	if n > len(all) {
		n = len(all)
	}
	for i := 0; i < n; i++ {
		e := &all[i]
		userKey := e.Key[len(prefix):]
		epoch, tombstone, value, err := decodeHint(e.Value)
		if err != nil {
			return HandbackStats{}, err
		}
		if epoch != expectedEpoch {
			stats.Stale++
			continue
		}
		if tombstone {
			if err := kv.StoreDel(destStore, userKey); err != nil {
				return HandbackStats{}, err
			}
		} else {
			if err := kv.StorePut(destStore, userKey, value); err != nil {
				return HandbackStats{}, err
			}
		}
		appliedKeys = append(appliedKeys, clonePresent(e.Key))
		stats.Applied++
	}
	writes := make([]kv.Write, len(appliedKeys))
	for i, k := range appliedKeys {
		writes[i] = kv.Write{Key: k, Value: nil}
	}
	if err := stash.Apply(writes); err != nil {
		return HandbackStats{}, err
	}
	return stats, nil
}

// DiscardHints is the explicit operator escape hatch: it drops every hint
// for dest and returns how many were dropped.
func DiscardHints(stash kv.KvStore, dest NodeID) (int, error) {
	if dest == 0 {
		return 0, ErrBadNode
	}
	prefix := hintDestPrefix(dest)
	all, err := stash.Scan(prefix)
	if err != nil {
		return 0, err
	}
	writes := make([]kv.Write, len(all))
	for i, e := range all {
		writes[i] = kv.Write{Key: e.Key, Value: nil}
	}
	if err := stash.Apply(writes); err != nil {
		return 0, err
	}
	return len(all), nil
}
