package raft

// 对应 Zig: src/raft/raft_log.zig

import "bytes"

// RaftLog is the in-memory replicated Raft log with snapshot base.
//
// Entries are 1-based and contiguous from BaseIndex+1; the base fields track
// the compacted snapshot prefix. Invariants (mirroring toydb): contiguous,
// non-decreasing terms, terms never exceed the current term, and committed
// entries are never truncated or replaced. Persistence lives in
// raft_persist.go; this type only owns the in-memory image.
type RaftLog struct {
	// Entries holds contiguous entries starting at BaseIndex+1
	// (Entries[0].Index == BaseIndex+1 when non-empty).
	Entries []Entry
	// BaseIndex is the last compacted index (0 = none).
	BaseIndex Index
	// BaseTerm is the term of BaseIndex (0 = none).
	BaseTerm Term
	// CommitIndex is the highest committed index.
	CommitIndex Index
}

// NewRaftLog returns an empty log. The zero value of RaftLog is also valid
// and identical to NewRaftLog.
func NewRaftLog() *RaftLog {
	return &RaftLog{}
}

// LastIndex returns the index of the last entry, or BaseIndex when empty.
func (l *RaftLog) LastIndex() Index {
	if len(l.Entries) == 0 {
		return l.BaseIndex
	}
	return l.Entries[len(l.Entries)-1].Index
}

// LastTerm returns the term of the last entry, or BaseTerm when empty.
func (l *RaftLog) LastTerm() Term {
	if len(l.Entries) == 0 {
		return l.BaseTerm
	}
	return l.Entries[len(l.Entries)-1].Term
}

// Has reports whether index/term match a stored entry (index 0 always
// matches).
func (l *RaftLog) Has(index Index, term Term) bool {
	if index == 0 {
		return true
	}
	if index == l.BaseIndex {
		return term == l.BaseTerm
	}
	e := l.Get(index)
	if e == nil {
		return false
	}
	return e.Term == term
}

// Get returns the entry at index, or nil (including the compacted-away
// prefix). The returned pointer borrows from the log.
func (l *RaftLog) Get(index Index) *Entry {
	if index <= l.BaseIndex {
		return nil
	}
	pos := index - l.BaseIndex - 1
	if pos >= Index(len(l.Entries)) {
		return nil
	}
	return &l.Entries[pos]
}

// Append appends one entry at the current term and returns its index.
// A nil command appends the leader-election noop; a non-nil command is
// deep-copied into the log.
func (l *RaftLog) Append(term Term, command []byte) Index {
	if term == 0 {
		panic("raft: log append with zero term")
	}
	idx := l.LastIndex() + 1
	l.Entries = append(l.Entries, Entry{
		Index:   idx,
		Term:    term,
		Command: cloneBytes(command),
	})
	return idx
}

// AppendConf appends a membership-change entry, taking ownership of conf.
// The entry is validated on encode; callers validate shape up front (see
// Node.ProposeConfChange).
func (l *RaftLog) AppendConf(term Term, conf ConfChange) Index {
	if term == 0 {
		panic("raft: log appendConf with zero term")
	}
	idx := l.LastIndex() + 1
	c := conf
	l.Entries = append(l.Entries, Entry{
		Index: idx,
		Term:  term,
		Conf:  &c,
	})
	return idx
}

// Commit advances the commit index (never regresses; the entry must exist).
func (l *RaftLog) Commit(index Index) {
	if index == 0 {
		panic("raft: log commit with zero index")
	}
	if l.Get(index) == nil && index != l.BaseIndex {
		panic("raft: log commit of missing entry")
	}
	if index > l.CommitIndex {
		l.CommitIndex = index
	}
}

// spliceChange describes the exact suffix mutation performed by splice so
// persistence can rewrite overwritten entries as well as appended ones.
type spliceChange struct {
	changed bool
	cutAt   Index
	oldLast Index
	newLast Index
}

// Splice merges leader entries starting at firstIndex: it skips the identical
// prefix, then overwrites and truncates the tail. It enforces the toydb rules:
// firstIndex touches the log, no term regression vs base, and committed
// entries are never replaced.
func (l *RaftLog) Splice(firstIndex Index, newEntries []Entry) {
	_ = l.splice(firstIndex, newEntries)
}

func (l *RaftLog) splice(firstIndex Index, newEntries []Entry) spliceChange {
	if len(newEntries) == 0 {
		return spliceChange{}
	}
	if firstIndex < 1 {
		panic("raft: splice firstIndex < 1")
	}
	if firstIndex <= l.BaseIndex {
		panic("raft: splice into compacted prefix")
	}
	if firstIndex > l.LastIndex()+1 {
		panic("raft: splice firstIndex beyond log end")
	}
	// Skip entries identical to what we already store.
	start := 0
	for start < len(newEntries) {
		idx := firstIndex + Index(start)
		existing := l.Get(idx)
		if existing == nil {
			break
		}
		if existing.Term != newEntries[start].Term {
			break
		}
		if idx <= l.CommitIndex {
			// Committed entries must be identical, never replaced.
			a := existing.Command
			if a == nil {
				a = []byte{}
			}
			b := newEntries[start].Command
			if b == nil {
				b = []byte{}
			}
			if !bytes.Equal(a, b) {
				panic("raft: splice would rewrite committed command")
			}
			if (existing.Conf == nil) != (newEntries[start].Conf == nil) {
				panic("raft: splice would rewrite committed conf presence")
			}
		}
		start++
	}
	if start == len(newEntries) {
		return spliceChange{} // fully redundant
	}
	cutAt := firstIndex + Index(start)
	if cutAt <= l.CommitIndex {
		panic("raft: splice would cut committed prefix")
	}
	oldLast := l.LastIndex()
	// Truncate tail from cutAt onward.
	for l.LastIndex() >= cutAt {
		l.Entries = l.Entries[:len(l.Entries)-1]
	}
	// Append the divergent suffix (deep-copied; caller retains ownership).
	for i := start; i < len(newEntries); i++ {
		l.Entries = append(l.Entries, newEntries[i].Clone())
	}
	return spliceChange{
		changed: true,
		cutAt:   cutAt,
		oldLast: oldLast,
		newLast: l.LastIndex(),
	}
}

// Compact drops entries through lastIndex (inclusive) after a snapshot.
// The snapshot's own index/term become the new base.
func (l *RaftLog) Compact(lastIndex Index, lastTerm Term) {
	if lastIndex < l.BaseIndex {
		panic("raft: compact below base")
	}
	if lastIndex > l.LastIndex() {
		panic("raft: compact beyond log end")
	}
	n := 0
	for n < len(l.Entries) && l.Entries[n].Index <= lastIndex {
		n++
	}
	copy(l.Entries, l.Entries[n:])
	for i := len(l.Entries) - n; i < len(l.Entries); i++ {
		l.Entries[i] = Entry{}
	}
	l.Entries = l.Entries[:len(l.Entries)-n]
	l.BaseIndex = lastIndex
	l.BaseTerm = lastTerm
	if l.CommitIndex < lastIndex {
		l.CommitIndex = lastIndex
	}
}
