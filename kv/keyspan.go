// keyspan.go 对应 Zig: src/kv/keyspan.zig
package kv

// RangeDel 是 [Start, End) 区间在 Seq 生效的范围墓碑。
type RangeDel struct {
	Start []byte
	End   []byte
	Seq   SequenceNum
}

// Covers 判断该墓碑是否在 snapshot 下遮蔽 user_key。
func (r *RangeDel) Covers(userKey []byte, snapshot SequenceNum) bool {
	if r.Seq > snapshot {
		return false
	}
	if CompareUser(userKey, r.Start) < 0 {
		return false
	}
	if CompareUser(userKey, r.End) >= 0 {
		return false
	}
	return true
}

// RangeKeyKind 是 range-key 记录类型。
type RangeKeyKind uint8

const (
	RangeKeyKindSet   RangeKeyKind = 1
	RangeKeyKindUnset RangeKeyKind = 2
	RangeKeyKindDel   RangeKeyKind = 3
)

// RangeKey 是 [Start, End) 在 Seq 的 range-key 记录。
type RangeKey struct {
	Start  []byte
	End    []byte
	Suffix []byte
	Value  []byte
	Seq    SequenceNum
	Kind   RangeKeyKind
}

// Covers 判断该记录是否在 snapshot 下覆盖 key。
func (r *RangeKey) Covers(key []byte, snapshot SequenceNum) bool {
	if r.Seq > snapshot {
		return false
	}
	if CompareUser(key, r.Start) < 0 {
		return false
	}
	if CompareUser(key, r.End) >= 0 {
		return false
	}
	return true
}

// RangeDelStore 是有序 range-del 存储，支持按 snapshot 覆盖查询。
type RangeDelStore struct {
	Spans []RangeDel
}

// Add 追加墓碑（空区间忽略）。
func (s *RangeDelStore) Add(start, end []byte, seq SequenceNum) error {
	if CompareUser(start, end) >= 0 {
		return nil
	}
	s.Spans = append(s.Spans, RangeDel{
		Start: append([]byte(nil), start...),
		End:   append([]byte(nil), end...),
		Seq:   seq,
	})
	return nil
}

// Covers 判断是否有任一墓碑在 snapshot 下遮蔽 key。
func (s *RangeDelStore) Covers(key []byte, snapshot SequenceNum) bool {
	for i := range s.Spans {
		if s.Spans[i].Covers(key, snapshot) {
			return true
		}
	}
	return false
}

// Count 返回存储的墓碑数量。
func (s *RangeDelStore) Count() int { return len(s.Spans) }

// RangeKeyStore 是有序 range-key 记录存储。
type RangeKeyStore struct {
	Spans []RangeKey
}

// RangeKeySet 记录一个 range-key SET。
func (s *RangeKeyStore) RangeKeySet(start, end, suffix, value []byte, seq SequenceNum) error {
	if CompareUser(start, end) >= 0 {
		return ErrEmptyRange
	}
	s.Spans = append(s.Spans, RangeKey{
		Start:  append([]byte(nil), start...),
		End:    append([]byte(nil), end...),
		Suffix: append([]byte(nil), suffix...),
		Value:  append([]byte(nil), value...),
		Seq:    seq,
		Kind:   RangeKeyKindSet,
	})
	return nil
}

// RangeKeyUnset 记录一个针对 suffix 的 range-key UNSET。
func (s *RangeKeyStore) RangeKeyUnset(start, end, suffix []byte, seq SequenceNum) error {
	if CompareUser(start, end) >= 0 {
		return ErrEmptyRange
	}
	s.Spans = append(s.Spans, RangeKey{
		Start:  append([]byte(nil), start...),
		End:    append([]byte(nil), end...),
		Suffix: append([]byte(nil), suffix...),
		Value:  []byte{},
		Seq:    seq,
		Kind:   RangeKeyKindUnset,
	})
	return nil
}

// RangeKeyDelete 记录一个整区间 range-key DELETE。
func (s *RangeKeyStore) RangeKeyDelete(start, end []byte, seq SequenceNum) error {
	if CompareUser(start, end) >= 0 {
		return ErrEmptyRange
	}
	s.Spans = append(s.Spans, RangeKey{
		Start:  append([]byte(nil), start...),
		End:    append([]byte(nil), end...),
		Suffix: []byte{},
		Value:  []byte{},
		Seq:    seq,
		Kind:   RangeKeyKindDel,
	})
	return nil
}

// Lookup 返回覆盖 key 且在 snapshot 可见的最新 RangeKey SET。
func (s *RangeKeyStore) Lookup(key []byte, snapshot SequenceNum) *RangeKey {
	var best *RangeKey
	for i := range s.Spans {
		r := &s.Spans[i]
		if r.Kind != RangeKeyKindSet {
			continue
		}
		if !r.Covers(key, snapshot) {
			continue
		}
		if best == nil || r.Seq > best.Seq {
			best = r
		}
	}
	return best
}
