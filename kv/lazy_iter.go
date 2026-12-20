// lazy_iter.go 对应 Zig: src/kv/lazy_iter.zig（PR #1 的懒合并迭代器）
package kv

import (
	"bytes"
)

// ResolveFunc 解析一条值（仅当它是 blob handle 时由 DB 提供解析）；
// 返回拥有所有权的字节切片。
type ResolveFunc func(userKey, rawValue []byte) ([]byte, error)

// LazyIterOptions 是懒迭代器构造参数。
type LazyIterOptions struct {
	Snapshot    SequenceNum
	Merger      *Merger
	Lower       []byte
	Upper       []byte
	Prefix      []byte
	TableFilter func([]byte) bool
}

func cloneBytesPresent(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// presentBytes 区分“存在但为空”与“不存在(nil)”：nil 转成非 nil 空切片。
func presentBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

func prefixSuccessor(pfx []byte) []byte {
	for i := len(pfx) - 1; i >= 0; i-- {
		if pfx[i] != 0xff {
			out := make([]byte, i+1)
			copy(out, pfx[:i])
			out[i] = pfx[i] + 1
			return out
		}
	}
	return nil
}

// LazyIterator 是懒合并 DB 迭代器：memtable 快照为 owned 源，SST 用
// file-backed BlockIterator 逐块读取；只解析当前 user-key 组。
type LazyIterator struct {
	merge       *MergeIter
	resolver    ResolveFunc
	merger      *Merger
	tableFilter func([]byte) bool
	snapshot    SequenceNum

	lower    []byte
	upper    []byte
	prefix   []byte
	prefixHi []byte

	boundBuf []byte
	revBound []byte

	curKey   []byte
	curValue []byte
	valid    bool
	err      error
}

// NewLazyIterator 创建空懒迭代器（源由 AddOwnedEntries/AddTableReader 添加）。
func NewLazyIterator(opts LazyIterOptions, resolver ResolveFunc) *LazyIterator {
	l := &LazyIterator{
		merge:       newMergeIter(),
		resolver:    resolver,
		merger:      opts.Merger,
		tableFilter: opts.TableFilter,
		snapshot:    opts.Snapshot,
	}
	if l.merger == nil {
		l.merger = DefaultMerger
	}
	if opts.Lower != nil {
		l.lower = cloneBytesPresent(opts.Lower)
	}
	if opts.Upper != nil {
		l.upper = cloneBytesPresent(opts.Upper)
	}
	if len(opts.Prefix) > 0 {
		l.prefix = cloneBytesPresent(opts.Prefix)
		l.prefixHi = prefixSuccessor(opts.Prefix)
	}
	return l
}

// Close 关闭所有表 reader（Go GC 回收其余内存）。
func (l *LazyIterator) Close() {
	if l.merge != nil {
		l.merge.Close()
		l.merge = nil
	}
}

// AddOwnedEntries 追加一个已排序 owned 源。
func (l *LazyIterator) AddOwnedEntries(entries []OwnedEntry) {
	l.merge.AddOwnedEntries(entries)
}

// AddTableReader 追加一个 SST reader 源（迭代器接管并在 Close 时关闭）。
func (l *LazyIterator) AddTableReader(r *TableReader) {
	l.merge.AddTableReader(r)
}

func (l *LazyIterator) freeCurrent() {
	l.curKey = nil
	l.curValue = nil
	l.valid = false
}

func (l *LazyIterator) fail(err error) {
	l.freeCurrent()
	if l.err == nil {
		l.err = err
	}
}

// Err 返回延迟报告的错误（I/O、坏块、坏 blob 等）。
func (l *LazyIterator) Err() error    { return l.err }
func (l *LazyIterator) Valid() bool   { return l.valid }
func (l *LazyIterator) Key() []byte   { return l.curKey }
func (l *LazyIterator) Value() []byte { return l.curValue }

func (l *LazyIterator) effectiveLower() []byte {
	res := l.lower
	if l.prefix != nil {
		if res == nil || CompareUser(l.prefix, res) > 0 {
			res = l.prefix
		}
	}
	return res
}

func (l *LazyIterator) effectiveUpper() []byte {
	res := l.upper
	if l.prefixHi != nil {
		if res == nil || CompareUser(l.prefixHi, res) < 0 {
			res = l.prefixHi
		}
	}
	return res
}

func (l *LazyIterator) makeLowBound(user []byte) []byte {
	l.boundBuf = l.boundBuf[:0]
	l.boundBuf = append(l.boundBuf, user...)
	var tr [8]byte
	EncodeTrailer(tr[:], MaxSequenceNum, Kind(0xff))
	l.boundBuf = append(l.boundBuf, tr[:]...)
	return l.boundBuf
}

func (l *LazyIterator) resolveValue(userKey, raw []byte) ([]byte, error) {
	if _, ok := DecodeBlobHandle(raw); !ok {
		return cloneBytesPresent(raw), nil
	}
	if l.resolver != nil {
		return l.resolver(userKey, raw)
	}
	return nil, ErrCorruption
}

func (l *LazyIterator) drainGroup(userKey []byte) error {
	for l.merge.Valid() {
		d, err := DecodeInternalKeyBorrowed(l.merge.Key())
		if err != nil {
			return ErrCorruption
		}
		if !bytes.Equal(d.UserKey, userKey) {
			break
		}
		if err := l.merge.Advance(); err != nil {
			return err
		}
	}
	return nil
}

func (l *LazyIterator) collectGroup(userKey []byte) ([]byte, error) {
	var merges [][]byte
	var result []byte
	terminated := false
	deleted := false
	for l.merge.Valid() {
		d, err := DecodeInternalKeyBorrowed(l.merge.Key())
		if err != nil {
			return nil, ErrCorruption
		}
		if !bytes.Equal(d.UserKey, userKey) {
			break
		}
		raw := l.merge.Value()
		if !terminated && d.Seq <= l.snapshot {
			switch d.Kind {
			case KindSet:
				base, err := l.resolveValue(userKey, raw)
				if err != nil {
					return nil, err
				}
				out, err := l.merger.Assemble(base, merges)
				if err != nil {
					return nil, err
				}
				if out == nil {
					out = cloneBytesPresent(base)
				}
				result = out
				terminated = true
			case KindMerge:
				mv, err := l.resolveValue(userKey, raw)
				if err != nil {
					return nil, err
				}
				merges = append(merges, mv)
			case KindDel, KindSingleDel, KindDeleteSized:
				deleted = true
				terminated = true
			default:
			}
		}
		if err := l.merge.Advance(); err != nil {
			return nil, err
		}
	}
	if terminated {
		if deleted {
			return nil, nil
		}
		return result, nil
	}
	if len(merges) > 0 {
		return l.merger.Assemble(nil, merges)
	}
	return nil, nil
}

func (l *LazyIterator) advanceForward() error {
	for {
		if !l.merge.Valid() {
			l.valid = false
			return nil
		}
		d, err := DecodeInternalKeyBorrowed(l.merge.Key())
		if err != nil {
			return ErrCorruption
		}
		uk := d.UserKey
		if up := l.effectiveUpper(); up != nil && CompareUser(uk, up) >= 0 {
			l.valid = false
			return nil
		}
		skip := false
		if lo := l.effectiveLower(); lo != nil && CompareUser(uk, lo) < 0 {
			skip = true
		}
		if !skip && l.prefix != nil && !bytes.HasPrefix(uk, l.prefix) {
			skip = true
		}
		if !skip && l.tableFilter != nil && !l.tableFilter(uk) {
			skip = true
		}
		keyCopy := cloneBytesPresent(uk)
		if skip {
			if err := l.drainGroup(keyCopy); err != nil {
				return err
			}
			continue
		}
		val, err := l.collectGroup(keyCopy)
		if err != nil {
			return err
		}
		if val != nil {
			l.curKey = keyCopy
			l.curValue = val
			l.valid = true
			return nil
		}
	}
}

func (l *LazyIterator) doSeekToFirst() error {
	start := l.effectiveLower()
	if up := l.effectiveUpper(); up != nil && start != nil && CompareUser(start, up) >= 0 {
		return nil
	}
	if start != nil {
		if err := l.merge.SeekGE(l.makeLowBound(start)); err != nil {
			return err
		}
	} else {
		if err := l.merge.SeekToFirst(); err != nil {
			return err
		}
	}
	return l.advanceForward()
}

func (l *LazyIterator) doSeekGE(target []byte) error {
	start := target
	if lo := l.effectiveLower(); lo != nil && CompareUser(lo, start) > 0 {
		start = lo
	}
	if up := l.effectiveUpper(); up != nil && CompareUser(start, up) >= 0 {
		return nil
	}
	if err := l.merge.SeekGE(l.makeLowBound(start)); err != nil {
		return err
	}
	return l.advanceForward()
}

func (l *LazyIterator) seekReverseBelow(user []byte) error {
	l.revBound = append([]byte(nil), user...)
	return l.merge.SeekAllLT(l.makeLowBound(l.revBound))
}

func (l *LazyIterator) findReverse(target []byte, hasTarget bool) (bool, error) {
	var initBound []byte
	hasBound := false
	if hasTarget {
		initBound = target
		hasBound = true
	}
	if up := l.effectiveUpper(); up != nil {
		if !hasBound || CompareUser(up, initBound) < 0 {
			initBound = up
			hasBound = true
		}
	}
	if hasBound {
		if lo := l.effectiveLower(); lo != nil && CompareUser(initBound, lo) <= 0 {
			return false, nil
		}
		if err := l.merge.SeekAllLT(l.makeLowBound(initBound)); err != nil {
			return false, err
		}
	} else {
		if err := l.merge.SeekAllLast(); err != nil {
			return false, err
		}
	}
	for {
		idx, ok, err := l.merge.MaxCurrentIndex()
		if err != nil {
			return false, err
		}
		if !ok {
			l.valid = false
			return false, nil
		}
		d, err := DecodeInternalKeyBorrowed(l.merge.SourceAt(idx).Key())
		if err != nil {
			return false, ErrCorruption
		}
		uk := d.UserKey
		if lo := l.effectiveLower(); lo != nil && CompareUser(uk, lo) < 0 {
			l.valid = false
			return false, nil
		}
		if up := l.effectiveUpper(); up != nil && CompareUser(uk, up) >= 0 {
			if err := l.seekReverseBelow(uk); err != nil {
				return false, err
			}
			continue
		}
		if l.prefix != nil && !bytes.HasPrefix(uk, l.prefix) {
			if CompareUser(uk, l.prefix) < 0 {
				l.valid = false
				return false, nil
			}
			if l.prefixHi != nil && CompareUser(uk, l.prefixHi) >= 0 {
				if err := l.seekReverseBelow(l.prefixHi); err != nil {
					return false, err
				}
				continue
			}
			if err := l.seekReverseBelow(uk); err != nil {
				return false, err
			}
			continue
		}
		if l.tableFilter != nil && !l.tableFilter(uk) {
			if err := l.seekReverseBelow(uk); err != nil {
				return false, err
			}
			continue
		}
		cand := cloneBytesPresent(uk)
		if err := l.merge.SeekGE(l.makeLowBound(cand)); err != nil {
			return false, err
		}
		val, err := l.collectGroup(cand)
		if err != nil {
			return false, err
		}
		if val != nil {
			l.curKey = cand
			l.curValue = val
			l.valid = true
			return true, nil
		}
		if err := l.seekReverseBelow(cand); err != nil {
			return false, err
		}
	}
}

// SeekToFirst 定位到首个可见键。
func (l *LazyIterator) SeekToFirst() {
	if l.err != nil {
		return
	}
	l.freeCurrent()
	if err := l.doSeekToFirst(); err != nil {
		l.fail(err)
	}
}

// SeekToLast 定位到末尾。
func (l *LazyIterator) SeekToLast() {
	if l.err != nil {
		return
	}
	l.freeCurrent()
	if _, err := l.findReverse(nil, false); err != nil {
		l.fail(err)
	}
}

// SeekGE 定位到第一个 >= target 的可见键。
func (l *LazyIterator) SeekGE(target []byte) {
	if l.err != nil {
		return
	}
	l.freeCurrent()
	if err := l.doSeekGE(target); err != nil {
		l.fail(err)
	}
}

// SeekLT 定位到严格小于 target 的最后一个可见键。
func (l *LazyIterator) SeekLT(target []byte) {
	if l.err != nil {
		return
	}
	l.freeCurrent()
	if _, err := l.findReverse(target, true); err != nil {
		l.fail(err)
	}
}

// Next 前进一个可见键。
func (l *LazyIterator) Next() {
	if l.err != nil || !l.valid {
		return
	}
	l.freeCurrent()
	if err := l.advanceForward(); err != nil {
		l.fail(err)
	}
}

// Prev 后退一个可见键（按需前向重定位解析目标组）。
func (l *LazyIterator) Prev() {
	if l.err != nil || !l.valid {
		return
	}
	bound := cloneBytesPresent(l.curKey)
	l.freeCurrent()
	if _, err := l.findReverse(bound, true); err != nil {
		l.fail(err)
	}
}

// SetBounds 收紧上下界（仅允许收紧；无效化当前位置）。
func (l *LazyIterator) SetBounds(lower, upper []byte) {
	if l.err != nil {
		return
	}
	l.freeCurrent()
	if lower != nil && (l.lower == nil || CompareUser(lower, l.lower) > 0) {
		l.lower = cloneBytesPresent(lower)
	}
	if upper != nil && (l.upper == nil || CompareUser(upper, l.upper) < 0) {
		l.upper = cloneBytesPresent(upper)
	}
}

// Clone 深拷贝源与当前游标状态。
func (l *LazyIterator) Clone() (*LazyIterator, error) {
	out := NewLazyIterator(LazyIterOptions{
		Snapshot:    l.snapshot,
		Merger:      l.merger,
		Lower:       l.lower,
		Upper:       l.upper,
		Prefix:      l.prefix,
		TableFilter: l.tableFilter,
	}, l.resolver)
	cm, err := l.merge.Clone()
	if err != nil {
		return nil, err
	}
	out.merge.Close()
	out.merge = cm
	if l.curKey != nil {
		out.curKey = cloneBytesPresent(l.curKey)
	}
	if l.curValue != nil {
		out.curValue = cloneBytesPresent(l.curValue)
	}
	out.valid = l.valid
	out.err = l.err
	return out, nil
}
