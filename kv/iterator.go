// iterator.go 对应 Zig: src/kv/iterator.zig（eager/lazy 双后端）
package kv

import (
	"bytes"
	"sort"
)

// TableFilterFn 是按键谓词过滤的回调类型。
type TableFilterFn = func(userKey []byte) bool

// IterOptions 是迭代边界/前缀/过滤/快照与 merge 配置。
type IterOptions struct {
	Lower       []byte // inclusive
	Upper       []byte // exclusive
	Prefix      []byte // 仅此前缀
	TableFilter func(userKey []byte) bool
	// Snapshot 是读时间戳。零值 0 与 MaxSequenceNum 在使用默认
	// SnapshotSet=false 时都表示“当前最新”（Go 零值惯例，对应 Zig
	// IterOptions 默认 kMaxSequenceNum）；显式指定包含 0 的快照时设置
	// SnapshotSet=true（否则空库快照 0 无法与零值区分）。
	Snapshot    SequenceNum
	SnapshotSet bool
	Merger      *Merger
}

// BorrowedEntry 是供 eager 迭代器构造的一条借用内部键值。
type BorrowedEntry struct {
	EncKey []byte
	Value  []byte
}

type visibleItem struct {
	userKey []byte
	value   []byte
}

type eagerState struct {
	items []visibleItem
	pos   int
	valid bool
	opts  IterOptions
}

func newEagerState(borrowed []BorrowedEntry, opts IterOptions) (*eagerState, error) {
	if !opts.SnapshotSet && (opts.Snapshot == 0 || opts.Snapshot == MaxSequenceNum) {
		opts.Snapshot = MaxSequenceNum
	}
	merger := opts.Merger
	if merger == nil {
		merger = DefaultMerger
	}
	owned := make([]OwnedEntry, 0, len(borrowed))
	for _, be := range borrowed {
		owned = append(owned, OwnedEntry{
			EncKey: append([]byte(nil), be.EncKey...),
			Value:  append([]byte(nil), be.Value...),
		})
	}
	sort.SliceStable(owned, func(i, j int) bool {
		return CompareEncoded(owned[i].EncKey, owned[j].EncKey) < 0
	})
	vis := make([]visibleItem, 0)
	i := 0
	for i < len(owned) {
		d0, err := DecodeInternalKeyBorrowed(owned[i].EncKey)
		if err != nil {
			return nil, ErrCorruption
		}
		uk := d0.UserKey
		inBounds := true
		if opts.Lower != nil && CompareUser(uk, opts.Lower) < 0 {
			inBounds = false
		}
		if opts.Upper != nil && CompareUser(uk, opts.Upper) >= 0 {
			inBounds = false
		}
		if opts.Prefix != nil && !bytes.HasPrefix(uk, opts.Prefix) {
			inBounds = false
		}
		if opts.TableFilter != nil && !opts.TableFilter(uk) {
			inBounds = false
		}
		j := i
		for j < len(owned) {
			dj, err := DecodeInternalKeyBorrowed(owned[j].EncKey)
			if err != nil {
				return nil, ErrCorruption
			}
			if !bytes.Equal(dj.UserKey, uk) {
				break
			}
			j++
		}
		if inBounds {
			var mergeParts [][]byte
			resolvedDel := false
			k := i
			for k < j {
				e := owned[k]
				d, err := DecodeInternalKeyBorrowed(e.EncKey)
				if err != nil {
					return nil, ErrCorruption
				}
				if d.Seq > opts.Snapshot {
					k++
					continue
				}
				switch d.Kind {
				case KindSet:
					base := cloneBytesPresent(e.Value)
					out, err := merger.Assemble(base, mergeParts)
					if err != nil {
						return nil, err
					}
					if out == nil {
						out = cloneBytesPresent(e.Value)
					}
					vis = append(vis, visibleItem{userKey: cloneBytesPresent(uk), value: out})
					k = j
					continue
				case KindMerge:
					mergeParts = append(mergeParts, e.Value)
					k++
					continue
				case KindDel, KindSingleDel, KindDeleteSized:
					resolvedDel = true
				default:
					k++
					continue
				}
				break
			}
			if len(mergeParts) > 0 && !resolvedDel {
				hasTerminator := false
				for k2 := i; k2 < j; k2++ {
					d, err := DecodeInternalKeyBorrowed(owned[k2].EncKey)
					if err != nil {
						return nil, ErrCorruption
					}
					if d.Seq > opts.Snapshot {
						continue
					}
					if d.Kind == KindSet || d.Kind == KindDel || d.Kind == KindSingleDel || d.Kind == KindDeleteSized {
						hasTerminator = true
						break
					}
				}
				if !hasTerminator {
					out, err := merger.Assemble(nil, mergeParts)
					if err != nil {
						return nil, err
					}
					if out != nil {
						vis = append(vis, visibleItem{userKey: cloneBytesPresent(uk), value: out})
					}
				}
			}
		}
		i = j
	}
	return &eagerState{items: vis, pos: 0, valid: len(vis) > 0, opts: opts}, nil
}

func (e *eagerState) seekToFirst() {
	e.pos = 0
	e.valid = len(e.items) > 0
}
func (e *eagerState) seekToLast() {
	if len(e.items) == 0 {
		e.valid = false
		return
	}
	e.pos = len(e.items) - 1
	e.valid = true
}
func (e *eagerState) seekGE(target []byte) {
	lo, hi := 0, len(e.items)
	for lo < hi {
		mid := (lo + hi) / 2
		if CompareUser(e.items[mid].userKey, target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	e.pos = lo
	e.valid = lo < len(e.items)
}
func (e *eagerState) seekLT(target []byte) {
	lo, hi := 0, len(e.items)
	for lo < hi {
		mid := (lo + hi) / 2
		if CompareUser(e.items[mid].userKey, target) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		e.valid = false
		return
	}
	e.pos = lo - 1
	e.valid = true
}
func (e *eagerState) clone() *eagerState {
	items := make([]visibleItem, len(e.items))
	for i := range e.items {
		items[i] = visibleItem{
			userKey: cloneBytesPresent(e.items[i].userKey),
			value:   cloneBytesPresent(e.items[i].value),
		}
	}
	return &eagerState{items: items, pos: e.pos, valid: e.valid, opts: e.opts}
}
func (e *eagerState) setBounds(lower, upper []byte) {
	e.opts.Lower = lower
	e.opts.Upper = upper
	w := 0
	for i := range e.items {
		v := e.items[i]
		keep := true
		if lower != nil && CompareUser(v.userKey, lower) < 0 {
			keep = false
		}
		if upper != nil && CompareUser(v.userKey, upper) >= 0 {
			keep = false
		}
		if keep {
			e.items[w] = v
			w++
		}
	}
	e.items = e.items[:w]
	e.pos = 0
	e.valid = false
}
func (e *eagerState) next() {
	if !e.valid {
		return
	}
	e.pos++
	if e.pos >= len(e.items) {
		e.valid = false
	}
}
func (e *eagerState) prev() {
	if !e.valid {
		return
	}
	if e.pos == 0 {
		e.valid = false
		return
	}
	e.pos--
}
func (e *eagerState) key() []byte {
	if !e.valid || e.pos < 0 || e.pos >= len(e.items) {
		return nil
	}
	return e.items[e.pos].userKey
}
func (e *eagerState) value() []byte {
	if !e.valid || e.pos < 0 || e.pos >= len(e.items) {
		return nil
	}
	return e.items[e.pos].value
}

// DBIterator 是 detached 迭代器，支持 eager（批/外部 SST）和 lazy（DB 扫描）后端。
type DBIterator struct {
	eager *eagerState
	lazy  *LazyIterator
}

// NewEagerDBIterator 构造 eager 迭代器（对应 DBIterator.init）。
func NewEagerDBIterator(borrowed []BorrowedEntry, opts IterOptions) (*DBIterator, error) {
	e, err := newEagerState(borrowed, opts)
	if err != nil {
		return nil, err
	}
	return &DBIterator{eager: e}, nil
}

// NewLazyDBIterator 包装懒迭代器。
func NewLazyDBIterator(l *LazyIterator) *DBIterator { return &DBIterator{lazy: l} }

// Deinit 释放资源（关闭 lazy 持有的文件句柄）。
func (it *DBIterator) Deinit() {
	if it.lazy != nil {
		it.lazy.Close()
		it.lazy = nil
	}
	it.eager = nil
}

func (it *DBIterator) SeekToFirst() {
	if it.lazy != nil {
		it.lazy.SeekToFirst()
	} else {
		it.eager.seekToFirst()
	}
}
func (it *DBIterator) SeekToLast() {
	if it.lazy != nil {
		it.lazy.SeekToLast()
	} else {
		it.eager.seekToLast()
	}
}
func (it *DBIterator) SeekGE(target []byte) {
	if it.lazy != nil {
		it.lazy.SeekGE(target)
	} else {
		it.eager.seekGE(target)
	}
}
func (it *DBIterator) SeekLT(target []byte) {
	if it.lazy != nil {
		it.lazy.SeekLT(target)
	} else {
		it.eager.seekLT(target)
	}
}
func (it *DBIterator) First() bool {
	it.SeekToFirst()
	return it.Valid()
}
func (it *DBIterator) Last() bool {
	it.SeekToLast()
	return it.Valid()
}

// Err 返回 lazy 后端延迟报告的 I/O/损坏错误（eager 恒 nil）。
func (it *DBIterator) Err() error {
	if it.lazy != nil {
		return it.lazy.Err()
	}
	return nil
}

// Clone 深拷贝迭代器（独立游标与缓冲区）。
func (it *DBIterator) Clone() (*DBIterator, error) {
	if it.lazy != nil {
		cl, err := it.lazy.Clone()
		if err != nil {
			return nil, err
		}
		return &DBIterator{lazy: cl}, nil
	}
	return &DBIterator{eager: it.eager.clone()}, nil
}

// SetBounds 收紧边界（仅收紧；无效化当前位置）。
func (it *DBIterator) SetBounds(lower, upper []byte) {
	if it.lazy != nil {
		it.lazy.SetBounds(lower, upper)
	} else {
		it.eager.setBounds(lower, upper)
	}
}

func (it *DBIterator) Valid() bool {
	if it.lazy != nil {
		return it.lazy.Valid()
	}
	return it.eager.valid
}
func (it *DBIterator) Next() {
	if it.lazy != nil {
		it.lazy.Next()
	} else {
		it.eager.next()
	}
}
func (it *DBIterator) Prev() {
	if it.lazy != nil {
		it.lazy.Prev()
	} else {
		it.eager.prev()
	}
}
func (it *DBIterator) Key() []byte {
	if it.lazy != nil {
		return it.lazy.Key()
	}
	return it.eager.key()
}
func (it *DBIterator) Value() []byte {
	if it.lazy != nil {
		return it.lazy.Value()
	}
	return it.eager.value()
}
