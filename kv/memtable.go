// memtable.go 对应 Zig: src/kv/memtable.zig
package kv

// MemTable 是可变内存有序表，后端可由 Options.MemtableBackend 选择
// skiplist 或 rbtree；两者契约一致。
type MemTable struct {
	LogNum     uint64
	MinSeq     SequenceNum
	MaxSeq     SequenceNum
	EntryCount int

	backend MemtableBackend
	skip    *SkipList
	rb      *RBTree
}

// NewMemTable 创建空表并绑定 WAL 标识 logNum。
func NewMemTable(logNum uint64, backend MemtableBackend) *MemTable {
	m := &MemTable{LogNum: logNum, MinSeq: MaxSequenceNum, backend: backend}
	if backend == MemtableBackendRbtree {
		m.rb = NewRBTree()
	} else {
		m.skip = NewSkipList()
	}
	return m
}

// Deinit 兼容释放（Go GC）。
func (m *MemTable) Deinit() {}

// IsEmpty 返回表是否无版本。
func (m *MemTable) IsEmpty() bool { return m.Count() == 0 }

// Count 返回存储的版本数（所有键、所有序列号）。
func (m *MemTable) Count() int {
	if m.backend == MemtableBackendRbtree {
		return m.rb.Len
	}
	return m.skip.Len
}

// ApproxSize 返回用于 flush 决策的近似内存占用。
func (m *MemTable) ApproxSize() int {
	if m.backend == MemtableBackendRbtree {
		return m.rb.ApproxSize
	}
	return m.skip.ApproxSize
}

func (m *MemTable) trackSeq(seq SequenceNum) {
	if seq < m.MinSeq {
		m.MinSeq = seq
	}
	if seq > m.MaxSeq {
		m.MaxSeq = seq
	}
}

// Put 插入一个版本记录（墓碑类 kind 强制空值）。
func (m *MemTable) Put(seq SequenceNum, kind Kind, key, value []byte) {
	enc := make([]byte, len(key)+TrailerLen)
	copy(enc, key)
	EncodeTrailer(enc[len(key):], seq, kind)
	var v []byte
	switch kind {
	case KindDel, KindSingleDel, KindRangeDel, KindDeleteSized:
		v = []byte{}
	default:
		v = value
	}
	if m.backend == MemtableBackendRbtree {
		m.rb.Put(enc, v)
	} else {
		m.skip.Put(enc, v)
	}
	m.trackSeq(seq)
	m.EntryCount++
}

// Set 插入 SET 记录。
func (m *MemTable) Set(seq SequenceNum, key, value []byte) { m.Put(seq, KindSet, key, value) }

// Delete 插入 DEL 墓碑。
func (m *MemTable) Delete(seq SequenceNum, key []byte) { m.Put(seq, KindDel, key, []byte{}) }

// Merge 插入 MERGE 操作数。
func (m *MemTable) Merge(seq SequenceNum, key, value []byte) { m.Put(seq, KindMerge, key, value) }

// ApplyBatch 按 baseSeq+i 顺序写入 batch 点操作，返回下一个空闲序列号。
func (m *MemTable) ApplyBatch(b *Batch, baseSeq SequenceNum) SequenceNum {
	s := baseSeq
	for i := range b.Ops {
		o := &b.Ops[i]
		m.Put(s, o.Kind, o.Key, o.Value)
		s++
	}
	return s
}

func (m *MemTable) getHit(key []byte, snapshot SequenceNum) (VersionHit, bool) {
	if m.backend == MemtableBackendRbtree {
		return m.rb.Get(key, snapshot)
	}
	return m.skip.Get(key, snapshot)
}

// GetChain 返回 key 在本表内 snapshot 可见的版本链片段（借用）。
// 无可见版本返回 (nil,nil)；仅含 merge 的链是未终结的，需继续向下层查。
func (m *MemTable) GetChain(key []byte, snapshot SequenceNum) (*Chain, error) {
	chain := &Chain{}
	curSeq := snapshot
	for guard := 0; guard < 1024*1024; guard++ {
		e, ok := m.getHit(key, curSeq)
		if !ok {
			break
		}
		switch e.Kind {
		case KindSet:
			chain.Base = presentBytes(e.Value)
			chain.HasBase = true
			chain.Terminated = true
			goto done
		case KindMerge:
			chain.Merges = append(chain.Merges, e.Value)
			if e.Seq == 0 {
				goto done
			}
			curSeq = e.Seq - 1
		case KindDel, KindSingleDel, KindDeleteSized:
			chain.Deleted = true
			chain.Terminated = true
			goto done
		default:
			if e.Seq == 0 {
				goto done
			}
			curSeq = e.Seq - 1
		}
	}
done:
	if !chain.Terminated && len(chain.Merges) == 0 {
		return nil, nil
	}
	return chain, nil
}

// Get 是使用默认 merge 符的单点查询辅助（不存在/被删除返回 ErrNotFound）。
func (m *MemTable) Get(key []byte, snapshot SequenceNum) ([]byte, error) {
	chain, err := m.GetChain(key, snapshot)
	if err != nil {
		return nil, err
	}
	if chain == nil || chain.Deleted {
		return nil, ErrNotFound
	}
	var base []byte
	if chain.HasBase {
		base = presentBytes(chain.Base)
	}
	out, err := AssembleDefault(base, chain.Merges)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, ErrNotFound
	}
	return out, nil
}

// IsShadowed 返回可见版本链是否终结于墓碑（merge 不复活）。
func (m *MemTable) IsShadowed(key []byte, snapshot SequenceNum) bool {
	if m.backend == MemtableBackendRbtree {
		return m.rb.IsShadowed(key, snapshot)
	}
	return m.skip.IsShadowed(key, snapshot)
}

// MemTableIterator 是按内部键序前进的统一游标。
type MemTableIterator struct {
	skip *SkipListIterator
	rb   *RBTreeIterator
}

// Iterator 返回表内所有版本（含墓碑）的原始游标。
func (m *MemTable) Iterator() *MemTableIterator {
	if m.backend == MemtableBackendRbtree {
		return &MemTableIterator{rb: m.rb.Iterator()}
	}
	return &MemTableIterator{skip: m.skip.Iterator()}
}

func (it *MemTableIterator) Valid() bool {
	if it.rb != nil {
		return it.rb.Valid()
	}
	return it.skip.Valid()
}

func (it *MemTableIterator) Next() {
	if it.rb != nil {
		it.rb.Next()
	} else {
		it.skip.Next()
	}
}

func (it *MemTableIterator) Key() []byte {
	if it.rb != nil {
		return it.rb.Key()
	}
	return it.skip.Key()
}

func (it *MemTableIterator) Value() []byte {
	if it.rb != nil {
		return it.rb.Value()
	}
	return it.skip.Value()
}
