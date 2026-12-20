// merge_iter.go 对应 Zig: src/kv/merge_iter.zig（含 lazy_iter 增强）
package kv

// OwnedEntry 是一条 owned 内部键/值。
type OwnedEntry struct {
	EncKey []byte
	Value  []byte
}

// ownedCursor 遍历一段按内部键有序的 owned 条目。
type ownedCursor struct {
	entries []OwnedEntry
	pos     int
	valid   bool
}

func newOwnedCursor(entries []OwnedEntry) *ownedCursor {
	return &ownedCursor{entries: entries}
}

func (c *ownedCursor) Valid() bool { return c.valid }
func (c *ownedCursor) Key() []byte {
	if !c.valid {
		return nil
	}
	return c.entries[c.pos].EncKey
}
func (c *ownedCursor) Value() []byte {
	if !c.valid {
		return nil
	}
	return c.entries[c.pos].Value
}
func (c *ownedCursor) lowerBound(target []byte) (int, error) {
	lo, hi := 0, len(c.entries)
	for lo < hi {
		mid := (lo + hi) / 2
		ord, err := CompareEncodedStrict(c.entries[mid].EncKey, target)
		if err != nil {
			return 0, err
		}
		if ord < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}
func (c *ownedCursor) SeekToFirst() error {
	c.pos = 0
	c.valid = len(c.entries) > 0
	return nil
}
func (c *ownedCursor) SeekToLast() error {
	if len(c.entries) == 0 {
		c.valid = false
		return nil
	}
	c.pos = len(c.entries) - 1
	c.valid = true
	return nil
}
func (c *ownedCursor) SeekGE(target []byte) error {
	lo, err := c.lowerBound(target)
	if err != nil {
		return err
	}
	c.pos = lo
	c.valid = lo < len(c.entries)
	return nil
}
func (c *ownedCursor) SeekLT(target []byte) error {
	lo, err := c.lowerBound(target)
	if err != nil {
		return err
	}
	if lo == 0 {
		c.valid = false
		return nil
	}
	c.pos = lo - 1
	c.valid = true
	return nil
}
func (c *ownedCursor) Next() error {
	if !c.valid {
		return nil
	}
	c.pos++
	if c.pos >= len(c.entries) {
		c.valid = false
	}
	return nil
}
func (c *ownedCursor) Prev() error {
	if !c.valid {
		return nil
	}
	if c.pos == 0 {
		c.valid = false
		return nil
	}
	c.pos--
	return nil
}
func (c *ownedCursor) Clone() (*ownedCursor, error) {
	entries := make([]OwnedEntry, len(c.entries))
	for i := range c.entries {
		entries[i] = OwnedEntry{
			EncKey: append([]byte(nil), c.entries[i].EncKey...),
			Value:  append([]byte(nil), c.entries[i].Value...),
		}
	}
	return &ownedCursor{entries: entries, pos: c.pos, valid: c.valid}, nil
}
func (c *ownedCursor) Close() {}

// tableCursor 遍历一张 SST（BlockIterator 逐块解码）。
type tableCursor struct {
	reader *TableReader
	iter   *BlockIterator
}

func newTableCursor(reader *TableReader) *tableCursor {
	return &tableCursor{reader: reader, iter: reader.BlockIterator()}
}
func (c *tableCursor) Valid() bool           { return c.iter.Valid() }
func (c *tableCursor) Key() []byte           { return c.iter.Key() }
func (c *tableCursor) Value() []byte         { return c.iter.Value() }
func (c *tableCursor) SeekToFirst() error    { return c.iter.SeekToFirst() }
func (c *tableCursor) SeekToLast() error     { return c.iter.SeekToLast() }
func (c *tableCursor) SeekGE(t []byte) error { return c.iter.SeekGE(t) }
func (c *tableCursor) SeekLT(t []byte) error { return c.iter.SeekLT(t) }
func (c *tableCursor) Next() error           { return c.iter.Next() }
func (c *tableCursor) Prev() error           { return c.iter.Prev() }
func (c *tableCursor) Clone() (*tableCursor, error) {
	r, err := c.reader.Reopen()
	if err != nil {
		return nil, err
	}
	iter := r.BlockIterator()
	if c.iter.Valid() {
		if err := iter.SeekGE(c.iter.Key()); err != nil {
			r.Deinit()
			return nil, err
		}
	}
	return &tableCursor{reader: r, iter: iter}, nil
}
func (c *tableCursor) Close() {
	if c.reader != nil {
		c.reader.Deinit()
		c.reader = nil
	}
}

// mergeSource 是归并的一种输入形状。
type mergeSource struct {
	owned *ownedCursor
	table *tableCursor
}

func (s *mergeSource) Valid() bool {
	if s.owned != nil {
		return s.owned.Valid()
	}
	return s.table.Valid()
}
func (s *mergeSource) Key() []byte {
	if s.owned != nil {
		return s.owned.Key()
	}
	return s.table.Key()
}
func (s *mergeSource) Value() []byte {
	if s.owned != nil {
		return s.owned.Value()
	}
	return s.table.Value()
}
func (s *mergeSource) SeekToFirst() error {
	if s.owned != nil {
		return s.owned.SeekToFirst()
	}
	return s.table.SeekToFirst()
}
func (s *mergeSource) SeekToLast() error {
	if s.owned != nil {
		return s.owned.SeekToLast()
	}
	return s.table.SeekToLast()
}
func (s *mergeSource) SeekGE(t []byte) error {
	if s.owned != nil {
		return s.owned.SeekGE(t)
	}
	return s.table.SeekGE(t)
}
func (s *mergeSource) SeekLT(t []byte) error {
	if s.owned != nil {
		return s.owned.SeekLT(t)
	}
	return s.table.SeekLT(t)
}
func (s *mergeSource) Next() error {
	if s.owned != nil {
		return s.owned.Next()
	}
	return s.table.Next()
}
func (s *mergeSource) Prev() error {
	if s.owned != nil {
		return s.owned.Prev()
	}
	return s.table.Prev()
}
func (s *mergeSource) Clone() (*mergeSource, error) {
	if s.owned != nil {
		c, err := s.owned.Clone()
		if err != nil {
			return nil, err
		}
		return &mergeSource{owned: c}, nil
	}
	c, err := s.table.Clone()
	if err != nil {
		return nil, err
	}
	return &mergeSource{table: c}, nil
}
func (s *mergeSource) Close() {
	if s.owned != nil {
		s.owned.Close()
	}
	if s.table != nil {
		s.table.Close()
	}
}

// MergeIter 是 k 路归并迭代器：小顶堆按完整内部键比较，源下标做确定性平局裁决。
type MergeIter struct {
	sources []*mergeSource
	heap    []int
}

func newMergeIter() *MergeIter { return &MergeIter{} }

func (m *MergeIter) Close() {
	for _, s := range m.sources {
		s.Close()
	}
	m.sources = nil
	m.heap = nil
}

// AddOwnedEntries 追加一个已排序 owned 源（接管 slices）。
func (m *MergeIter) AddOwnedEntries(entries []OwnedEntry) {
	m.sources = append(m.sources, &mergeSource{owned: newOwnedCursor(entries)})
}

// AddTableReader 追加一个 SST 源（接管 reader，Close 时关闭）。
func (m *MergeIter) AddTableReader(reader *TableReader) {
	m.sources = append(m.sources, &mergeSource{table: newTableCursor(reader)})
}

func (m *MergeIter) lessSource(a, b int) (bool, error) {
	ord, err := CompareEncodedStrict(m.sources[a].Key(), m.sources[b].Key())
	if err != nil {
		return false, err
	}
	if ord == 0 {
		return a < b, nil
	}
	return ord < 0, nil
}

func (m *MergeIter) siftDown(start int) error {
	i := start
	for {
		l := i*2 + 1
		if l >= len(m.heap) {
			break
		}
		smallest := l
		r := l + 1
		if r < len(m.heap) {
			less, err := m.lessSource(m.heap[r], m.heap[l])
			if err != nil {
				return err
			}
			if less {
				smallest = r
			}
		}
		less, err := m.lessSource(m.heap[smallest], m.heap[i])
		if err != nil {
			return err
		}
		if less {
			m.heap[i], m.heap[smallest] = m.heap[smallest], m.heap[i]
			i = smallest
		} else {
			break
		}
	}
	return nil
}

func (m *MergeIter) rebuildHeap() error {
	m.heap = m.heap[:0]
	for idx, s := range m.sources {
		if s.Valid() {
			m.heap = append(m.heap, idx)
		}
	}
	for i := len(m.heap)/2 - 1; i >= 0; i-- {
		if err := m.siftDown(i); err != nil {
			return err
		}
	}
	return nil
}

func (m *MergeIter) SeekToFirst() error {
	for _, s := range m.sources {
		if err := s.SeekToFirst(); err != nil {
			return err
		}
	}
	return m.rebuildHeap()
}

func (m *MergeIter) SeekGE(target []byte) error {
	for _, s := range m.sources {
		if err := s.SeekGE(target); err != nil {
			return err
		}
	}
	return m.rebuildHeap()
}

func (m *MergeIter) Valid() bool { return len(m.heap) > 0 }
func (m *MergeIter) Key() []byte {
	if len(m.heap) == 0 {
		return nil
	}
	return m.sources[m.heap[0]].Key()
}
func (m *MergeIter) Value() []byte {
	if len(m.heap) == 0 {
		return nil
	}
	return m.sources[m.heap[0]].Value()
}

func (m *MergeIter) Advance() error {
	if len(m.heap) == 0 {
		return nil
	}
	si := m.heap[0]
	if err := m.sources[si].Next(); err != nil {
		return err
	}
	if m.sources[si].Valid() {
		return m.siftDown(0)
	}
	last := m.heap[len(m.heap)-1]
	m.heap = m.heap[:len(m.heap)-1]
	if len(m.heap) > 0 {
		m.heap[0] = last
		return m.siftDown(0)
	}
	return nil
}

// SeekAllLT 把每个源定位到最后一条严格小于 bound 的条目（反向发现模式）。
func (m *MergeIter) SeekAllLT(bound []byte) error {
	m.heap = m.heap[:0]
	for _, s := range m.sources {
		if err := s.SeekLT(bound); err != nil {
			return err
		}
	}
	return nil
}

// SeekAllLast 把每个源定位到末条（无上界反向起点）。
func (m *MergeIter) SeekAllLast() error {
	m.heap = m.heap[:0]
	for _, s := range m.sources {
		if err := s.SeekToLast(); err != nil {
			return err
		}
	}
	return nil
}

// MaxCurrentIndex 返回当前编码键最大的源下标（平局取最小下标）。
func (m *MergeIter) MaxCurrentIndex() (int, bool, error) {
	best := -1
	for idx, s := range m.sources {
		if !s.Valid() {
			continue
		}
		if best < 0 {
			best = idx
			continue
		}
		ord, err := CompareEncodedStrict(s.Key(), m.sources[best].Key())
		if err != nil {
			return 0, false, err
		}
		if ord > 0 || (ord == 0 && idx < best) {
			best = idx
		}
	}
	return best, best >= 0, nil
}

func (m *MergeIter) SourceAt(idx int) *mergeSource { return m.sources[idx] }

// Clone 深拷贝所有源与游标位置，重建堆。
func (m *MergeIter) Clone() (*MergeIter, error) {
	out := newMergeIter()
	for _, s := range m.sources {
		cs, err := s.Clone()
		if err != nil {
			out.Close()
			return nil, err
		}
		out.sources = append(out.sources, cs)
	}
	if err := out.rebuildHeap(); err != nil {
		out.Close()
		return nil, err
	}
	return out, nil
}
