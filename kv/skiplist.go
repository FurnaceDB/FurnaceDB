// skiplist.go 对应 Zig: src/kv/skiplist.zig
package kv

import "unsafe"

// SkipListMaxHeight 是塔的最大高度。
const SkipListMaxHeight = 12

type skipNode struct {
	key    []byte
	value  []byte
	height int
	next   [SkipListMaxHeight]*skipNode
}

// skipNodeOverhead accounts for per-node struct overhead in ApproxSize, like
// Zig's @sizeOf(Node) term, so flush rotation sees realistic memory use.
const skipNodeOverhead = int(unsafe.Sizeof(skipNode{}))

// SkipList 是确定性的跳表（按编码内部键排序）。
type SkipList struct {
	head       *skipNode
	height     int
	Len        int
	prng       uint64
	ApproxSize int
}

// NewSkipList 创建空跳表。
func NewSkipList() *SkipList {
	head := &skipNode{key: []byte{}, value: []byte{}, height: SkipListMaxHeight}
	return &SkipList{head: head, height: 1, Len: 0, prng: 0x9e3779b97f4a7c15}
}

// Deinit 是兼容释放方法（Go GC）。
func (s *SkipList) Deinit() {}

func (s *SkipList) randHeight() int {
	h := 1
	for h < SkipListMaxHeight {
		s.prng ^= s.prng >> 12
		s.prng ^= s.prng << 25
		s.prng ^= s.prng >> 27
		r := (s.prng * 2685821657736338717) >> 32
		if (r & 3) != 0 {
			break
		}
		h++
	}
	return h
}

func (s *SkipList) findGreaterOrEqual(key []byte, prevOut *[SkipListMaxHeight]*skipNode) *skipNode {
	prev := s.head
	var pbuf [SkipListMaxHeight]*skipNode
	for level := s.height - 1; level >= 0; level-- {
		nxt := prev.next[level]
		for nxt != nil {
			if CompareEncoded(nxt.key, key) >= 0 {
				break
			}
			prev = nxt
			nxt = nxt.next[level]
		}
		pbuf[level] = prev
	}
	if prevOut != nil {
		*prevOut = pbuf
	}
	return prev.next[0]
}

// Put 插入或替换一条编码条目（复制输入）。
func (s *SkipList) Put(encKey, value []byte) {
	var prev [SkipListMaxHeight]*skipNode
	cand := s.findGreaterOrEqual(encKey, &prev)
	if cand != nil && string(cand.key) == string(encKey) {
		s.ApproxSize -= len(cand.value)
		nv := append([]byte(nil), value...)
		cand.value = nv
		s.ApproxSize += len(nv)
		return
	}
	h := s.randHeight()
	if h > s.height {
		for i := s.height; i < h; i++ {
			prev[i] = s.head
		}
		s.height = h
	}
	node := &skipNode{
		key:    append([]byte(nil), encKey...),
		value:  append([]byte(nil), value...),
		height: h,
	}
	for i := 0; i < h; i++ {
		node.next[i] = prev[i].next[i]
		prev[i].next[i] = node
	}
	s.Len++
	s.ApproxSize += len(node.key) + len(node.value) + skipNodeOverhead
}

func encodeUserSeek(userKey []byte) []byte {
	out := make([]byte, len(userKey)+TrailerLen)
	copy(out, userKey)
	EncodeTrailer(out[len(userKey):], MaxSequenceNum, KindSet)
	return out
}

// Get 查找 userKey 在 snapshot 下可见的最新版本（借用切片）。
func (s *SkipList) Get(userKey []byte, snapshot SequenceNum) (VersionHit, bool) {
	seek := encodeUserSeek(userKey)
	cur := s.findGreaterOrEqual(seek, nil)
	for cur != nil {
		d, err := DecodeInternalKeyBorrowed(cur.key)
		if err != nil || string(d.UserKey) != string(userKey) {
			break
		}
		if d.Seq <= snapshot {
			return VersionHit{EncKey: cur.key, Value: cur.value, Seq: d.Seq, Kind: d.Kind}, true
		}
		cur = cur.next[0]
	}
	return VersionHit{}, false
}

// IsShadowed 判断可见版本链是否终结于墓碑（merge 不复活）。
func (s *SkipList) IsShadowed(userKey []byte, snapshot SequenceNum) bool {
	seek := encodeUserSeek(userKey)
	cur := s.findGreaterOrEqual(seek, nil)
	for cur != nil {
		d, err := DecodeInternalKeyBorrowed(cur.key)
		if err != nil {
			return false
		}
		if string(d.UserKey) != string(userKey) {
			return false
		}
		if d.Seq > snapshot {
			cur = cur.next[0]
			continue
		}
		switch d.Kind {
		case KindSet:
			return false
		case KindMerge:
			cur = cur.next[0]
		case KindDel, KindSingleDel, KindDeleteSized:
			return true
		default:
			cur = cur.next[0]
		}
	}
	return false
}

// SkipListIterator 是按内部键序前进的游标。
type SkipListIterator struct {
	list *SkipList
	cur  *skipNode
}

func (s *SkipList) Iterator() *SkipListIterator {
	return &SkipListIterator{list: s, cur: s.head.next[0]}
}

// SeekToFirst 定位到首条。
func (it *SkipListIterator) SeekToFirst() { it.cur = it.list.head.next[0] }

// Seek 定位到第一条 >= encKey。
func (it *SkipListIterator) Seek(encKey []byte) {
	it.cur = it.list.findGreaterOrEqual(encKey, nil)
}

// Valid 返回游标是否有效。
func (it *SkipListIterator) Valid() bool { return it.cur != nil }

// Next 前进一条。
func (it *SkipListIterator) Next() {
	if it.cur != nil {
		it.cur = it.cur.next[0]
	}
}

// Key 返回当前借用编码键。
func (it *SkipListIterator) Key() []byte { return it.cur.key }

// Value 返回当前借用值。
func (it *SkipListIterator) Value() []byte { return it.cur.value }
