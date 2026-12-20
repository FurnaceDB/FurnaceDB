// rbtree.go 对应 Zig: src/kv/rbtree.zig
package kv

import "unsafe"

// RBColor 是红黑树节点颜色。
type RBColor bool

const (
	RBRed   RBColor = true
	RBBlack RBColor = false
)

// RBNode 是树节点。
type RBNode struct {
	Key    []byte
	Value  []byte
	Color  RBColor
	Left   *RBNode
	Right  *RBNode
	Parent *RBNode
}

// rbNodeOverhead accounts for per-node struct overhead in ApproxSize, like
// Zig's @sizeOf(Node) term, so flush rotation sees realistic memory use.
const rbNodeOverhead = int(unsafe.Sizeof(RBNode{}))

// RBTree 是确定性红黑树（与 SkipList 共享 MemTable 契约）。
type RBTree struct {
	Root       *RBNode
	Len        int
	ApproxSize int
}

// NewRBTree 返回空树。
func NewRBTree() *RBTree { return &RBTree{} }

// Deinit 兼容释放（Go GC）。
func (t *RBTree) Deinit() {}

func isRed(n *RBNode) bool { return n != nil && n.Color == RBRed }

func (t *RBTree) rotateLeft(x *RBNode) {
	y := x.Right
	x.Right = y.Left
	if y.Left != nil {
		y.Left.Parent = x
	}
	y.Parent = x.Parent
	if x.Parent != nil {
		if x.Parent.Left == x {
			x.Parent.Left = y
		} else {
			x.Parent.Right = y
		}
	} else {
		t.Root = y
	}
	y.Left = x
	x.Parent = y
}

func (t *RBTree) rotateRight(x *RBNode) {
	y := x.Left
	x.Left = y.Right
	if y.Right != nil {
		y.Right.Parent = x
	}
	y.Parent = x.Parent
	if x.Parent != nil {
		if x.Parent.Right == x {
			x.Parent.Right = y
		} else {
			x.Parent.Left = y
		}
	} else {
		t.Root = y
	}
	y.Right = x
	x.Parent = y
}

func (t *RBTree) insertFixup(z0 *RBNode) {
	z := z0
	for z.Parent != nil {
		p := z.Parent
		if p.Color == RBBlack {
			break
		}
		g := p.Parent
		if p == g.Left {
			u := g.Right
			if isRed(u) {
				p.Color = RBBlack
				u.Color = RBBlack
				g.Color = RBRed
				z = g
			} else {
				if z == p.Right {
					z = p
					t.rotateLeft(z)
				}
				pp := z.Parent
				gg := pp.Parent
				pp.Color = RBBlack
				gg.Color = RBRed
				t.rotateRight(gg)
			}
		} else {
			u := g.Left
			if isRed(u) {
				p.Color = RBBlack
				u.Color = RBBlack
				g.Color = RBRed
				z = g
			} else {
				if z == p.Left {
					z = p
					t.rotateRight(z)
				}
				pp := z.Parent
				gg := pp.Parent
				pp.Color = RBBlack
				gg.Color = RBRed
				t.rotateLeft(gg)
			}
		}
	}
	t.Root.Color = RBBlack
}

// Put 插入或替换一条编码条目（复制输入）。
func (t *RBTree) Put(encKey, value []byte) {
	var parent *RBNode
	cur := t.Root
	for cur != nil {
		c := CompareEncoded(encKey, cur.Key)
		if c == 0 {
			t.ApproxSize -= len(cur.Value)
			nv := append([]byte(nil), value...)
			cur.Value = nv
			t.ApproxSize += len(nv)
			return
		}
		parent = cur
		if c < 0 {
			cur = cur.Left
		} else {
			cur = cur.Right
		}
	}
	z := &RBNode{
		Key:    append([]byte(nil), encKey...),
		Value:  append([]byte(nil), value...),
		Color:  RBRed,
		Parent: parent,
	}
	if parent != nil {
		if CompareEncoded(encKey, parent.Key) < 0 {
			parent.Left = z
		} else {
			parent.Right = z
		}
	} else {
		t.Root = z
	}
	t.insertFixup(z)
	t.Len++
	t.ApproxSize += len(z.Key) + len(z.Value) + rbNodeOverhead
}

// RBMinimum 返回子树最小节点。
func RBMinimum(sub *RBNode) *RBNode {
	cur := sub
	for cur != nil && cur.Left != nil {
		cur = cur.Left
	}
	return cur
}

// RBSuccessor 返回中序后继。
func RBSuccessor(n *RBNode) *RBNode {
	if n == nil {
		return nil
	}
	if n.Right != nil {
		return RBMinimum(n.Right)
	}
	cur := n
	p := cur.Parent
	for p != nil {
		if p.Left == cur {
			return p
		}
		cur = p
		p = p.Parent
	}
	return nil
}

// FindGreaterOrEqual 返回键 >= encKey 的最小节点。
func (t *RBTree) FindGreaterOrEqual(encKey []byte) *RBNode {
	cur := t.Root
	var cand *RBNode
	for cur != nil {
		if CompareEncoded(cur.Key, encKey) >= 0 {
			cand = cur
			cur = cur.Left
		} else {
			cur = cur.Right
		}
	}
	return cand
}

// Get 查找 userKey 在 snapshot 下可见的最新版本（借用切片）。
func (t *RBTree) Get(userKey []byte, snapshot SequenceNum) (VersionHit, bool) {
	seek := encodeUserSeek(userKey)
	cur := t.FindGreaterOrEqual(seek)
	for cur != nil {
		d, err := DecodeInternalKeyBorrowed(cur.Key)
		if err != nil || string(d.UserKey) != string(userKey) {
			break
		}
		if d.Seq <= snapshot {
			return VersionHit{EncKey: cur.Key, Value: cur.Value, Seq: d.Seq, Kind: d.Kind}, true
		}
		cur = RBSuccessor(cur)
	}
	return VersionHit{}, false
}

// IsShadowed 判断可见版本链是否终结于墓碑。
func (t *RBTree) IsShadowed(userKey []byte, snapshot SequenceNum) bool {
	seek := encodeUserSeek(userKey)
	cur := t.FindGreaterOrEqual(seek)
	for cur != nil {
		d, err := DecodeInternalKeyBorrowed(cur.Key)
		if err != nil {
			return false
		}
		if string(d.UserKey) != string(userKey) {
			return false
		}
		if d.Seq > snapshot {
			cur = RBSuccessor(cur)
			continue
		}
		switch d.Kind {
		case KindSet:
			return false
		case KindMerge:
			cur = RBSuccessor(cur)
		case KindDel, KindSingleDel, KindDeleteSized:
			return true
		default:
			cur = RBSuccessor(cur)
		}
	}
	return false
}

// RBTreeIterator 是按内部键序前进的游标。
type RBTreeIterator struct {
	tree *RBTree
	cur  *RBNode
}

func (t *RBTree) Iterator() *RBTreeIterator {
	return &RBTreeIterator{tree: t, cur: RBMinimum(t.Root)}
}

func (it *RBTreeIterator) SeekToFirst() { it.cur = RBMinimum(it.tree.Root) }
func (it *RBTreeIterator) Seek(encKey []byte) {
	it.cur = it.tree.FindGreaterOrEqual(encKey)
}
func (it *RBTreeIterator) Valid() bool { return it.cur != nil }
func (it *RBTreeIterator) Next() {
	if it.cur != nil {
		it.cur = RBSuccessor(it.cur)
	}
}
func (it *RBTreeIterator) Key() []byte   { return it.cur.Key }
func (it *RBTreeIterator) Value() []byte { return it.cur.Value }

// CheckInvariants 校验红黑树 + BST + 计数不变量。
func (t *RBTree) CheckInvariants() error {
	if t.Root != nil {
		if t.Root.Color != RBBlack || t.Root.Parent != nil {
			return ErrRBInvariant
		}
	} else {
		if t.Len != 0 || t.ApproxSize != 0 {
			return ErrRBInvariant
		}
		return nil
	}
	count := 0
	bytes := 0
	var prev []byte
	var check func(n *RBNode, parent *RBNode) (int, error)
	check = func(n *RBNode, parent *RBNode) (int, error) {
		if n == nil {
			return 1, nil
		}
		if n.Parent != parent {
			return 0, ErrRBInvariant
		}
		if n.Color == RBRed && (isRed(n.Left) || isRed(n.Right)) {
			return 0, ErrRBInvariant
		}
		lbh, err := check(n.Left, n)
		if err != nil {
			return 0, err
		}
		if prev != nil && CompareEncoded(prev, n.Key) >= 0 {
			return 0, ErrRBInvariant
		}
		prev = n.Key
		count++
		bytes += len(n.Key) + len(n.Value) + rbNodeOverhead
		rbh, err := check(n.Right, n)
		if err != nil {
			return 0, err
		}
		if lbh != rbh {
			return 0, ErrRBInvariant
		}
		if n.Color == RBBlack {
			return lbh + 1, nil
		}
		return lbh, nil
	}
	if _, err := check(t.Root, nil); err != nil {
		return err
	}
	if count != t.Len || bytes != t.ApproxSize {
		return ErrRBInvariant
	}
	return nil
}
