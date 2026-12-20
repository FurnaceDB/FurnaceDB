// keys.go 对应 Zig: src/kv/keys.zig
package kv

import (
	"bytes"
	"encoding/binary"
)

// SequenceNum 是 MVCC 序列号（56 位）。
type SequenceNum uint64

const (
	// MaxSequenceNum 是可分配的最大序列号（trailer 高 56 位）。
	MaxSequenceNum SequenceNum = (1 << 56) - 1
	// ZeroSequenceNum 是零序列号。
	ZeroSequenceNum SequenceNum = 0
	// MaxVisibleSeq 是快照/读己之写的哨兵，大于任何已分配序列号。
	MaxVisibleSeq SequenceNum = MaxSequenceNum
)

// Kind 是内部记录类型（与 Pebble InternalKeyKind 子集一致）。
// 非穷举：未知字节值仍用 Kind(v) 保留在编码中。
type Kind uint8

// ToU8 返回 kind 原始字节。
func (k Kind) ToU8() uint8 { return uint8(k) }

const (
	KindSet         Kind = 1
	KindMerge       Kind = 2
	KindDel         Kind = 4
	KindSingleDel   Kind = 5
	KindRangeDel    Kind = 6
	KindDeleteSized Kind = 7
)

// KindFromInt 把原始 trailer 字节转为 Kind（保留未知值）。
func KindFromInt(v uint8) (Kind, bool) { return Kind(v), true }

// CompareUser 按字节序比较两个用户键。
func CompareUser(a, b []byte) int { return bytes.Compare(a, b) }

// TrailerLen 是内部键尾部 trailer 的固定长度。
const TrailerLen = 8

// PackTrailer 打包 (seq, kind) 到 8 字节 trailer 字。
func PackTrailer(seq SequenceNum, kind Kind) uint64 {
	return (uint64(seq) << 8) | uint64(kind)
}

// UnpackTrailer 从 trailer 分解 seq/kind。未知 kind 字节保留原值。
func UnpackTrailer(trailer uint64) (SequenceNum, Kind) {
	return SequenceNum(trailer >> 8), Kind(uint8(trailer))
}

// EncodeTrailer 把小端 trailer 写入 buf 的前 8 字节。
func EncodeTrailer(buf []byte, seq SequenceNum, kind Kind) {
	binary.LittleEndian.PutUint64(buf[:8], PackTrailer(seq, kind))
}

// InternalKey 是“用户键 + 8 字节 trailer”的内部键。
//
// 排序：user asc, seq desc, kind desc。
// 对应 Zig: src/kv/keys.zig InternalKey。
type InternalKey struct {
	UserKey []byte
	Seq     SequenceNum
	Kind    Kind
}

// NewInternalKey 构造内部键，复制 userKey。
func NewInternalKey(userKey []byte, seq SequenceNum, kind Kind) InternalKey {
	u := make([]byte, len(userKey))
	copy(u, userKey)
	return InternalKey{UserKey: u, Seq: seq, Kind: kind}
}

// Clone 返回独立副本。
func (k *InternalKey) Clone() InternalKey {
	u := make([]byte, len(k.UserKey))
	copy(u, k.UserKey)
	return InternalKey{UserKey: u, Seq: k.Seq, Kind: k.Kind}
}

// EncodedLen 返回编码后的长度。
func (k *InternalKey) EncodedLen() int { return len(k.UserKey) + TrailerLen }

// Encode 返回编码后的内部键（持有者拥有结果）。
func (k *InternalKey) Encode() []byte {
	out := make([]byte, k.EncodedLen())
	copy(out, k.UserKey)
	EncodeTrailer(out[len(k.UserKey):], k.Seq, k.Kind)
	return out
}

// DecodeInternalKey 解码并复制 userKey。
func DecodeInternalKey(enc []byte) (InternalKey, error) {
	if len(enc) < TrailerLen {
		return InternalKey{}, ErrCorruption
	}
	ulen := len(enc) - TrailerLen
	trailer := binary.LittleEndian.Uint64(enc[ulen:])
	seq, kind := UnpackTrailer(trailer)
	u := make([]byte, ulen)
	copy(u, enc[:ulen])
	return InternalKey{UserKey: u, Seq: seq, Kind: kind}, nil
}

// DecodeInternalKeyBorrowed 解码但不复制 userKey：UserKey 借用 enc 的底层数组。
func DecodeInternalKeyBorrowed(enc []byte) (InternalKey, error) {
	if len(enc) < TrailerLen {
		return InternalKey{}, ErrCorruption
	}
	ulen := len(enc) - TrailerLen
	trailer := binary.LittleEndian.Uint64(enc[ulen:])
	seq, kind := UnpackTrailer(trailer)
	return InternalKey{UserKey: enc[:ulen], Seq: seq, Kind: kind}, nil
}

// Compare 返回两个内部键的完整内部序比较（-1/0/+1）。
func (k *InternalKey) Compare(b *InternalKey) int {
	if c := CompareUser(k.UserKey, b.UserKey); c != 0 {
		return c
	}
	if k.Seq != b.Seq {
		if k.Seq > b.Seq {
			return -1
		}
		return 1
	}
	if k.Kind == b.Kind {
		return 0
	}
	if k.Kind > b.Kind {
		return -1
	}
	return 1
}

// CompareInternalKey 是 InternalKey.Compare 的包级形式。
func CompareInternalKey(a, b *InternalKey) int { return a.Compare(b) }

// CompareEncoded 比较两个编码后的内部键。解码失败时按 Zig 兼容行为返回 -1/+1。
func CompareEncoded(aEnc, bEnc []byte) int {
	a, ea := DecodeInternalKeyBorrowed(aEnc)
	b, eb := DecodeInternalKeyBorrowed(bEnc)
	if ea != nil {
		return -1
	}
	if eb != nil {
		return 1
	}
	return a.Compare(&b)
}

// CompareEncodedStrict 严格版比较：坏编码返回错误而不是静默排序。
func CompareEncodedStrict(aEnc, bEnc []byte) (int, error) {
	a, err := DecodeInternalKeyBorrowed(aEnc)
	if err != nil {
		return 0, ErrCorruption
	}
	b, err := DecodeInternalKeyBorrowed(bEnc)
	if err != nil {
		return 0, ErrCorruption
	}
	return a.Compare(&b), nil
}

// Visible 判断该键是否在 snapshot 下可见（seq <= snapshot）。
func (k *InternalKey) Visible(snapshot SequenceNum) bool { return k.Seq <= snapshot }

// VersionHit 是一次点查在某层命中的借用版本。
type VersionHit struct {
	EncKey []byte
	Value  []byte
	Seq    SequenceNum
	Kind   Kind
}

// Chain 是一层内的合并链片段（新到旧）。
//
// HasBase 区分“没有 SET 基值”与“SET 基值为空”；HasBase=false 且
// len(Merges)==0 且 !Deleted 表示该层无贡献（需继续向更深层查找）。
type Chain struct {
	Merges     [][]byte
	Base       []byte
	HasBase    bool
	Deleted    bool
	Terminated bool
}

// Deinit 是兼容释放方法（Go GC）。
func (c *Chain) Deinit() {}
