// batch.go 对应 Zig: src/kv/batch.zig
package kv

import (
	"encoding/binary"
)

// Op 是 Batch 内一条点操作。
type Op struct {
	Kind  Kind
	Key   []byte
	Value []byte
	Extra uint64 // DeleteSized 删除的值大小提示（advisory）
}

// IsTombstone 判断是否墓碑类点操作。
func (o *Op) IsTombstone() bool {
	return o.Kind == KindDel || o.Kind == KindSingleDel || o.Kind == KindDeleteSized
}

// Deinit 兼容释放（Go GC）。
func (o *Op) Deinit() {}

// RangeDelOp 是 Batch 内 [Start, End) 范围墓碑。
type RangeDelOp struct {
	Start []byte
	End   []byte
}

// Deinit 兼容释放（Go GC）。
func (r *RangeDelOp) Deinit() {}

// RangeKeyOp 是 Batch 内 range-key 更新。
type RangeKeyOp struct {
	Kind   uint8 // 1=set,2=unset,3=del
	Start  []byte
	End    []byte
	Suffix []byte
	Value  []byte
}

// Deinit 兼容释放（Go GC）。
func (r *RangeKeyOp) Deinit() {}

// Batch 是一组原子变更（Pebble WriteBatch 类比）。
type Batch struct {
	Ops       []Op
	LogDatas  [][]byte
	RangeDels []RangeDelOp
	RangeKeys []RangeKeyOp
	Seq       SequenceNum // 提交时分配；0 表示未分配
	Indexed   bool
}

// NewBatch 返回空 batch（不可自身迭代）。
func NewBatch() *Batch { return &Batch{} }

// NewIndexedBatch 返回可读/可迭代的 batch。
func NewIndexedBatch() *Batch { return &Batch{Indexed: true} }

// Deinit 兼容释放（Go GC）。
func (b *Batch) Deinit() {}

// Reset 清空操作保留容量。
func (b *Batch) Reset() {
	b.Ops = b.Ops[:0]
	b.LogDatas = b.LogDatas[:0]
	b.RangeDels = b.RangeDels[:0]
	b.RangeKeys = b.RangeKeys[:0]
	b.Seq = 0
}

// Len 返回点/范围/range-key 操作总数。
func (b *Batch) Len() int {
	return len(b.Ops) + len(b.RangeDels) + len(b.RangeKeys)
}

// IsEmpty 返回是否无任何变更（含 LogData）。
func (b *Batch) IsEmpty() bool {
	return len(b.Ops) == 0 && len(b.RangeDels) == 0 && len(b.RangeKeys) == 0 && len(b.LogDatas) == 0
}

// PointLen 返回点操作数。
func (b *Batch) PointLen() int { return len(b.Ops) }

// Set 追加 SET。
func (b *Batch) Set(key, value []byte) {
	b.Ops = append(b.Ops, Op{
		Kind:  KindSet,
		Key:   append([]byte(nil), key...),
		Value: cloneBytesPresent(value),
	})
}

// Delete 追加 DEL 墓碑。
func (b *Batch) Delete(key []byte) {
	b.Ops = append(b.Ops, Op{Kind: KindDel, Key: append([]byte(nil), key...), Value: []byte{}})
}

// SingleDelete 追加 SINGLEDEL 墓碑。
func (b *Batch) SingleDelete(key []byte) {
	b.Ops = append(b.Ops, Op{Kind: KindSingleDel, Key: append([]byte(nil), key...), Value: []byte{}})
}

// DeleteSized 追加带大小提示的墓碑。
func (b *Batch) DeleteSized(key []byte, valueSize uint64) {
	b.Ops = append(b.Ops, Op{Kind: KindDeleteSized, Key: append([]byte(nil), key...), Value: []byte{}, Extra: valueSize})
}

// Merge 追加 MERGE 操作数。
func (b *Batch) Merge(key, value []byte) {
	b.Ops = append(b.Ops, Op{Kind: KindMerge, Key: append([]byte(nil), key...), Value: cloneBytesPresent(value)})
}

// LogData 追加仅 WAL 的负载（不写入 memtable/SST）。
func (b *Batch) LogData(data []byte) {
	b.LogDatas = append(b.LogDatas, append([]byte(nil), data...))
}

// DeleteRange 追加真正的范围墓碑。
func (b *Batch) DeleteRange(start, end []byte) {
	b.RangeDels = append(b.RangeDels, RangeDelOp{
		Start: cloneBytesPresent(start),
		End:   cloneBytesPresent(end),
	})
}

// RangeKeySet 追加 range-key SET。
func (b *Batch) RangeKeySet(start, end, suffix, value []byte) {
	b.RangeKeys = append(b.RangeKeys, RangeKeyOp{
		Kind:   1,
		Start:  cloneBytesPresent(start),
		End:    cloneBytesPresent(end),
		Suffix: cloneBytesPresent(suffix),
		Value:  cloneBytesPresent(value),
	})
}

// RangeKeyUnset 追加 range-key UNSET。
func (b *Batch) RangeKeyUnset(start, end, suffix []byte) {
	b.RangeKeys = append(b.RangeKeys, RangeKeyOp{
		Kind:   2,
		Start:  cloneBytesPresent(start),
		End:    cloneBytesPresent(end),
		Suffix: cloneBytesPresent(suffix),
		Value:  []byte{},
	})
}

// RangeKeyDelete 追加 range-key DELETE。
func (b *Batch) RangeKeyDelete(start, end []byte) {
	b.RangeKeys = append(b.RangeKeys, RangeKeyOp{
		Kind:   3,
		Start:  cloneBytesPresent(start),
		End:    cloneBytesPresent(end),
		Suffix: []byte{},
		Value:  []byte{},
	})
}

// Iter 按提交序语义迭代 batch 自身点操作（仅 indexed）。
// 后面操作遮蔽前面；所有点操作对 opts.Snapshot 可见。
func (b *Batch) Iter(opts IterOptions) (*DBIterator, error) {
	if !b.Indexed {
		return nil, ErrNotIndexed
	}
	borrowed := make([]BorrowedEntry, 0, len(b.Ops))
	for idx := range b.Ops {
		o := &b.Ops[idx]
		seq := SequenceNum(idx + 1)
		enc := make([]byte, len(o.Key)+TrailerLen)
		copy(enc, o.Key)
		EncodeTrailer(enc[len(o.Key):], seq, o.Kind)
		borrowed = append(borrowed, BorrowedEntry{EncKey: enc, Value: o.Value})
	}
	o := opts
	o.Snapshot = MaxSequenceNum
	return NewEagerDBIterator(borrowed, o)
}

// GetInBatch 返回 batch 内 key 的最新操作；不存在返回 ok=false。
func (b *Batch) GetInBatch(key []byte) (kind Kind, value []byte, ok bool) {
	for i := len(b.Ops) - 1; i >= 0; i-- {
		o := &b.Ops[i]
		if string(o.Key) == string(key) {
			return o.Kind, o.Value, true
		}
	}
	return 0, nil, false
}

// Encode 返回 batch 的 WAL 编码（点操作+扩展段）。
func (b *Batch) Encode() []byte {
	out := make([]byte, 0, b.EncodedLen())
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], uint32(len(b.Ops)))
	out = append(out, b4[:]...)
	var b8 [8]byte
	binary.LittleEndian.PutUint64(b8[:], uint64(b.Seq))
	out = append(out, b8[:]...)
	for i := range b.Ops {
		o := &b.Ops[i]
		out = append(out, o.Kind.ToU8())
		out = AppendUvarint(out, uint64(len(o.Key)))
		out = append(out, o.Key...)
		if !o.IsTombstone() {
			out = AppendUvarint(out, uint64(len(o.Value)))
			out = append(out, o.Value...)
		} else if o.Kind == KindDeleteSized {
			out = AppendUvarint(out, o.Extra)
		}
	}
	out = AppendUvarint(out, uint64(len(b.LogDatas)))
	for _, d := range b.LogDatas {
		out = AppendUvarint(out, uint64(len(d)))
		out = append(out, d...)
	}
	out = AppendUvarint(out, uint64(len(b.RangeDels)))
	for _, r := range b.RangeDels {
		out = AppendUvarint(out, uint64(len(r.Start)))
		out = append(out, r.Start...)
		out = AppendUvarint(out, uint64(len(r.End)))
		out = append(out, r.End...)
	}
	out = AppendUvarint(out, uint64(len(b.RangeKeys)))
	for _, r := range b.RangeKeys {
		out = append(out, r.Kind)
		out = AppendUvarint(out, uint64(len(r.Start)))
		out = append(out, r.Start...)
		out = AppendUvarint(out, uint64(len(r.End)))
		out = append(out, r.End...)
		out = AppendUvarint(out, uint64(len(r.Suffix)))
		out = append(out, r.Suffix...)
		if r.Kind == 1 {
			out = AppendUvarint(out, uint64(len(r.Value)))
			out = append(out, r.Value...)
		}
	}
	return out
}

// EncodedLen 返回 Encode 输出的精确字节数。
func (b *Batch) EncodedLen() int {
	n := 4 + 8
	for i := range b.Ops {
		o := &b.Ops[i]
		n += 1 + VarintLen(uint64(len(o.Key))) + len(o.Key)
		if !o.IsTombstone() {
			n += VarintLen(uint64(len(o.Value))) + len(o.Value)
		}
		if o.Kind == KindDeleteSized {
			n += VarintLen(o.Extra)
		}
	}
	n += VarintLen(uint64(len(b.LogDatas)))
	for _, d := range b.LogDatas {
		n += VarintLen(uint64(len(d))) + len(d)
	}
	n += VarintLen(uint64(len(b.RangeDels)))
	for _, r := range b.RangeDels {
		n += VarintLen(uint64(len(r.Start))) + len(r.Start)
		n += VarintLen(uint64(len(r.End))) + len(r.End)
	}
	n += VarintLen(uint64(len(b.RangeKeys)))
	for _, r := range b.RangeKeys {
		n += 1 + VarintLen(uint64(len(r.Start))) + len(r.Start)
		n += VarintLen(uint64(len(r.End))) + len(r.End)
		n += VarintLen(uint64(len(r.Suffix))) + len(r.Suffix)
		if r.Kind == 1 {
			n += VarintLen(uint64(len(r.Value))) + len(r.Value)
		}
	}
	return n
}

func readBatchUvarint(data []byte, pos *int) (uint64, error) {
	v, n, err := DecodeUvarint(data[*pos:])
	if err != nil {
		return 0, ErrCorruption
	}
	*pos += n
	return v, nil
}

func readBatchSlice(data []byte, pos *int, length uint64) ([]byte, error) {
	s, err := CheckedSlice(data, *pos, length)
	if err != nil {
		return nil, ErrCorruption
	}
	*pos += len(s)
	return s, nil
}

// DecodeBatch 解码 Encode 产生的 batch（容忍旧前缀/忽略尾部扩展）。
func DecodeBatch(data []byte) (*Batch, error) {
	if len(data) < 12 {
		return nil, ErrCorruption
	}
	n := binary.LittleEndian.Uint32(data[0:4])
	seq := binary.LittleEndian.Uint64(data[4:12])
	pos := 12
	type tmpOp struct {
		kind  Kind
		key   []byte
		value []byte
		extra uint64
	}
	var tmpOps []tmpOp
	for i := uint32(0); i < n; i++ {
		if pos+1 > len(data) {
			return nil, ErrCorruption
		}
		kind := Kind(data[pos])
		switch kind {
		case KindSet, KindMerge, KindDel, KindSingleDel, KindDeleteSized:
		default:
			return nil, ErrCorruption
		}
		pos++
		kl, err := readBatchUvarint(data, &pos)
		if err != nil {
			return nil, err
		}
		ks, err := readBatchSlice(data, &pos, kl)
		if err != nil {
			return nil, err
		}
		var vs []byte
		var extra uint64
		tombstone := kind == KindDel || kind == KindSingleDel || kind == KindDeleteSized
		if !tombstone {
			vl, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			vs, err = readBatchSlice(data, &pos, vl)
			if err != nil {
				return nil, err
			}
		} else if kind == KindDeleteSized {
			xl, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			extra = xl
		}
		tmpOps = append(tmpOps, tmpOp{kind: kind, key: ks, value: vs, extra: extra})
	}
	var tmpLogs [][]byte
	if pos < len(data) {
		nl, err := readBatchUvarint(data, &pos)
		if err != nil {
			return nil, err
		}
		if nl > uint64(len(data)-pos) {
			return nil, ErrCorruption
		}
		for i := uint64(0); i < nl; i++ {
			dl, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			ds, err := readBatchSlice(data, &pos, dl)
			if err != nil {
				return nil, err
			}
			tmpLogs = append(tmpLogs, ds)
		}
	}
	type tmpRange struct{ start, end []byte }
	var tmpDels []tmpRange
	if pos < len(data) {
		nr, err := readBatchUvarint(data, &pos)
		if err != nil {
			return nil, err
		}
		if nr > uint64(len(data)-pos) {
			return nil, ErrCorruption
		}
		for i := uint64(0); i < nr; i++ {
			sl, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			ss, err := readBatchSlice(data, &pos, sl)
			if err != nil {
				return nil, err
			}
			el, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			es, err := readBatchSlice(data, &pos, el)
			if err != nil {
				return nil, err
			}
			tmpDels = append(tmpDels, tmpRange{start: ss, end: es})
		}
	}
	type tmpRK struct {
		kind                      uint8
		start, end, suffix, value []byte
	}
	var tmpRKs []tmpRK
	if pos < len(data) {
		nk, err := readBatchUvarint(data, &pos)
		if err != nil {
			return nil, err
		}
		if nk > uint64(len(data)-pos) {
			return nil, ErrCorruption
		}
		for i := uint64(0); i < nk; i++ {
			if pos+1 > len(data) {
				return nil, ErrCorruption
			}
			rkKind := data[pos]
			if rkKind != 1 && rkKind != 2 && rkKind != 3 {
				return nil, ErrCorruption
			}
			pos++
			sl, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			ss, err := readBatchSlice(data, &pos, sl)
			if err != nil {
				return nil, err
			}
			el, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			es, err := readBatchSlice(data, &pos, el)
			if err != nil {
				return nil, err
			}
			xl, err := readBatchUvarint(data, &pos)
			if err != nil {
				return nil, err
			}
			xs, err := readBatchSlice(data, &pos, xl)
			if err != nil {
				return nil, err
			}
			var vs []byte
			if rkKind == 1 {
				vl, err := readBatchUvarint(data, &pos)
				if err != nil {
					return nil, err
				}
				vs, err = readBatchSlice(data, &pos, vl)
				if err != nil {
					return nil, err
				}
			}
			tmpRKs = append(tmpRKs, tmpRK{kind: rkKind, start: ss, end: es, suffix: xs, value: vs})
		}
	}
	b := &Batch{Seq: SequenceNum(seq)}
	for _, t := range tmpOps {
		b.Ops = append(b.Ops, Op{
			Kind:  t.kind,
			Key:   cloneBytesPresent(t.key),
			Value: cloneBytesPresent(t.value),
			Extra: t.extra,
		})
	}
	for _, d := range tmpLogs {
		b.LogDatas = append(b.LogDatas, cloneBytesPresent(d))
	}
	for _, t := range tmpDels {
		b.RangeDels = append(b.RangeDels, RangeDelOp{Start: cloneBytesPresent(t.start), End: cloneBytesPresent(t.end)})
	}
	for _, t := range tmpRKs {
		b.RangeKeys = append(b.RangeKeys, RangeKeyOp{
			Kind:   t.kind,
			Start:  cloneBytesPresent(t.start),
			End:    cloneBytesPresent(t.end),
			Suffix: cloneBytesPresent(t.suffix),
			Value:  cloneBytesPresent(t.value),
		})
	}
	return b, nil
}
