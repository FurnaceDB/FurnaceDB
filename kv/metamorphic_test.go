package kv

import (
	"bytes"
	"errors"
	"sort"
	"testing"
)

// 对应 Zig: src/kv/metamorphic.zig 的确定性模型对拍（随机操作 + 参考模型）。

type modelVer struct {
	seq   SequenceNum
	kind  Kind
	value []byte
}

type modelRangeKey struct {
	start, end, suffix, value []byte
	seq                       SequenceNum
	kind                      uint8
}

type metaModel struct {
	table     map[string][]modelVer // newest-first
	rangeKeys []modelRangeKey
	nextSeq   SequenceNum
}

func newMetaModel() *metaModel {
	return &metaModel{table: make(map[string][]modelVer), nextSeq: 1}
}

func (m *metaModel) putPoint(seq SequenceNum, kind Kind, key, value []byte) {
	vs := m.table[string(key)]
	nv := modelVer{seq: seq, kind: kind, value: append([]byte(nil), value...)}
	if nv.value == nil {
		nv.value = []byte{}
	}
	m.table[string(key)] = append([]modelVer{nv}, vs...)
}

func (m *metaModel) applyBatch(b *Batch, base SequenceNum) {
	for idx := range b.Ops {
		op := &b.Ops[idx]
		m.putPoint(base+SequenceNum(idx), op.Kind, op.Key, op.Value)
	}
	rseq := base + SequenceNum(len(b.Ops))
	for i := range b.RangeDels {
		rd := &b.RangeDels[i]
		keys := make([]string, 0, len(m.table))
		for k := range m.table {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if CompareUser([]byte(k), rd.Start) >= 0 && CompareUser([]byte(k), rd.End) < 0 {
				m.putPoint(rseq, KindDel, []byte(k), nil)
			}
		}
		rseq++
	}
	for i := range b.RangeKeys {
		rk := &b.RangeKeys[i]
		m.rangeKeys = append(m.rangeKeys, modelRangeKey{
			start:  append([]byte(nil), rk.Start...),
			end:    append([]byte(nil), rk.End...),
			suffix: append([]byte(nil), rk.Suffix...),
			value:  append([]byte(nil), rk.Value...),
			seq:    rseq,
			kind:   rk.Kind,
		})
		rseq++
	}
}

func joinComma(base []byte, hasBase bool, mergesNewestFirst [][]byte) []byte {
	if hasBase {
		out := make([]byte, 0)
		out = append(out, base...)
		for i := len(mergesNewestFirst) - 1; i >= 0; i-- {
			out = append(out, ',')
			out = append(out, mergesNewestFirst[i]...)
		}
		return out
	}
	if len(mergesNewestFirst) == 0 {
		return nil
	}
	out := make([]byte, 0)
	for i := len(mergesNewestFirst) - 1; i >= 0; i-- {
		out = append(out, mergesNewestFirst[i]...)
		if i > 0 {
			out = append(out, ',')
		}
	}
	return out
}

// read 对应模型点读：返回 (value, present)。
func (m *metaModel) read(key []byte, snapshot SequenceNum) ([]byte, bool) {
	list := m.table[string(key)]
	var merges [][]byte
	for _, v := range list {
		if v.seq > snapshot {
			continue
		}
		switch v.kind {
		case KindSet:
			out := make([]byte, 0)
			out = append(out, v.value...)
			for i := len(merges) - 1; i >= 0; i-- {
				out = append(out, ',')
				out = append(out, merges[i]...)
			}
			return out, true
		case KindMerge:
			merges = append(merges, v.value)
		case KindDel, KindSingleDel, KindDeleteSized:
			return nil, false
		default:
		}
	}
	if len(merges) == 0 {
		return nil, false
	}
	out := make([]byte, 0)
	for i := len(merges) - 1; i >= 0; i-- {
		out = append(out, merges[i]...)
		if i > 0 {
			out = append(out, ',')
		}
	}
	return out, true
}

func (m *metaModel) visibleAll(snapshot SequenceNum) [][2][]byte {
	keys := make([]string, 0, len(m.table))
	for k := range m.table {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([][2][]byte, 0)
	for _, k := range keys {
		if v, ok := m.read([]byte(k), snapshot); ok {
			kcp := []byte(k)
			vcp := append([]byte(nil), v...)
			if vcp == nil {
				vcp = []byte{}
			}
			out = append(out, [2][]byte{kcp, vcp})
		}
	}
	return out
}

type metaPrng struct{ state uint64 }

func (p *metaPrng) next() uint64 {
	x := p.state
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	p.state = x
	return x * 2685821657736338717
}
func (p *metaPrng) below(n int) int {
	if n == 0 {
		return 0
	}
	return int(p.next() % uint64(n))
}

func metaKey(nkeys int, p *metaPrng) []byte {
	n := p.below(nkeys)
	return []byte("k" + string([]byte{'0' + byte(n/10), '0' + byte(n%10)}))
}

func metaKeyAt(idx int) []byte {
	return []byte("k" + string([]byte{'0' + byte(idx/10), '0' + byte(idx%10)}))
}

func checkMetaKey(t *testing.T, db *DB, model *metaModel, key []byte, snapshot SequenceNum) {
	t.Helper()
	want, ok := model.read(key, snapshot)
	got, err := db.GetAt(key, snapshot)
	if ok {
		if err != nil {
			t.Fatalf("getAt %q snap %d: unexpected err %v (want %q)", key, snapshot, err, want)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("getAt %q snap %d = %q want %q", key, snapshot, got, want)
		}
	} else {
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("getAt %q snap %d = %q,%v want not found", key, snapshot, got, err)
		}
	}
}

func checkMetaAll(t *testing.T, db *DB, model *metaModel, snapshot SequenceNum) {
	t.Helper()
	want := model.visibleAll(snapshot)
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	it.SeekToFirst()
	idx := 0
	for it.Valid() {
		if idx >= len(want) {
			t.Fatalf("iterator yielded extra %q=%q", it.Key(), it.Value())
		}
		if !bytes.Equal(it.Key(), want[idx][0]) || !bytes.Equal(it.Value(), want[idx][1]) {
			t.Fatalf("iter[%d] = %q/%q want %q/%q", idx, it.Key(), it.Value(), want[idx][0], want[idx][1])
		}
		idx++
		it.Next()
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iter err: %v", err)
	}
	if idx != len(want) {
		t.Fatalf("iter yielded %d want %d", idx, len(want))
	}
}

type heldSnap struct {
	snap Snapshot
	seq  SequenceNum
}

func runMetaSeed(t *testing.T, dirname string, seed uint64, opts Options, nops int) {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	dbClosed := false
	defer func() {
		if !dbClosed {
			_ = db.Close()
		}
	}()
	model := newMetaModel()
	p := &metaPrng{state: seed | 1}
	const nkeys = 16
	var snaps []heldSnap

	for opIdx := 0; opIdx < nops; opIdx++ {
		r := p.below(100)
		switch {
		case r <= 31: // set
			k := metaKey(nkeys, p)
			val := []byte("v" + string(rune('0'+byte(model.nextSeq%10))))
			if p.below(10) == 0 && opts.BlobThresholdBytes > 0 {
				big := make([]byte, 160)
				for i := range big {
					big[i] = byte(65 + p.below(26))
				}
				b := NewBatch()
				b.Set(k, big)
				base := model.nextSeq
				if err := db.Apply(b); err != nil {
					t.Fatalf("seed %d op %d apply: %v", seed, opIdx, err)
				}
				model.applyBatch(b, base)
				model.nextSeq += SequenceNum(b.Len())
			} else {
				b := NewBatch()
				b.Set(k, val)
				base := model.nextSeq
				if err := db.Apply(b); err != nil {
					t.Fatalf("seed %d op %d apply: %v", seed, opIdx, err)
				}
				model.applyBatch(b, base)
				model.nextSeq += SequenceNum(b.Len())
			}
			checkMetaKey(t, db, model, k, model.nextSeq-1)
		case r <= 41: // delete
			k := metaKey(nkeys, p)
			b := NewBatch()
			b.Delete(k)
			base := model.nextSeq
			if err := db.Apply(b); err != nil {
				t.Fatal(err)
			}
			model.applyBatch(b, base)
			model.nextSeq += SequenceNum(b.Len())
		case r <= 51: // merge
			k := metaKey(nkeys, p)
			b := NewBatch()
			b.Merge(k, []byte("m"+string(rune('0'+byte(model.nextSeq%10)))))
			base := model.nextSeq
			if err := db.Apply(b); err != nil {
				t.Fatal(err)
			}
			model.applyBatch(b, base)
			model.nextSeq += SequenceNum(b.Len())
		case r <= 54: // single delete
			k := metaKey(nkeys, p)
			b := NewBatch()
			b.SingleDelete(k)
			base := model.nextSeq
			if err := db.Apply(b); err != nil {
				t.Fatal(err)
			}
			model.applyBatch(b, base)
			model.nextSeq += SequenceNum(b.Len())
		case r <= 59: // delete range
			a := p.below(nkeys)
			b2 := a + 1 + p.below(nkeys-a)
			sa := metaKeyAt(a)
			sb := metaKeyAt(b2)
			b := NewBatch()
			b.DeleteRange(sa, sb)
			base := model.nextSeq
			if err := db.Apply(b); err != nil {
				t.Fatal(err)
			}
			model.applyBatch(b, base)
			model.nextSeq += SequenceNum(b.Len())
		case r <= 65: // small mixed batch
			b := NewBatch()
			cnt := 2 + p.below(3)
			for c := 0; c < cnt; c++ {
				k := metaKey(nkeys, p)
				v := []byte("b" + string(rune('0'+byte(model.nextSeq%10))))
				switch p.below(6) {
				case 0:
					b.Delete(k)
				case 1:
					b.SingleDelete(k)
				case 2:
					b.DeleteSized(k, uint64(len(v)))
				default:
					b.Set(k, v)
				}
			}
			base := model.nextSeq
			if err := db.Apply(b); err != nil {
				t.Fatal(err)
			}
			model.applyBatch(b, base)
			model.nextSeq += SequenceNum(b.Len())
		case r <= 69: // flush
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		case r <= 72: // compact
			if err := db.Compact(nil, nil); err != nil {
				t.Fatal(err)
			}
		case r <= 75: // snapshot
			if len(snaps) >= 2 {
				continue
			}
			s, err := db.NewSnapshot()
			if err != nil {
				t.Fatal(err)
			}
			if s.Seq != model.nextSeq-1 {
				t.Fatalf("snap seq=%d want %d", s.Seq, model.nextSeq-1)
			}
			snaps = append(snaps, heldSnap{snap: *s, seq: s.Seq})
		case r <= 78: // release snapshot
			if len(snaps) == 0 {
				continue
			}
			idx := p.below(len(snaps))
			h := snaps[idx]
			snaps = append(snaps[:idx], snaps[idx+1:]...)
			k := metaKey(nkeys, p)
			checkMetaKey(t, db, model, k, h.seq)
			db.ReleaseSnapshot(&h.snap)
		case r <= 81: // range keys
			a := p.below(nkeys)
			b2 := a + 1 + p.below(nkeys-a)
			sa := metaKeyAt(a)
			sb := metaKeyAt(b2)
			b := NewBatch()
			switch p.below(3) {
			case 0:
				b.RangeKeySet(sa, sb, []byte("@1"), []byte("rv"))
			case 1:
				b.RangeKeyUnset(sa, sb, []byte("@1"))
			default:
				b.RangeKeyDelete(sa, sb)
			}
			base := model.nextSeq
			if err := db.Apply(b); err != nil {
				t.Fatal(err)
			}
			model.applyBatch(b, base)
			model.nextSeq += SequenceNum(b.Len())
		default: // point read verify
			k := metaKey(nkeys, p)
			checkMetaKey(t, db, model, k, model.nextSeq-1)
		}
		if opIdx%200 == 199 {
			checkMetaAll(t, db, model, model.nextSeq-1)
		}
	}
	checkMetaAll(t, db, model, model.nextSeq-1)
	for i := range snaps {
		db.ReleaseSnapshot(&snaps[i].snap)
	}
	snaps = nil
	last := model.nextSeq - 1
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	dbClosed = true
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	checkMetaAll(t, db2, model, last)
}

func TestMetamorphicSeeds(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	seeds := []uint64{12345, 999, 31337, 777, 4242}
	if s := TestSeed(); s != 0 {
		seeds = append(seeds, s|1)
	}
	for _, seed := range seeds {
		seed := seed
		t.Run("seed", func(t *testing.T) {
			opts := TestOptions()
			opts.MemtableSizeBytes = 4096
			opts.TargetFileSize = 4096
			switch seed {
			case 999:
				opts.Compression = CompressionSnappy
				opts.BlobThresholdBytes = 64
			case 31337:
				opts.Compression = CompressionLZ4
				opts.BlobThresholdBytes = 48
				opts.CompactionStyle = CompactionStyleUniversal
			case 777:
				opts.SubcompactionConcurrency = 4
			case 4242:
				opts.MemtableBackend = MemtableBackendRbtree
			}
			runMetaSeed(t, "meta", seed, opts, 600)
		})
	}
}
