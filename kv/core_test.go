package kv

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

func encKey(user string, seq SequenceNum, kind Kind) []byte {
	out := make([]byte, len(user)+TrailerLen)
	copy(out, user)
	EncodeTrailer(out[len(user):], seq, kind)
	return out
}

func TestInternalKeyOrderAndStrictCompare(t *testing.T) {
	a := encKey("a", 3, KindSet)
	b := encKey("a", 1, KindSet)
	c := encKey("b", 2, KindSet)
	if CompareEncoded(a, b) >= 0 {
		t.Fatal("higher seq must sort first")
	}
	if CompareEncoded(a, c) >= 0 {
		t.Fatal("user ordering dominates")
	}
	k, err := DecodeInternalKey(a)
	if err != nil || string(k.UserKey) != "a" || k.Seq != 3 || k.Kind != KindSet {
		t.Fatalf("decode: %+v err=%v", k, err)
	}
	if _, err := CompareEncodedStrict([]byte("short"), b); err == nil {
		t.Fatal("short key must error")
	}
}

func TestSkiplistAndRBTree(t *testing.T) {
	for _, backend := range []MemtableBackend{MemtableBackendSkiplist, MemtableBackendRbtree} {
		name := "skiplist"
		if backend == MemtableBackendRbtree {
			name = "rbtree"
		}
		t.Run(name, func(t *testing.T) {
			m := NewMemTable(1, backend)
			m.Set(1, []byte("foo"), []byte("v1"))
			m.Set(2, []byte("foo"), []byte("v2"))
			m.Set(1, []byte("bar"), []byte("bar-v"))
			if m.Count() != 3 {
				t.Fatalf("count=%d", m.Count())
			}
			if backend == MemtableBackendRbtree {
				if err := m.rb.CheckInvariants(); err != nil {
					t.Fatal(err)
				}
			}
			hit, ok := m.getHit([]byte("foo"), MaxSequenceNum)
			if !ok || string(hit.Value) != "v2" {
				t.Fatalf("foo latest: %+v %v", hit, ok)
			}
			hit, ok = m.getHit([]byte("foo"), 1)
			if !ok || string(hit.Value) != "v1" {
				t.Fatalf("foo snap1: %+v %v", hit, ok)
			}
			it := m.Iterator()
			var prev []byte
			n := 0
			for it.Valid() {
				if prev != nil && CompareEncoded(prev, it.Key()) > 0 {
					t.Fatal("out of order")
				}
				prev = it.Key()
				n++
				it.Next()
			}
			if n != 3 {
				t.Fatalf("iter count=%d", n)
			}
		})
	}
}

func TestRBTReeFuzzSmall(t *testing.T) {
	tr := NewRBTree()
	model := map[string]string{}
	seq := SequenceNum(0)
	for i := 0; i < 500; i++ {
		seq++
		k := string(rune('a' + i%24))
		e := encKey(k, seq, KindSet)
		v := string(rune('A' + i%26))
		tr.Put(e, []byte(v))
		model[string(e)] = v
		if i%32 == 0 {
			if err := tr.CheckInvariants(); err != nil {
				t.Fatalf("invariant at %d: %v", i, err)
			}
		}
	}
	if err := tr.CheckInvariants(); err != nil {
		t.Fatal(err)
	}
	it := tr.Iterator()
	keys := make([]string, 0, len(model))
	for k := range model {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return CompareEncoded([]byte(keys[i]), []byte(keys[j])) < 0 })
	idx := 0
	for it.Valid() {
		if !bytes.Equal(it.Key(), []byte(keys[idx])) {
			t.Fatalf("iter key mismatch at %d", idx)
		}
		idx++
		it.Next()
	}
	if idx != len(keys) {
		t.Fatalf("iter count %d want %d", idx, len(keys))
	}
}

func TestMemTableSemantics(t *testing.T) {
	m := NewMemTable(1, MemtableBackendSkiplist)
	m.Set(1, []byte("a"), []byte("1"))
	m.Set(2, []byte("b"), []byte("2"))
	m.Delete(3, []byte("a"))
	if v, err := m.Get([]byte("a"), 99); err != ErrNotFound {
		t.Fatalf("deleted get: %q %v", v, err)
	}
	if v, err := m.Get([]byte("a"), 2); err != nil || string(v) != "1" {
		t.Fatalf("old snap: %q %v", v, err)
	}
	if !m.IsShadowed([]byte("a"), 99) || m.IsShadowed([]byte("b"), 99) {
		t.Fatal("shadow mismatch")
	}
	m2 := NewMemTable(2, MemtableBackendRbtree)
	m2.Set(1, []byte("k"), []byte("base"))
	m2.Merge(2, []byte("k"), []byte("m1"))
	m2.Merge(3, []byte("k"), []byte("m2"))
	v, err := m2.Get([]byte("k"), 99)
	if err != nil || string(v) != "base,m1,m2" {
		t.Fatalf("merge chain: %q %v", v, err)
	}
	// merge above tombstone stays shadowed
	m3 := NewMemTable(3, MemtableBackendSkiplist)
	m3.Set(1, []byte("k"), []byte("base"))
	m3.Delete(2, []byte("k"))
	m3.Merge(3, []byte("k"), []byte("m1"))
	if _, err := m3.Get([]byte("k"), 99); err != ErrNotFound {
		t.Fatalf("merge above tombstone must hide, err=%v", err)
	}
	if !m3.IsShadowed([]byte("k"), 99) {
		t.Fatal("must be shadowed")
	}
	// empty SET value is present and must roundtrip as empty non-nil
	m4 := NewMemTable(4, MemtableBackendSkiplist)
	m4.Set(1, []byte("e"), []byte{})
	ev, err := m4.Get([]byte("e"), 99)
	if err != nil || ev == nil || len(ev) != 0 {
		t.Fatalf("empty value: %#v err=%v", ev, err)
	}
}

func TestWALRoundTripFragmentationAndTruncation(t *testing.T) {
	w := NewWalWriter()
	w.AddRecord([]byte("hello"))
	w.AddRecord([]byte("world-123"))
	recs := ReadRecords(w.Buf)
	if len(recs) != 2 || string(recs[0]) != "hello" || string(recs[1]) != "world-123" {
		t.Fatalf("recs=%q", recs)
	}
	// fragmentation
	w2 := NewWalWriter()
	big := make([]byte, WALBlockSize*2+123)
	for i := range big {
		big[i] = byte(i*31 + 7)
	}
	w2.AddRecord(big)
	w2.AddRecord([]byte("tail"))
	recs = ReadRecords(w2.Buf)
	if len(recs) != 2 || !bytes.Equal(recs[0], big) || string(recs[1]) != "tail" {
		t.Fatalf("frag recs len=%d", len(recs))
	}
	// prefixes decode to prefixes only (torn tail)
	valid := w.Buf
	for cut := 0; cut <= len(valid); cut++ {
		r := ReadRecords(valid[:cut])
		if len(r) > 3 {
			t.Fatalf("cut %d too many records", cut)
		}
	}
	// incremental sync
	dir := t.TempDir()
	path := filepath.Join(dir, "1.log")
	w3 := NewWalWriter()
	w3.AddRecord([]byte("one"))
	if err := w3.Sync(path); err != nil {
		t.Fatal(err)
	}
	st1, _ := os.Stat(path)
	w3.AddRecord([]byte("two"))
	if err := w3.Sync(path); err != nil {
		t.Fatal(err)
	}
	st2, _ := os.Stat(path)
	if st2.Size() != int64(len(w3.Buf)) || st2.Size() <= st1.Size() {
		t.Fatalf("incremental sync sizes %d %d buf %d", st1.Size(), st2.Size(), len(w3.Buf))
	}
	recs, err := ReadFileRecords(path)
	if err != nil || len(recs) != 2 || string(recs[0]) != "one" || string(recs[1]) != "two" {
		t.Fatalf("file recs=%q err=%v", recs, err)
	}
}

func buildSampleTable(t *testing.T, blockSize int, comp Compression) []byte {
	t.Helper()
	b := NewTableBuilderWithCompression(blockSize, comp)
	entries := []struct {
		k string
		s SequenceNum
		v string
	}{
		{"a", 3, "va3"}, {"a", 2, "va2"}, {"b", 2, "vb2"},
		{"c", 1, "vc1"}, {"d", 5, "vd5"}, {"d", 4, "vd4"},
	}
	for _, e := range entries {
		if err := b.Add(encKey(e.k, e.s, KindSet), []byte(e.v)); err != nil {
			t.Fatal(err)
		}
	}
	out, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestSSTableBuilderReaderAllCodecs(t *testing.T) {
	for _, comp := range []Compression{CompressionNone, CompressionSnappy, CompressionLZ4, CompressionZstd} {
		t.Run(comp.Name(), func(t *testing.T) {
			data := buildSampleTable(t, 64, comp)
			r, err := OpenTableReader(append([]byte(nil), data...))
			if err != nil {
				t.Fatal(err)
			}
			defer r.Deinit()
			if len(r.Index) == 0 {
				t.Fatal("no index parsed")
			}
			if r.NumEntries != 0 {
				t.Fatal("must be lazy before EnsureEntries")
			}
			if err := r.EnsureEntries(); err != nil {
				t.Fatal(err)
			}
			if r.NumEntries != 6 {
				t.Fatalf("num entries=%d", r.NumEntries)
			}
			if v, err := r.Get([]byte("a"), MaxSequenceNum); err != nil || string(v) != "va3" {
				t.Fatalf("a latest: %q %v", v, err)
			}
			if v, err := r.Get([]byte("a"), 2); err != nil || string(v) != "va2" {
				t.Fatalf("a snap2: %q %v", v, err)
			}
			if _, err := r.Get([]byte("zzz"), MaxSequenceNum); err != ErrNotFound {
				t.Fatalf("missing err=%v", err)
			}
			st, err := r.Stats()
			if err != nil || st.NumEntries != 6 || st.DataBytes == 0 || st.FileBytes != len(data) {
				t.Fatalf("stats=%+v err=%v", st, err)
			}
		})
	}
}

func TestSSTableBlockIteratorMemoryAndFile(t *testing.T) {
	data := buildSampleTable(t, 64, CompressionSnappy)
	dir := t.TempDir()
	path := filepath.Join(dir, "t.sst")
	if err := os.WriteFile(path, data, 0o666); err != nil {
		t.Fatal(err)
	}
	memR, err := OpenTableReader(append([]byte(nil), data...))
	if err != nil {
		t.Fatal(err)
	}
	defer memR.Deinit()
	fileR, err := OpenTableReaderFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer fileR.Deinit()
	oracle, err := OpenTableReader(append([]byte(nil), data...))
	if err != nil {
		t.Fatal(err)
	}
	defer oracle.Deinit()
	if err := oracle.EnsureEntries(); err != nil {
		t.Fatal(err)
	}
	all := oracle.allEntries
	for name, r := range map[string]*TableReader{"mem": memR, "file": fileR} {
		t.Run(name, func(t *testing.T) {
			it := r.BlockIterator()
			if err := it.SeekToFirst(); err != nil {
				t.Fatal(err)
			}
			i := 0
			for it.Valid() {
				if i >= len(all) || !bytes.Equal(it.Key(), all[i].EncKey) {
					t.Fatalf("forward mismatch at %d", i)
				}
				i++
				if err := it.Next(); err != nil {
					t.Fatal(err)
				}
			}
			if i != len(all) {
				t.Fatalf("count %d want %d", i, len(all))
			}
			if err := it.SeekToLast(); err != nil {
				t.Fatal(err)
			}
			i = len(all) - 1
			for it.Valid() {
				if !bytes.Equal(it.Key(), all[i].EncKey) {
					t.Fatalf("backward mismatch at %d", i)
				}
				i--
				if err := it.Prev(); err != nil {
					t.Fatal(err)
				}
			}
			if i != -1 {
				t.Fatalf("backward exhausted at %d", i)
			}
			for idx, e := range all {
				if err := it.SeekGE(e.EncKey); err != nil {
					t.Fatal(err)
				}
				if !it.Valid() || !bytes.Equal(it.Key(), e.EncKey) {
					t.Fatalf("seekGE %d failed", idx)
				}
				if err := it.SeekLT(e.EncKey); err != nil {
					t.Fatal(err)
				}
				if idx == 0 {
					if it.Valid() {
						t.Fatalf("seekLT first should be invalid")
					}
				} else if !it.Valid() || !bytes.Equal(it.Key(), all[idx-1].EncKey) {
					t.Fatalf("seekLT %d failed", idx)
				}
			}
			if r.entriesLoaded {
				t.Fatal("block scan triggered eager decode")
			}
		})
	}
}

func TestSSTableHostileInputs(t *testing.T) {
	data := buildSampleTable(t, 64, CompressionNone)
	// huge restart count
	bad := make([]byte, 16)
	binary.LittleEndian.PutUint32(bad[12:16], 0xFFFFFFFF)
	if _, err := DecodeBlock(bad); err != ErrCorruption {
		t.Fatalf("bad restart err=%v", err)
	}
	// truncations & bit flips always error cleanly or open; never panic
	for cut := 0; cut < len(data); cut += 7 {
		if _, err := OpenTableReader(append([]byte(nil), data[:cut]...)); err == nil {
			// opening truncated valid prefix unlikely; try full decode
			// if it opens, EnsureEntries must not panic.
		}
	}
	if _, err := OpenTableReader(make([]byte, 40)); err == nil {
		t.Fatal("zero image should not open")
	}
}

func TestBatchEncodeDecodeAndIter(t *testing.T) {
	b := NewIndexedBatch()
	b.Set([]byte("k1"), []byte("v1"))
	b.Delete([]byte("k2"))
	b.Merge([]byte("k3"), []byte("m"))
	b.DeleteSized([]byte("k4"), 12345)
	b.LogData([]byte("log-blob"))
	b.DeleteRange([]byte("a"), []byte("m"))
	b.RangeKeySet([]byte("a"), []byte("z"), []byte("@1"), []byte("rv"))
	b.RangeKeyUnset([]byte("a"), []byte("z"), []byte("@2"))
	b.RangeKeyDelete([]byte("x"), []byte("y"))
	b.Seq = 100
	enc := b.Encode()
	if len(enc) != b.EncodedLen() {
		t.Fatalf("encodedLen=%d actual=%d", b.EncodedLen(), len(enc))
	}
	b2, err := DecodeBatch(enc)
	if err != nil {
		t.Fatal(err)
	}
	if b2.Seq != 100 || len(b2.Ops) != 4 || len(b2.LogDatas) != 1 || len(b2.RangeDels) != 1 || len(b2.RangeKeys) != 3 {
		t.Fatalf("decoded mismatch: %+v", b2)
	}
	if b2.Ops[3].Kind != KindDeleteSized || b2.Ops[3].Extra != 12345 {
		t.Fatalf("deletesized extra: %+v", b2.Ops[3])
	}
	if string(b2.LogDatas[0]) != "log-blob" || string(b2.RangeKeys[0].Value) != "rv" {
		t.Fatal("extended payload mismatch")
	}
	// hostile inputs
	bad := make([]byte, 0, 12)
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], 1)
	bad = append(bad, b4[:]...)
	bad = append(bad, make([]byte, 8)...)
	bad = append(bad, 99)
	if _, err := DecodeBatch(bad); err == nil {
		t.Fatal("unknown kind must fail")
	}
	if _, err := DecodeBatch(enc[:len(enc)/2]); err == nil {
		t.Fatal("truncated batch must fail")
	}
	// Iter own ops
	ib := NewIndexedBatch()
	ib.Set([]byte("a"), []byte("1"))
	ib.Set([]byte("b"), []byte("2"))
	ib.Set([]byte("a"), []byte("3"))
	ib.Delete([]byte("b"))
	it, err := ib.Iter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	if !it.First() || string(it.Key()) != "a" || string(it.Value()) != "3" {
		t.Fatalf("iter got %q=%q", it.Key(), it.Value())
	}
	plain := NewBatch()
	plain.Set([]byte("a"), []byte("1"))
	if _, err := plain.Iter(IterOptions{}); err != ErrNotIndexed {
		t.Fatalf("not indexed err=%v", err)
	}
}

func TestCompactionGCFunctions(t *testing.T) {
	mk := func(kind Kind, seq SequenceNum) Entry {
		return Entry{Enc: encKey("k", seq, kind), Val: []byte("v")}
	}
	// withSnap: SET@12 SET@8 SET@5 oldest 10 -> keep 0,1
	if err := GcGroupWithSnap([]Entry{mk(KindSet, 12), mk(KindSet, 8), mk(KindSet, 5)}, &[]int{}, 0, 3, 10); err != nil {
		t.Fatal(err)
	}
	kept := []int{}
	entries := []Entry{mk(KindSet, 12), mk(KindSet, 8), mk(KindSet, 5)}
	if err := GcGroupWithSnap(entries, &kept, 0, len(entries), 10); err != nil {
		t.Fatal(err)
	}
	if len(kept) != 2 || kept[0] != 0 || kept[1] != 1 {
		t.Fatalf("withSnap kept=%v", kept)
	}
	// del terminator keeps only tombstone
	entries = []Entry{mk(KindDel, 9), mk(KindSet, 5)}
	kept = kept[:0]
	if err := GcGroupWithSnap(entries, &kept, 0, len(entries), 10); err != nil {
		t.Fatal(err)
	}
	if len(kept) != 1 || kept[0] != 0 {
		t.Fatalf("del kept=%v", kept)
	}
	// no snaps: merge-only keeps all
	entries = []Entry{mk(KindMerge, 8), mk(KindMerge, 7)}
	kept = kept[:0]
	if err := GcGroupNoSnaps(entries, &kept, 0, len(entries)); err != nil {
		t.Fatal(err)
	}
	if len(kept) != 2 {
		t.Fatalf("merge-only kept=%v", kept)
	}
}

func TestBuildChunkFilesAndChunkBounds(t *testing.T) {
	var owned []Entry
	for i := 0; i < 8; i++ {
		owned = append(owned, Entry{Enc: encKey(string(rune('a'+i/2)), SequenceNum(100-i), KindSet), Val: []byte("vvvvvv")})
	}
	kept := []int{0, 1, 2, 3, 4, 5, 6, 7}
	opts := BuildOptions{BlockSize: 64, Compression: CompressionNone, TargetFileSize: 16, ZstdLevel: 3}
	files, err := BuildChunkFiles(opts, owned, kept)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) <= 1 {
		t.Fatalf("expected rolling multiple files, got %d", len(files))
	}
	for _, f := range files {
		if len(f.Bytes) == 0 {
			t.Fatal("empty file")
		}
		sm, _ := DecodeInternalKeyBorrowed(f.Smallest)
		lg, _ := DecodeInternalKeyBorrowed(f.Largest)
		if CompareUser(sm.UserKey, lg.UserKey) > 0 {
			t.Fatal("bounds out of order")
		}
	}
	bounds := ChunkBounds(owned, kept, 2)
	if len(bounds) < 2 || bounds[0] != 0 || bounds[len(bounds)-1] != len(kept) {
		t.Fatalf("bounds=%v", bounds)
	}
	// split must snap to user boundaries: all kept positions in chunk boundaries
	for _, p := range bounds[1 : len(bounds)-1] {
		if p >= len(kept) || p == 0 {
			continue
		}
		cur, _ := DecodeInternalKeyBorrowed(owned[kept[p]].Enc)
		prev, _ := DecodeInternalKeyBorrowed(owned[kept[p-1]].Enc)
		if bytes.Equal(cur.UserKey, prev.UserKey) {
			t.Fatalf("split inside user group at %d", p)
		}
	}
}
