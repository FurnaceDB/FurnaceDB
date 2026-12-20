package kv

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestLazyIteratorEmptyKeyPrevAndSeekLTNil(t *testing.T) {
	newIter := func() *LazyIterator {
		l := NewLazyIterator(LazyIterOptions{Snapshot: MaxSequenceNum, Merger: DefaultMerger}, nil)
		l.AddOwnedEntries([]OwnedEntry{
			{EncKey: encKey("", 1, KindSet), Value: []byte("empty")},
			{EncKey: encKey("a", 1, KindSet), Value: []byte("a")},
		})
		return l
	}
	l := newIter()
	defer l.Close()
	l.SeekToFirst()
	if !l.Valid() || len(l.Key()) != 0 || string(l.Value()) != "empty" {
		t.Fatalf("first=%q/%q valid=%v err=%v", l.Key(), l.Value(), l.Valid(), l.Err())
	}
	l.Prev()
	if l.Valid() || l.Err() != nil {
		t.Fatalf("Prev from empty key wrapped: valid=%v key=%q err=%v", l.Valid(), l.Key(), l.Err())
	}
	l.SeekLT(nil)
	if l.Valid() || l.Err() != nil {
		t.Fatalf("SeekLT(nil) = valid=%v key=%q err=%v, want none", l.Valid(), l.Key(), l.Err())
	}
	l.SeekToFirst()
	l.Next()
	if !l.Valid() || string(l.Key()) != "a" {
		t.Fatalf("next=%q valid=%v", l.Key(), l.Valid())
	}
	l.Prev()
	if !l.Valid() || len(l.Key()) != 0 {
		t.Fatalf("Prev back to empty=%q valid=%v err=%v", l.Key(), l.Valid(), l.Err())
	}
	// Eager iterator has the same semantics for SeekLT(nil).
	e, err := NewEagerDBIterator([]BorrowedEntry{
		{EncKey: encKey("", 1, KindSet), Value: []byte("empty")},
		{EncKey: encKey("a", 1, KindSet), Value: []byte("a")},
	}, IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Deinit()
	e.SeekLT(nil)
	if e.Valid() {
		t.Fatalf("eager SeekLT(nil) = %q, want none", e.Key())
	}
}

func TestEagerIteratorDefaultOptionsSeeLatest(t *testing.T) {
	it, err := NewEagerDBIterator([]BorrowedEntry{
		{EncKey: encKey("k", 5, KindSet), Value: []byte("v")},
	}, IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	it.SeekToFirst()
	if !it.Valid() || string(it.Key()) != "k" || string(it.Value()) != "v" {
		t.Fatalf("default eager iterator valid=%v key=%q val=%q err=%v", it.Valid(), it.Key(), it.Value(), it.Err())
	}
}

func TestMemtableApproxSizeIncludesNodeOverhead(t *testing.T) {
	for _, backend := range []MemtableBackend{MemtableBackendSkiplist, MemtableBackendRbtree} {
		m := NewMemTable(1, backend)
		m.Set(1, []byte("k"), []byte("v"))
		overhead := skipNodeOverhead
		if backend == MemtableBackendRbtree {
			overhead = rbNodeOverhead
		}
		want := len("k") + TrailerLen + len("v") + overhead
		if m.ApproxSize() != want {
			t.Fatalf("backend %d approximate size=%d want %d", backend, m.ApproxSize(), want)
		}
		if backend == MemtableBackendRbtree {
			if err := m.rb.CheckInvariants(); err != nil {
				t.Fatalf("rbtree invariant: %v", err)
			}
		}
	}
}

func TestZstdDecodeRejectsOutputBeyondDeclaredLength(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), 2<<20)
	comp, err := Compress(CompressionZstd, payload)
	if err != nil {
		t.Fatal(err)
	}
	n, vlen, err := DecodeUvarint(comp)
	if err != nil || int(n) != len(payload) {
		t.Fatalf("prefix len=%d want=%d err=%v", n, len(payload), err)
	}
	// Declare 1 byte while keeping a frame that expands to 2 MiB.
	evil := append([]byte{1}, comp[vlen:]...)
	if _, err := zstdDecode(evil); !errors.Is(err, ErrCorruption) {
		t.Fatalf("zstdDecode(expanding frame) = %v, want ErrCorruption", err)
	}
}

func TestDeleteRangeEmptyEndIsNoOpAndSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteRange([]byte("a"), []byte{}); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteRange([]byte("b"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	if got, err := db.Get([]byte("k")); err != nil || string(got) != "v" {
		t.Fatalf("k=%q err=%v", got, err)
	}
	if err := db.Set([]byte("z"), []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for k, want := range map[string]string{"k": "v", "z": "ok"} {
		if got, err := db2.Get([]byte(k)); err != nil || string(got) != want {
			t.Fatalf("after reopen %s=%q err=%v", k, got, err)
		}
	}
}

func TestDBClosedMethodsReturnErrClosedOrSafeZero(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	fileNum := uint64(1)
	if infos, err := db.SSTables(); err == nil && len(infos) > 0 {
		fileNum = infos[0].FileNum
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.GetCachedReader(fileNum); !errors.Is(err, ErrClosed) {
		t.Fatalf("GetCachedReader after close = %v, want ErrClosed", err)
	}
	if _, err := db.SSTables(); !errors.Is(err, ErrClosed) {
		t.Fatalf("SSTables after close = %v, want ErrClosed", err)
	}
	if _, err := db.EstimateDiskUsage(nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("EstimateDiskUsage after close = %v, want ErrClosed", err)
	}
	if _, err := db.DiskSpaceUsage(); !errors.Is(err, ErrClosed) {
		t.Fatalf("DiskSpaceUsage after close = %v, want ErrClosed", err)
	}
	if err := db.TryLock([]byte("k"), 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryLock after close = %v, want ErrClosed", err)
	}
	if err := db.RegisterTxn(1, 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("RegisterTxn after close = %v, want ErrClosed", err)
	}
	if err := db.CheckUniquePending([]byte("u"), 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("CheckUniquePending after close = %v, want ErrClosed", err)
	}
	if err := db.ClaimUnique([]byte("u"), 1, 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("ClaimUnique after close = %v, want ErrClosed", err)
	}
	if db.LockedByOther([]byte("k"), 1) || db.HasConflict(0, []byte("k")) || db.RangeConflicted(0) {
		t.Fatal("read-only txn hook returned true after close")
	}
	db.UnregisterTxn(1)
	db.TruncateUniquePending(1, 0)
	db.NoteWriteConflict()
	if st := db.TableStats(); st.NumFiles != 0 || st.NumEntries != 0 || st.TotalBytes != 0 {
		t.Fatalf("TableStats after close = %+v", st)
	}
	_ = db.GetMetrics()
	if db.NextTxnID() != 0 {
		t.Fatal("NextTxnID after close should be 0")
	}
}

func TestBlockCacheZeroCapacityStaysBounded(t *testing.T) {
	c := NewBlockCache(0)
	c.Insert([]byte("k1"), []byte("v1"))
	c.Insert([]byte("k2"), []byte("v2"))
	if len(c.entries) != 1 {
		t.Fatalf("capacity-0 cache entries=%d, want 1", len(c.entries))
	}
	if _, ok := c.Lookup([]byte("k2")); !ok {
		t.Fatal("latest entry missing")
	}
}

func TestInvalidRangeKeyDoesNotPoisonWAL(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.RangeKeySet([]byte("z"), []byte("a"), []byte("@1"), []byte("rv")); !errors.Is(err, ErrEmptyRange) {
		t.Fatalf("RangeKeySet empty = %v, want ErrEmptyRange", err)
	}
	b := NewBatch()
	b.RangeKeyUnset([]byte("b"), []byte("a"), []byte("@1"))
	if err := db.Apply(b); !errors.Is(err, ErrEmptyRange) {
		t.Fatalf("Apply invalid RangeKeyUnset = %v, want ErrEmptyRange", err)
	}
	b2 := NewBatch()
	b2.RangeKeyDelete([]byte("a"), []byte("a"))
	if err := db.Apply(b2); !errors.Is(err, ErrEmptyRange) {
		t.Fatalf("Apply invalid RangeKeyDelete = %v, want ErrEmptyRange", err)
	}
	if got, err := db.Get([]byte("k")); err != nil || string(got) != "v" {
		t.Fatalf("k after rejected range key=%q err=%v", got, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen after rejected range keys: %v", err)
	}
	defer db2.Close()
	if got, err := db2.Get([]byte("k")); err != nil || string(got) != "v" {
		t.Fatalf("k after reopen=%q err=%v", got, err)
	}
}

func TestStaleWALReplayDoesNotResurrectMergeOperands(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("k"), []byte("base")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Merge([]byte("k"), []byte("m")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := db2.Get([]byte("k")); err != nil || string(got) != "base,m" {
		t.Fatalf("reopened merge k=%q err=%v", got, err)
	}
	if err := db2.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	// Old WAL images replayed into the flushed memtable must be gone.
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".log") {
			t.Fatalf("stale WAL left after flush: %s", e.Name())
		}
	}
	db3, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	got, err := db3.Get([]byte("k"))
	if err != nil || string(got) != "base,m" {
		t.Fatalf("after second reopen Get=%q err=%v, want base,m", got, err)
	}
	it, err := db3.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	it.SeekGE([]byte("k"))
	if !it.Valid() || string(it.Value()) != "base,m" {
		t.Fatalf("after second reopen iter=%q valid=%v err=%v", it.Value(), it.Valid(), it.Err())
	}
}

func TestBatchSetAndDeleteRangeHidesSameBatchSet(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	if err := db.Set([]byte("old"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	b := NewBatch()
	b.Set([]byte("new"), []byte("2"))
	b.Set([]byte("old"), []byte("3"))
	b.DeleteRange([]byte("a"), []byte("z"))
	if err := db.Apply(b); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"new", "old"} {
		if _, ok := getStr(t, db, k); ok {
			t.Fatalf("%s survived range delete in same batch", k)
		}
	}
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	it.SeekToFirst()
	if it.Valid() {
		t.Fatalf("iterator sees %q after range delete", it.Key())
	}
	it.Deinit()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"new", "old"} {
		if _, ok := getStr(t, db, k); ok {
			t.Fatalf("%s resurrected after flush/compact", k)
		}
	}
}

func TestZstdLevelZeroMatchesLevelOne(t *testing.T) {
	// Compaction/table-build projection must not remap 0 to a different
	// default than the encode clamp (both mean level 1).
	_, lvl := (BuildOptions{ZstdLevel: 0}).toBuilderOptions()
	if lvl != 0 {
		t.Fatalf("toBuilderOptions level 0 -> %d, want raw 0 (clamped at encode)", lvl)
	}
	data := bytes.Repeat([]byte("compressible"), 100)
	a, err := zstdEncodeLevel(data, 0)
	if err != nil {
		t.Fatal(err)
	}
	b, err := zstdEncodeLevel(data, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("zstd level 0 does not clamp to level 1")
	}
}
