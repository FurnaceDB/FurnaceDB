package kv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func openDB(t *testing.T, opts Options) (*DB, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db != nil {
			_ = db.Close()
		}
	})
	return db, dir
}

func getStr(t *testing.T, db *DB, key string) (string, bool) {
	t.Helper()
	v, err := db.Get([]byte(key))
	if errors.Is(err, ErrNotFound) {
		return "", false
	}
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return string(v), true
}

func TestDBBasicPutGetDeleteReopenWAL(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("a"), []byte("3")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "a"); !ok || v != "3" {
		t.Fatalf("a=%q ok=%v", v, ok)
	}
	if _, ok := getStr(t, db, "b"); ok {
		t.Fatal("b should be deleted")
	}
	if err := db.SyncAll(); err != nil {
		t.Fatal(err)
	}
	// Second SyncAll is a no-op.
	if err := db.SyncAll(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if v, ok := getStr(t, db2, "a"); !ok || v != "3" {
		t.Fatalf("after reopen a=%q ok=%v", v, ok)
	}
	if _, ok := getStr(t, db2, "b"); ok {
		t.Fatal("after reopen b should be absent")
	}
}

func TestDBBatchAtomicAndFlushSST(t *testing.T) {
	db, dir := openDB(t, TestOptions())
	b := NewBatch()
	b.Set([]byte("a"), []byte("1"))
	b.Set([]byte("b"), []byte("2"))
	b.Merge([]byte("c"), []byte("m1"))
	b.Merge([]byte("c"), []byte("m2"))
	b.Delete([]byte("a"))
	if err := db.Apply(b); err != nil {
		t.Fatal(err)
	}
	if _, ok := getStr(t, db, "a"); ok {
		t.Fatal("a deleted")
	}
	if v, ok := getStr(t, db, "b"); !ok || v != "2" {
		t.Fatalf("b=%q", v)
	}
	if v, ok := getStr(t, db, "c"); !ok || v != "m1,m2" {
		t.Fatalf("c=%q", v)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if levels := db.Levels(); levels[0] == 0 && levels[1] == 0 {
		t.Fatal("expected flushed SST")
	}
	// Force compaction and reopen.
	if err := db.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if v, ok := getStr(t, db2, "c"); !ok || v != "m1,m2" {
		t.Fatalf("reopen c=%q", v)
	}
	if _, ok := getStr(t, db2, "a"); ok {
		t.Fatal("a still deleted after reopen")
	}
}

func TestDBIteratorScansBoundsPrefixFilter(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		if err := db.Set([]byte(k), []byte(strings.ToUpper(k))); err != nil {
			t.Fatal(err)
		}
	}
	collect := func(opts IterOptions) []string {
		it, err := db.NewIter(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer it.Deinit()
		var out []string
		it.SeekToFirst()
		for it.Valid() {
			out = append(out, string(it.Key())+"="+string(it.Value()))
			it.Next()
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if got := collect(IterOptions{}); len(got) != 5 || got[0] != "a=A" || got[4] != "e=E" {
		t.Fatalf("full=%v", got)
	}
	if got := collect(IterOptions{Lower: []byte("b"), Upper: []byte("d")}); len(got) != 2 || got[0] != "b=B" || got[1] != "c=C" {
		t.Fatalf("bounds=%v", got)
	}
	if got := collect(IterOptions{Prefix: []byte("c")}); len(got) != 1 || got[0] != "c=C" {
		t.Fatalf("prefix=%v", got)
	}
	if got := collect(IterOptions{TableFilter: func(k []byte) bool { return string(k) != "b" }}); len(got) != 4 {
		t.Fatalf("filter=%v", got)
	}
	// backward + seek on one iterator
	it, _ := db.NewIter(IterOptions{})
	defer it.Deinit()
	it.SeekToLast()
	if !it.Valid() || string(it.Key()) != "e" {
		t.Fatalf("last")
	}
	it.SeekLT([]byte("c"))
	if !it.Valid() || string(it.Key()) != "b" {
		t.Fatalf("seekLT c got %q", it.Key())
	}
	it.SeekGE([]byte("c"))
	if !it.Valid() || string(it.Key()) != "c" {
		t.Fatalf("seekGE c got %q", it.Key())
	}
	it.Prev()
	if !it.Valid() || string(it.Key()) != "b" {
		t.Fatalf("prev got %q", it.Key())
	}
}

func TestDBSnapshotIsolationAndCompactionGC(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	_ = db.Set([]byte("k"), []byte("base"))
	_ = db.Merge([]byte("k"), []byte("m1"))
	_ = db.Set([]byte("old"), []byte("v1"))
	_ = db.Set([]byte("old"), []byte("v2"))
	snap, err := db.NewSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer db.ReleaseSnapshot(snap)
	_ = db.Merge([]byte("k"), []byte("m2"))
	_ = db.Set([]byte("old"), []byte("v3"))
	_ = db.Delete([]byte("gone"))
	_ = db.Set([]byte("gone"), []byte("x"))
	_ = db.Delete([]byte("gone"))
	_ = db.Flush()
	_ = db.Compact(nil, nil)
	v, err := db.GetAt([]byte("k"), snap.Seq)
	if err != nil || string(v) != "base,m1" {
		t.Fatalf("snapshot k=%q err=%v", v, err)
	}
	v, err = db.GetAt([]byte("old"), snap.Seq)
	if err != nil || string(v) != "v2" {
		t.Fatalf("snapshot old=%q err=%v", v, err)
	}
	v, err = db.Get([]byte("k"))
	if err != nil || string(v) != "base,m1,m2" {
		t.Fatalf("latest k=%q err=%v", v, err)
	}
	if db.GetMetrics().PinnedSnapshots != 1 {
		t.Fatalf("pinned=%d", db.GetMetrics().PinnedSnapshots)
	}
}

func TestDBDeleteRangeAndRangeKeys(t *testing.T) {
	db, dir := openDB(t, TestOptions())
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Set([]byte("c"), []byte("3"))
	_ = db.Set([]byte("d"), []byte("4"))
	_ = db.Flush()
	snap, _ := db.NewSnapshot()
	defer db.ReleaseSnapshot(snap)
	if err := db.DeleteRange([]byte("b"), []byte("d")); err != nil {
		t.Fatal(err)
	}
	if _, ok := getStr(t, db, "b"); ok {
		t.Fatal("b hidden")
	}
	if _, ok := getStr(t, db, "c"); ok {
		t.Fatal("c hidden")
	}
	if v, ok := getStr(t, db, "d"); !ok || v != "4" {
		t.Fatal("d should survive")
	}
	if v, err := db.GetAt([]byte("b"), snap.Seq); err != nil || string(v) != "2" {
		t.Fatalf("snapshot b=%q err=%v", v, err)
	}
	// Range keys
	if err := db.RangeKeySet([]byte("a"), []byte("d"), []byte("@1"), []byte("rv")); err != nil {
		t.Fatal(err)
	}
	rk := db.RangeKeyLookup([]byte("b"), nil)
	if rk == nil || string(rk.Value) != "rv" {
		t.Fatalf("range key lookup=%v", rk)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if _, ok := getStr(t, db2, "c"); ok {
		t.Fatal("range del lost across reopen")
	}
	rk = db2.RangeKeyLookup([]byte("b"), nil)
	if rk == nil || string(rk.Value) != "rv" {
		t.Fatalf("range key lost across reopen")
	}
}

func TestDBExciseAndIngestExternal(t *testing.T) {
	db, dir := openDB(t, TestOptions())
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Set([]byte("c"), []byte("3"))
	_ = db.Flush()
	removed, err := db.Excise(ExciseSpan{Start: []byte("a"), End: []byte("c")})
	if err != nil {
		t.Fatal(err)
	}
	_ = removed
	if _, ok := getStr(t, db, "b"); ok {
		t.Fatal("b should be excised")
	}
	if v, ok := getStr(t, db, "c"); !ok || v != "3" {
		t.Fatal("c should survive")
	}
	// external SST ingest
	tb := NewTableBuilder(256)
	if err := tb.Add(encKey("ext", 1, KindSet), []byte("ernal")); err != nil {
		t.Fatal(err)
	}
	bytesImg, err := tb.Finish()
	if err != nil {
		t.Fatal(err)
	}
	ext := filepath.Join(dir, "external.sst")
	if err := os.WriteFile(ext, bytesImg, 0o666); err != nil {
		t.Fatal(err)
	}
	if err := db.Ingest([]string{ext}); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "ext"); !ok || v != "ernal" {
		t.Fatalf("ingested ext=%q ok=%v", v, ok)
	}
	// External iterator reads the same table.
	it, err := db.NewExternalIter([]string{ext}, IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	if !it.First() || string(it.Key()) != "ext" || string(it.Value()) != "ernal" {
		t.Fatalf("external iter")
	}
}

func TestDBBlobSeparationRoundTripAndGC(t *testing.T) {
	opts := TestOptions()
	opts.BlobThresholdBytes = 16
	opts.BlobCompression = CompressionSnappy
	db, dir := openDB(t, opts)
	big := bytes.Repeat([]byte("large-value-"), 10)
	_ = db.Set([]byte("big"), big)
	_ = db.Set([]byte("small"), []byte("tiny"))
	_ = db.Flush()
	v, ok := getStr(t, db, "big")
	if !ok || v != string(big) {
		t.Fatalf("big roundtrip len=%d", len(v))
	}
	// Orphan blob file gets swept.
	orphan := filepath.Join(dir, fmt.Sprintf("BLOB-%d.blob", db.nextFile+2))
	_ = os.WriteFile(orphan, []byte("orphan"), 0o666)
	removed, err := db.GCBlobs()
	if err != nil {
		t.Fatal(err)
	}
	if removed < 1 {
		t.Fatalf("gc removed=%d", removed)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatal("orphan blob not removed")
	}
	if v, ok := getStr(t, db, "big"); !ok || v != string(big) {
		t.Fatal("live blob damaged by GC")
	}
	// Planted bad blob handle in an external SST => corruption on get.
	tb := NewTableBuilder(256)
	h := BlobHandle{FileNum: 9999, Offset: 0, Len: 5}
	if err := tb.Add(encKey("planted", 1, KindSet), h.EncodeBytes()); err != nil {
		t.Fatal(err)
	}
	img, _ := tb.Finish()
	ext := filepath.Join(dir, "planted.sst")
	_ = os.WriteFile(ext, img, 0o666)
	if err := db.Ingest([]string{ext}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get([]byte("planted")); !errors.Is(err, ErrCorruption) {
		t.Fatalf("planted handle err=%v", err)
	}
}

func TestDBReadOnlyDisableWALAndWALDir(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	opts := TestOptions()
	opts.WALDir = walDir
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(walDir)
	if err != nil || len(entries) == 0 {
		t.Fatalf("WALDir entries=%v err=%v", entries, err)
	}
	roOpts := TestOptions()
	roOpts.ReadOnly = true
	roOpts.WALDir = walDir
	ro, err := Open(dir, roOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if v, ok := getStr(t, ro, "k"); !ok || v != "v" {
		t.Fatalf("ro get=%q ok=%v", v, ok)
	}
	if err := ro.Set([]byte("k"), []byte("x")); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only set err=%v", err)
	}
	// DisableWAL: data survives in memtable until close; no WAL file needed.
	d2 := t.TempDir()
	noWAL := TestOptions()
	noWAL.DisableWAL = true
	dw, err := Open(d2, noWAL)
	if err != nil {
		t.Fatal(err)
	}
	_ = dw.Set([]byte("x"), []byte("y"))
	if v, ok := getStr(t, dw, "x"); !ok || v != "y" {
		t.Fatal("disable-wal read failed")
	}
	_ = dw.Close()
	// Reopen without WAL loses unflushed data (documented).
	dw2, err := Open(d2, noWAL)
	if err != nil {
		t.Fatal(err)
	}
	defer dw2.Close()
	if _, ok := getStr(t, dw2, "x"); ok {
		t.Fatal("unexpected data without WAL")
	}
}

func TestDBIteratorSurvivesCacheEviction(t *testing.T) {
	opts := TestOptions()
	opts.FileCacheCapacity = 2
	opts.L0CompactionThreshold = 100 // keep tables in L0
	opts.TargetFileSize = 512
	db, _ := openDB(t, opts)
	for i := 0; i < 10; i++ {
		k := []byte("k" + string([]byte{'0' + byte(i)}))
		_ = db.Set(k, k)
		_ = db.Flush()
	}
	if db.Levels()[0] != 10 {
		t.Fatalf("levels=%v", db.Levels())
	}
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	it.SeekToFirst()
	n := 0
	for it.Valid() {
		if !bytes.Equal(it.Key(), it.Value()) {
			t.Fatal("value mismatch")
		}
		n++
		it.Next()
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 10 {
		t.Fatalf("n=%d", n)
	}
}

func TestDBUniversalAndFIFOCompaction(t *testing.T) {
	// universal merges runs
	opts := TestOptions()
	opts.CompactionStyle = CompactionStyleUniversal
	db, _ := openDB(t, opts)
	for i := 0; i < 20; i++ {
		k := []byte("k" + string([]byte{'a' + byte(i%5)}))
		_ = db.Set(k, k)
		if i%4 == 3 {
			_ = db.Flush()
		}
	}
	if err := db.CompactUniversal(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		k := "k" + string([]byte{'a' + byte(i)})
		if v, ok := getStr(t, db, k); !ok || v != k {
			t.Fatalf("universal key %s", k)
		}
	}
	// FIFO drops oldest beyond cap
	fopts := TestOptions()
	fopts.CompactionStyle = CompactionStyleFIFO
	fopts.FifoMaxFiles = 2
	fdb, _ := openDB(t, fopts)
	for i := 0; i < 6; i++ {
		_ = fdb.Set([]byte("k"+string([]byte{'0' + byte(i)})), []byte("v"))
		_ = fdb.Flush()
	}
	total := 0
	for _, n := range fdb.Levels() {
		total += n
	}
	if total > 2 {
		t.Fatalf("fifo files=%d levels=%v", total, fdb.Levels())
	}
}

func TestDBSubcompactedMatchesLeveled(t *testing.T) {
	build := func(opts Options) *DB {
		db, _ := openDB(t, opts)
		for i := 0; i < 60; i++ {
			k := []byte(fmt.Sprintf("k%03d", i))
			if err := db.Set(k, []byte("v")); err != nil {
				t.Fatal(err)
			}
			if i%20 == 19 {
				_ = db.Flush()
			}
		}
		_ = db.Delete([]byte("k005"))
		_ = db.Merge([]byte("k010"), []byte("m"))
		_ = db.Flush()
		return db
	}
	a := build(TestOptions())
	b := build(TestOptions())
	_ = a.Compact(nil, nil)
	_ = b.CompactLevelSubcompacted(0, 4)
	_ = b.CompactLevelSubcompacted(1, 4)
	_ = b.CompactLevelSubcompacted(2, 4)
	var ka, kb []string
	for _, db := range []*DB{a, b} {
		it, _ := db.NewIter(IterOptions{})
		var out []string
		it.SeekToFirst()
		for it.Valid() {
			out = append(out, string(it.Key())+"="+string(it.Value()))
			it.Next()
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		it.Deinit()
		if db == a {
			ka = out
		} else {
			kb = out
		}
	}
	if len(ka) != 59 || len(kb) != 59 {
		t.Fatalf("counts %d %d", len(ka), len(kb))
	}
	for i := range ka {
		if ka[i] != kb[i] {
			t.Fatalf("mismatch at %d: %q vs %q", i, ka[i], kb[i])
		}
	}
}

func TestDBSnapshotPinAndBlobGC(t *testing.T) {
	opts := TestOptions()
	opts.BlobThresholdBytes = 24
	db, _ := openDB(t, opts)
	big := bytes.Repeat([]byte("z"), 100)
	_ = db.Set([]byte("b"), big)
	_ = db.Flush()
	snap, _ := db.NewSnapshot()
	defer db.ReleaseSnapshot(snap)
	_ = db.Delete([]byte("b"))
	_ = db.Flush()
	_ = db.Compact(nil, nil)
	if _, err := db.GCBlobs(); err != nil {
		t.Fatal(err)
	}
	v, err := db.GetAt([]byte("b"), snap.Seq)
	if err != nil || !bytes.Equal(v, big) {
		t.Fatalf("blob snapshot broken: %v len=%d", err, len(v))
	}
}

func TestDBSSTablesCheckLevelsCheckpoint(t *testing.T) {
	db, dir := openDB(t, TestOptions())
	_ = db.Set([]byte("a"), []byte("1"))
	_ = db.Set([]byte("b"), []byte("2"))
	_ = db.Flush()
	if _, err := db.CheckLevels(); err != nil {
		t.Fatalf("checkLevels: %v", err)
	}
	infos, err := db.SSTables()
	if err != nil || len(infos) == 0 {
		t.Fatalf("sstables=%v err=%v", infos, err)
	}
	for _, s := range infos {
		if s.NumEntries == 0 || s.FileNum == 0 {
			t.Fatalf("bad sstable info %+v", s)
		}
	}
	dst := filepath.Join(t.TempDir(), "ckpt")
	if err := db.Checkpoint(dst); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dst, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if v, ok := getStr(t, db2, "b"); !ok || v != "2" {
		t.Fatalf("checkpoint b=%q", v)
	}
	_ = dir
}
