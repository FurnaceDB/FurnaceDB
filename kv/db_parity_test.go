package kv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestDBRBTreeMemtableBackend(t *testing.T) {
	opts := TestOptions()
	opts.MemtableBackend = MemtableBackendRbtree
	db, _ := openDB(t, opts)
	for k, v := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		if err := db.Set([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("d"), []byte("4")); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "a"); !ok || v != "1" {
		t.Fatalf("a=%q ok=%v", v, ok)
	}
	if _, ok := getStr(t, db, "b"); ok {
		t.Fatal("b not deleted")
	}
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Deinit()
	it.SeekToFirst()
	var got []string
	for it.Valid() {
		got = append(got, string(it.Key()))
		it.Next()
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[a c d]" {
		t.Fatalf("keys=%v", got)
	}
}

func TestDBCompressionAndBlobCompressionRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		comp Compression
	}{
		{"none", CompressionNone},
		{"snappy", CompressionSnappy},
		{"lz4", CompressionLZ4},
		{"zstd", CompressionZstd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Table compression.
			opts := TestOptions()
			opts.Compression = tc.comp
			db, _ := openDB(t, opts)
			ka := "compressible-key-aaaaaaaa"
			va := "value-aaaaaaaa-repetitive-value-aaaaaaaa"
			kb := "compressible-key-bbbbbbbb"
			vb := "value-bbbbbbbb-repetitive-value-bbbbbbbb"
			if err := db.Set([]byte(ka), []byte(va)); err != nil {
				t.Fatal(err)
			}
			if err := db.Set([]byte(kb), []byte(vb)); err != nil {
				t.Fatal(err)
			}
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			if got, ok := getStr(t, db, ka); !ok || got != va {
				t.Fatalf("ka=%q ok=%v", got, ok)
			}
			if err := db.Compact(nil, nil); err != nil {
				t.Fatal(err)
			}
			if got, ok := getStr(t, db, kb); !ok || got != vb {
				t.Fatalf("kb=%q ok=%v", got, ok)
			}

			// Blob compression.
			bopts := TestOptions()
			bopts.BlobThresholdBytes = 32
			bopts.BlobCompression = tc.comp
			bdb, _ := openDB(t, bopts)
			big := bytes.Repeat([]byte{'y'}, 256)
			if err := bdb.Set([]byte("big"), big); err != nil {
				t.Fatal(err)
			}
			if err := bdb.Flush(); err != nil {
				t.Fatal(err)
			}
			got, err := bdb.Get([]byte("big"))
			if err != nil || !bytes.Equal(got, big) {
				t.Fatalf("blob roundtrip err=%v len=%d", err, len(got))
			}
		})
	}
}

func TestDBBlobLargeValuesRoundTripAcrossReopen(t *testing.T) {
	opts := TestOptions()
	opts.BlobThresholdBytes = 64
	dir := t.TempDir()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	big := bytes.Repeat([]byte{'x'}, 256)
	if err := db.Set([]byte("bigkey"), big); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("small"), []byte("s")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, err := db.Get([]byte("bigkey")); err != nil || !bytes.Equal(got, big) {
		t.Fatalf("bigkey err=%v len=%d", err, len(got))
	}
	if got, err := db.Get([]byte("small")); err != nil || string(got) != "s" {
		t.Fatalf("small=%q err=%v", got, err)
	}
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	it.SeekGE([]byte("bigkey"))
	if !it.Valid() || !bytes.Equal(it.Value(), big) {
		t.Fatalf("iter bigkey valid=%v len=%d err=%v", it.Valid(), len(it.Value()), it.Err())
	}
	it.Deinit()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	got, err := db2.Get([]byte("bigkey"))
	if err != nil || !bytes.Equal(got, big) {
		t.Fatalf("after reopen err=%v len=%d", err, len(got))
	}
}

func TestDBBlobGCRemovesOrphansKeepsLive(t *testing.T) {
	opts := TestOptions()
	opts.BlobThresholdBytes = 32
	db, _ := openDB(t, opts)
	big := bytes.Repeat([]byte{'z'}, 128)
	if err := db.Set([]byte("gone"), big); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("gone")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	removed, err := db.GCBlobs()
	if err != nil || removed < 1 {
		t.Fatalf("GCBlobs removed=%d err=%v", removed, err)
	}
	if err := db.Set([]byte("stays"), big); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "stays"); !ok || v != string(big) {
		t.Fatalf("live blob lost after gc ok=%v", ok)
	}
	if _, err := db.GCBlobs(); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "stays"); !ok || v != string(big) {
		t.Fatal("live blob lost after second gc")
	}
}

func TestDBSubcompactionEdgeCases(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CompactLevelSubcompacted(0, 4); err != nil {
		t.Fatalf("empty subcompact: %v", err)
	}
	if err := db.Set([]byte("only"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.CompactLevelSubcompacted(0, 16); err != nil {
		t.Fatalf("parts > keys: %v", err)
	}
	if v, ok := getStr(t, db, "only"); !ok || v != "one" {
		t.Fatalf("only=%q ok=%v", v, ok)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	opts := TestOptions()
	opts.SubcompactionConcurrency = 3
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.Set([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := db2.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db2.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db2, "k2"); !ok || v != "v2" {
		t.Fatalf("k2=%q ok=%v", v, ok)
	}
}

func TestDBParallelSubcompactionAtScale(t *testing.T) {
	opts := TestOptions()
	opts.TargetFileSize = 2048
	db, _ := openDB(t, opts)
	for i := 0; i < 2000; i++ {
		k := fmt.Sprintf("k%04d", i)
		switch {
		case i%10 == 9:
			if err := db.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
		case i%10 == 8:
			if err := db.Merge([]byte(k), []byte("m")); err != nil {
				t.Fatal(err)
			}
		default:
			if err := db.Set([]byte(k), []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		if i%500 == 499 {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := db.CompactLevelSubcompacted(0, 4); err != nil {
		t.Fatal(err)
	}
	if err := db.CompactLevelSubcompacted(1, 4); err != nil {
		t.Fatal(err)
	}
	it, err := db.NewIter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	it.Deinit()
	if n != 1800 {
		t.Fatalf("count=%d want 1800", n)
	}
	st, err := db.CheckLevels()
	if err != nil {
		t.Fatal(err)
	}
	if st.FilesChecked < 2 {
		t.Fatalf("files_checked=%d", st.FilesChecked)
	}
	total := 0
	for _, c := range db.Levels() {
		total += c
	}
	if total < 2 {
		t.Fatalf("total files=%d", total)
	}
}

func TestDBParanoidChecksDisabled(t *testing.T) {
	opts := TestOptions()
	opts.ParanoidChecks = false
	db, _ := openDB(t, opts)
	if err := db.Set([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "a"); !ok || v != "1" {
		t.Fatal("a lost")
	}
	st, err := db.CheckLevels()
	if err != nil || st.FilesChecked < 1 {
		t.Fatalf("checkLevels st=%+v err=%v", st, err)
	}
}

func TestDBListenerEventsFire(t *testing.T) {
	opts := TestOptions()
	var (
		flushBegin, flushEnd int
		compBegin, compEnd   int
		walCreated           int
		manifestCreated      uint64
	)
	opts.Listener = EventListener{
		OnFlushBegin:      func(*FlushInfo) { flushBegin++ },
		OnFlushEnd:        func(*FlushInfo) { flushEnd++ },
		OnCompactionBegin: func(*CompactionInfo) { compBegin++ },
		OnCompactionEnd:   func(*CompactionInfo) { compEnd++ },
		OnWalCreated:      func(*WalInfo) { walCreated++ },
		OnManifestCreated: func(next uint64) { manifestCreated = next },
	}
	opts.L0CompactionThreshold = 2
	db, _ := openDB(t, opts)
	for i := 0; i < 4; i++ {
		if err := db.Set([]byte(fmt.Sprintf("k%d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	if flushBegin == 0 || flushEnd == 0 {
		t.Fatalf("flush events begin=%d end=%d", flushBegin, flushEnd)
	}
	if compBegin == 0 || compEnd == 0 {
		t.Fatalf("compaction events begin=%d end=%d", compBegin, compEnd)
	}
	if walCreated == 0 {
		t.Fatal("OnWalCreated did not fire on rotate")
	}
	if manifestCreated == 0 {
		t.Fatal("OnManifestCreated did not fire")
	}
}

func TestDBDeleteRangeSurvivesReopenWithoutFlush(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteRange([]byte("a"), []byte("z")); err != nil {
		t.Fatal(err)
	}
	if _, ok := getStr(t, db, "a"); ok {
		t.Fatal("a not hidden")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for _, k := range []string{"a", "b"} {
		if _, ok := getStr(t, db2, k); ok {
			t.Fatalf("%s resurrected after reopen", k)
		}
	}
}

func TestDBFormatUpgradesOnOpenNeverDowngrades(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	if db.FormatMajorVersion() != FormatFlushableIngest {
		t.Fatalf("initial fmt=%v", db.FormatMajorVersion())
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	opts := TestOptions()
	opts.FormatMajorVersion = FormatColumnarBlocks
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if db2.FormatMajorVersion() != FormatColumnarBlocks {
		t.Fatalf("upgraded fmt=%v", db2.FormatMajorVersion())
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	db3, err := Open(dir, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if db3.FormatMajorVersion() != FormatColumnarBlocks {
		t.Fatalf("downgraded fmt=%v", db3.FormatMajorVersion())
	}
}

func TestDBCheckLevelsReportsCorruption(t *testing.T) {
	dir := t.TempDir()
	opts := TestOptions()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	infos, err := db.SSTables()
	if err != nil || len(infos) == 0 {
		t.Fatalf("sstables=%v err=%v", infos, err)
	}
	fileNum := infos[0].FileNum
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	sp := filepath.Join(dir, fmt.Sprintf("%d.sst", fileNum))
	data, err := os.ReadFile(sp)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) < 8 {
		t.Fatalf("sst too small: %d", len(data))
	}
	data[len(data)/2] ^= 0xff
	if err := os.WriteFile(sp, data, 0o666); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, opts)
	if err != nil {
		// Corruption at open is acceptable if rejected loudly.
		if errors.Is(err, ErrCorruption) {
			return
		}
		t.Fatal(err)
	}
	defer db2.Close()
	if _, err := db2.CheckLevels(); !errors.Is(err, ErrCorruption) {
		t.Fatalf("checkLevels err=%v, want ErrCorruption", err)
	}
}

func TestFromDBAdapterRoundTrip(t *testing.T) {
	db, _ := openDB(t, TestOptions())
	store := FromDB(db)
	if err := StorePut(store, []byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := StorePut(store, []byte("b"), nil); err != nil {
		t.Fatal(err)
	}
	if err := StorePut(store, []byte("ab"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get([]byte("a"))
	if err != nil || string(got) != "1" {
		t.Fatalf("get a=%q err=%v", got, err)
	}
	got, err = store.Get([]byte("b"))
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("get empty b=%#v err=%v", got, err)
	}
	if _, err := store.Get([]byte("missing")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing err=%v", err)
	}
	if err := store.Apply([]Write{{Key: []byte("a"), Value: nil}, {Key: []byte("c"), Value: []byte{}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatal("a not deleted by Apply")
	}
	if v, err := store.Get([]byte("c")); err != nil || v == nil || len(v) != 0 {
		t.Fatalf("empty set c=%#v err=%v", v, err)
	}
	all, err := store.Scan(nil)
	if err != nil || len(all) != 3 || string(all[0].Key) != "ab" || string(all[1].Key) != "b" || string(all[2].Key) != "c" {
		t.Fatalf("scan=%v err=%v", all, err)
	}
	prefixed, err := store.Scan([]byte("a"))
	if err != nil || len(prefixed) != 1 || string(prefixed[0].Key) != "ab" {
		t.Fatalf("prefix scan=%v err=%v", prefixed, err)
	}
	page, err := store.ScanPage(nil, []byte("a"), 2)
	if err != nil || len(page) != 2 || string(page[0].Key) != "ab" || string(page[1].Key) != "b" {
		t.Fatalf("page=%v err=%v", page, err)
	}
	if _, err := store.ScanPage(nil, nil, 0); !errors.Is(err, ErrBadLimit) {
		t.Fatalf("limit 0 err=%v", err)
	}
	if err := StoreDel(store, []byte("ab")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get([]byte("ab")); !errors.Is(err, ErrNotFound) {
		t.Fatal("StoreDel failed")
	}
	FreeKVs(all)
}

func TestDBSingleDeleteAndBatchConstructors(t *testing.T) {
	db, dir := openDB(t, TestOptions())
	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.SingleDelete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	if _, ok := getStr(t, db, "k"); ok {
		t.Fatal("single delete did not hide key")
	}
	b := db.NewBatch()
	b.Set([]byte("x"), []byte("1"))
	if err := db.Apply(b); err != nil {
		t.Fatal(err)
	}
	b2 := db.NewBatchWithSize(64)
	b2.Set([]byte("y"), []byte("2"))
	if err := db.ApplyWithOptions(b2, DefaultWriteOptions); err != nil {
		t.Fatal(err)
	}
	ib := db.NewIndexedBatchWithSize(64)
	ib.Set([]byte("x"), []byte("3"))
	it, err := ib.Iter(IterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	it.SeekGE([]byte("x"))
	if !it.Valid() || string(it.Value()) != "3" {
		t.Fatalf("indexed batch iter invalid=%v val=%q", it.Valid(), it.Value())
	}
	it.Deinit()
	if err := db.Apply(ib); err != nil {
		t.Fatal(err)
	}
	if v, ok := getStr(t, db, "x"); !ok || v != "3" {
		t.Fatalf("x=%q ok=%v", v, ok)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir, TestOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if _, ok := getStr(t, db2, "k"); ok {
		t.Fatal("single delete resurrected on reopen")
	}
	if v, ok := getStr(t, db2, "y"); !ok || v != "2" {
		t.Fatalf("y=%q ok=%v", v, ok)
	}
}
