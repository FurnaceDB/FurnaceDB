package kv

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestManifestEncodeDecodeAndPersist(t *testing.T) {
	v := NewVersion()
	k1 := encKey("a", 5, KindSet)
	k2 := encKey("z", 9, KindSet)
	if err := v.AddFile(0, NewFileMeta(7, 1234, k1, k2, 5, 9)); err != nil {
		t.Fatal(err)
	}
	buf := v.Encode(nil, 42, 99)
	d, err := DecodeVersion(buf)
	if err != nil {
		t.Fatal(err)
	}
	if d.NextFile != 42 || d.LastSeq != 99 || d.Version.NumFiles() != 1 || d.Version.Levels[0][0].FileNum != 7 {
		t.Fatalf("decoded=%+v", d)
	}
	// L1+ sorted insert & remove
	v1 := NewVersion()
	k3 := encKey("m", 1, KindSet)
	_ = v1.AddFile(1, NewFileMeta(2, 10, k3, k3, 1, 1))
	_ = v1.AddFile(1, NewFileMeta(1, 10, k1, k1, 1, 1))
	_ = v1.AddFile(1, NewFileMeta(3, 10, k2, k2, 1, 1))
	if v1.Levels[1][0].FileNum != 1 || v1.Levels[1][1].FileNum != 2 || v1.Levels[1][2].FileNum != 3 {
		t.Fatalf("sorted insert wrong: %+v", v1.Levels[1])
	}
	if !v1.RemoveFile(1, 2) || len(v1.Levels[1]) != 2 {
		t.Fatal("remove failed")
	}
	dir := t.TempDir()
	if err := v.Persist(dir, 10, 20); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadVersion(dir)
	if err != nil || loaded == nil || loaded.NextFile != 10 || loaded.LastSeq != 20 {
		t.Fatalf("load=%+v err=%v", loaded, err)
	}
	// corrupt CRC rejected
	buf[len(buf)-1] ^= 0xff
	if _, err := DecodeVersion(buf); err == nil {
		t.Fatal("corrupt manifest must fail")
	}
}

func TestBlobRecordRoundTripAllCodecs(t *testing.T) {
	dir := t.TempDir()
	for _, comp := range []Compression{CompressionNone, CompressionSnappy, CompressionZstd, CompressionLZ4} {
		if !comp.IsSupported() {
			continue
		}
		val := bytes.Repeat([]byte("blob-value-"), 20)
		off, err := AppendBlobRecord(dir, uint64(comp)+1, []byte("key"), 42, val, comp, 3)
		if err != nil {
			t.Fatalf("%s append: %v", comp.Name(), err)
		}
		rec, err := ReadBlobRecord(dir, uint64(comp)+1, off)
		if err != nil {
			t.Fatalf("%s read: %v", comp.Name(), err)
		}
		if string(rec.Key) != "key" || rec.Seq != 42 || !bytes.Equal(rec.Value, val) {
			t.Fatalf("%s record mismatch", comp.Name())
		}
		// corrupt payload byte -> corruption
		p := BlobPath(dir, uint64(comp)+1)
		data, _ := os.ReadFile(p)
		data[len(data)-5] ^= 0xff
		if _, err := ReadBlobRecordFromData(data, off); err == nil {
			t.Fatalf("%s corrupt payload accepted", comp.Name())
		}
	}
	h := BlobHandle{FileNum: 7, Offset: 1234, Len: 56}
	enc := h.EncodeBytes()
	got, ok := DecodeBlobHandle(enc)
	if !ok || got != h {
		t.Fatalf("handle roundtrip: %+v ok=%v", got, ok)
	}
	if _, ok := DecodeBlobHandle([]byte("hello")); ok {
		t.Fatal("inline value decoded as handle")
	}
}

func TestKeyspanStores(t *testing.T) {
	var ds RangeDelStore
	if err := ds.Add([]byte("b"), []byte("d"), 10); err != nil {
		t.Fatal(err)
	}
	if !ds.Covers([]byte("c"), 10) || ds.Covers([]byte("a"), 10) || ds.Covers([]byte("d"), 10) || ds.Covers([]byte("c"), 9) {
		t.Fatal("rangedel covers semantics wrong")
	}
	var ks RangeKeyStore
	if err := ks.RangeKeySet([]byte("a"), []byte("z"), []byte("@1"), []byte("v1"), 5); err != nil {
		t.Fatal(err)
	}
	if r := ks.Lookup([]byte("m"), 10); r == nil || string(r.Value) != "v1" {
		t.Fatal("rangekey lookup failed")
	}
	if ks.Lookup([]byte("m"), 4) != nil || ks.Lookup([]byte("zz"), 10) != nil {
		t.Fatal("rangekey visibility failed")
	}
}

func TestFileCacheFIFO(t *testing.T) {
	fc := NewFileCache(2)
	data := buildSampleTable(t, 128, CompressionNone)
	mk := func() *TableReader {
		r, err := OpenTableReader(append([]byte(nil), data...))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	fc.Insert(1, mk())
	fc.Insert(2, mk())
	if _, ok := fc.Lookup(1); !ok {
		t.Fatal("lookup 1")
	}
	fc.Insert(3, mk())
	if _, ok := fc.Lookup(1); ok {
		t.Fatal("1 should be evicted")
	}
	fc.Evict(2)
	if _, ok := fc.Lookup(2); ok {
		t.Fatal("evict failed")
	}
	fc.Deinit()
}

func TestVFSTreeBoundary(t *testing.T) {
	fs := NewMemFS()
	v := MemVFS(fs)
	if err := v.WriteFile("db/a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := v.WriteFile("db2/b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := v.DeleteTree("db"); err != nil {
		t.Fatal(err)
	}
	if fs.Exists("db/a") {
		t.Fatal("db/a not deleted")
	}
	if !fs.Exists("db2/b") {
		t.Fatal("db2/b wrongly deleted")
	}
	if _, err := v.ReadFile("db2/b"); err != nil {
		t.Fatal(err)
	}
	// disk path helper sanity
	p := filepath.Join(t.TempDir(), "x")
	if err := DiskVFS().WriteFile(p, []byte("z")); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(p); err != nil || string(b) != "z" {
		t.Fatal("disk vfs")
	}
}
