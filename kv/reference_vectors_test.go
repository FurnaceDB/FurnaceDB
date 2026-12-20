package kv

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// 真值向量来源：参考 Zig 实现 (FurnaceDB commit 3359513 源码，src/vector_export_test.zig)
// 使用测试内同一输入生成并落盘于 testdata/zigvec/。禁止手改。

func refBytes(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "zigvec", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestZigVectorWyhash(t *testing.T) {
	data := refBytes(t, "wyhash.bin")
	inputs := []string{"", "a", "hello", "world", "furnace-db"}
	if len(data) != len(inputs)*8 {
		t.Fatalf("bad fixture len %d", len(data))
	}
	for i, s := range inputs {
		want := binary.LittleEndian.Uint64(data[i*8:])
		if got := Wyhash(0, []byte(s)); got != want {
			t.Errorf("Wyhash(%q)=%#x want %#x", s, got, want)
		}
	}
}

func TestZigVectorBloom(t *testing.T) {
	want := refBytes(t, "bloom.bin")
	bf := NewBloomFilterForKeys(100, 10)
	bf.Add([]byte("hello"))
	bf.Add([]byte("world"))
	bf.Add([]byte("furnace"))
	if !bytes.Equal(bf.Bits, want) {
		t.Fatalf("bloom bits mismatch\ngot  %x\nwant %x", bf.Bits, want)
	}
	for _, k := range []string{"hello", "world", "furnace"} {
		if !bf.MayContain([]byte(k)) {
			t.Fatalf("bloom false negative %q", k)
		}
	}
	if bf.MayContain([]byte("absent-key-xyz")) {
		t.Fatal("unexpected bloom positive")
	}
}

const zigVectorText = "hello world, hello world hello world 1234567890 abcdef abcdef abcdef"

func TestZigVectorSnappyLZ4(t *testing.T) {
	if got := snappyEncode([]byte(zigVectorText)); !bytes.Equal(got, refBytes(t, "snappy_text.bin")) {
		t.Fatalf("snappy encode mismatch\ngot  %x\nwant %x", got, refBytes(t, "snappy_text.bin"))
	}
	if got := lz4Encode([]byte(zigVectorText)); !bytes.Equal(got, refBytes(t, "lz4_text.bin")) {
		t.Fatalf("lz4 encode mismatch\ngot  %x\nwant %x", got, refBytes(t, "lz4_text.bin"))
	}
	// Also cross-decode Zig fixtures through our decoders.
	sn, err := snappyDecode(refBytes(t, "snappy_text.bin"))
	if err != nil || string(sn) != zigVectorText {
		t.Fatalf("snappy fixture decode: %q %v", sn, err)
	}
	lz, err := lz4Decode(refBytes(t, "lz4_text.bin"))
	if err != nil || string(lz) != zigVectorText {
		t.Fatalf("lz4 fixture decode: %q %v", lz, err)
	}
}

func TestZigVectorWAL(t *testing.T) {
	w := NewWalWriter()
	w.AddRecord([]byte("hello"))
	w.AddRecord([]byte("world-123"))
	big := make([]byte, WALBlockSize*2+123)
	for i := range big {
		big[i] = byte(i*31 + 7)
	}
	w.AddRecord(big)
	if !bytes.Equal(w.Buf, refBytes(t, "wal.bin")) {
		t.Fatalf("WAL bytes mismatch (got len %d want %d)", len(w.Buf), len(refBytes(t, "wal.bin")))
	}
	recs, err := ReadFileRecords("testdata/zigvec/wal.bin")
	if err != nil || len(recs) != 3 || string(recs[0]) != "hello" || string(recs[1]) != "world-123" || !bytes.Equal(recs[2], big) {
		t.Fatalf("WAL fixture decode mismatch: %d %v", len(recs), err)
	}
}

func TestZigVectorBatch(t *testing.T) {
	b := NewBatch()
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
	if got := b.Encode(); !bytes.Equal(got, refBytes(t, "batch.bin")) {
		t.Fatalf("batch encode mismatch\ngot  %x\nwant %x", got, refBytes(t, "batch.bin"))
	}
	if _, err := DecodeBatch(refBytes(t, "batch.bin")); err != nil {
		t.Fatalf("batch fixture decode: %v", err)
	}
}

func buildZigVectorTable(t *testing.T, comp Compression) []byte {
	t.Helper()
	tb := NewTableBuilderWithCompression(64, comp)
	defs := []struct {
		k    string
		seq  SequenceNum
		kind Kind
		v    string
	}{
		{"a", 5, KindSet, "a5"},
		{"a", 3, KindSet, "a3"},
		{"b", 3, KindMerge, "m3"},
		{"b", 2, KindSet, "b2"},
		{"c", 4, KindDel, ""},
		{"c", 1, KindSet, "c1"},
		{"d", 9, KindSet, "d9-long-value-for-compression-compressible-compressible"},
	}
	for _, ed := range defs {
		if err := tb.Add(encKey(ed.k, ed.seq, ed.kind), []byte(ed.v)); err != nil {
			t.Fatal(err)
		}
	}
	img, err := tb.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return img
}

func TestZigVectorSSTables(t *testing.T) {
	for _, c := range []struct {
		name string
		comp Compression
	}{
		{"sst_none.bin", CompressionNone},
		{"sst_snappy.bin", CompressionSnappy},
		{"sst_lz4.bin", CompressionLZ4},
	} {
		got := buildZigVectorTable(t, c.comp)
		want := refBytes(t, c.name)
		if !bytes.Equal(got, want) {
			// find first differing offset for diagnostics
			n := len(got)
			if len(want) < n {
				n = len(want)
			}
			diff := 0
			for diff < n && got[diff] == want[diff] {
				diff++
			}
			t.Fatalf("%s mismatch: got len %d want len %d first diff %d\ngot  %x\nwant %x", c.name, len(got), len(want), diff, got[max(0, diff-8):min(len(got), diff+16)], want[max(0, diff-8):min(len(want), diff+16)])
		}
		// Our reader must read Zig-written table.
		r, err := OpenTableReader(append([]byte(nil), want...))
		if err != nil {
			t.Fatalf("%s open zig image: %v", c.name, err)
		}
		defer r.Deinit()
		v, err := r.Get([]byte("d"), MaxSequenceNum)
		if err != nil || string(v) != "d9-long-value-for-compression-compressible-compressible" {
			t.Fatalf("%s zig read d: %q %v", c.name, v, err)
		}
	}
}

func TestZigVectorManifest(t *testing.T) {
	v := NewVersion()
	if err := v.AddFile(0, NewFileMeta(7, 1234, encKey("a", 5, KindSet), encKey("z", 9, KindSet), 5, 9)); err != nil {
		t.Fatal(err)
	}
	got := v.EncodeWithFormat(nil, 42, 99, FormatFlushableIngest)
	want := refBytes(t, "manifest.bin")
	if !bytes.Equal(got, want) {
		t.Fatalf("manifest mismatch\ngot  %x\nwant %x", got, want)
	}
	if _, err := DecodeVersion(want); err != nil {
		t.Fatalf("manifest fixture decode: %v", err)
	}
}
