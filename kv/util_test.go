package kv

import (
	"bytes"
	"testing"
)

func TestWyhashVectors(t *testing.T) {
	// 向量来源：Zig std/hash/wyhash.zig 的官方 test vectors。
	cases := []struct {
		seed uint64
		in   string
		want uint64
	}{
		{0, "", 0x409638ee2bde459},
		{1, "a", 0xa8412d091b5fe0a9},
		{2, "abc", 0x32dd92e4b2915153},
		{3, "message digest", 0x8619124089a3a16b},
		{4, "abcdefghijklmnopqrstuvwxyz", 0x7a43afb61d7f5f40},
		{5, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789", 0xff42329b90e50d58},
		{6, "12345678901234567890123456789012345678901234567890123456789012345678901234567890", 0xc39cab13b115aad3},
	}
	for _, c := range cases {
		if got := Wyhash(c.seed, []byte(c.in)); got != c.want {
			t.Errorf("Wyhash(%d,%q)=%#x want %#x", c.seed, c.in, got, c.want)
		}
	}
}

func TestVarintRoundTrip(t *testing.T) {
	vals := []uint64{0, 1, 127, 128, 255, 300, 16384, 1<<32 - 1, ^uint64(0)}
	for _, v := range vals {
		enc := AppendUvarint(nil, v)
		got, n, err := DecodeUvarint(enc)
		if err != nil || got != v || n != len(enc) {
			t.Errorf("varint %d: got %d n=%d err=%v enc=%x", v, got, n, err, enc)
		}
		if VarintLen(v) != len(enc) {
			t.Errorf("VarintLen(%d)=%d want %d", v, VarintLen(v), len(enc))
		}
	}
	if _, _, err := DecodeUvarint([]byte{0x80}); err != ErrTruncated {
		t.Errorf("truncated err=%v", err)
	}
	if _, _, err := DecodeUvarint([]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80}); err != ErrOverflow {
		t.Errorf("overflow err=%v", err)
	}
}

func TestCRC32CKnownVector(t *testing.T) {
	// CRC32C("123456789") = 0xE3069283
	if got := CRC32C([]byte("123456789"), 0); got != 0xE3069283 {
		t.Fatalf("CRC32C=%#x", got)
	}
	c := CRC32C([]byte("check"), 0)
	if UnmaskCRC(MaskCRC(c)) != c {
		t.Fatal("mask/unmask mismatch")
	}
}

func TestBloomBasic(t *testing.T) {
	f := NewBloomFilterForKeys(100, 10)
	f.Add([]byte("hello"))
	f.Add([]byte("world"))
	if !f.MayContain([]byte("hello")) || !f.MayContain([]byte("world")) {
		t.Fatal("false negative")
	}
	if f.MayContain([]byte("xyz-not-inserted-qwerty-12345")) {
		t.Fatal("unexpected bloom hit")
	}
}

func TestAllCodecsRoundTrip(t *testing.T) {
	inputs := [][]byte{
		{},
		[]byte("a"),
		[]byte("hello world, hello world"),
		bytes.Repeat([]byte("abcdefgh"), 500),
		bytes.Repeat([]byte("0123456789abcdef"), 800),
	}
	// 二进制模式
	bin := make([]byte, 5000)
	for i := range bin {
		bin[i] = byte((uint32(i) * 2246822519) >> 11)
	}
	inputs = append(inputs, bin)
	for _, c := range []Compression{CompressionNone, CompressionSnappy, CompressionLZ4, CompressionZstd} {
		if !c.IsSupported() {
			t.Logf("skip unsupported %s", c.Name())
			continue
		}
		for _, in := range inputs {
			enc, err := Compress(c, in)
			if err != nil {
				t.Fatalf("%s compress %d: %v", c.Name(), len(in), err)
			}
			dec, err := Decompress(c, enc)
			if err != nil {
				t.Fatalf("%s decompress %d: %v", c.Name(), len(in), err)
			}
			if !bytes.Equal(dec, in) {
				t.Fatalf("%s roundtrip mismatch len=%d", c.Name(), len(in))
			}
		}
	}
}

func TestSnappyKnownLiteralVector(t *testing.T) {
	raw := []byte{0x03, 0x08, 'f', 'o', 'o'}
	got, err := snappyDecode(raw)
	if err != nil || string(got) != "foo" {
		t.Fatalf("got %q err %v", got, err)
	}
	if _, err := snappyDecode([]byte{0x80, 0x80, 0x80, 0x80, 0x08}); err != ErrTooLarge {
		t.Fatalf("oversized err=%v", err)
	}
	if _, err := snappyDecode([]byte{0x05, 0x08, 'a'}); err != ErrCorruption {
		t.Fatalf("corrupt err=%v", err)
	}
}

func TestLZ4Hostile(t *testing.T) {
	if _, err := lz4Decode([]byte{0x80, 0x80, 0x80, 0x80, 0x08}); err != ErrCorruption {
		t.Fatalf("oversized err=%v", err)
	}
	if _, err := lz4Decode([]byte{0x05, 0xF0}); err != ErrCorruption {
		t.Fatalf("corrupt err=%v", err)
	}
}

func TestBlockCacheBasic(t *testing.T) {
	c := NewBlockCache(128)
	c.Insert([]byte("k1"), []byte("v1-value"))
	if v, ok := c.Lookup([]byte("k1")); !ok || string(v) != "v1-value" {
		t.Fatal("lookup failed")
	}
	if _, ok := c.Lookup([]byte("missing")); ok {
		t.Fatal("unexpected hit")
	}
	for i := 0; i < 20; i++ {
		c.Insert([]byte("key-"+string(rune('a'+i))), []byte("some-long-value-padding-1234567890"))
	}
	c.Insert([]byte("k"), []byte("11111111"))
	c.Insert([]byte("k"), []byte("22"))
	if v, ok := c.Lookup([]byte("k")); !ok || string(v) != "22" {
		t.Fatal("replace failed")
	}
	c.Remove([]byte("k"))
	if _, ok := c.Lookup([]byte("k")); ok {
		t.Fatal("remove failed")
	}
}
