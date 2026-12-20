package kv

import (
	"bytes"
	"testing"
)

// 对应 Zig: src/hostile_test.zig 的 WAL / SST / 编解码无害化电池。

type hostileMut struct{ s uint64 }

func (m *hostileMut) next() uint64 {
	x := m.s
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	m.s = x
	return x * 2685821657736338717
}
func (m *hostileMut) below(n int) int {
	if n == 0 {
		return 0
	}
	return int(m.next() % uint64(n))
}
func (m *hostileMut) flip(buf []byte) []byte {
	out := append([]byte(nil), buf...)
	if len(out) == 0 {
		return out
	}
	n := 1 + m.below(3)
	for i := 0; i < n; i++ {
		at := m.below(len(out))
		out[at] ^= byte(1 + m.below(255))
	}
	return out
}
func (m *hostileMut) garbage(maxLen int) []byte {
	n := m.below(maxLen + 1)
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(m.next())
	}
	return out
}

func hostileSeed() uint64 {
	s := TestSeed()
	if s == 0 {
		return 0x4057113
	}
	return s * 0x9e3779b97f4a7c15
}

func TestHostileWalRecordsBounded(t *testing.T) {
	w := NewWalWriter()
	w.AddRecord([]byte("hello"))
	big := make([]byte, 513)
	for i := range big {
		big[i] = byte(i*31 + 7)
	}
	w.AddRecord(big)
	w.AddRecord([]byte("tail"))
	valid := w.Buf
	m := &hostileMut{s: hostileSeed()}
	for i := 0; i < 300; i++ {
		var input []byte
		isControl := false
		switch m.below(4) {
		case 0:
			input = valid
			isControl = true
		case 1:
			input = valid[:m.below(len(valid)+1)]
		case 2:
			f := m.flip(valid)
			recs := ReadRecords(f)
			total := 0
			for _, r := range recs {
				total += len(r)
			}
			if total > len(f) {
				t.Fatalf("output %d > input %d", total, len(f))
			}
			continue
		default:
			g := m.garbage(96)
			recs := ReadRecords(g)
			total := 0
			for _, r := range recs {
				total += len(r)
			}
			if total > len(g) {
				t.Fatalf("output %d > input %d", total, len(g))
			}
			continue
		}
		recs := ReadRecords(input)
		if isControl && len(recs) != 3 {
			t.Fatalf("control records=%d", len(recs))
		}
		total := 0
		for _, r := range recs {
			total += len(r)
		}
		if total > len(input) {
			t.Fatalf("output %d > input %d", total, len(input))
		}
	}
}

func TestHostileWalEveryTruncationPrefix(t *testing.T) {
	w := NewWalWriter()
	w.AddRecord([]byte("a"))
	w.AddRecord([]byte("bb"))
	w.AddRecord([]byte("ccc"))
	valid := w.Buf
	want := []string{"a", "bb", "ccc"}
	for cut := 0; cut <= len(valid); cut++ {
		recs := ReadRecords(valid[:cut])
		if len(recs) > 3 {
			t.Fatalf("cut=%d too many recs=%d", cut, len(recs))
		}
		for i, r := range recs {
			if string(r) != want[i] {
				t.Fatalf("cut=%d rec[%d]=%q want %q", cut, i, r, want[i])
			}
		}
	}
}

func hostileSampleTable() []byte {
	b := NewTableBuilder(256)
	for i := 0; i < 10; i++ {
		uk := []byte("hk0" + string(rune('0'+i)))
		ek := make([]byte, len(uk)+TrailerLen)
		copy(ek, uk)
		EncodeTrailer(ek[len(uk):], SequenceNum(i+1), KindSet)
		_ = b.Add(ek, []byte("hv"+string(rune('0'+i))))
	}
	out, _ := b.Finish()
	return out
}

func TestHostileSSTableMutation(t *testing.T) {
	valid := hostileSampleTable()
	// control
	r, err := OpenTableReader(append([]byte(nil), valid...))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.EnsureEntries(); err != nil || r.NumEntries != 10 {
		t.Fatalf("control: %v entries=%d", err, r.NumEntries)
	}
	r.Deinit()
	m := &hostileMut{s: hostileSeed()}
	for i := 0; i < 200; i++ {
		var img []byte
		switch m.below(4) {
		case 0:
			img = append([]byte(nil), valid[:m.below(len(valid)+1)]...)
		case 1:
			img = m.flip(valid)
		case 2:
			img = m.garbage(128)
		default:
			cut := m.below(len(valid) + 1)
			img = append(append([]byte(nil), valid[:cut]...), m.garbage(32)...)
		}
		rr, err := OpenTableReader(img)
		if err != nil {
			continue
		}
		// 打开成功也必须允许后续解码干净失败，不能 panic。
		_ = rr.EnsureEntries()
		rr.Deinit()
	}
}

func TestHostileVarintAndCodecs(t *testing.T) {
	m := &hostileMut{s: hostileSeed()}
	for i := 0; i < 300; i++ {
		g := m.garbage(12)
		if v, n, err := DecodeUvarint(g); err == nil {
			_ = v
			if n <= 0 || n > 10 || n > len(g) {
				t.Fatalf("bad varint n=%d len=%d", n, len(g))
			}
		} else if err != ErrTruncated && err != ErrOverflow {
			t.Fatalf("unexpected varint err %v", err)
		}
	}
	if _, _, err := DecodeUvarint(nil); err != ErrTruncated {
		t.Fatalf("empty varint err=%v", err)
	}
	payload := []byte("hello snappy world hello lz4 world hello")
	senc := snappyEncode(payload)
	lenc := lz4Encode(payload)
	zenc, _ := zstdEncodeLevel(payload, 3)
	for i := 0; i < 300; i++ {
		which := m.below(3)
		var src []byte
		switch which {
		case 0:
			src = senc
		case 1:
			src = lenc
		default:
			src = zenc
		}
		var input []byte
		switch m.below(3) {
		case 0:
			input = m.flip(src)
		case 1:
			input = append([]byte(nil), src[:m.below(len(src)+1)]...)
		default:
			input = m.garbage(160)
		}
		var out []byte
		var err error
		switch which {
		case 0:
			out, err = snappyDecode(input)
		case 1:
			out, err = lz4Decode(input)
		default:
			out, err = zstdDecode(input)
		}
		if err == nil && len(out) > 1<<30 {
			t.Fatal("decoded exceeds hostile bound")
		}
	}
	// internal key borrowed decode: short keys rejected
	for i := 0; i < 200; i++ {
		g := m.garbage(24)
		if d, err := DecodeInternalKeyBorrowed(g); err == nil {
			if len(d.UserKey)+TrailerLen != len(g) {
				t.Fatal("bad borrowed user key len")
			}
			if !bytes.HasPrefix(g, d.UserKey) {
				t.Fatal("borrowed user key outside input")
			}
		}
	}
}
