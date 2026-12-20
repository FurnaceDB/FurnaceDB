package vec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"strings"
	"testing"
)

func mustEncode(t *testing.T, data ...float32) []byte {
	t.Helper()
	enc, err := Encode(data)
	if err != nil {
		t.Fatalf("Encode(%v) unexpected error: %v", data, err)
	}
	return enc
}

func mustDecode(t *testing.T, buf []byte) Decoded {
	t.Helper()
	d, err := Decode(buf)
	if err != nil {
		t.Fatalf("Decode(%v) unexpected error: %v", buf, err)
	}
	return d
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want errors.Is(_, %v)", err, target)
	}
}

func approxEq(got, want, tol float64) bool {
	return math.Abs(got-want) <= tol
}

func TestCodecRoundtrip(t *testing.T) {
	enc, err := Encode([]float32{1.5, -2.0, 3.25})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(enc) != 14 {
		t.Fatalf("len(enc) = %d, want 14", len(enc))
	}
	// Exact canonical layout: dims u16 LE ++ f32 LE.
	want := []byte{
		0x03, 0x00,
		0x00, 0x00, 0xc0, 0x3f, // 1.5
		0x00, 0x00, 0x00, 0xc0, // -2.0
		0x00, 0x00, 0x50, 0x40, // 3.25
	}
	if !bytes.Equal(enc, want) {
		t.Fatalf("enc = % x, want % x", enc, want)
	}
	d := mustDecode(t, enc)
	if d.Dims != 3 {
		t.Fatalf("dims = %d, want 3", d.Dims)
	}
	if d.At(0) != 1.5 || d.At(2) != 3.25 {
		t.Fatalf("At values = %v, %v; want 1.5, 3.25", d.At(0), d.At(2))
	}
	if len(d.Payload) != 12 {
		t.Fatalf("len(payload) = %d, want 12", len(d.Payload))
	}
	if got, want := EncodedLen(3), 14; got != want {
		t.Fatalf("EncodedLen(3) = %d, want %d", got, want)
	}
}

func TestCodecRejectsBadDimsAndNonFinite(t *testing.T) {
	t.Run("bad_dims", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			data []float32
		}{
			{"nil", nil},
			{"empty", []float32{}},
			{"too_many", make([]float32, 4097)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Encode(tc.data)
				wantErr(t, err, ErrBadVector)
			})
		}
	})
	t.Run("non_finite", func(t *testing.T) {
		nan := float32(math.NaN())
		inf := float32(math.Inf(1))
		ninf := float32(math.Inf(-1))
		for _, tc := range []struct {
			name string
			x    float32
		}{
			{"nan", nan},
			{"inf", inf},
			{"neg_inf", ninf},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Encode([]float32{tc.x})
				wantErr(t, err, ErrNonFinite)
			})
		}
	})
	t.Run("check_dims", func(t *testing.T) {
		for _, tc := range []struct {
			dims int
			ok   bool
			want uint16
		}{
			{-1, false, 0},
			{0, false, 0},
			{1, true, 1},
			{4096, true, 4096},
			{4097, false, 0},
		} {
			got, err := CheckDims(tc.dims)
			if tc.ok {
				if err != nil || got != tc.want {
					t.Fatalf("CheckDims(%d) = (%d, %v), want (%d, nil)", tc.dims, got, err, tc.want)
				}
			} else {
				wantErr(t, err, ErrBadVector)
			}
		}
	})
	t.Run("max_dims_roundtrip", func(t *testing.T) {
		data := make([]float32, MaxDims)
		for i := range data {
			data[i] = float32(i) - 2048
		}
		enc, err := Encode(data)
		if err != nil {
			t.Fatalf("Encode(max dims): %v", err)
		}
		if len(enc) != EncodedLen(MaxDims) || len(enc) != 16386 {
			t.Fatalf("len = %d, want 16386", len(enc))
		}
		d := mustDecode(t, enc)
		if d.Dims != MaxDims {
			t.Fatalf("dims = %d, want %d", d.Dims, MaxDims)
		}
		for _, i := range []int{0, 1, 2048, MaxDims - 1} {
			if d.At(i) != data[i] {
				t.Fatalf("At(%d) = %v, want %v", i, d.At(i), data[i])
			}
		}
	})
}

func TestDecodeRejectsGarbageWithoutPanicking(t *testing.T) {
	badCases := []struct {
		name string
		buf  []byte
	}{
		{"empty", []byte{}},
		{"one_byte", []byte{3}},
		{"dims_zero", []byte{0, 0}},
		{"truncated_payload", []byte{1, 0, 0}},
		{"overlong", []byte{1, 0, 0, 0, 0, 0, 0}},
		{"dims_too_large", []byte{0xff, 0xff, 0, 0}},
		{"dims_4097_truncated", []byte{0x01, 0x10}},
		{"valid_with_extra_byte", append(mustEncode(t, 1, 2, 3, 4), 0)},
		{"valid_truncated", mustEncode(t, 1, 2, 3, 4)[:17]},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Decode(tc.buf)
			wantErr(t, err, ErrCorruption)
		})
	}

	// Every proper truncation of a valid encoding is corruption.
	valid := mustEncode(t, 1, 2, 3, 4)
	for n := 0; n < len(valid); n++ {
		if _, err := Decode(valid[:n]); !errors.Is(err, ErrCorruption) {
			t.Fatalf("Decode(valid[:%d]) err = %v, want ErrCorruption", n, err)
		}
	}

	// Random truncation / mutation fuzz over a valid encoding (mirrors the
	// Zig DefaultPrng-driven loop with a fixed seed).
	rng := rand.New(rand.NewSource(0xC0DEC))
	for i := 0; i < 200; i++ {
		n := rng.Intn(len(valid) + 3) // 0..len+2 inclusive
		buf := make([]byte, n)
		copy(buf, valid[:min(n, len(valid))])
		for j := range buf {
			if rng.Intn(2) == 0 {
				buf[j] = byte(rng.Intn(256))
			}
		}
		d, err := Decode(buf)
		if err != nil {
			wantErr(t, err, ErrCorruption)
		} else {
			// Accepted only if structurally intact.
			if EncodedLen(d.Dims) != n {
				t.Fatalf("accepted len %d with dims %d (encodedLen %d)", n, d.Dims, EncodedLen(d.Dims))
			}
		}
	}
}

func TestParseTextStrictness(t *testing.T) {
	three := uint16(3)
	good, err := ParseText("[1, 2.5, -3]", &three)
	if err != nil {
		t.Fatalf("ParseText(good): %v", err)
	}
	d := mustDecode(t, good)
	if d.Dims != 3 || d.At(0) != 1 || d.At(1) != 2.5 || d.At(2) != -3 {
		t.Fatalf("parsed = %v, want [1 2.5 -3]", d)
	}

	padded, err := ParseText("  [1,2,3]  ", nil)
	if err != nil {
		t.Fatalf("ParseText(padded): %v", err)
	}
	if mustDecode(t, padded).Dims != 3 {
		t.Fatalf("padded dims != 3")
	}
	ws, err := ParseText("\t\n [ 1 ,\r\n 2 ] \n", nil)
	if err != nil {
		t.Fatalf("ParseText(whitespace): %v", err)
	}
	if d := mustDecode(t, ws); len(d.Payload) != 8 || d.At(0) != 1 || d.At(1) != 2 {
		t.Fatalf("whitespace parse = %v", d)
	}

	bad := []string{
		"", "1,2,3", "[1,2", "[1,,2]", "[,]", "[nan]", "[NaN]", "[inf]",
		"[-inf]", "[1, x]", "[]", "[1,2] trailing", "[[1,2]]", "[1,2,]",
		"[,1]", "[1 2]", "[\x001]", "[1,2", "1,2]",
	}
	for _, text := range bad {
		if got, err := ParseText(text, nil); err == nil {
			t.Fatalf("ParseText(%q) = %v, want error", text, got)
		} else {
			wantErr(t, err, ErrBadVector)
		}
	}

	// Empty vector rejected (dims 0), and dim expectation enforced.
	if _, err := ParseText("[]", nil); !errors.Is(err, ErrBadVector) {
		t.Fatalf("ParseText([]) err = %v, want ErrBadVector", err)
	}
	two := uint16(2)
	if _, err := ParseText("[1,2]", &two); err != nil {
		t.Fatalf("ParseText([1,2], 2): %v", err)
	}
	if _, err := ParseText("[1,2]", &three); !errors.Is(err, ErrDimensionMismatch) {
		t.Fatalf("ParseText([1,2], 3) err = %v, want ErrDimensionMismatch", err)
	}
	zero := uint16(0)
	if _, err := ParseText("[]", &zero); !errors.Is(err, ErrBadVector) {
		t.Fatalf("ParseText([], 0) err = %v, want ErrBadVector", err)
	}

	// Float32 rounding and negative zero survive roundtrip.
	lits := mustParse(t, "[0.1, -0.0, 1e-3, -2.5e2]", nil)
	litd := mustDecode(t, lits)
	if math.Float32bits(litd.At(0)) != math.Float32bits(float32(0.1)) {
		t.Fatalf("0.1 bits = %x", math.Float32bits(litd.At(0)))
	}
	if !math.Signbit(float64(litd.At(1))) || litd.At(1) != 0 {
		t.Fatalf("-0.0 parsed as %v (signbit=%v)", litd.At(1), math.Signbit(float64(litd.At(1))))
	}
	if litd.At(2) != float32(1e-3) || litd.At(3) != -250 {
		t.Fatalf("scientific parse = %v, %v", litd.At(2), litd.At(3))
	}

	// Too many components fail fast with BadVector.
	tooMany := "[" + strings.Repeat("1,", MaxDims) + "1]"
	if _, err := ParseText(tooMany, nil); !errors.Is(err, ErrBadVector) {
		t.Fatalf("over-cap literal err = %v, want ErrBadVector", err)
	}
	atCap := "[" + strings.Repeat("1,", MaxDims-1) + "1]"
	enc, err := ParseText(atCap, nil)
	if err != nil {
		t.Fatalf("at-cap literal: %v", err)
	}
	if got := mustDecode(t, enc).Dims; got != MaxDims {
		t.Fatalf("at-cap dims = %d, want %d", got, MaxDims)
	}
	// Huge single component must not panic.
	if _, err := ParseText("["+strings.Repeat("1", 1<<20)+"]", nil); !errors.Is(err, ErrBadVector) {
		t.Fatalf("huge component err = %v, want ErrBadVector", err)
	}
}

func mustParse(t *testing.T, text string, expectDims *uint16) []byte {
	t.Helper()
	enc, err := ParseText(text, expectDims)
	if err != nil {
		t.Fatalf("ParseText(%q): %v", text, err)
	}
	return enc
}

func TestDistancesOnKnownValues(t *testing.T) {
	a := mustEncode(t, 3, 0)
	b := mustEncode(t, 0, 4)
	// 3-4-5 triangle.
	if got, err := L2Sq(a, b); err != nil || !approxEq(got, 25, 1e-6) {
		t.Fatalf("L2Sq = %v, %v; want 25", got, err)
	}
	// Orthogonal unit-ish: cosine distance 1.
	if got, err := Cosine(a, b); err != nil || !approxEq(got, 1, 1e-6) {
		t.Fatalf("Cosine = %v, %v; want 1", got, err)
	}
	if got, err := NegInner(a, b); err != nil || !approxEq(got, 0, 1e-6) {
		t.Fatalf("NegInner = %v, %v; want 0", got, err)
	}
	c := mustEncode(t, 6, 0)
	// Same direction: cosine 0, l2 9.
	if got, err := Cosine(a, c); err != nil || !approxEq(got, 0, 1e-6) {
		t.Fatalf("Cosine(a,c) = %v, %v; want 0", got, err)
	}
	if got, err := L2Sq(a, c); err != nil || !approxEq(got, 9, 1e-6) {
		t.Fatalf("L2Sq(a,c) = %v, %v; want 9", got, err)
	}
	// Dim mismatch is loud.
	d := mustEncode(t, 1, 2, 3)
	if _, err := L2Sq(a, d); !errors.Is(err, ErrDimensionMismatch) {
		t.Fatalf("L2Sq dim mismatch err = %v", err)
	}
	// Zero vector cosine is loud, l2 is fine ([3,0] vs [0,0] -> 9).
	z := mustEncode(t, 0, 0)
	if _, err := Cosine(a, z); !errors.Is(err, ErrZeroNorm) {
		t.Fatalf("Cosine zero norm err = %v", err)
	}
	if _, err := Cosine(z, z); !errors.Is(err, ErrZeroNorm) {
		t.Fatalf("Cosine zero-zero err = %v", err)
	}
	if got, err := L2Sq(a, z); err != nil || !approxEq(got, 9, 1e-6) {
		t.Fatalf("L2Sq(a,z) = %v, %v; want 9", got, err)
	}
	// Negative inner product: [1,2] . [3,4] = 11 -> -11.
	x := mustEncode(t, 1, 2)
	y := mustEncode(t, 3, 4)
	if got, err := NegInner(x, y); err != nil || !approxEq(got, -11, 1e-6) {
		t.Fatalf("NegInner = %v, %v; want -11", got, err)
	}
	// Corruption propagates from both operands.
	if _, err := L2Sq([]byte{1}, b); !errors.Is(err, ErrCorruption) {
		t.Fatalf("L2Sq corrupt a err = %v", err)
	}
	if _, err := Cosine(a, []byte{1}); !errors.Is(err, ErrCorruption) {
		t.Fatalf("Cosine corrupt b err = %v", err)
	}
	if _, err := NegInner([]byte{}, a); !errors.Is(err, ErrCorruption) {
		t.Fatalf("NegInner corrupt err = %v", err)
	}
}

func TestMetricParseRoundtrip(t *testing.T) {
	good := []struct {
		in   string
		want Metric
	}{
		{"l2", MetricL2},
		{"L2", MetricL2},
		{"L2SQ", MetricL2},
		{"euclidean", MetricL2},
		{"EuClIdEaN", MetricL2},
		{"cosine", MetricCosine},
		{"COSINE", MetricCosine},
		{"ip", MetricIP},
		{"IP", MetricIP},
		{"inner_product", MetricIP},
		{"INNER_PRODUCT", MetricIP},
		{"dot", MetricIP},
	}
	for _, tc := range good {
		got, ok := ParseMetric(tc.in)
		if !ok || got != tc.want {
			t.Fatalf("ParseMetric(%q) = (%v, %v), want (%v, true)", tc.in, got, ok, tc.want)
		}
		if got.Name() != got.String() {
			t.Fatalf("Name/String mismatch for %v", got)
		}
	}
	for _, bad := range []string{"", "manhattan", "cos", "l1", "ip ", " ip", "co\u017fine", "l\u00b2"} {
		if got, ok := ParseMetric(bad); ok {
			t.Fatalf("ParseMetric(%q) = %v, true; want false", bad, got)
		}
	}
	wantNames := map[Metric]string{
		MetricL2:     "l2",
		MetricCosine: "cosine",
		MetricIP:     "ip",
	}
	for m, want := range wantNames {
		if got := m.Name(); got != want {
			t.Fatalf("Metric(%d).Name() = %q, want %q", m, got, want)
		}
	}
	// Metric.Distance dispatches uniformly.
	a := mustEncode(t, 1, 2)
	b := mustEncode(t, 3, 4)
	for _, tc := range []struct {
		m    Metric
		want float64
	}{
		{MetricL2, 8},
		{MetricIP, -11},
	} {
		got, err := tc.m.Distance(a, b)
		if err != nil || !approxEq(got, tc.want, 1e-6) {
			t.Fatalf("%v.Distance = %v, %v; want %v", tc.m, got, err, tc.want)
		}
	}
	if _, err := MetricCosine.Distance(a, mustEncode(t, 0, 0)); !errors.Is(err, ErrZeroNorm) {
		t.Fatalf("cosine zero-norm Distance err = %v", err)
	}
	if _, err := Metric(99).Distance(a, b); !errors.Is(err, ErrInvalidMetric) {
		t.Fatalf("invalid metric Distance err = %v", err)
	}
	if got := Metric(99).Name(); got != "unknown" {
		t.Fatalf("invalid metric Name = %q", got)
	}
}

func TestSQ8RoundtripsWithinHalfABin(t *testing.T) {
	data := []float32{-3.5, 0, 2.25, 10}
	enc, err := SQ8Encode(data)
	if err != nil {
		t.Fatalf("SQ8Encode: %v", err)
	}
	if len(enc) != 14 {
		t.Fatalf("len(enc) = %d, want 14", len(enc))
	}
	if binary.LittleEndian.Uint16(enc[0:2]) != 4 {
		t.Fatalf("dims header = %d, want 4", binary.LittleEndian.Uint16(enc[0:2]))
	}
	if got := math.Float32frombits(binary.LittleEndian.Uint32(enc[2:6])); got != -3.5 {
		t.Fatalf("lo header = %v, want -3.5", got)
	}
	if got := math.Float32frombits(binary.LittleEndian.Uint32(enc[6:10])); got != 13.5 {
		t.Fatalf("span header = %v, want 13.5", got)
	}
	wantCodes := []byte{0, 66, 109, 255}
	if !bytes.Equal(enc[10:], wantCodes) {
		t.Fatalf("codes = %v, want %v", enc[10:], wantCodes)
	}
	d, err := SQ8Decode(enc)
	if err != nil {
		t.Fatalf("SQ8Decode: %v", err)
	}
	if d.Dims != 4 {
		t.Fatalf("dims = %d, want 4", d.Dims)
	}
	bin := float32((10.0 - (-3.5)) / 255.0)
	for i, x := range data {
		if got := d.At(i); !approxEq(float64(got), float64(x), float64(bin/2+1e-6)) {
			t.Fatalf("At(%d) = %v, want %v within %v", i, got, x, bin/2+1e-6)
		}
	}
	// Exact dequantized float32 bits must match the Zig reference (guards
	// against FMA contraction changing the last bits).
	wantAtBits := []uint32{0xc0600000, 0xbbc0c000, 0x40115152, 0x41200000}
	for i, want := range wantAtBits {
		if got := math.Float32bits(d.At(i)); got != want {
			t.Fatalf("At(%d) bits = %#08x, want %#08x", i, got, want)
		}
	}

	// Constant vector: exact, scale zero.
	same, err := SQ8Encode([]float32{7, 7, 7})
	if err != nil {
		t.Fatalf("SQ8Encode(constant): %v", err)
	}
	if got := math.Float32frombits(binary.LittleEndian.Uint32(same[6:10])); got != 0 {
		t.Fatalf("constant span = %v, want 0", got)
	}
	if !bytes.Equal(same[10:], []byte{0, 0, 0}) {
		t.Fatalf("constant codes = %v, want zeros", same[10:])
	}
	ds, err := SQ8Decode(same)
	if err != nil {
		t.Fatalf("SQ8Decode(constant): %v", err)
	}
	if ds.At(0) != 7 || ds.At(2) != 7 {
		t.Fatalf("constant At = %v, %v; want 7, 7", ds.At(0), ds.At(2))
	}
	// Single dimension is always constant.
	one, err := SQ8Encode([]float32{-0.25})
	if err != nil {
		t.Fatalf("SQ8Encode(single): %v", err)
	}
	d1, err := SQ8Decode(one)
	if err != nil || d1.Dims != 1 || d1.At(0) != -0.25 {
		t.Fatalf("single decode = %+v, %v", d1, err)
	}
	// Signed-zero ordering matches Zig's @min/@max: [0,-0] encodes lo=-0.
	nz := float32(math.Copysign(0, -1))
	sz, err := SQ8Encode([]float32{0, nz})
	if err != nil {
		t.Fatalf("SQ8Encode([0,-0]): %v", err)
	}
	if want := []byte{2, 0, 0, 0, 0, 0x80, 0, 0, 0, 0, 0, 0}; !bytes.Equal(sz, want) {
		t.Fatalf("SQ8Encode([0,-0]) = % x, want % x", sz, want)
	}
}

func TestSQ8RejectsGarbageAndNonFinite(t *testing.T) {
	if _, err := SQ8Encode(nil); !errors.Is(err, ErrBadVector) {
		t.Fatalf("SQ8Encode(nil) err = %v, want ErrBadVector", err)
	}
	if _, err := SQ8Encode(make([]float32, 4097)); !errors.Is(err, ErrBadVector) {
		t.Fatalf("SQ8Encode(4097) err = %v, want ErrBadVector", err)
	}
	for _, x := range []float32{
		float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1)),
	} {
		if _, err := SQ8Encode([]float32{1, x}); !errors.Is(err, ErrNonFinite) {
			t.Fatalf("SQ8Encode(%v) err = %v, want ErrNonFinite", x, err)
		}
	}
	// Finite values whose span overflows float32 must fail loudly rather
	// than emit an undecodable image.
	maxf := float32(math.MaxFloat32)
	if _, err := SQ8Encode([]float32{-maxf, maxf}); !errors.Is(err, ErrNonFinite) {
		t.Fatalf("SQ8Encode(extreme span) err = %v, want ErrNonFinite", err)
	}

	bad := []struct {
		name string
		buf  []byte
	}{
		{"empty", []byte{}},
		{"short_header", []byte{2, 0, 0}},
		{"truncated_codes", []byte{2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
		{"trailing_byte", append(mustSQ8Encode(t, 1, 2), 0)},
		{"dims_zero", make([]byte, 10)},
		{"dims_4097", []byte{0x01, 0x10, 0, 0, 0, 0, 0, 0, 0, 0}},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			_, err := SQ8Decode(tc.buf)
			wantErr(t, err, ErrCorruption)
		})
	}

	// NaN / Inf / negative-span header floats are corruption, not silent poison.
	nan := float32(math.NaN())
	inf := float32(math.Inf(1))
	for _, tc := range []struct {
		name   string
		lo     float32
		span   float32
		mutate func([]byte)
	}{
		{"nan_lo", nan, 1, nil},
		{"nan_span", 0, nan, nil},
		{"inf_lo", inf, 1, nil},
		{"inf_span", 0, inf, nil},
		{"negative_span", 0, -1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := mustSQ8Encode(t, 1, 2)
			binary.LittleEndian.PutUint32(buf[2:6], math.Float32bits(tc.lo))
			binary.LittleEndian.PutUint32(buf[6:10], math.Float32bits(tc.span))
			_, err := SQ8Decode(buf)
			wantErr(t, err, ErrCorruption)
		})
	}

	// Negative zero span is accepted as constant (span < 0 is false, == 0 true).
	buf := mustSQ8Encode(t, 5, 5)
	negZero := float32(math.Copysign(0, -1))
	binary.LittleEndian.PutUint32(buf[6:10], math.Float32bits(negZero))
	d, err := SQ8Decode(buf)
	if err != nil {
		t.Fatalf("SQ8Decode(-0 span): %v", err)
	}
	if d.At(0) != 5 {
		t.Fatalf("At with -0 span = %v, want 5", d.At(0))
	}
	// Codes with span==0 are not validated (matches Zig) and At returns lo.
	buf[10] = 123
	d, err = SQ8Decode(buf)
	if err != nil || d.At(0) != 5 {
		t.Fatalf("span=0 nonzero code = (%+v, %v), want At=5", d, err)
	}
	// Out-of-range At calls never panic.
	if d.At(-1) != 0 || d.At(2) != 0 || d.At(1<<30) != 0 {
		t.Fatalf("out-of-range SQ8 At returned nonzero")
	}
}

func mustSQ8Encode(t *testing.T, data ...float32) []byte {
	t.Helper()
	enc, err := SQ8Encode(data)
	if err != nil {
		t.Fatalf("SQ8Encode(%v): %v", data, err)
	}
	return enc
}

func TestQuantParseRoundtrip(t *testing.T) {
	good := []struct {
		in   string
		want Quant
	}{
		{"none", QuantNone},
		{"NONE", QuantNone},
		{"sq8", QuantSQ8},
		{"SQ8", QuantSQ8},
		{"scalar8", QuantSQ8},
		{"SCALAR8", QuantSQ8},
	}
	for _, tc := range good {
		got, ok := ParseQuant(tc.in)
		if !ok || got != tc.want {
			t.Fatalf("ParseQuant(%q) = (%v, %v), want (%v, true)", tc.in, got, ok, tc.want)
		}
		if got.Name() != got.String() {
			t.Fatalf("Name/String mismatch for %v", got)
		}
	}
	for _, bad := range []string{"", "pq", "sq", "scalar", "sq8 ", "\u017fq8", "non\u00e9"} {
		if got, ok := ParseQuant(bad); ok {
			t.Fatalf("ParseQuant(%q) = %v, true; want false", bad, got)
		}
	}
	if QuantNone.Name() != "none" || QuantSQ8.Name() != "sq8" || Quant(7).Name() != "unknown" {
		t.Fatalf("unexpected quant names: %q %q %q", QuantNone.Name(), QuantSQ8.Name(), Quant(7).Name())
	}
}

func TestDecodedBoundsAndForcedLengths(t *testing.T) {
	// Decoded.At must not panic on malformed views or out-of-range indices.
	d := Decoded{Dims: 2, Payload: []byte{0, 0, 0, 0}}
	if d.At(0) != 0 || d.At(1) != 0 {
		t.Fatalf("zero payload At != 0")
	}
	if d.At(-1) != 0 || d.At(2) != 0 || d.At(1<<30) != 0 {
		t.Fatalf("out-of-range Decoded.At returned nonzero")
	}
	short := Decoded{Dims: 2, Payload: []byte{0, 0}}
	if short.At(0) != 0 || short.At(1) != 0 {
		t.Fatalf("short payload At panicked or returned nonzero")
	}
	// Decode accepts any structurally valid float payload, including NaN bits
	// (finiteness is an encode/parse invariant; Zig Decode is structural).
	raw := make([]byte, 6)
	binary.LittleEndian.PutUint16(raw[0:2], 1)
	binary.LittleEndian.PutUint32(raw[2:6], math.Float32bits(float32(math.NaN())))
	nd, err := Decode(raw)
	if err != nil || !math.IsNaN(float64(nd.At(0))) {
		t.Fatalf("NaN payload Decode = (%v, %v), want NaN", nd, err)
	}
}

func TestHostileVectorBytesNeverPanic(t *testing.T) {
	rng := rand.New(rand.NewSource(0x5EED))
	garbage := func(maxLen int) []byte {
		n := rng.Intn(maxLen + 1)
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Intn(256))
		}
		return b
	}

	// Byte level: accepted iff structurally intact, every element readable.
	for i := 0; i < 400; i++ {
		g := garbage(40)
		if d, err := Decode(g); err == nil {
			if EncodedLen(d.Dims) != len(g) {
				t.Fatalf("len %d accepted as dims %d", len(g), d.Dims)
			}
			for j := 0; j < int(d.Dims); j++ {
				_ = d.At(j)
			}
		} else if !errors.Is(err, ErrCorruption) {
			t.Fatalf("Decode(garbage) err = %v, want ErrCorruption", err)
		}
		// Text level: random bytes either parse or fail with BadVector only.
		if v, err := ParseText(string(g), nil); err == nil {
			if _, derr := Decode(v); derr != nil {
				t.Fatalf("ParseText produced invalid vector: %v", derr)
			}
		} else if !errors.Is(err, ErrBadVector) {
			t.Fatalf("ParseText(garbage) err = %v, want ErrBadVector", err)
		}
	}

	// Pair level: two hostile 32-byte buffers (a length that can never be a
	// canonical vector because 2+4*dims is 2 mod 4) feed every metric; only
	// the documented error subset may surface.
	fixed := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Intn(256))
		}
		return b
	}
	for i := 0; i < 200; i++ {
		a := fixed(32)
		b := fixed(32)
		for _, m := range []Metric{MetricL2, MetricCosine, MetricIP} {
			if d, err := m.Distance(a, b); err == nil {
				if math.IsInf(d, 0) {
					t.Fatalf("%v.Distance returned inf on rejected garbage", m)
				}
			} else if !errors.Is(err, ErrCorruption) && !errors.Is(err, ErrDimensionMismatch) && !errors.Is(err, ErrZeroNorm) {
				t.Fatalf("%v.Distance(garbage) err = %v, want documented subset", m, err)
			}
		}
		// Random buffers of arbitrary length may decode with arbitrary float
		// bits; Distance must still return only documented errors or a value.
		for _, m := range []Metric{MetricL2, MetricCosine, MetricIP} {
			if _, err := m.Distance(garbage(40), garbage(40)); err != nil &&
				!errors.Is(err, ErrCorruption) && !errors.Is(err, ErrDimensionMismatch) && !errors.Is(err, ErrZeroNorm) {
				t.Fatalf("%v.Distance(garbage) err = %v, want documented subset", m, err)
			}
		}
	}
}
