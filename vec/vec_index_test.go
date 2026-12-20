package vec

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"math/rand"
	"testing"
)

func mustEncodeCentroids(t *testing.T, dims uint16, cents [][]float32, q Quant) []byte {
	t.Helper()
	img, err := EncodeCentroids(dims, cents, q)
	if err != nil {
		t.Fatalf("EncodeCentroids(%d, %d rows, %v): %v", dims, len(cents), q, err)
	}
	return img
}

func mustDecodeCentroids(t *testing.T, img []byte, dims uint16, lists uint32, q Quant) [][]float32 {
	t.Helper()
	c, err := DecodeCentroids(img, dims, lists, q)
	if err != nil {
		t.Fatalf("DecodeCentroids(dims=%d, lists=%d, quant=%v): %v", dims, lists, q, err)
	}
	return c
}

func TestTrainSeparatesObviousClustersDeterministically(t *testing.T) {
	// Two tight clusters on the x axis.
	raw := make([][]byte, 0, 20)
	for i := 0; i < 20; i++ {
		var x float32
		if i < 10 {
			x = float32(i) * 0.01
		} else {
			x = 100 + float32(i)*0.01
		}
		enc, err := Encode([]float32{x, 0})
		if err != nil {
			t.Fatalf("Encode row %d: %v", i, err)
		}
		raw = append(raw, enc)
	}
	c1, err := Train(MetricL2, 2, raw, 2)
	if err != nil {
		t.Fatalf("Train c1: %v", err)
	}
	defer FreeCentroids(c1)
	c2, err := Train(MetricL2, 2, raw, 2)
	if err != nil {
		t.Fatalf("Train c2: %v", err)
	}
	defer FreeCentroids(c2)
	// Deterministic: identical runs, identical centroids.
	if len(c1) != len(c2) {
		t.Fatalf("len(c1) = %d, len(c2) = %d", len(c1), len(c2))
	}
	for i := range c1 {
		if len(c1[i]) != len(c2[i]) {
			t.Fatalf("row %d len mismatch", i)
		}
		for j := range c1[i] {
			if c1[i][j] != c2[i][j] {
				t.Fatalf("c1[%d][%d] = %v, c2 = %v", i, j, c1[i][j], c2[i][j])
			}
		}
	}
	// Separated: one centroid near 0, one near 100.
	lo := c1[0][0]
	hi := c1[1][0]
	if hi < lo {
		lo, hi = hi, lo
	}
	if !(lo < 1) {
		t.Fatalf("lo = %v, want < 1", lo)
	}
	if !(hi > 99) {
		t.Fatalf("hi = %v, want > 99", hi)
	}
	// Assignment agrees: nearby points share a list.
	q := mustEncode(t, 0.02, 0)
	qd := mustDecode(t, q)
	qrow := []float32{qd.At(0), qd.At(1)}
	la, err := Assign(MetricL2, c1, qrow)
	if err != nil {
		t.Fatalf("Assign q: %v", err)
	}
	near := mustEncode(t, 0.05, 0)
	nd := mustDecode(t, near)
	nrow := []float32{nd.At(0), nd.At(1)}
	lb, err := Assign(MetricL2, c1, nrow)
	if err != nil {
		t.Fatalf("Assign near: %v", err)
	}
	if la != lb {
		t.Fatalf("nearby points assigned to different lists: %d vs %d", la, lb)
	}
}

func TestEmptyTrainingYieldsDeterministicPseudoCentroids(t *testing.T) {
	c1, err := Train(MetricCosine, 4, nil, 3)
	if err != nil {
		t.Fatalf("Train c1: %v", err)
	}
	defer FreeCentroids(c1)
	c2, err := Train(MetricCosine, 4, nil, 3)
	if err != nil {
		t.Fatalf("Train c2: %v", err)
	}
	defer FreeCentroids(c2)
	if len(c1) != 3 {
		t.Fatalf("len(c1) = %d, want 3", len(c1))
	}
	for i := range c1 {
		if len(c1[i]) != 4 || len(c2[i]) != 4 {
			t.Fatalf("row %d len = %d/%d, want 4", i, len(c1[i]), len(c2[i]))
		}
		var norm float64
		for j := range c1[i] {
			if c1[i][j] != c2[i][j] {
				t.Fatalf("c1[%d][%d] = %v, c2 = %v", i, j, c1[i][j], c2[i][j])
			}
			if math.IsNaN(float64(c1[i][j])) || math.IsInf(float64(c1[i][j]), 0) {
				t.Fatalf("non-finite pseudo-centroid value %v", c1[i][j])
			}
			norm += float64(c1[i][j]) * float64(c1[i][j])
		}
		if !approxEq(math.Sqrt(norm), 1, 1e-5) {
			t.Fatalf("cosine pseudo-centroid %d norm = %v, want 1", i, math.Sqrt(norm))
		}
	}

	// Anchor the SplitMix64 stream (first four uniform(-1,1) draws) so any
	// RNG/rounding drift from the Zig implementation is caught.
	lc, err := Train(MetricL2, 4, nil, 1)
	if err != nil {
		t.Fatalf("Train l2: %v", err)
	}
	defer FreeCentroids(lc)
	wantBits := []uint32{0x3e807a51, 0x3dc9faf3, 0xbe60d329, 0xbf50e83e}
	for j, want := range wantBits {
		if got := math.Float32bits(lc[0][j]); got != want {
			t.Fatalf("l2 pseudo-centroid[0][%d] bits = %#x, want %#x", j, got, want)
		}
	}

	// Non-cosine pseudo-centroids are uniform in [-1,1].
	ic, err := Train(MetricIP, 4, nil, 4)
	if err != nil {
		t.Fatalf("Train ip: %v", err)
	}
	defer FreeCentroids(ic)
	if len(ic) != 4 {
		t.Fatalf("len(ip centroids) = %d, want 4", len(ic))
	}
	for i, row := range ic {
		for j, x := range row {
			if x < -1 || x > 1 || math.IsNaN(float64(x)) {
				t.Fatalf("ip pseudo-centroid[%d][%d] = %v out of [-1,1]", i, j, x)
			}
		}
	}
}

func TestCentroidImageRoundtripsWithValidation(t *testing.T) {
	cents := [][]float32{{1, 2}, {3, 4}}
	img, err := EncodeCentroids(2, cents, QuantNone)
	if err != nil {
		t.Fatalf("EncodeCentroids: %v", err)
	}
	// Header: nlists uvarint ++ dims u16 LE ++ quant u8.
	if len(img) != 4+2*2*4 {
		t.Fatalf("len(img) = %d, want 20", len(img))
	}
	if img[0] != 2 || img[1] != 2 || img[2] != 0 || img[3] != 0 {
		t.Fatalf("header = % x, want 02 02 00 00", img[:4])
	}
	back, err := DecodeCentroids(img, 2, 2, QuantNone)
	if err != nil {
		t.Fatalf("DecodeCentroids: %v", err)
	}
	defer FreeCentroids(back)
	if len(back) != 2 || len(back[0]) != 2 || len(back[1]) != 2 {
		t.Fatalf("decoded shape = %d rows", len(back))
	}
	if back[0][0] != 1 || back[0][1] != 2 || back[1][0] != 3 || back[1][1] != 4 {
		t.Fatalf("decoded = %v, want [[1 2] [3 4]]", back)
	}

	// Wrong expectations and truncation fail loudly.
	badCalls := []struct {
		name  string
		buf   []byte
		dims  uint16
		lists uint32
		q     Quant
	}{
		{"wrong_dims", img, 3, 2, QuantNone},
		{"wrong_lists", img, 2, 3, QuantNone},
		{"truncated", img[:len(img)-1], 2, 2, QuantNone},
		{"garbage", []byte{9, 9, 9}, 2, 2, QuantNone},
		{"quant_divergence", img, 2, 2, QuantSQ8},
		{"empty", []byte{}, 2, 2, QuantNone},
		{"trailing", append(append([]byte(nil), img...), 0), 2, 2, QuantNone},
	}
	for _, tc := range badCalls {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeCentroids(tc.buf, tc.dims, tc.lists, tc.q); !errors.Is(err, ErrCorruption) {
				t.Fatalf("err = %v, want ErrCorruption", err)
			}
		})
	}
}

func TestSQ8CentroidImagesAre4xSmallerWithinTolerance(t *testing.T) {
	// 64 dims: payload dominates the 10B/row sq8 header.
	c0 := make([]float32, 64)
	c1 := make([]float32, 64)
	for i := range c0 {
		c0[i] = float32(i) - 32
		c1[i] = 100 + float32(i)*0.5
	}
	cents := [][]float32{c0, c1}
	full, err := EncodeCentroids(64, cents, QuantNone)
	if err != nil {
		t.Fatalf("EncodeCentroids none: %v", err)
	}
	small, err := EncodeCentroids(64, cents, QuantSQ8)
	if err != nil {
		t.Fatalf("EncodeCentroids sq8: %v", err)
	}
	// Exact byte math: full = 4 + 2*64*4 = 516, sq8 = 4 + 2*(10+64) = 152.
	if len(full) != 516 {
		t.Fatalf("len(full) = %d, want 516", len(full))
	}
	if len(small) != 152 {
		t.Fatalf("len(small) = %d, want 152", len(small))
	}
	if !(len(small)*3 < len(full)) {
		t.Fatalf("sq8 image not 3x smaller: %d vs %d", len(small), len(full))
	}
	back, err := DecodeCentroids(small, 64, 2, QuantSQ8)
	if err != nil {
		t.Fatalf("DecodeCentroids sq8: %v", err)
	}
	defer FreeCentroids(back)
	// Half-a-bin tolerance per component (span/255/2).
	for r, want := range cents {
		lo, hi := want[0], want[0]
		for _, x := range want[1:] {
			if x < lo {
				lo = x
			}
			if x > hi {
				hi = x
			}
		}
		tol := float64((hi-lo)/255.0/2.0) + 1e-4
		for j, w := range want {
			if got := back[r][j]; !approxEq(float64(got), float64(w), tol) {
				t.Fatalf("row %d col %d = %v, want %v +- %v", r, j, got, w, tol)
			}
		}
	}
	// Truncation and tag tampering fail loudly.
	if _, err := DecodeCentroids(small[:len(small)-1], 64, 2, QuantSQ8); !errors.Is(err, ErrCorruption) {
		t.Fatalf("truncated sq8 err = %v", err)
	}
	tampered := append([]byte(nil), small...)
	// Flip the quant tag byte (position: 1 + 2 for nlists=2 single byte).
	tampered[3] = 7
	if _, err := DecodeCentroids(tampered, 64, 2, QuantSQ8); !errors.Is(err, ErrCorruption) {
		t.Fatalf("tampered quant tag err = %v", err)
	}
	if _, err := DecodeCentroids(small, 64, 2, QuantNone); !errors.Is(err, ErrCorruption) {
		t.Fatalf("sq8 image decoded as none err = %v", err)
	}
}

func TestKeyLayoutIsPrefixScannable(t *testing.T) {
	fam := PostingFamily("docs", "iv")
	p0 := PostingPrefix("docs", "iv", 0)
	p1 := PostingPrefix("docs", "iv", 1)
	if !bytes.HasPrefix(p0, fam) {
		t.Fatalf("p0 = %q does not start with family %q", p0, fam)
	}
	if bytes.HasPrefix(p1, p0) {
		t.Fatalf("p1 = %q unexpectedly starts with p0 = %q", p1, p0)
	}
	k := PostingKey("docs", "iv", 0, []byte("pk"))
	if !bytes.HasPrefix(k, p0) {
		t.Fatalf("posting key = %q does not start with list prefix %q", k, p0)
	}
	ck := CentroidsKey("docs", "iv")
	if bytes.HasPrefix(ck, fam) {
		t.Fatalf("centroids key = %q unexpectedly starts with posting family %q", ck, fam)
	}

	// Reserved constants.
	if VecPfx != "\x00__vec__/" {
		t.Fatalf("VecPfx = %q", VecPfx)
	}
	if NullList != math.MaxUint32 {
		t.Fatalf("NullList = %#x, want 0xffffffff", NullList)
	}
	if TrainSeed != 0x564543544F524156 {
		t.Fatalf("TrainSeed = %#x", TrainSeed)
	}
	if MaxLists != 4096 {
		t.Fatalf("MaxLists = %d, want 4096", MaxLists)
	}

	pfx := "\x00__vec__/"
	exact := []struct {
		name string
		got  []byte
		want string
	}{
		{"centroids_key", CentroidsKey("docs", "iv"), pfx + "c/docs/iv"},
		{"posting_family", PostingFamily("docs", "iv"), pfx + "p/docs/iv/"},
		{"posting_prefix_zero", PostingPrefix("docs", "iv", 0), pfx + "p/docs/iv/" + "\x00\x00\x00\x00" + "/"},
		{"posting_prefix_be", PostingPrefix("docs", "iv", 0x01020304), pfx + "p/docs/iv/" + "\x01\x02\x03\x04" + "/"},
		{"posting_prefix_null", PostingPrefix("docs", "iv", NullList), pfx + "p/docs/iv/" + "\xff\xff\xff\xff" + "/"},
		{"posting_key", PostingKey("docs", "iv", 0x01020304, []byte{0xde, 0xad}), pfx + "p/docs/iv/" + "\x01\x02\x03\x04" + "/" + "\xde\xad"},
		{"empty_centroids_key", CentroidsKey("", ""), pfx + "c//"},
		{"empty_family", PostingFamily("", ""), pfx + "p///"},
		{"empty_prefix", PostingPrefix("", "", 0), pfx + "p///" + "\x00\x00\x00\x00" + "/"},
		{"binary_names", PostingKey("t\x00x", "i\xff", 2, nil), pfx + "p/" + "t\x00x" + "/" + "i\xff" + "/" + "\x00\x00\x00\x02" + "/"},
	}
	for _, tc := range exact {
		if string(tc.got) != tc.want {
			t.Fatalf("%s = %q, want %q", tc.name, tc.got, tc.want)
		}
	}

	// PostingKey owns its bytes: mutating pkenc afterwards must not alter it.
	pk := []byte{1, 2, 3}
	owned := PostingKey("docs", "iv", 4, pk)
	pk[0] = 0xff
	if owned[len(owned)-3] != 1 {
		t.Fatalf("PostingKey aliased pkenc bytes: tail = % x", owned[len(owned)-3:])
	}
	// Keys sharing a list prefix sort by pkenc.
	ka := PostingKey("docs", "iv", 4, []byte{1})
	kb := PostingKey("docs", "iv", 4, []byte{2})
	if bytes.Compare(ka, kb) >= 0 {
		t.Fatalf("keys not ordered by pkenc: %q >= %q", ka, kb)
	}
}

func TestAssignEdgeCases(t *testing.T) {
	for _, m := range []Metric{MetricL2, MetricCosine, MetricIP} {
		if _, err := Assign(m, nil, []float32{1}); !errors.Is(err, ErrCorruption) {
			t.Fatalf("%v.Assign(empty) err = %v, want ErrCorruption", m, err)
		}
		if _, err := Assign(m, [][]float32{{1, 2}}, []float32{1}); !errors.Is(err, ErrDimensionMismatch) {
			t.Fatalf("%v.Assign(dim mismatch) err = %v, want ErrDimensionMismatch", m, err)
		}
		if _, err := Assign(m, [][]float32{{1, 2}}, []float32{1, 2, 3}); !errors.Is(err, ErrDimensionMismatch) {
			t.Fatalf("%v.Assign(dim mismatch 2) err = %v, want ErrDimensionMismatch", m, err)
		}
	}
	if _, err := Assign(Metric(42), [][]float32{{1}}, []float32{1}); !errors.Is(err, ErrInvalidMetric) {
		t.Fatalf("Assign(invalid metric) err = %v, want ErrInvalidMetric", err)
	}

	cents := [][]float32{{0, 0}, {10, 0}}
	cases := []struct {
		name  string
		cents [][]float32
		v     []float32
		want  uint32
	}{
		{"l2_near_first", cents, []float32{2, 0}, 0},
		{"l2_near_second", cents, []float32{8, 0}, 1},
		{"l2_tie_first_wins", cents, []float32{5, 0}, 0},
		{"ip_prefers_positive", [][]float32{{1, 0}, {-1, 0}}, []float32{2, 0}, 0},
		{"ip_prefers_negative", [][]float32{{1, 0}, {-1, 0}}, []float32{-2, 0}, 1},
		{"cosine_direction", [][]float32{{1, 0}, {0, 1}}, []float32{0.9, 0.1}, 0},
		{"cosine_zero_query_all_inf", [][]float32{{1, 0}, {0, 1}}, []float32{0, 0}, 0},
		{"cosine_zero_centroid_skipped", [][]float32{{0, 0}, {1, 0}}, []float32{1, 0}, 1},
		{"cosine_zero_query_skips_all", [][]float32{{0, 0}, {1, 0}}, []float32{0, 0}, 0},
	}
	metricOf := map[string]Metric{
		"l2_near_first":                MetricL2,
		"l2_near_second":               MetricL2,
		"l2_tie_first_wins":            MetricL2,
		"ip_prefers_positive":          MetricIP,
		"ip_prefers_negative":          MetricIP,
		"cosine_direction":             MetricCosine,
		"cosine_zero_query_all_inf":    MetricCosine,
		"cosine_zero_centroid_skipped": MetricCosine,
		"cosine_zero_query_skips_all":  MetricCosine,
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Assign(metricOf[tc.name], tc.cents, tc.v)
			if err != nil {
				t.Fatalf("Assign: %v", err)
			}
			if got != tc.want {
				t.Fatalf("Assign = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestNearestListsEdgeCases(t *testing.T) {
	for _, m := range []Metric{MetricL2, MetricCosine, MetricIP} {
		if _, err := NearestLists(m, nil, []float32{1}, 1); !errors.Is(err, ErrCorruption) {
			t.Fatalf("%v.NearestLists(empty) err = %v, want ErrCorruption", m, err)
		}
		if _, err := NearestLists(m, [][]float32{{1, 2}}, []float32{1}, 1); !errors.Is(err, ErrDimensionMismatch) {
			t.Fatalf("%v.NearestLists(dim mismatch) err = %v, want ErrDimensionMismatch", m, err)
		}
		// Even nprobe=0 validates dimensions.
		if _, err := NearestLists(m, [][]float32{{1, 2}}, []float32{1}, 0); !errors.Is(err, ErrDimensionMismatch) {
			t.Fatalf("%v.NearestLists(nprobe=0 dim mismatch) err = %v, want ErrDimensionMismatch", m, err)
		}
	}
	if _, err := NearestLists(Metric(42), [][]float32{{1}}, []float32{1}, 1); !errors.Is(err, ErrInvalidMetric) {
		t.Fatalf("NearestLists(invalid metric) err = %v, want ErrInvalidMetric", err)
	}

	cases := []struct {
		name   string
		metric Metric
		cents  [][]float32
		query  []float32
		nprobe uint32
		want   []uint32
	}{
		{
			"l2_order_and_subset",
			MetricL2,
			[][]float32{{0, 0}, {10, 0}, {5, 0}, {20, 0}},
			[]float32{4.9, 0},
			2,
			[]uint32{2, 0},
		},
		{
			"l2_all_when_nprobe_large",
			MetricL2,
			[][]float32{{0, 0}, {10, 0}, {5, 0}, {20, 0}},
			[]float32{4.9, 0},
			10,
			[]uint32{2, 0, 1, 3},
		},
		{
			"l2_ties_lower_index_first",
			MetricL2,
			[][]float32{{1, 0}, {-1, 0}, {0, 1}, {0, -1}},
			[]float32{0, 0},
			2,
			[]uint32{0, 1},
		},
		{
			"cosine_zero_norm_last",
			MetricCosine,
			[][]float32{{0, 0}, {1, 0}, {0, 1}},
			[]float32{1, 0},
			3,
			[]uint32{1, 2, 0},
		},
		{
			"cosine_zero_query_all_tied",
			MetricCosine,
			[][]float32{{1, 0}, {0, 1}, {-1, 0}},
			[]float32{0, 0},
			2,
			[]uint32{0, 1},
		},
		{
			"ip_order",
			MetricIP,
			[][]float32{{1, 0}, {2, 0}, {0, 1}},
			[]float32{1, 0},
			3,
			[]uint32{1, 0, 2},
		},
		{
			"nprobe_zero",
			MetricL2,
			[][]float32{{1, 0}, {2, 0}},
			[]float32{0, 0},
			0,
			[]uint32{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NearestLists(tc.metric, tc.cents, tc.query, tc.nprobe)
			if err != nil {
				t.Fatalf("NearestLists: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("len = %d, want %d (got %v)", len(got), len(tc.want), got)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			}
		})
	}
}

func TestTrainValidationAndEdgeCases(t *testing.T) {
	badParams := []struct {
		name   string
		metric Metric
		dims   uint16
		vecs   [][]byte
		lists  uint32
		want   error
	}{
		{"lists_zero", MetricL2, 2, nil, 0, ErrBadVectorIndex},
		{"lists_too_many", MetricL2, 2, nil, MaxLists + 1, ErrBadVectorIndex},
		{"dims_zero", MetricL2, 0, nil, 2, ErrBadVectorIndex},
		{"dims_too_many", MetricL2, 4097, nil, 2, ErrBadVectorIndex},
		{"invalid_metric", Metric(42), 2, nil, 2, ErrInvalidMetric},
	}
	for _, tc := range badParams {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Train(tc.metric, tc.dims, tc.vecs, tc.lists); !errors.Is(err, tc.want) {
				t.Fatalf("Train err = %v, want %v", err, tc.want)
			}
		})
	}

	t.Run("dim_mismatch", func(t *testing.T) {
		vecs := [][]byte{mustEncode(t, 1, 2, 3)}
		_, err := Train(MetricL2, 2, vecs, 1)
		wantErr(t, err, ErrDimensionMismatch)
	})
	t.Run("corrupt_vector", func(t *testing.T) {
		vecs := [][]byte{{1, 2, 3}}
		_, err := Train(MetricL2, 2, vecs, 1)
		wantErr(t, err, ErrCorruption)
	})
	t.Run("corrupt_before_dims_check", func(t *testing.T) {
		// The first vector is corrupt and the second has wrong dims; Decode
		// fails on the first vector.
		vecs := [][]byte{{1}, mustEncode(t, 1, 2, 3)}
		_, err := Train(MetricL2, 2, vecs, 1)
		wantErr(t, err, ErrCorruption)
	})
	t.Run("single_list_is_mean", func(t *testing.T) {
		vecs := [][]byte{
			mustEncode(t, 0, 0),
			mustEncode(t, 2, 0),
			mustEncode(t, 4, 0),
		}
		cents, err := Train(MetricL2, 2, vecs, 1)
		if err != nil {
			t.Fatalf("Train: %v", err)
		}
		defer FreeCentroids(cents)
		if len(cents) != 1 || len(cents[0]) != 2 {
			t.Fatalf("shape = %d rows", len(cents))
		}
		if cents[0][0] != 2 || cents[0][1] != 0 {
			t.Fatalf("centroid = %v, want [2 0]", cents[0])
		}
	})
	t.Run("more_lists_than_rows_deterministic", func(t *testing.T) {
		vecs := [][]byte{mustEncode(t, 0, 0), mustEncode(t, 10, 0)}
		c1, err := Train(MetricL2, 2, vecs, 5)
		if err != nil {
			t.Fatalf("Train c1: %v", err)
		}
		defer FreeCentroids(c1)
		c2, err := Train(MetricL2, 2, vecs, 5)
		if err != nil {
			t.Fatalf("Train c2: %v", err)
		}
		defer FreeCentroids(c2)
		if len(c1) != 5 {
			t.Fatalf("len(c1) = %d, want 5", len(c1))
		}
		for i := range c1 {
			if len(c1[i]) != 2 {
				t.Fatalf("row %d len = %d, want 2", i, len(c1[i]))
			}
			for j := range c1[i] {
				if math.IsNaN(float64(c1[i][j])) || math.IsInf(float64(c1[i][j]), 0) {
					t.Fatalf("row %d non-finite value %v", i, c1[i][j])
				}
				if c1[i][j] != c2[i][j] {
					t.Fatalf("centroid[%d][%d] differs between runs: %v vs %v", i, j, c1[i][j], c2[i][j])
				}
			}
		}
	})
	t.Run("cosine_zero_norm_rows", func(t *testing.T) {
		zeros := [][]byte{mustEncode(t, 0, 0), mustEncode(t, 0, 0)}
		c1, err := Train(MetricCosine, 2, zeros, 2)
		if err != nil {
			t.Fatalf("Train c1: %v", err)
		}
		defer FreeCentroids(c1)
		c2, err := Train(MetricCosine, 2, zeros, 2)
		if err != nil {
			t.Fatalf("Train c2: %v", err)
		}
		defer FreeCentroids(c2)
		if len(c1) != 2 || len(c1[0]) != 2 || len(c1[1]) != 2 {
			t.Fatalf("unexpected shape")
		}
		for i := range c1 {
			for j := range c1[i] {
				if math.IsNaN(float64(c1[i][j])) || math.IsInf(float64(c1[i][j]), 0) {
					t.Fatalf("non-finite centroid[%d][%d] = %v", i, j, c1[i][j])
				}
				if c1[i][j] != c2[i][j] {
					t.Fatalf("non-deterministic centroid[%d][%d]", i, j)
				}
			}
		}
	})
}

func TestCentroidImageEdgeAndHostileInputs(t *testing.T) {
	t.Run("varint_count_boundaries", func(t *testing.T) {
		for _, count := range []int{0, 1, 127, 128, 130} {
			cents := make([][]float32, count)
			for i := range cents {
				cents[i] = []float32{float32(i)}
			}
			img := mustEncodeCentroids(t, 1, cents, QuantNone)
			var wantHeader []byte
			wantHeader = binary.AppendUvarint(wantHeader, uint64(count))
			wantHeader = append(wantHeader, 1, 0, 0) // dims 1 LE, quant none
			if !bytes.HasPrefix(img, wantHeader) {
				t.Fatalf("count %d header = % x, want prefix % x", count, img[:len(wantHeader)], wantHeader)
			}
			back := mustDecodeCentroids(t, img, 1, uint32(count), QuantNone)
			if len(back) != count {
				t.Fatalf("count %d decoded len = %d", count, len(back))
			}
			for i := range back {
				if len(back[i]) != 1 || back[i][0] != float32(i) {
					t.Fatalf("count %d row %d = %v", count, i, back[i])
				}
			}
			sq := mustEncodeCentroids(t, 1, cents, QuantSQ8)
			sback := mustDecodeCentroids(t, sq, 1, uint32(count), QuantSQ8)
			if len(sback) != count {
				t.Fatalf("sq8 count %d decoded len = %d", count, len(sback))
			}
			for i := range sback {
				if len(sback[i]) != 1 || sback[i][0] != float32(i) {
					t.Fatalf("sq8 count %d row %d = %v", count, i, sback[i])
				}
			}
		}
	})

	t.Run("empty_image", func(t *testing.T) {
		img := mustEncodeCentroids(t, 2, nil, QuantNone)
		if !bytes.Equal(img, []byte{0, 2, 0, 0}) {
			t.Fatalf("empty image = % x, want 00 02 00 00", img)
		}
		back := mustDecodeCentroids(t, img, 2, 0, QuantNone)
		if len(back) != 0 {
			t.Fatalf("decoded empty image has %d rows", len(back))
		}
		sq := mustEncodeCentroids(t, 2, nil, QuantSQ8)
		if !bytes.Equal(sq, []byte{0, 2, 0, 1}) {
			t.Fatalf("empty sq8 image = % x, want 00 02 00 01", sq)
		}
		sback := mustDecodeCentroids(t, sq, 2, 0, QuantSQ8)
		if len(sback) != 0 {
			t.Fatalf("decoded empty sq8 image has %d rows", len(sback))
		}
	})

	t.Run("encode_validation", func(t *testing.T) {
		nan := float32(math.NaN())
		inf := float32(math.Inf(1))
		cases := []struct {
			name  string
			dims  uint16
			cents [][]float32
			q     Quant
			want  error
		}{
			{"dims_zero", 0, nil, QuantNone, ErrBadVector},
			{"dims_too_many", 4097, nil, QuantNone, ErrBadVector},
			{"row_dim_mismatch", 2, [][]float32{{1}}, QuantNone, ErrDimensionMismatch},
			{"row_dim_mismatch_sq8", 2, [][]float32{{1, 2, 3}}, QuantSQ8, ErrDimensionMismatch},
			{"invalid_quant", 2, [][]float32{{1, 2}}, Quant(7), ErrInvalidQuant},
			{"nan_none", 2, [][]float32{{1, 2}, {nan, 0}}, QuantNone, ErrNonFinite},
			{"inf_none", 2, [][]float32{{inf, 2}}, QuantNone, ErrNonFinite},
			{"nan_sq8", 2, [][]float32{{1, 2}, {0, nan}}, QuantSQ8, ErrNonFinite},
			{"inf_sq8", 2, [][]float32{{0, inf}}, QuantSQ8, ErrNonFinite},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := EncodeCentroids(tc.dims, tc.cents, tc.q); !errors.Is(err, tc.want) {
					t.Fatalf("EncodeCentroids err = %v, want %v", err, tc.want)
				}
			})
		}
	})

	t.Run("decode_hostile_headers", func(t *testing.T) {
		goodNone := mustEncodeCentroids(t, 2, [][]float32{{1, 2}, {3, 4}}, QuantNone)
		goodSQ8 := mustEncodeCentroids(t, 2, [][]float32{{1, 2}, {3, 4}}, QuantSQ8)
		cases := []struct {
			name  string
			buf   []byte
			dims  uint16
			lists uint32
			q     Quant
		}{
			{"empty", []byte{}, 2, 2, QuantNone},
			{"varint_truncated", []byte{0x80}, 2, 2, QuantNone},
			{"varint_overflow_6_bytes", []byte{0x80, 0x80, 0x80, 0x80, 0x80}, 2, 2, QuantNone},
			{"header_truncated_after_varint", []byte{2, 2}, 2, 2, QuantNone},
			{"header_truncated_before_quant", []byte{2, 2, 0}, 2, 2, QuantNone},
			{"dims_zero_image", []byte{0, 0, 0, 0}, 0, 0, QuantNone},
			{"dims_too_many_image", []byte{0, 0x01, 0x10, 0}, 4097, 0, QuantNone},
			{"tag_invalid", []byte{0, 2, 0, 7}, 2, 0, QuantNone},
			{"tag_invalid_255", []byte{0, 2, 0, 255}, 2, 0, QuantNone},
			{"huge_count_none", []byte{0xff, 0xff, 0xff, 0xff, 0x0f, 2, 0, 0}, 2, math.MaxUint32, QuantNone},
			{"huge_count_sq8", []byte{0xff, 0xff, 0xff, 0xff, 0x0f, 2, 0, 1}, 2, math.MaxUint32, QuantSQ8},
			{"none_trailing_byte", append(append([]byte(nil), goodNone...), 0), 2, 2, QuantNone},
			{"sq8_trailing_byte", append(append([]byte(nil), goodSQ8...), 0), 2, 2, QuantSQ8},
			{"none_wrong_quant_expect", goodNone, 2, 2, QuantSQ8},
			{"sq8_wrong_quant_expect", goodSQ8, 2, 2, QuantNone},
			{"none_wrong_dims", goodNone, 1, 2, QuantNone},
			{"sq8_wrong_lists", goodSQ8, 2, 1, QuantSQ8},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := DecodeCentroids(tc.buf, tc.dims, tc.lists, tc.q); !errors.Is(err, ErrCorruption) {
					t.Fatalf("DecodeCentroids err = %v, want ErrCorruption", err)
				}
			})
		}

		// Every proper truncation of valid images is corruption.
		for n := 0; n < len(goodNone); n++ {
			if _, err := DecodeCentroids(goodNone[:n], 2, 2, QuantNone); !errors.Is(err, ErrCorruption) {
				t.Fatalf("none truncation at %d err = %v, want ErrCorruption", n, err)
			}
		}
		for n := 0; n < len(goodSQ8); n++ {
			if _, err := DecodeCentroids(goodSQ8[:n], 2, 2, QuantSQ8); !errors.Is(err, ErrCorruption) {
				t.Fatalf("sq8 truncation at %d err = %v, want ErrCorruption", n, err)
			}
		}

		// Non-canonical (overlong) varint count 0 is accepted by the Zig
		// decoder, matching its bit-assembly logic.
		nonCanonical := []byte{0x80, 0x00, 0x01, 0x00, 0x00}
		back, err := DecodeCentroids(nonCanonical, 1, 0, QuantNone)
		if err != nil || len(back) != 0 {
			t.Fatalf("non-canonical count 0 = (%v, %v), want empty nil error", back, err)
		}
	})

	t.Run("sq8_row_tampering", func(t *testing.T) {
		img := mustEncodeCentroids(t, 2, [][]float32{{1, 2}}, QuantSQ8)
		// Header: count(1) dims(2) quant(1) then row: dims(2) lo(4) span(4) codes(2).
		if len(img) != 4+10+2 {
			t.Fatalf("unexpected sq8 image len %d", len(img))
		}
		// NaN lo.
		b := append([]byte(nil), img...)
		binary.LittleEndian.PutUint32(b[6:10], math.Float32bits(float32(math.NaN())))
		if _, err := DecodeCentroids(b, 2, 1, QuantSQ8); !errors.Is(err, ErrCorruption) {
			t.Fatalf("nan lo err = %v", err)
		}
		// Negative span.
		b = append([]byte(nil), img...)
		binary.LittleEndian.PutUint32(b[10:14], math.Float32bits(-1))
		if _, err := DecodeCentroids(b, 2, 1, QuantSQ8); !errors.Is(err, ErrCorruption) {
			t.Fatalf("negative span err = %v", err)
		}
		// Inner dims header disagreement.
		b = append([]byte(nil), img...)
		binary.LittleEndian.PutUint16(b[4:6], 3)
		if _, err := DecodeCentroids(b, 2, 1, QuantSQ8); !errors.Is(err, ErrCorruption) {
			t.Fatalf("inner dims mismatch err = %v", err)
		}
		// Outer quant tag tampering.
		b = append([]byte(nil), img...)
		b[3] = 2
		if _, err := DecodeCentroids(b, 2, 1, QuantSQ8); !errors.Is(err, ErrCorruption) {
			t.Fatalf("outer quant tamper err = %v", err)
		}
	})

	t.Run("none_decode_preserves_arbitrary_bits", func(t *testing.T) {
		// Structural decode accepts arbitrary float bits (including NaN).
		img := make([]byte, 4+4)
		img[0] = 1 // one centroid
		img[1] = 1 // dims 1 LE
		img[2] = 0
		img[3] = 0 // quant none
		binary.LittleEndian.PutUint32(img[4:8], math.Float32bits(float32(math.NaN())))
		back, err := DecodeCentroids(img, 1, 1, QuantNone)
		if err != nil {
			t.Fatalf("DecodeCentroids(NaN payload): %v", err)
		}
		if len(back) != 1 || len(back[0]) != 1 || !math.IsNaN(float64(back[0][0])) {
			t.Fatalf("decoded NaN payload = %v", back)
		}
		// Negative zero bit pattern survives bit-exactly.
		img = append(img[:4], 0, 0, 0, 0x80) // -0.0 bits 0x80000000 LE
		back, err = DecodeCentroids(img, 1, 1, QuantNone)
		if err != nil {
			t.Fatalf("DecodeCentroids(-0): %v", err)
		}
		if math.Float32bits(back[0][0]) != 0x80000000 {
			t.Fatalf("-0 bits = %#x, want 0x80000000", math.Float32bits(back[0][0]))
		}
	})
}

// TestZigGoldenParity pins byte encodings, SQ8 dequantization, and training
// outputs to the reference Zig implementation (generated by running the
// unmodified vec_codec.zig/vec_index.zig with Zig).
func TestZigGoldenParity(t *testing.T) {
	mustHex := func(s string) []byte {
		t.Helper()
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatalf("bad hex literal: %v", err)
		}
		return b
	}
	flatBits := func(rows [][]float32) []uint32 {
		out := make([]uint32, 0)
		for _, r := range rows {
			for _, x := range r {
				out = append(out, math.Float32bits(x))
			}
		}
		return out
	}
	wantBits := func(name string, rows [][]float32, want []uint32) {
		t.Helper()
		got := flatBits(rows)
		if len(got) != len(want) {
			t.Fatalf("%s: %d floats, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s[%d] = %#08x, want %#08x", name, i, got[i], want[i])
			}
		}
	}

	cents := [][]float32{
		{1.5, -2.0, 3.25, 0},
		{100, 0.5, -7, 2},
	}
	imgNone := mustEncodeCentroids(t, 4, cents, QuantNone)
	wantNone := mustHex("020400000000c03f000000c000005040000000000000c8420000003f0000e0c000000040")
	if !bytes.Equal(imgNone, wantNone) {
		t.Fatalf("none image = % x, want % x", imgNone, wantNone)
	}
	imgSQ8 := mustEncodeCentroids(t, 4, cents, QuantSQ8)
	wantSQ8 := mustHex("020400010400000000c00000a840aa00ff6104000000e0c00000d642ff120015")
	if !bytes.Equal(imgSQ8, wantSQ8) {
		t.Fatalf("sq8 image = % x, want % x", imgSQ8, wantSQ8)
	}
	decSQ8 := mustDecodeCentroids(t, imgSQ8, 4, 2, QuantSQ8)
	wantBits("cents_sq8_dec", decSQ8, []uint32{
		0x3fc00000, 0xc0000000, 0x40500000, 0xbb40c000,
		0x42c80000, 0x3f0d8d90, 0xc0e00000, 0x3fe7e7e8,
	})

	// Two tight clusters on the x axis (Zig vec_index test data).
	raw := make([][]byte, 0, 20)
	for i := 0; i < 20; i++ {
		var x float32
		if i < 10 {
			x = float32(i) * 0.01
		} else {
			x = 100 + float32(i)*0.01
		}
		raw = append(raw, mustEncode(t, x, 0))
	}
	clusters, err := Train(MetricL2, 2, raw, 2)
	if err != nil {
		t.Fatalf("Train clusters: %v", err)
	}
	wantBits("train_clusters", clusters, []uint32{0x42c84a3e, 0x00000000, 0x3d3851eb, 0x00000000})

	// Five 3-d points, three lists: exercises k-means++ weighting, duplicate
	// nudging, Lloyd iterations, and all three metrics.
	pts := [][]float32{
		{1, 2, 3}, {1, 2, 3}, {1, 2, 3}, {5, -1, 0.5}, {-4, 3, 2.5},
	}
	var raw2 [][]byte
	for _, p := range pts {
		raw2 = append(raw2, mustEncode(t, p...))
	}
	cL2, err := Train(MetricL2, 3, raw2, 3)
	if err != nil {
		t.Fatalf("Train l2: %v", err)
	}
	wantBits("train_5pts", cL2, []uint32{
		0x3f800000, 0x40000000, 0x40400000,
		0x40a00000, 0xbf800000, 0x3f000000,
		0xc0800000, 0x40400000, 0x40200000,
	})
	cCos, err := Train(MetricCosine, 3, raw2, 3)
	if err != nil {
		t.Fatalf("Train cosine: %v", err)
	}
	wantBits("train_5pts_cos", cCos, []uint32{
		0x3f800000, 0x40000000, 0x40400000,
		0x40a00000, 0xbf800000, 0x3f000000,
		0xc0800000, 0x40400000, 0x40200000,
	})
	cIP, err := Train(MetricIP, 3, raw2, 3)
	if err != nil {
		t.Fatalf("Train ip: %v", err)
	}
	wantBits("train_5pts_ip", cIP, []uint32{
		0xc0800000, 0x40400000, 0x40200000,
		0x40a00000, 0xbf800000, 0x3f000000,
		0x3f800000, 0x40000000, 0x40400000,
	})

	// Empty-input pseudo-centroids pin the SplitMix64 stream and rounding.
	emptyL2 := mustTrain(t, MetricL2, 4, nil, 1)
	wantBits("train_empty_l2", emptyL2, []uint32{0x3e807a51, 0x3dc9faf3, 0xbe60d329, 0xbf50e83e})
	emptyCos := mustTrain(t, MetricCosine, 4, nil, 3)
	wantBits("train_empty_cos", emptyCos, []uint32{
		0x3e90d70f, 0x3de3b415, 0xbe7d7517, 0xbf6b8336,
		0xbf61dc25, 0xbeea68f6, 0x3dd793e0, 0xbcf81f59,
		0xbe9c83b8, 0xbf1cd7fa, 0x3e6e363a, 0x3f30d1ec,
	})
	emptyIP := mustTrain(t, MetricIP, 4, nil, 2)
	wantBits("train_empty_ip", emptyIP, []uint32{
		0x3e807a51, 0x3dc9faf3, 0xbe60d329, 0xbf50e83e,
		0xbf44a425, 0xbecc15cd, 0x3dbbb067, 0xbcd8060f,
	})

	gotLists, err := NearestLists(MetricL2, [][]float32{{0, 0}, {10, 0}, {5, 0}, {20, 0}}, []float32{4.9, 0}, 2)
	if err != nil {
		t.Fatalf("NearestLists: %v", err)
	}
	if len(gotLists) != 2 || gotLists[0] != 2 || gotLists[1] != 0 {
		t.Fatalf("nearest = %v, want [2 0]", gotLists)
	}
}

func mustTrain(t *testing.T, m Metric, dims uint16, vecs [][]byte, lists uint32) [][]float32 {
	t.Helper()
	c, err := Train(m, dims, vecs, lists)
	if err != nil {
		t.Fatalf("Train(%v, %d, %d vecs, %d): %v", m, dims, len(vecs), lists, err)
	}
	return c
}

func TestHostileCentroidImagesNeverPanic(t *testing.T) {
	rng := rand.New(rand.NewSource(0xC0FFEE))
	for i := 0; i < 200; i++ {
		var g []byte
		if i < 100 {
			g = make([]byte, 64)
			for j := range g {
				g[j] = byte(rng.Intn(256))
			}
		} else {
			n := rng.Intn(71)
			g = make([]byte, n)
			for j := range g {
				g[j] = byte(rng.Intn(256))
			}
		}
		for _, q := range []Quant{QuantNone, QuantSQ8} {
			if c, err := DecodeCentroids(g, 2, 2, q); err == nil {
				if len(c) != 2 || len(c[0]) != 2 || len(c[1]) != 2 {
					t.Fatalf("accepted image with bad shape: %d rows", len(c))
				}
				FreeCentroids(c)
			} else if !errors.Is(err, ErrCorruption) {
				t.Fatalf("DecodeCentroids(garbage) err = %v, want ErrCorruption", err)
			}
		}
	}
}
