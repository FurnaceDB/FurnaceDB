// IVF vector-index layout, training and assignment (pure: standard library
// only).
//
// Design: one posting list per centroid, stored as LSM-native prefix keys so
// list scans are plain prefix scans and all writes ride the SQL sink
// (atomic, txn-aware) like ordinary secondary-index entries.
//
// Key layout under the reserved \x00__vec__/ prefix (never shared with SQL
// data/index scans, so vector keys can neither pollute nor be swept by them):
//   - c/<table>/<iname>                          centroids image
//   - p/<table>/<iname>/<list BE u32>/<pkenc>    posting -> rowkey bytes
//     (list 0xFFFFFFFF is the reserved NULL-vector list)
//
// Centroids image: nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload.
// Centroids change only via REINDEX (atomic swap with rebuilt postings);
// delete/update maintenance recomputes the identical key from the row alone,
// so posting keys stay valid between rebuilds.
//
// Training is seeded-deterministic (SplitMix64, fixed seed): same data + same
// params = same centroids on every machine, every run. Empty tables get
// deterministic pseudo-centroids (documented: bulk-load BEFORE CREATE VECTOR
// INDEX for best recall).

package vec

import (
	"encoding/binary"
	"errors"
	"math"
	"sort"
)

// ErrBadVectorIndex reports invalid index training parameters (lists or dims
// outside their allowed ranges).
var ErrBadVectorIndex = errors.New("vec: bad vector index")

// VecPfx is the reserved prefix isolating vector internals from all other
// keyspaces.
const VecPfx = "\x00__vec__/"

// NullList is the posting list reserved for NULL-vector rows. NULLs have no
// distance, but the engine sorts NULL first in ORDER BY, so an IVF candidate
// scan must include them or indexed queries would silently drop rows the exact
// path returns first. The null list is scanned alongside the nprobe lists on
// every accelerated query; ORDER BY placement stays exact because candidates
// are always re-sorted.
const NullList uint32 = math.MaxUint32

// TrainSeed is the fixed training seed: determinism beats randomness here
// (reproducible indexes, reproducible tests, reproducible bugs).
const TrainSeed uint64 = 0x564543544F524156 // "VECTORAV" bytes

// MaxLists is the hard cap on posting lists (key-space sanity + OOM guard).
const MaxLists = 4096

// splitMix64 is a tiny deterministic PRNG for training initialization.
type splitMix64 struct {
	s uint64
}

func (r *splitMix64) next() uint64 {
	r.s += 0x9E3779B97F4A7C15
	z := r.s
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func (r *splitMix64) unit() float64 {
	// [0,1): top 53 bits.
	return float64(r.next()>>11) / 9007199254740992.0
}

// CentroidsKey returns the c/<table>/<iname> centroids-image key.
func CentroidsKey(table, iname string) []byte {
	out := make([]byte, 0, len(VecPfx)+2+len(table)+1+len(iname))
	out = append(out, VecPfx...)
	out = append(out, "c/"...)
	out = append(out, table...)
	out = append(out, '/')
	out = append(out, iname...)
	return out
}

// PostingFamily returns the p/<table>/<iname>/ posting-list family prefix.
func PostingFamily(table, iname string) []byte {
	out := make([]byte, 0, len(VecPfx)+2+len(table)+1+len(iname)+1)
	out = append(out, VecPfx...)
	out = append(out, "p/"...)
	out = append(out, table...)
	out = append(out, '/')
	out = append(out, iname...)
	out = append(out, '/')
	return out
}

// PostingPrefix returns one list's scan prefix: family + list BE u32 + '/'.
func PostingPrefix(table, iname string, list uint32) []byte {
	out := make([]byte, 0, len(VecPfx)+2+len(table)+1+len(iname)+1+4+1)
	out = append(out, VecPfx...)
	out = append(out, "p/"...)
	out = append(out, table...)
	out = append(out, '/')
	out = append(out, iname...)
	out = append(out, '/')
	out = binary.BigEndian.AppendUint32(out, list)
	out = append(out, '/')
	return out
}

// PostingKey returns the full posting key: list prefix + pk encoding.
func PostingKey(table, iname string, list uint32, pkenc []byte) []byte {
	out := make([]byte, 0, len(VecPfx)+2+len(table)+1+len(iname)+1+4+1+len(pkenc))
	out = append(out, VecPfx...)
	out = append(out, "p/"...)
	out = append(out, table...)
	out = append(out, '/')
	out = append(out, iname...)
	out = append(out, '/')
	out = binary.BigEndian.AppendUint32(out, list)
	out = append(out, '/')
	out = append(out, pkenc...)
	return out
}

// EncodeCentroids encodes centroids (each a dims-long f32 row) to the image
// layout: nlists uvarint ++ dims u16 LE ++ quant u8 ++ payload. The quant tag
// is self-describing so a reader never guesses precision; DecodeCentroids
// cross-checks it against the catalog definition (divergence = ErrCorruption).
func EncodeCentroids(dims uint16, centroids [][]float32, quant Quant) ([]byte, error) {
	for _, c := range centroids {
		if len(c) != int(dims) {
			return nil, ErrDimensionMismatch
		}
	}
	if _, err := CheckDims(int(dims)); err != nil {
		return nil, err
	}
	if !quant.valid() {
		return nil, ErrInvalidQuant
	}
	out := make([]byte, 0, 16+len(centroids)*int(dims)*4)
	out = binary.AppendUvarint(out, uint64(len(centroids)))
	var db [2]byte
	binary.LittleEndian.PutUint16(db[:], dims)
	out = append(out, db[:]...)
	out = append(out, byte(quant))
	switch quant {
	case QuantNone:
		for _, c := range centroids {
			for _, x := range c {
				if !isFinite32(x) {
					return nil, ErrNonFinite
				}
				var fb [4]byte
				binary.LittleEndian.PutUint32(fb[:], math.Float32bits(x))
				out = append(out, fb[:]...)
			}
		}
	case QuantSQ8:
		for _, c := range centroids {
			qi, err := SQ8Encode(c)
			if err != nil {
				return nil, err
			}
			out = append(out, qi...)
		}
	}
	return out, nil
}

// DecodeCentroids decodes a centroids image with full structural validation
// into a matrix of f32 rows. Quantized rows dequantize on load, so
// training/assignment always see f32. All structural failures, including
// catalog/image divergence in dims, count, or quantization, return
// ErrCorruption.
func DecodeCentroids(buf []byte, expectDims uint16, expectLists uint32, expectQuant Quant) ([][]float32, error) {
	pos := 0
	var n uint64
	var shift uint
	for {
		if pos >= len(buf) {
			return nil, ErrCorruption
		}
		b := buf[pos]
		pos++
		n |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		// u32 needs at most 5 bytes: a continuation past shift 28 means
		// overflow (checked BEFORE incrementing: the shift itself would wrap).
		if shift == 28 {
			return nil, ErrCorruption
		}
		shift += 7
	}
	if n != uint64(expectLists) {
		return nil, ErrCorruption
	}
	if pos+2 > len(buf) {
		return nil, ErrCorruption
	}
	dims := binary.LittleEndian.Uint16(buf[pos : pos+2])
	pos += 2
	if dims != expectDims {
		return nil, ErrCorruption
	}
	if dims == 0 || int(dims) > MaxDims {
		return nil, ErrCorruption
	}
	if pos+1 > len(buf) {
		return nil, ErrCorruption
	}
	quant, ok := quantFromTag(buf[pos])
	pos++
	if !ok {
		return nil, ErrCorruption
	}
	// Catalog/image divergence (or a hostile tag) fails here, never as a
	// silent precision change.
	if quant != expectQuant {
		return nil, ErrCorruption
	}
	// Exact-size images are length-checked upfront (trailing garbage is
	// corruption); sq8 rows have fixed size (10 + dims), checked upfront
	// too so hostile counts never trigger a huge allocation.
	switch quant {
	case QuantNone:
		need := n * uint64(dims) * 4
		if uint64(len(buf)-pos) != need {
			return nil, ErrCorruption
		}
	case QuantSQ8:
		need := n * (uint64(10) + uint64(dims))
		if uint64(len(buf)-pos) != need {
			return nil, ErrCorruption
		}
	}
	out := make([][]float32, 0, int(n))
	for i := uint64(0); i < n; i++ {
		row := make([]float32, int(dims))
		switch quant {
		case QuantNone:
			for j := 0; j < int(dims); j++ {
				row[j] = math.Float32frombits(binary.LittleEndian.Uint32(buf[pos : pos+4]))
				pos += 4
			}
		case QuantSQ8:
			// One fixed-size sq8 row image per centroid (10 + dims).
			qd, err := SQ8Decode(buf[pos : pos+10+int(dims)])
			if err != nil {
				return nil, ErrCorruption
			}
			if qd.Dims != dims {
				return nil, ErrCorruption
			}
			pos += 10 + int(dims)
			for j := 0; j < int(dims); j++ {
				row[j] = qd.At(j)
			}
		}
		out = append(out, row)
	}
	if pos != len(buf) {
		return nil, ErrCorruption
	}
	return out, nil
}

// quantFromTag maps an on-disk quantization tag byte to a Quant.
func quantFromTag(tag byte) (Quant, bool) {
	switch Quant(tag) {
	case QuantNone:
		return QuantNone, true
	case QuantSQ8:
		return QuantSQ8, true
	default:
		return 0, false
	}
}

// FreeCentroids is a no-op retained for API parity with the Zig allocator
// API; Go's garbage collector owns the rows and slice.
func FreeCentroids(centroids [][]float32) {}

func distL2Sq(a, b []float32) float64 {
	var acc float64
	for i := range a {
		d := float64(a[i]) - float64(b[i])
		// Explicit conversion blocks FMA contraction (matching Zig's strict
		// separate rounding of product and sum).
		acc += float64(d * d)
	}
	return acc
}

func distCosine(a, b []float32) (float64, error) {
	var dot, na, nb float64
	for i := range a {
		fx := float64(a[i])
		fy := float64(b[i])
		dot += fx * fy
		na += fx * fx
		nb += fy * fy
	}
	if na == 0 || nb == 0 {
		return 0, ErrZeroNorm
	}
	return 1.0 - dot/(math.Sqrt(na)*math.Sqrt(nb)), nil
}

func distNegIP(a, b []float32) float64 {
	var dot float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
	}
	return -dot
}

func metricDist(metric Metric, a, b []float32) (float64, error) {
	if len(a) != len(b) {
		return 0, ErrDimensionMismatch
	}
	switch metric {
	case MetricL2:
		return distL2Sq(a, b), nil
	case MetricCosine:
		return distCosine(a, b)
	case MetricIP:
		return distNegIP(a, b), nil
	default:
		return 0, ErrInvalidMetric
	}
}

// Assign returns the nearest centroid index for one vector.
//
// A zero-norm cosine encounter scores +Inf (never nearest unless everything
// is): assignment is internal routing, not a user-visible value; inventing no
// error here keeps queries alive, while the SQL cosine function itself stays
// loud (see Cosine).
func Assign(metric Metric, centroids [][]float32, v []float32) (uint32, error) {
	if len(centroids) == 0 {
		return 0, ErrCorruption
	}
	var best uint32
	bestD := math.Inf(1)
	for i, c := range centroids {
		if len(c) != len(v) {
			return 0, ErrDimensionMismatch
		}
		d, err := metricDist(metric, c, v)
		if errors.Is(err, ErrZeroNorm) {
			d = math.Inf(1)
		} else if err != nil {
			return 0, err
		}
		if d < bestD {
			bestD = d
			best = uint32(i)
		}
	}
	return best, nil
}

// scored is a list id paired with its distance for nprobe selection.
type scored struct {
	d float64
	i uint32
}

// NearestLists returns the nprobe nearest list ids for a query in ascending
// distance order. Ties keep the lower list index first.
func NearestLists(metric Metric, centroids [][]float32, query []float32, nprobe uint32) ([]uint32, error) {
	if len(centroids) == 0 {
		return nil, ErrCorruption
	}
	np := int(nprobe)
	if np > len(centroids) {
		np = len(centroids)
	}
	scoredLists := make([]scored, 0, len(centroids))
	for i, c := range centroids {
		if len(c) != len(query) {
			return nil, ErrDimensionMismatch
		}
		// Zero-norm cosine -> +inf (same routing rule as Assign).
		d, err := metricDist(metric, c, query)
		if errors.Is(err, ErrZeroNorm) {
			d = math.Inf(1)
		} else if err != nil {
			return nil, err
		}
		scoredLists = append(scoredLists, scored{d: d, i: uint32(i)})
	}
	sort.SliceStable(scoredLists, func(a, b int) bool {
		return scoredLists[a].d < scoredLists[b].d
	})
	out := make([]uint32, np)
	for i := range out {
		out[i] = scoredLists[i].i
	}
	return out, nil
}

// nearestCentroidDist returns the smallest distance from r to any centroid,
// mapping zero-norm cosine encounters to +Inf (same routing rule as Assign).
func nearestCentroidDist(metric Metric, cents [][]float32, r []float32) (float64, error) {
	best := math.Inf(1)
	for _, c := range cents {
		d, err := metricDist(metric, c, r)
		if errors.Is(err, ErrZeroNorm) {
			d = math.Inf(1)
		} else if err != nil {
			return 0, err
		}
		if d < best {
			best = d
		}
	}
	return best, nil
}

// equalFloat32Bits compares two rows by raw float32 bit patterns, mirroring
// the Zig bytewise equality check on duplicate seeds.
func equalFloat32Bits(a, b []float32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Float32bits(a[i]) != math.Float32bits(b[i]) {
			return false
		}
	}
	return true
}

// Train trains lists centroids over canonical vectors. It is deterministic:
// k-means++ seeding + Lloyd iterations, all from TrainSeed. Empty input yields
// deterministic pseudo-centroids (documented bulk-load guidance).
func Train(metric Metric, dims uint16, vecs [][]byte, lists uint32) ([][]float32, error) {
	if lists == 0 || lists > MaxLists {
		return nil, ErrBadVectorIndex
	}
	if dims == 0 || int(dims) > MaxDims {
		return nil, ErrBadVectorIndex
	}
	if !metric.valid() {
		return nil, ErrInvalidMetric
	}
	// Materialize rows as f32 (validates every input vector).
	rows := make([][]float32, 0, len(vecs))
	for _, v := range vecs {
		d, err := Decode(v)
		if err != nil {
			return nil, err
		}
		if d.Dims != dims {
			return nil, ErrDimensionMismatch
		}
		row := make([]float32, int(dims))
		for i := 0; i < int(dims); i++ {
			row[i] = d.At(i)
		}
		rows = append(rows, row)
	}
	rng := splitMix64{s: TrainSeed}
	cents := make([][]float32, 0, int(lists))
	nl := int(lists)
	if len(rows) == 0 {
		// No data: deterministic pseudo-centroids (unit-ish for cosine,
		// uniform(-1,1) otherwise). Recall depends on later data matching
		// this draw — bulk-load before CREATE for real quality.
		for i := 0; i < nl; i++ {
			row := make([]float32, int(dims))
			var norm float64
			for j := 0; j < int(dims); j++ {
				x := float32(rng.unit()*2 - 1)
				row[j] = x
				norm += float64(x) * float64(x)
			}
			if metric == MetricCosine && norm > 0 {
				inv := 1.0 / math.Sqrt(norm)
				for j := range row {
					row[j] = float32(float64(row[j]) * inv)
				}
			}
			cents = append(cents, row)
		}
		return cents, nil
	}
	// k-means++ seeding.
	{
		first := rng.next() % uint64(len(rows))
		cents = append(cents, append([]float32(nil), rows[first]...))
	}
	for len(cents) < nl {
		// Squared-distance-weighted draw (k-means++ D^2).
		var total float64
		for _, r := range rows {
			best, err := nearestCentroidDist(metric, cents, r)
			if err != nil {
				return nil, err
			}
			// Explicit conversions block FMA contraction.
			total += float64(best * best)
		}
		pick := rows[len(rows)-1]
		if total > 0 && !math.IsInf(total, 0) && !math.IsNaN(total) {
			target := rng.unit() * total
			for _, r := range rows {
				best, err := nearestCentroidDist(metric, cents, r)
				if err != nil {
					return nil, err
				}
				target -= float64(best * best)
				if target <= 0 {
					pick = r
					break
				}
			}
		}
		// Duplicate seeds collapse (identical pick twice): nudge deterministically.
		dup := false
		for _, c := range cents {
			if equalFloat32Bits(c, pick) {
				dup = true
				break
			}
		}
		row := append([]float32(nil), pick...)
		if dup {
			row[0] += 1e-3
		}
		cents = append(cents, row)
	}
	// Lloyd iterations (capped; early stop on zero moves).
	for iter := 0; iter < 25; iter++ {
		counts := make([]int, nl)
		sums := make([][]float64, nl)
		for i := range sums {
			sums[i] = make([]float64, int(dims))
		}
		for _, r := range rows {
			li, err := Assign(metric, cents, r)
			if err != nil {
				return nil, err
			}
			counts[li]++
			for j, x := range r {
				sums[li][j] += float64(x)
			}
		}
		moved := 0
		for li, c := range cents {
			if counts[li] == 0 {
				continue // empty list keeps its seed
			}
			for j := 0; j < int(dims); j++ {
				nv := float32(sums[li][j] / float64(counts[li]))
				if nv != c[j] {
					moved++
				}
				c[j] = nv
			}
		}
		if moved == 0 {
			break
		}
	}
	return cents, nil
}
