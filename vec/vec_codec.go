// Canonical vector codec + distances (leaf module: standard library only).
//
// Canonical bytes: dims u16 LE ++ dims x f32 LE. Every stored vector,
// query literal and index payload uses exactly this layout, so equality is
// byte equality and cross-module handoffs never re-interpret floats.
//
// Strictness rules (fail loud, never silent):
//   - dims must be in 1..=MaxDims (caps worst-case alloc at 16 KiB).
//   - only finite floats are encodable (NaN/Inf break index ordering and
//     distance invariants; rejected at parse AND encode).
//   - distance operands must share dims, else ErrDimensionMismatch.
//   - truncated/garbage bytes decode to ErrCorruption, never panic.
//   - cosine with a zero-norm operand is ErrZeroNorm (no silent 0.0).

package vec

import (
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"strings"
)

// Sentinel errors. They mirror the Zig error names and are intended to be
// tested with errors.Is.
var (
	// ErrCorruption reports truncated, overlong, or structurally invalid
	// canonical bytes, centroid images, or SQ8 images.
	ErrCorruption = errors.New("vec: corruption")
	// ErrDimensionMismatch reports distance operands, centroid rows, or
	// vector literals whose dimensions disagree with the expectation.
	ErrDimensionMismatch = errors.New("vec: dimension mismatch")
	// ErrZeroNorm reports a cosine distance with a zero-norm operand.
	ErrZeroNorm = errors.New("vec: zero norm")
	// ErrBadVector reports a vector whose dimension count is outside
	// 1..=MaxDims, or a malformed text literal.
	ErrBadVector = errors.New("vec: bad vector")
	// ErrNonFinite reports a NaN or infinite float where only finite
	// values are encodable.
	ErrNonFinite = errors.New("vec: non-finite float")
	// ErrInvalidMetric reports an out-of-range Metric value. Zig enums
	// make this unrepresentable; the Go guard prevents silent fallthrough.
	ErrInvalidMetric = errors.New("vec: invalid metric")
	// ErrInvalidQuant reports an out-of-range Quant value or tag.
	ErrInvalidQuant = errors.New("vec: invalid quantization")
)

// MaxDims is the inclusive dimension cap (4096 x f32 = 16 KiB worst case).
const MaxDims = 4096

// Decoded is a borrowed view over canonical vector bytes. The payload stays
// bytes on purpose: byte slices carry no alignment guarantee, so float access
// is always bytewise (At) and never reinterprets unaligned memory.
type Decoded struct {
	// Dims is the validated dimension count.
	Dims uint16
	// Payload is the dims x f32 LE payload (without the 2-byte header).
	Payload []byte
}

// At returns element i as a float32 read little-endian from Payload.
// Out-of-range indices return 0 rather than panicking.
func (d Decoded) At(i int) float32 {
	if i < 0 || i >= int(d.Dims) || (i+1)*4 > len(d.Payload) {
		return 0
	}
	off := i * 4
	return math.Float32frombits(binary.LittleEndian.Uint32(d.Payload[off : off+4]))
}

// EncodedLen returns the byte length of a canonical vector with dims
// dimensions.
func EncodedLen(dims uint16) int {
	return 2 + int(dims)*4
}

// CheckDims validates dims is in 1..=MaxDims and returns it as uint16.
func CheckDims(dims int) (uint16, error) {
	if dims <= 0 || dims > MaxDims {
		return 0, ErrBadVector
	}
	return uint16(dims), nil
}

// Encode encodes finite floats to canonical bytes.
func Encode(data []float32) ([]byte, error) {
	dims, err := CheckDims(len(data))
	if err != nil {
		return nil, err
	}
	for _, x := range data {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil, ErrNonFinite
		}
	}
	out := make([]byte, EncodedLen(dims))
	binary.LittleEndian.PutUint16(out[0:2], dims)
	for i, x := range data {
		binary.LittleEndian.PutUint32(out[2+i*4:], math.Float32bits(x))
	}
	return out, nil
}

// Decode validates canonical bytes and returns a borrowed view over buf.
func Decode(buf []byte) (Decoded, error) {
	if len(buf) < 2 {
		return Decoded{}, ErrCorruption
	}
	dims := binary.LittleEndian.Uint16(buf[0:2])
	if dims == 0 || int(dims) > MaxDims {
		return Decoded{}, ErrCorruption
	}
	if len(buf) != EncodedLen(dims) {
		return Decoded{}, ErrCorruption
	}
	return Decoded{Dims: dims, Payload: buf[2:]}, nil
}

// trimASCIISpace trims the exact byte set used by the Zig implementation:
// space, tab, newline and carriage return.
func trimASCIISpace(s string) string {
	start, end := 0, len(s)
	for start < end && isASCIISpaceByte(s[start]) {
		start++
	}
	for end > start && isASCIISpaceByte(s[end-1]) {
		end--
	}
	return s[start:end]
}

func isASCIISpaceByte(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r':
		return true
	default:
		return false
	}
}

// ParseText parses a text literal like "[1, 2.5, -3]" to canonical bytes.
// It is strict: brackets are required, components are comma-separated finite
// ASCII floats, dims are exact when expectDims is non-nil, and trailing
// garbage is rejected.
func ParseText(text string, expectDims *uint16) ([]byte, error) {
	t := trimASCIISpace(text)
	if len(t) < 2 || t[0] != '[' || t[len(t)-1] != ']' {
		return nil, ErrBadVector
	}
	inner := trimASCIISpace(t[1 : len(t)-1])
	vals := make([]float32, 0, 8)
	if len(inner) > 0 {
		parts := strings.Split(inner, ",")
		for _, part := range parts {
			// Cap parts up front: a megabyte-long literal must fail fast,
			// not after materializing millions of floats.
			if len(vals) >= MaxDims {
				return nil, ErrBadVector
			}
			p := trimASCIISpace(part)
			if p == "" {
				return nil, ErrBadVector
			}
			v, err := strconv.ParseFloat(p, 32)
			if err != nil {
				return nil, ErrBadVector
			}
			x := float32(v)
			if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
				return nil, ErrBadVector
			}
			vals = append(vals, x)
		}
	}
	if expectDims != nil && len(vals) != int(*expectDims) {
		return nil, ErrDimensionMismatch
	}
	return Encode(vals)
}

type decodedPair struct {
	x Decoded
	y Decoded
}

func pair(a, b []byte) (decodedPair, error) {
	da, err := Decode(a)
	if err != nil {
		return decodedPair{}, err
	}
	db, err := Decode(b)
	if err != nil {
		return decodedPair{}, err
	}
	if da.Dims != db.Dims {
		return decodedPair{}, ErrDimensionMismatch
	}
	return decodedPair{x: da, y: db}, nil
}

// L2Sq returns the squared Euclidean distance (monotone with Euclidean;
// avoids sqrt).
func L2Sq(a, b []byte) (float64, error) {
	p, err := pair(a, b)
	if err != nil {
		return 0, err
	}
	var acc float64
	for i := 0; i < int(p.x.Dims); i++ {
		d := float64(p.x.At(i)) - float64(p.y.At(i))
		// The explicit conversion blocks FMA contraction so the product is
		// rounded before the addition, matching Zig's strict float math.
		acc += float64(d * d)
	}
	return acc, nil
}

// Cosine returns the cosine distance (1 - cosine similarity). A zero-norm
// operand is ErrZeroNorm.
func Cosine(a, b []byte) (float64, error) {
	p, err := pair(a, b)
	if err != nil {
		return 0, err
	}
	var dot, na, nb float64
	for i := 0; i < int(p.x.Dims); i++ {
		fx := float64(p.x.At(i))
		fy := float64(p.y.At(i))
		dot += fx * fy
		na += fx * fx
		nb += fy * fy
	}
	if na == 0 || nb == 0 {
		return 0, ErrZeroNorm
	}
	return 1.0 - dot/(math.Sqrt(na)*math.Sqrt(nb)), nil
}

// NegInner returns the negative inner product as a distance, so smaller
// values are more similar and ORDER BY ASC works uniformly across metrics.
func NegInner(a, b []byte) (float64, error) {
	p, err := pair(a, b)
	if err != nil {
		return 0, err
	}
	var dot float64
	for i := 0; i < int(p.x.Dims); i++ {
		dot += float64(p.x.At(i)) * float64(p.y.At(i))
	}
	return -dot, nil
}

// Metric is a supported distance metric (matches SQL function names 1:1).
type Metric uint8

// Supported distance metrics. The numeric values follow the Zig enum order.
const (
	// MetricL2 is squared Euclidean distance.
	MetricL2 Metric = iota
	// MetricCosine is cosine distance (1 - cosine similarity).
	MetricCosine
	// MetricIP is negative inner product.
	MetricIP
)

// ParseMetric parses a metric name case-insensitively (ASCII only), matching
// the Zig aliases: l2/l2sq/euclidean, cosine, ip/inner_product/dot.
func ParseMetric(s string) (Metric, bool) {
	switch {
	case asciiEqualFold(s, "l2"), asciiEqualFold(s, "l2sq"), asciiEqualFold(s, "euclidean"):
		return MetricL2, true
	case asciiEqualFold(s, "cosine"):
		return MetricCosine, true
	case asciiEqualFold(s, "ip"), asciiEqualFold(s, "inner_product"), asciiEqualFold(s, "dot"):
		return MetricIP, true
	default:
		return 0, false
	}
}

// asciiEqualFold compares s against a lowercase ASCII target using only
// ASCII case folding (unlike strings.EqualFold, which folds Unicode).
func asciiEqualFold(s, target string) bool {
	if len(s) != len(target) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != target[i] {
			return false
		}
	}
	return true
}

// Name returns the canonical metric name ("l2", "cosine", or "ip").
func (m Metric) Name() string {
	switch m {
	case MetricL2:
		return "l2"
	case MetricCosine:
		return "cosine"
	case MetricIP:
		return "ip"
	default:
		return "unknown"
	}
}

// String implements fmt.Stringer using Name.
func (m Metric) String() string {
	return m.Name()
}

// Distance computes this metric's distance between two canonical vectors.
func (m Metric) Distance(a, b []byte) (float64, error) {
	switch m {
	case MetricL2:
		return L2Sq(a, b)
	case MetricCosine:
		return Cosine(a, b)
	case MetricIP:
		return NegInner(a, b)
	default:
		return 0, ErrInvalidMetric
	}
}

func (m Metric) valid() bool {
	return m == MetricL2 || m == MetricCosine || m == MetricIP
}

// Quant is a scalar quantization mode for centroid images; row storage stays
// f32. QuantNone is bit-exact; QuantSQ8 stores one byte per dim (4x smaller
// images) with bounded error (half a bin per component). Unknown tags decode
// to ErrCorruption, never a silent misread.
type Quant uint8

// Quantization modes. The numeric values match the on-disk tags.
const (
	// QuantNone stores bit-exact float32 centroid rows.
	QuantNone Quant = 0
	// QuantSQ8 stores scalar-quantized 8-bit centroid rows.
	QuantSQ8 Quant = 1
)

// ParseQuant parses a quantization name case-insensitively (ASCII only):
// "none", "sq8", or "scalar8".
func ParseQuant(s string) (Quant, bool) {
	switch {
	case asciiEqualFold(s, "none"):
		return QuantNone, true
	case asciiEqualFold(s, "sq8"), asciiEqualFold(s, "scalar8"):
		return QuantSQ8, true
	default:
		return 0, false
	}
}

// Name returns the canonical quantization name ("none" or "sq8").
func (q Quant) Name() string {
	switch q {
	case QuantNone:
		return "none"
	case QuantSQ8:
		return "sq8"
	default:
		return "unknown"
	}
}

// String implements fmt.Stringer using Name.
func (q Quant) String() string {
	return q.Name()
}

func (q Quant) valid() bool {
	return q == QuantNone || q == QuantSQ8
}

// SQ8Encode encodes floats with scalar quantization:
// dims u16 LE ++ min f32 LE ++ scale f32 LE ++ dims x u8.
// scale == 0 means a constant vector (all bytes are then 0). It follows the
// same strictness as Encode (finite-only, dims-checked).
func SQ8Encode(data []float32) ([]byte, error) {
	dims, err := CheckDims(len(data))
	if err != nil {
		return nil, err
	}
	for _, x := range data {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil, ErrNonFinite
		}
	}
	lo := data[0]
	hi := data[0]
	for _, x := range data[1:] {
		// math.Min/Max match Zig's @min/@max signed-zero ordering
		// (min(-0,+0) = -0, max(-0,+0) = +0).
		lo = float32(math.Min(float64(lo), float64(x)))
		hi = float32(math.Max(float64(hi), float64(x)))
	}
	span := hi - lo
	// Finite inputs can still overflow float32 span (e.g. -MaxFloat32 and
	// +MaxFloat32); such an image would be undecodable, so reject loudly.
	if math.IsNaN(float64(span)) || math.IsInf(float64(span), 0) {
		return nil, ErrNonFinite
	}
	out := make([]byte, 10+int(dims))
	binary.LittleEndian.PutUint16(out[0:2], dims)
	binary.LittleEndian.PutUint32(out[2:6], math.Float32bits(lo))
	binary.LittleEndian.PutUint32(out[6:10], math.Float32bits(span))
	if span != 0 {
		for i, x := range data {
			q := (x - lo) / span * 255
			r := math.Round(float64(q))
			if r < 0 {
				r = 0
			} else if r > 255 {
				r = 255
			}
			out[10+i] = byte(r)
		}
	}
	return out, nil
}

// SQ8Decoded is a borrowed view over an SQ8 image; At dequantizes on the
// fly.
type SQ8Decoded struct {
	// Dims is the validated dimension count.
	Dims uint16
	// Lo is the minimum value (dequantization origin).
	Lo float32
	// Span is the dequantization scale (max-min); 0 for constant vectors.
	Span float32
	// Codes holds one quantization byte per dimension.
	Codes []byte
}

// At dequantizes element i as float32. Out-of-range indices return 0 rather
// than panicking.
func (d SQ8Decoded) At(i int) float32 {
	if i < 0 || i >= int(d.Dims) || i >= len(d.Codes) {
		return 0
	}
	if d.Span == 0 {
		return d.Lo
	}
	// Mirror Zig's separate float32 rounding steps (division, then multiply,
	// then add). The explicit conversions block FMA contraction.
	q := float32(d.Codes[i]) / 255.0
	prod := float32(float64(q) * float64(d.Span))
	return float32(float64(d.Lo) + float64(prod))
}

// SQ8Decode decodes an SQ8 image with full validation and returns a borrowed
// view over buf.
func SQ8Decode(buf []byte) (SQ8Decoded, error) {
	if len(buf) < 10 {
		return SQ8Decoded{}, ErrCorruption
	}
	dims := binary.LittleEndian.Uint16(buf[0:2])
	if dims == 0 || int(dims) > MaxDims {
		return SQ8Decoded{}, ErrCorruption
	}
	if len(buf) != 10+int(dims) {
		return SQ8Decoded{}, ErrCorruption
	}
	lo := math.Float32frombits(binary.LittleEndian.Uint32(buf[2:6]))
	span := math.Float32frombits(binary.LittleEndian.Uint32(buf[6:10]))
	if !isFinite32(lo) || !isFinite32(span) || span < 0 {
		return SQ8Decoded{}, ErrCorruption
	}
	return SQ8Decoded{Dims: dims, Lo: lo, Span: span, Codes: buf[10:]}, nil
}

func isFinite32(x float32) bool {
	return !math.IsNaN(float64(x)) && !math.IsInf(float64(x), 0)
}
