package sql

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/vec"
)

// Value codec / schema errors.
var (
	// ErrCorruption reports malformed stored SQL rows, schema or index bytes.
	ErrCorruption = errors.New("sql: corruption")
	// ErrTypeMismatch reports an operation on incompatible value types.
	ErrTypeMismatch = errors.New("sql: type mismatch")
	// ErrNonFinite reports NaN/Inf where an order-preserving encoding is required.
	ErrNonFinite = errors.New("sql: non-finite float")
	// ErrNullPk reports an attempt to encode a NULL primary key.
	ErrNullPk = errors.New("sql: null primary key")
	// ErrNullInPrefix reports a NULL value in an index seek prefix.
	ErrNullInPrefix = errors.New("sql: null in index prefix")
	// ErrBadVector reports malformed vector text or dimensions.
	ErrBadVector = errors.New("sql: bad vector")
	// ErrDimensionMismatch reports mismatched vector dimensions.
	ErrDimensionMismatch = errors.New("sql: dimension mismatch")
	// ErrZeroNorm reports a zero-norm vector in a cosine distance.
	ErrZeroNorm = errors.New("sql: zero vector norm")
)

// ValueKind identifies the active variant of a Value.
type ValueKind uint8

// Value variants. The zero Value is NULL.
const (
	ValueNull ValueKind = iota
	ValueInteger
	ValueReal
	ValueText
	ValueBlob
	ValueVec
)

// Value is a runtime SQL value: NULL, i64, f64, text, blob or canonical
// vector bytes (dims u16 LE ++ f32 LE, validated at construction).
type Value struct {
	Kind    ValueKind
	Integer int64
	Real    float64
	Text    []byte
	Blob    []byte
	Vec     []byte
}

// IsNull reports whether v is SQL NULL.
func (v *Value) IsNull() bool { return v.Kind == ValueNull }

// Clone returns a deep copy of v (byte payloads are copied).
func (v *Value) Clone() Value {
	switch v.Kind {
	case ValueNull:
		return Value{}
	case ValueInteger:
		return Value{Kind: ValueInteger, Integer: v.Integer}
	case ValueReal:
		return Value{Kind: ValueReal, Real: v.Real}
	case ValueText:
		return Value{Kind: ValueText, Text: bytes.Clone(v.Text)}
	case ValueBlob:
		return Value{Kind: ValueBlob, Blob: bytes.Clone(v.Blob)}
	case ValueVec:
		return Value{Kind: ValueVec, Vec: bytes.Clone(v.Vec)}
	default:
		return Value{}
	}
}

// Eql reports exact value equality: same kind and payload (vectors are
// compared bitwise as canonical finite-only bytes).
func (v *Value) Eql(b *Value) bool {
	if v.Kind != b.Kind {
		return false
	}
	switch v.Kind {
	case ValueNull:
		return true
	case ValueInteger:
		return v.Integer == b.Integer
	case ValueReal:
		return v.Real == b.Real
	case ValueText:
		return bytes.Equal(v.Text, b.Text)
	case ValueBlob:
		return bytes.Equal(v.Blob, b.Blob)
	case ValueVec:
		return bytes.Equal(v.Vec, b.Vec)
	default:
		return false
	}
}

// Hash appends the canonical hashing encoding (tag + fixed payload form)
// of v to dst and returns the extended slice.
func (v *Value) Hash(dst []byte) []byte {
	switch v.Kind {
	case ValueNull:
		dst = append(dst, 0)
	case ValueInteger:
		dst = append(dst, 1)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v.Integer))
		dst = append(dst, b[:]...)
	case ValueReal:
		dst = append(dst, 2)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], math.Float64bits(v.Real))
		dst = append(dst, b[:]...)
	case ValueText:
		dst = append(dst, 3)
		dst = kv.AppendUvarint(dst, uint64(len(v.Text)))
		dst = append(dst, v.Text...)
	case ValueBlob:
		dst = append(dst, 4)
		dst = kv.AppendUvarint(dst, uint64(len(v.Blob)))
		dst = append(dst, v.Blob...)
	case ValueVec:
		dst = append(dst, 5)
		dst = kv.AppendUvarint(dst, uint64(len(v.Vec)))
		dst = append(dst, v.Vec...)
	}
	return dst
}

// OutType is the declared column type for result display.
type OutType uint8

// Output column types.
const (
	OutTypeInteger OutType = iota + 1
	OutTypeReal
	OutTypeText
	OutTypeBlob
	OutTypeVec
	OutTypeNull
	OutTypeMixed
)

// RenderVec renders canonical vector bytes as `[f, f]` text (matching
// ParseText, so CLI/test output round-trips back into queries).
func RenderVec(vecBytes []byte) ([]byte, error) {
	d, err := vec.Decode(vecBytes)
	if err != nil {
		return nil, translateVecErr(err)
	}
	out := make([]byte, 0, 2+int(d.Dims)*10)
	out = append(out, '[')
	for i := 0; i < int(d.Dims); i++ {
		if i > 0 {
			out = append(out, ',', ' ')
		}
		out = strconv.AppendFloat(out, float64(d.At(i)), 'f', -1, 32)
	}
	out = append(out, ']')
	return out, nil
}

// Column is one column header of a query result.
type Column struct {
	Name  string
	OType OutType
}

// ResultSet is an owned query result.
type ResultSet struct {
	Cols []Column
	Rows [][]Value
}

// Catalog, row-data and index keyspace prefixes.
const (
	CatalogPfx = "\x00__sql__/c/"
	DataPfx    = "\x00__sql__/d/"
	IndexPfx   = "\x00__sql__/x/"
)

// TableSchema is the in-memory schema of one table, secondary indexes
// included.
type TableSchema struct {
	Name    string
	Cols    []ColSchema
	PKIndex int
	Indexes []IndexDef
}

// ColIndex returns the index of the named column, if present.
func (s *TableSchema) ColIndex(name string) (int, bool) {
	for i := range s.Cols {
		if s.Cols[i].Name == name {
			return i, true
		}
	}
	return 0, false
}

// ColSchema is the declared schema of one column.
type ColSchema struct {
	Name    string
	CType   ColType
	VecDims uint16 // >0 iff CType == ColTypeVector
	NotNull bool
	PK      bool
	Default *Value
}

// VectorDef is the IVF option set attached to a vector index.
type VectorDef struct {
	Lists  uint32
	NProbe uint32
	Metric vec.Metric
	Quant  vec.Quant
}

// MetricTag returns the metric tag byte for the catalog image.
func (v VectorDef) MetricTag() byte {
	switch {
	case v.Metric == vecMetricL2():
		return 1
	case v.Metric == vecMetricCosine():
		return 2
	case v.Metric == vecMetricIP():
		return 3
	default:
		return 0
	}
}

// MetricFromTag maps a catalog metric tag to a vec.Metric.
func (VectorDef) MetricFromTag(tag byte) (vec.Metric, error) {
	switch tag {
	case 1:
		return vecMetricL2(), nil
	case 2:
		return vecMetricCosine(), nil
	case 3:
		return vecMetricIP(), nil
	default:
		return vec.Metric(0), ErrCorruption
	}
}

// QuantTag returns the quantization tag byte for the catalog image.
func (v VectorDef) QuantTag() byte {
	return byte(v.Quant)
}

// QuantFromTag maps a catalog quantization tag to a vec.Quant.
func (VectorDef) QuantFromTag(tag byte) (vec.Quant, error) {
	q, err := vecQuantFromTag(tag)
	if err != nil {
		return vec.Quant(0), ErrCorruption
	}
	return q, nil
}

// IndexDef is one secondary index definition. Vector is non-nil iff this
// is a vector (IVF) index; vector indexes are never unique.
type IndexDef struct {
	Name   string
	Cols   []string
	Unique bool
	Vector *VectorDef
}

// ColIndex returns the position of col in this index's column list.
func (d *IndexDef) ColIndex(col string) (int, bool) {
	for i, c := range d.Cols {
		if c == col {
			return i, true
		}
	}
	return 0, false
}

// ---- value codec (tag + payload) ----

// Tag is the on-disk type tag of a tagged Value encoding.
type Tag uint8

// Value encoding tags.
const (
	TagNull Tag = iota
	TagInteger
	TagReal
	TagText
	TagBlob
	TagVec
)

// EncodeValue appends the tagged value encoding of v to dst and returns the
// extended slice.
func EncodeValue(dst []byte, v *Value) ([]byte, error) {
	switch v.Kind {
	case ValueNull:
		dst = append(dst, byte(TagNull))
	case ValueInteger:
		dst = append(dst, byte(TagInteger))
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v.Integer))
		dst = append(dst, b[:]...)
	case ValueReal:
		dst = append(dst, byte(TagReal))
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(v.Real))
		dst = append(dst, b[:]...)
	case ValueText:
		dst = append(dst, byte(TagText))
		dst = kv.AppendUvarint(dst, uint64(len(v.Text)))
		dst = append(dst, v.Text...)
	case ValueBlob:
		dst = append(dst, byte(TagBlob))
		dst = kv.AppendUvarint(dst, uint64(len(v.Blob)))
		dst = append(dst, v.Blob...)
	case ValueVec:
		dst = append(dst, byte(TagVec))
		dst = kv.AppendUvarint(dst, uint64(len(v.Vec)))
		dst = append(dst, v.Vec...)
	default:
		return nil, ErrCorruption
	}
	return dst, nil
}

// DecodeValue decodes one tagged value at *pos, advancing *pos.
func DecodeValue(buf []byte, pos *int) (Value, error) {
	if *pos >= len(buf) {
		return Value{}, ErrCorruption
	}
	tag := Tag(buf[*pos])
	*pos = *pos + 1
	switch tag {
	case TagNull:
		return Value{}, nil
	case TagInteger:
		if *pos+8 > len(buf) {
			return Value{}, ErrCorruption
		}
		v := int64(binary.LittleEndian.Uint64(buf[*pos : *pos+8]))
		*pos += 8
		return Value{Kind: ValueInteger, Integer: v}, nil
	case TagReal:
		if *pos+8 > len(buf) {
			return Value{}, ErrCorruption
		}
		u := binary.LittleEndian.Uint64(buf[*pos : *pos+8])
		*pos += 8
		return Value{Kind: ValueReal, Real: math.Float64frombits(u)}, nil
	case TagText, TagBlob:
		ln, err := readUvarint(buf, pos)
		if err != nil {
			return Value{}, err
		}
		s, err := readChecked(buf, pos, ln)
		if err != nil {
			return Value{}, err
		}
		dup := bytes.Clone(s)
		if tag == TagText {
			return Value{Kind: ValueText, Text: dup}, nil
		}
		return Value{Kind: ValueBlob, Blob: dup}, nil
	case TagVec:
		// Vector bytes are re-validated (dims + length): a hostile or
		// torn row must fail here, never produce a malformed vec.
		ln, err := readUvarint(buf, pos)
		if err != nil {
			return Value{}, err
		}
		s, err := readChecked(buf, pos, ln)
		if err != nil {
			return Value{}, err
		}
		if _, err := vec.Decode(s); err != nil {
			return Value{}, ErrCorruption
		}
		return Value{Kind: ValueVec, Vec: bytes.Clone(s)}, nil
	default:
		return Value{}, ErrCorruption
	}
}

// ---- primary-key order-preserving encoding ----

// EncodeOrdered appends the order-preserving encoding of v to dst. It is
// shared by primary keys and secondary-index columns.
func EncodeOrdered(dst []byte, v *Value) ([]byte, error) {
	switch v.Kind {
	case ValueInteger:
		u := uint64(v.Integer) ^ (uint64(1) << 63)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], u)
		dst = append(dst, b[:]...)
	case ValueReal:
		x := v.Real
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, ErrNonFinite
		}
		if x == 0 {
			x = 0 // canonicalize -0.0 to +0.0 (SQL numeric equality)
		}
		u := math.Float64bits(x)
		if u>>63 == 1 {
			u = ^u
		} else {
			u ^= uint64(1) << 63
		}
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], u)
		dst = append(dst, b[:]...)
	case ValueText:
		dst = kv.AppendUvarint(dst, uint64(len(v.Text)))
		dst = append(dst, v.Text...)
	case ValueBlob:
		dst = kv.AppendUvarint(dst, uint64(len(v.Blob)))
		dst = append(dst, v.Blob...)
	case ValueVec:
		// Vectors are never order-encoded (no vector PKs, no vector plain
		// indexes): reaching here is an internal invariant violation.
		return nil, ErrTypeMismatch
	case ValueNull:
		return nil, ErrNullPk
	default:
		return nil, ErrCorruption
	}
	return dst, nil
}

// EncodePk appends a primary-key value so byte order equals value order.
func EncodePk(dst []byte, v *Value) ([]byte, error) {
	return EncodeOrdered(dst, v)
}

// EncodeIndexCols appends tagged column-value bytes shared by full index
// keys and prefixes: NULL is tag 0x00 alone (sorts first); non-null is
// 0x01 followed by the order-preserving body.
func EncodeIndexCols(dst []byte, colvals []Value) ([]byte, error) {
	for i := range colvals {
		if colvals[i].Kind == ValueNull {
			dst = append(dst, 0x00)
		} else {
			dst = append(dst, 0x01)
			var err error
			dst, err = EncodeOrdered(dst, &colvals[i])
			if err != nil {
				return nil, err
			}
		}
	}
	return dst, nil
}

// IndexEntryKey builds `x/<table>/<iname>/<tagged col vals>/<pkenc>`.
func IndexEntryKey(table string, def *IndexDef, colvals []Value, pkenc []byte) ([]byte, error) {
	if len(colvals) != len(def.Cols) {
		return nil, ErrCorruption
	}
	out := make([]byte, 0, len(IndexPfx)+len(table)+1+len(def.Name)+1+len(pkenc)+len(colvals)*9+1)
	out = append(out, IndexPfx...)
	out = append(out, table...)
	out = append(out, '/')
	out = append(out, def.Name...)
	out = append(out, '/')
	var err error
	out, err = EncodeIndexCols(out, colvals)
	if err != nil {
		return nil, err
	}
	out = append(out, '/')
	out = append(out, pkenc...)
	return out, nil
}

// IndexPrefix builds the seek prefix for leading indexed columns. NULL has
// no equality matches under three-valued logic, so NULL is rejected.
func IndexPrefix(table string, def *IndexDef, colvals []Value) ([]byte, error) {
	if len(colvals) > len(def.Cols) {
		return nil, ErrCorruption
	}
	out := make([]byte, 0, len(IndexPfx)+len(table)+1+len(def.Name)+1+len(colvals)*9)
	out = append(out, IndexPfx...)
	out = append(out, table...)
	out = append(out, '/')
	out = append(out, def.Name...)
	out = append(out, '/')
	for i := range colvals {
		if colvals[i].Kind == ValueNull {
			return nil, ErrNullInPrefix
		}
		out = append(out, 0x01)
		var err error
		out, err = EncodeOrdered(out, &colvals[i])
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// IndexRowPrefix returns the key prefix covering all index entries of table.
func IndexRowPrefix(table string) ([]byte, error) {
	out := make([]byte, 0, len(IndexPfx)+len(table)+1)
	out = append(out, IndexPfx...)
	out = append(out, table...)
	out = append(out, '/')
	return out, nil
}

// IndexHasEntry reports whether a row occupies an entry under def: always,
// except UNIQUE rows with any NULL indexed column (Postgres rule).
func IndexHasEntry(def *IndexDef, colvals []Value) bool {
	if !def.Unique {
		return true
	}
	for i := range colvals {
		if colvals[i].Kind == ValueNull {
			return false
		}
	}
	return true
}

// IndexColVals gathers a row's values for an index's columns (schema order
// to index-definition order), cloning each value.
func IndexColVals(schema *TableSchema, def *IndexDef, row []Value) ([]Value, error) {
	out := make([]Value, len(def.Cols))
	for i, c := range def.Cols {
		ci, ok := schema.ColIndex(c)
		if !ok || ci >= len(row) {
			return nil, ErrCorruption
		}
		out[i] = row[ci].Clone()
	}
	return out, nil
}

// BuiltEntry is one built index entry: full key, row key (entry value) and
// the tagged column-encoding prefix length inside the key.
type BuiltEntry struct {
	Key    []byte
	RowKey []byte
	PfxLen int
}

// BuildIndexEntry builds one row's entry under a def, or (nil, nil) for
// UNIQUE-skipped NULLs. Deterministic: insert and delete paths share it.
func BuildIndexEntry(table string, schema *TableSchema, def *IndexDef, row []Value) (*BuiltEntry, error) {
	cvals, err := IndexColVals(schema, def, row)
	if err != nil {
		return nil, err
	}
	if !IndexHasEntry(def, cvals) {
		return nil, nil
	}
	if schema.PKIndex < 0 || schema.PKIndex >= len(row) {
		return nil, ErrCorruption
	}
	rowkey, err := RowKey(table, &row[schema.PKIndex])
	if err != nil {
		return nil, err
	}
	// pkenc starts after DataPfx + table + '/'.
	pkenc := rowkey[len(DataPfx)+len(table)+1:]
	out := make([]byte, 0, len(IndexPfx)+len(table)+1+len(def.Name)+1+len(pkenc)+len(cvals)*9+1)
	out = append(out, IndexPfx...)
	out = append(out, table...)
	out = append(out, '/')
	out = append(out, def.Name...)
	out = append(out, '/')
	out, err = EncodeIndexCols(out, cvals)
	if err != nil {
		return nil, err
	}
	pfxlen := len(out)
	out = append(out, '/')
	out = append(out, pkenc...)
	return &BuiltEntry{Key: out, RowKey: rowkey, PfxLen: pfxlen}, nil
}

// RowKey builds `d/<table>/<pk encoding>`.
func RowKey(table string, pk *Value) ([]byte, error) {
	out := make([]byte, 0, len(DataPfx)+len(table)+1+9)
	out = append(out, DataPfx...)
	out = append(out, table...)
	out = append(out, '/')
	var err error
	out, err = EncodePk(out, pk)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RowPrefix returns the key prefix covering all rows of table.
func RowPrefix(table string) ([]byte, error) {
	out := make([]byte, 0, len(DataPfx)+len(table)+1)
	out = append(out, DataPfx...)
	out = append(out, table...)
	out = append(out, '/')
	return out, nil
}

// CatalogKey returns the catalog key for a table's schema row.
func CatalogKey(table string) ([]byte, error) {
	out := make([]byte, 0, len(CatalogPfx)+len(table))
	out = append(out, CatalogPfx...)
	out = append(out, table...)
	return out, nil
}

// ---- schema codec ----

func colTypeTag(ct ColType) (byte, error) {
	switch ct {
	case ColTypeInteger:
		return 1, nil
	case ColTypeReal:
		return 2, nil
	case ColTypeText:
		return 3, nil
	case ColTypeBlob:
		return 4, nil
	case ColTypeVector:
		return 5, nil
	default:
		return 0, ErrCorruption
	}
}

func colTypeFromTag(tag byte) (ColType, error) {
	switch tag {
	case 1:
		return ColTypeInteger, nil
	case 2:
		return ColTypeReal, nil
	case 3:
		return ColTypeText, nil
	case 4:
		return ColTypeBlob, nil
	case 5:
		return ColTypeVector, nil
	default:
		return 0, ErrCorruption
	}
}

// EncodeSchema encodes a table schema (columns, defaults, indexes and the
// optional trailing vector-index section) into catalog bytes.
func EncodeSchema(s *TableSchema) ([]byte, error) {
	out := make([]byte, 0, 64)
	out = kv.AppendUvarint(out, uint64(len(s.Cols)))
	for i := range s.Cols {
		c := &s.Cols[i]
		out = kv.AppendUvarint(out, uint64(len(c.Name)))
		out = append(out, c.Name...)
		ct, err := colTypeTag(c.CType)
		if err != nil {
			return nil, err
		}
		out = append(out, ct)
		if c.CType == ColTypeVector {
			out = kv.AppendUvarint(out, uint64(c.VecDims))
		}
		var flags byte
		if c.NotNull {
			flags |= 1
		}
		if c.PK {
			flags |= 2
		}
		out = append(out, flags)
		if c.Default != nil {
			out = append(out, 1)
			out, err = EncodeValue(out, c.Default)
			if err != nil {
				return nil, err
			}
		} else {
			out = append(out, 0)
		}
	}
	// Trailing index section (absent in pre-index databases, which decode
	// as zero indexes below - backward compatible by construction).
	out = kv.AppendUvarint(out, uint64(len(s.Indexes)))
	for i := range s.Indexes {
		ix := &s.Indexes[i]
		out = kv.AppendUvarint(out, uint64(len(ix.Name)))
		out = append(out, ix.Name...)
		if ix.Unique {
			out = append(out, 1)
		} else {
			out = append(out, 0)
		}
		out = kv.AppendUvarint(out, uint64(len(ix.Cols)))
		for _, c := range ix.Cols {
			out = kv.AppendUvarint(out, uint64(len(c)))
			out = append(out, c...)
		}
	}
	// Trailing vector section, written only when at least one vector index
	// exists (otherwise new rows stay byte-identical to old ones).
	nvec := 0
	for i := range s.Indexes {
		if s.Indexes[i].Vector != nil {
			nvec++
		}
	}
	if nvec > 0 {
		out = kv.AppendUvarint(out, uint64(nvec))
		for i := range s.Indexes {
			ix := &s.Indexes[i]
			vd := ix.Vector
			if vd == nil {
				continue
			}
			out = kv.AppendUvarint(out, uint64(len(ix.Name)))
			out = append(out, ix.Name...)
			out = kv.AppendUvarint(out, uint64(vd.Lists))
			out = kv.AppendUvarint(out, uint64(vd.NProbe))
			out = append(out, vd.MetricTag())
			// Quant tag is mandatory (not trailing-optional: an optional
			// tail byte would be ambiguous with the next entry's uvarint).
			out = append(out, vd.QuantTag())
		}
	}
	return out, nil
}

// DecodeSchema decodes catalog bytes into a TableSchema for table. All
// malformed/truncated/hostile inputs return ErrCorruption.
func DecodeSchema(table string, buf []byte) (*TableSchema, error) {
	pos := 0
	n, err := readUvarint(buf, &pos)
	if err != nil {
		return nil, err
	}
	cols := make([]ColSchema, 0, 4)
	hasPK := false
	pkIndex := 0
	var i uint64
	for i = 0; i < n; i++ {
		nl, err := readUvarint(buf, &pos)
		if err != nil {
			return nil, err
		}
		nm, err := readChecked(buf, &pos, nl)
		if err != nil {
			return nil, err
		}
		if pos+3 > len(buf) {
			return nil, ErrCorruption
		}
		ct := buf[pos]
		pos++
		ctype, err := colTypeFromTag(ct)
		if err != nil {
			return nil, err
		}
		// Dims ride immediately behind the tag (old rows, tags 1-4, have
		// no dims field).
		var vecDims uint16
		if ctype == ColTypeVector {
			dl, err := readUvarint(buf, &pos)
			if err != nil {
				return nil, err
			}
			if dl == 0 || dl > uint64(vecMaxDims()) {
				return nil, ErrCorruption
			}
			vecDims = uint16(dl)
		}
		if pos+2 > len(buf) {
			return nil, ErrCorruption
		}
		flags := buf[pos]
		pos++
		hasDef := buf[pos]
		pos++
		var def *Value
		if hasDef == 1 {
			dv, err := DecodeValue(buf, &pos)
			if err != nil {
				return nil, err
			}
			def = &dv
		} else if hasDef != 0 {
			return nil, ErrCorruption
		}
		pk := flags&2 != 0
		if pk {
			if hasPK {
				return nil, ErrCorruption
			}
			hasPK = true
			pkIndex = len(cols)
		}
		cols = append(cols, ColSchema{
			Name:    string(nm),
			CType:   ctype,
			VecDims: vecDims,
			NotNull: flags&1 != 0,
			PK:      pk,
			Default: def,
		})
	}
	// Optional trailing index section (missing = zero indexes).
	indexes := make([]IndexDef, 0)
	if pos != len(buf) {
		ni, err := readUvarint(buf, &pos)
		if err != nil {
			return nil, err
		}
		var ii uint64
		for ii = 0; ii < ni; ii++ {
			nl, err := readUvarint(buf, &pos)
			if err != nil {
				return nil, err
			}
			nm, err := readChecked(buf, &pos, nl)
			if err != nil {
				return nil, err
			}
			if pos+1 > len(buf) {
				return nil, ErrCorruption
			}
			if buf[pos] != 0 && buf[pos] != 1 {
				return nil, ErrCorruption
			}
			unique := buf[pos] == 1
			pos++
			nc, err := readUvarint(buf, &pos)
			if err != nil {
				return nil, err
			}
			if nc == 0 || nc > 32 {
				return nil, ErrCorruption
			}
			icols := make([]string, 0, nc)
			var ci uint64
			for ci = 0; ci < nc; ci++ {
				cl, err := readUvarint(buf, &pos)
				if err != nil {
					return nil, err
				}
				cn, err := readChecked(buf, &pos, cl)
				if err != nil {
					return nil, err
				}
				if len(cn) == 0 {
					return nil, ErrCorruption
				}
				icols = append(icols, string(cn))
			}
			// Duplicate columns inside one hostile index: reject.
			for a := 0; a < len(icols); a++ {
				for b := a + 1; b < len(icols); b++ {
					if icols[a] == icols[b] {
						return nil, ErrCorruption
					}
				}
			}
			indexes = append(indexes, IndexDef{
				Name:   string(nm),
				Cols:   icols,
				Unique: unique,
			})
		}
		// Optional trailing vector section (missing = no vector indexes).
		if pos != len(buf) {
			nv, err := readUvarint(buf, &pos)
			if err != nil {
				return nil, err
			}
			if nv > ni {
				return nil, ErrCorruption
			}
			var vi uint64
			for vi = 0; vi < nv; vi++ {
				vnl, err := readUvarint(buf, &pos)
				if err != nil {
					return nil, err
				}
				vnm, err := readChecked(buf, &pos, vnl)
				if err != nil {
					return nil, err
				}
				vl, err := readUvarint(buf, &pos)
				if err != nil {
					return nil, err
				}
				vn, err := readUvarint(buf, &pos)
				if err != nil {
					return nil, err
				}
				if pos+1 > len(buf) {
					return nil, ErrCorruption
				}
				metric, err := (VectorDef{}).MetricFromTag(buf[pos])
				if err != nil {
					return nil, err
				}
				pos++
				// Quant tag is mandatory (see EncodeSchema).
				if pos+1 > len(buf) {
					return nil, ErrCorruption
				}
				quant, err := (VectorDef{}).QuantFromTag(buf[pos])
				if err != nil {
					return nil, err
				}
				pos++
				if vl == 0 || vl > uint64(vecMaxLists()) {
					return nil, ErrCorruption
				}
				if vn == 0 || vn > vl {
					return nil, ErrCorruption
				}
				// Exactly one match by name (unknown/duplicate = corruption).
				matched := false
				for k := range indexes {
					ix := &indexes[k]
					if ix.Name != string(vnm) {
						continue
					}
					if matched || ix.Vector != nil || ix.Unique {
						return nil, ErrCorruption
					}
					ix.Vector = &VectorDef{
						Lists:  uint32(vl),
						NProbe: uint32(vn),
						Metric: metric,
						Quant:  quant,
					}
					matched = true
				}
				if !matched {
					return nil, ErrCorruption
				}
			}
		}
		if pos != len(buf) {
			return nil, ErrCorruption
		}
	}
	// Duplicate index names in hostile data: reject.
	for i := 0; i < len(indexes); i++ {
		for j := i + 1; j < len(indexes); j++ {
			if indexes[i].Name == indexes[j].Name {
				return nil, ErrCorruption
			}
		}
	}
	if !hasPK {
		return nil, ErrCorruption
	}
	return &TableSchema{
		Name:    table,
		Cols:    cols,
		PKIndex: pkIndex,
		Indexes: indexes,
	}, nil
}

// ---- vector glue ----

func vecMaxDims() uint32 { return uint32(vec.MaxDims) }

func vecMaxLists() uint32 { return vec.MaxLists }

func parseVecMetric(s string) (vec.Metric, bool) { return vec.ParseMetric(s) }

func parseVecQuant(s string) (vec.Quant, bool) { return vec.ParseQuant(s) }

func defaultVecMetric() vec.Metric { return vec.MetricL2 }

func defaultVecQuant() vec.Quant { return vec.QuantNone }

func vecMetricL2() vec.Metric { return vec.MetricL2 }

func vecMetricCosine() vec.Metric { return vec.MetricCosine }

func vecMetricIP() vec.Metric { return vec.MetricIP }

func vecQuantFromTag(tag byte) (vec.Quant, error) {
	switch tag {
	case byte(vec.QuantNone):
		return vec.QuantNone, nil
	case byte(vec.QuantSQ8):
		return vec.QuantSQ8, nil
	default:
		return vec.Quant(0), ErrCorruption
	}
}

// translateVecErr maps vec package sentinels onto the SQL package's
// public error values so callers can test errors.Is against sql.Err*.
func translateVecErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, vec.ErrCorruption):
		return ErrCorruption
	case errors.Is(err, vec.ErrDimensionMismatch):
		return ErrDimensionMismatch
	case errors.Is(err, vec.ErrZeroNorm):
		return ErrZeroNorm
	case errors.Is(err, vec.ErrBadVector):
		return ErrBadVector
	case errors.Is(err, vec.ErrNonFinite):
		return ErrNonFinite
	default:
		return err
	}
}

// ---- kv helper wrappers ----

func readUvarint(buf []byte, pos *int) (uint64, error) {
	if *pos < 0 || *pos > len(buf) {
		return 0, ErrCorruption
	}
	v, n, err := kv.DecodeUvarint(buf[*pos:])
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrCorruption, err)
	}
	*pos += n
	return v, nil
}

func readChecked(buf []byte, pos *int, n uint64) ([]byte, error) {
	if *pos < 0 || *pos > len(buf) {
		return nil, ErrCorruption
	}
	s, err := kv.CheckedSlice(buf, *pos, n)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruption, err)
	}
	*pos += len(s)
	return s, nil
}
