package sql

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/summer-boythink/furnacedb/vec"
)

func mustParse(t *testing.T, src string) *Parsed {
	t.Helper()
	p, err := Parse(src)
	if err != nil {
		t.Fatalf("Parse(%q): %v", src, err)
	}
	return p
}

func ptr[T any](v T) *T { return &v }

// ---- lexer ----

func TestLexBasicsKeywordsAndIdents(t *testing.T) {
	toks, err := Lex("SeLEct Foo, `Bar` FROM t1;")
	if err != nil {
		t.Fatalf("Lex: %v", err)
	}
	want := []TokenKind{TokKwSelect, TokIdent, TokComma, TokIdent, TokKwFrom, TokIdent, TokSemicolon, TokEOF}
	if len(toks) != len(want) {
		t.Fatalf("got %d tokens, want %d: %+v", len(toks), len(want), toks)
	}
	for i, k := range want {
		if toks[i].Kind != k {
			t.Errorf("tok[%d].Kind = %v, want %v", i, toks[i].Kind, k)
		}
	}
	if toks[1].Span != "Foo" || toks[1].Quoted {
		t.Errorf("tok[1] = %+v, want bare Foo", toks[1])
	}
	if toks[3].Span != "Bar" || !toks[3].Quoted {
		t.Errorf("tok[3] = %+v, want quoted Bar", toks[3])
	}
}

func TestLexLiteralsNumbersStringsBlobsSymbols(t *testing.T) {
	toks, err := Lex("123 1.5 1e3 'it''s' X'0A1f' != <> <= >= || + - * / %")
	if err != nil {
		t.Fatalf("Lex: %v", err)
	}
	want := []TokenKind{
		TokInteger, TokReal, TokReal, TokText, TokBlob,
		TokNeq, TokNeq, TokLte, TokGte, TokConcat,
		TokPlus, TokMinus, TokStar, TokSlash, TokPercent, TokEOF,
	}
	if len(toks) != len(want) {
		t.Fatalf("got %d tokens, want %d: %+v", len(toks), len(want), toks)
	}
	for i, k := range want {
		if toks[i].Kind != k {
			t.Errorf("tok[%d].Kind = %v, want %v", i, toks[i].Kind, k)
		}
	}
	if s := UnescapeText(toks[3].Span); s != "it's" {
		t.Errorf("UnescapeText(%q) = %q, want %q", toks[3].Span, s, "it's")
	}
	b, err := DecodeBlob(toks[4].Span)
	if err != nil {
		t.Fatalf("DecodeBlob: %v", err)
	}
	if !bytes.Equal(b, []byte{0x0A, 0x1F}) {
		t.Errorf("DecodeBlob = %x, want 0a1f", b)
	}
}

func TestLexCommentsAndErrors(t *testing.T) {
	toks, err := Lex("select -- line\n1 /* block */ 2")
	if err != nil {
		t.Fatalf("Lex comments: %v", err)
	}
	if len(toks) != 4 { // select 1 2 eof
		t.Fatalf("got %d tokens, want 4: %+v", len(toks), toks)
	}
	if toks[0].Kind != TokKwSelect {
		t.Errorf("tok[0] = %v, want select", toks[0].Kind)
	}

	cases := []struct {
		src  string
		want error
	}{
		{"'abc", ErrUnterminatedString},
		{"\"abc", ErrUnterminatedQuotedIdent},
		{"1 /* x", ErrUnterminatedComment},
		{"9999999999999999999999", ErrBadNumber},
		{"X'0G'", ErrBadBlob},
		{"X'ABC'", ErrBadBlob},
		{"~", ErrBadChar},
	}
	for _, tc := range cases {
		_, err := Lex(tc.src)
		if !errors.Is(err, tc.want) {
			t.Errorf("Lex(%q) error = %v, want %v", tc.src, err, tc.want)
		}
		if tc.want != nil && !errors.Is(err, ErrLex) {
			t.Errorf("Lex(%q) error %v does not wrap ErrLex", tc.src, err)
		}
	}
	if _, err := DecodeBlob("0G"); !errors.Is(err, ErrBadBlob) {
		t.Errorf("DecodeBlob bad error = %v, want ErrBadBlob", err)
	}
}

// ---- parser ----

func TestParseCreateDropTable(t *testing.T) {
	p := mustParse(t, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score REAL DEFAULT 1.5);")
	if p.Stmt.Kind != StmtCreateTable || p.Stmt.CreateTable == nil {
		t.Fatalf("stmt kind = %v, want create table", p.Stmt.Kind)
	}
	ct := p.Stmt.CreateTable
	if ct.Name != "users" {
		t.Errorf("name = %q, want users", ct.Name)
	}
	if len(ct.Cols) != 3 {
		t.Fatalf("cols = %d, want 3", len(ct.Cols))
	}
	if !ct.Cols[0].PK || !ct.Cols[0].NotNull || ct.Cols[0].CType != ColTypeInteger {
		t.Errorf("col0 = %+v", ct.Cols[0])
	}
	if !ct.Cols[1].NotNull || ct.Cols[1].PK {
		t.Errorf("col1 = %+v", ct.Cols[1])
	}
	if ct.Cols[2].CType != ColTypeReal || ct.Cols[2].Default == nil {
		t.Errorf("col2 = %+v", ct.Cols[2])
	}
	if ct.Cols[2].Default.Kind != LiteralReal || ct.Cols[2].Default.Real != 1.5 {
		t.Errorf("col2 default = %+v", ct.Cols[2].Default)
	}

	p2 := mustParse(t, "DROP TABLE IF EXISTS t;")
	if p2.Stmt.Kind != StmtDropTable || p2.Stmt.DropTable == nil || !p2.Stmt.DropTable.IfExists {
		t.Errorf("drop table stmt = %+v", p2.Stmt)
	}
}

func TestParseVectorColumnTypes(t *testing.T) {
	p := mustParse(t, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(128));")
	ct := p.Stmt.CreateTable
	if ct.Cols[1].CType != ColTypeVector || ct.Cols[1].VecDims != 128 {
		t.Errorf("emb col = %+v", ct.Cols[1])
	}
	if ct.Cols[0].VecDims != 0 {
		t.Errorf("id vec_dims = %d, want 0", ct.Cols[0].VecDims)
	}
	p2 := mustParse(t, "CREATE TABLE d2 (id INTEGER PRIMARY KEY, e vector(3));")
	if p2.Stmt.CreateTable.Cols[1].VecDims != 3 {
		t.Errorf("lowercase vector dims = %d, want 3", p2.Stmt.CreateTable.Cols[1].VecDims)
	}
	bad := []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR);",
		"CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(0));",
		"CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(5000));",
		"CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(x));",
	}
	for _, stmt := range bad {
		if p, err := Parse(stmt); err == nil {
			t.Errorf("Parse(%q) unexpectedly succeeded: %+v", stmt, p.Stmt)
		}
	}
}

func TestParseSelectShapes(t *testing.T) {
	p := mustParse(t, "SELECT DISTINCT u.name AS n, COUNT(*) FROM users AS u INNER JOIN orders o ON o.uid = u.id\n"+
		"WHERE u.age >= 18 AND u.name LIKE 'A%' GROUP BY u.name HAVING COUNT(*) > 1\n"+
		"ORDER BY n DESC LIMIT 10 OFFSET 5;")
	s := p.Stmt.Select
	if s == nil || p.Stmt.Kind != StmtSelect {
		t.Fatalf("stmt = %+v", p.Stmt)
	}
	if !s.Distinct || len(s.Items) != 2 || len(s.From) != 1 || len(s.From[0].Joins) != 1 {
		t.Errorf("shape mismatch: distinct=%v items=%d from=%d joins=%d", s.Distinct, len(s.Items), len(s.From), len(s.From[0].Joins))
	}
	if s.WhereClause == nil || len(s.GroupBy) != 1 || s.Having == nil || len(s.OrderBy) != 1 || !s.OrderBy[0].Desc {
		t.Errorf("clauses mismatch: %+v", s)
	}
	if s.Limit == nil || *s.Limit != 10 || s.Offset == nil || *s.Offset != 5 {
		t.Errorf("limit/offset = %v/%v, want 10/5", s.Limit, s.Offset)
	}
	if len(s.Items) == 2 {
		if s.Items[0].Kind != SelectItemExpr || s.Items[0].Alias == nil || *s.Items[0].Alias != "n" {
			t.Errorf("item0 = %+v", s.Items[0])
		}
		if s.Items[1].E.Kind != ExprKindAgg || s.Items[1].E.Agg.Func != AggCount || !s.Items[1].E.Agg.Star {
			t.Errorf("item1 = %+v", s.Items[1].E)
		}
	}
	// Star / table.* items and MySQL LIMIT offset, count.
	p2 := mustParse(t, "SELECT *, t.* FROM t LIMIT 5, 10;")
	s2 := p2.Stmt.Select
	if s2.Items[0].Kind != SelectItemStar || s2.Items[1].Kind != SelectItemTableStar || s2.Items[1].TableStar != "t" {
		t.Errorf("items = %+v", s2.Items)
	}
	if s2.Offset == nil || *s2.Offset != 5 || s2.Limit == nil || *s2.Limit != 10 {
		t.Errorf("mysql limit = %v/%v, want 5/10", s2.Offset, s2.Limit)
	}
}

func TestParseDMLShapesAndPrecedence(t *testing.T) {
	pi := mustParse(t, "INSERT INTO t (a, b) VALUES (1, 'x'), (2, NULL);")
	if pi.Stmt.Kind != StmtInsert || len(pi.Stmt.Insert.Rows) != 2 || len(pi.Stmt.Insert.Cols) != 2 {
		t.Fatalf("insert = %+v", pi.Stmt.Insert)
	}
	if pi.Stmt.Insert.Select != nil {
		t.Errorf("insert select should be nil")
	}

	pu := mustParse(t, "UPDATE t SET a = a + 1, b = 'y' WHERE NOT a = 1 OR b IS NULL;")
	if pu.Stmt.Kind != StmtUpdate || len(pu.Stmt.Update.Sets) != 2 {
		t.Fatalf("update = %+v", pu.Stmt.Update)
	}
	pd := mustParse(t, "DELETE FROM t WHERE a BETWEEN 1 AND 5 AND b NOT IN ('x');")
	if pd.Stmt.Kind != StmtDelete || pd.Stmt.Delete.WhereClause == nil {
		t.Fatalf("delete = %+v", pd.Stmt.Delete)
	}

	// NOT binds looser than =: `NOT a = 1 OR ...` parses as OR(NOT(=), ...).
	w := pu.Stmt.Update.WhereClause
	if w.Kind != ExprKindBinary || w.Binary.Op != BinOpOr {
		t.Fatalf("where = %+v, want OR binary", w)
	}
	if w.Binary.L.Kind != ExprKindUnary || w.Binary.L.Unary.Op != UnOpNot {
		t.Errorf("where left = %+v, want NOT unary", w.Binary.L)
	}
	if w.Binary.L.Unary.E.Kind != ExprKindBinary || w.Binary.L.Unary.E.Binary.Op != BinOpEq {
		t.Errorf("NOT operand = %+v, want equality", w.Binary.L.Unary.E)
	}

	pis := mustParse(t, "INSERT INTO t (id) SELECT id FROM a WHERE id > 1;")
	if pis.Stmt.Insert.Select == nil || pis.Stmt.Insert.Cols == nil || len(pis.Stmt.Insert.Cols) != 1 {
		t.Errorf("insert select = %+v", pis.Stmt.Insert)
	}
}

func TestParseTransactionStatements(t *testing.T) {
	cases := []struct {
		src  string
		kind StmtKind
	}{
		{"BEGIN;", StmtBegin},
		{"BEGIN TRANSACTION;", StmtBegin},
		{"COMMIT;", StmtCommit},
		{"ROLLBACK;", StmtRollback},
	}
	for _, tc := range cases {
		p := mustParse(t, tc.src)
		if p.Stmt.Kind != tc.kind {
			t.Errorf("Parse(%q).Kind = %v, want %v", tc.src, p.Stmt.Kind, tc.kind)
		}
	}
	f := mustParse(t, "SELECT a FROM t WHERE a > 1 ORDER BY a LIMIT 2 FOR UPDATE;")
	if !f.Stmt.Select.ForUpdate {
		t.Errorf("for update not set")
	}
	nf := mustParse(t, "SELECT a FROM t;")
	if nf.Stmt.Select.ForUpdate {
		t.Errorf("for update unexpectedly set")
	}
	sp := mustParse(t, "SAVEPOINT s1;")
	if sp.Stmt.Kind != StmtSavepoint || sp.Stmt.Savepoint != "s1" {
		t.Errorf("savepoint = %+v", sp.Stmt)
	}
	rt := mustParse(t, "ROLLBACK TO s1;")
	if rt.Stmt.Kind != StmtRollbackTo || rt.Stmt.RollbackTo != "s1" {
		t.Errorf("rollback to = %+v", rt.Stmt)
	}
	rel := mustParse(t, "RELEASE SAVEPOINT s1;")
	if rel.Stmt.Kind != StmtReleaseSP || rel.Stmt.ReleaseSP != "s1" {
		t.Errorf("release = %+v", rel.Stmt)
	}
	rel2 := mustParse(t, "RELEASE s1;")
	if rel2.Stmt.Kind != StmtReleaseSP || rel2.Stmt.ReleaseSP != "s1" {
		t.Errorf("release w/o keyword = %+v", rel2.Stmt)
	}
}

func TestParseIndexDDLAndExplain(t *testing.T) {
	c := mustParse(t, "CREATE UNIQUE INDEX IF NOT EXISTS ux ON t (a, b);")
	ci := c.Stmt.CreateIndex
	if c.Stmt.Kind != StmtCreateIndex || ci == nil || !ci.Unique || !ci.IfNotExists || len(ci.Cols) != 2 {
		t.Fatalf("create unique index = %+v", ci)
	}
	c2 := mustParse(t, "CREATE INDEX ix ON t (a);")
	if c2.Stmt.CreateIndex.Unique {
		t.Errorf("plain index marked unique")
	}
	d := mustParse(t, "DROP INDEX IF EXISTS ux;")
	if d.Stmt.Kind != StmtDropIndex || !d.Stmt.DropIndex.IfExists {
		t.Errorf("drop index = %+v", d.Stmt)
	}
	e := mustParse(t, "EXPLAIN SELECT a FROM t WHERE a = 1;")
	if e.Stmt.Kind != StmtExplain || e.Stmt.Explain == nil || len(e.Stmt.Explain.Sel.Items) != 1 || e.Stmt.Explain.Analyze {
		t.Errorf("explain = %+v", e.Stmt)
	}
	e2 := mustParse(t, "explain analyze SELECT a FROM t;")
	if !e2.Stmt.Explain.Analyze || len(e2.Stmt.Explain.Sel.Items) != 1 {
		t.Errorf("explain analyze = %+v", e2.Stmt.Explain)
	}
	if p, err := Parse("CREATE INDEX i ON t (a, a);"); err == nil {
		t.Errorf("duplicate index columns accepted: %+v", p.Stmt)
	}
}

func TestParseErrorsFrontend(t *testing.T) {
	if p, err := Parse("FROBNICATE"); err == nil {
		t.Errorf("unknown stmt accepted: %+v", p.Stmt)
	}
	if p, err := Parse("SELECT 1 2"); err == nil {
		t.Errorf("trailing garbage accepted: %+v", p.Stmt)
	}
	if _, err := Parse("  ;  "); !errors.Is(err, ErrEmptyStatement) {
		t.Errorf("empty stmt error = %v, want ErrEmptyStatement", err)
	}
	if _, err := Parse(""); !errors.Is(err, ErrEmptyStatement) {
		t.Errorf("empty input error = %v, want ErrEmptyStatement", err)
	}
	if _, err := Parse("SELECT * FROM"); !errors.Is(err, ErrUnexpectedEof) {
		t.Errorf("unexpected eof error = %v, want ErrUnexpectedEof", err)
	}
	if _, err := Parse("SELECT 1 +"); !errors.Is(err, ErrUnexpectedToken) {
		t.Errorf("dangling plus error = %v, want ErrUnexpectedToken", err)
	}
	if _, err := Parse("CREATE TABLE t (a INTEGER PRIMARY KEY, PRIMARY KEY (a));"); err == nil {
		t.Errorf("dual primary key accepted")
	}
}

func TestParseVectorIndexOptionsAndReindex(t *testing.T) {
	p := mustParse(t, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4 METRIC cosine NPROBE 2 QUANTIZE sq8;")
	cvi := p.Stmt.CreateVectorIndex
	if p.Stmt.Kind != StmtCreateVectorIndex || cvi == nil {
		t.Fatalf("stmt = %+v", p.Stmt)
	}
	if cvi.Name != "iv" || cvi.Table != "docs" || cvi.Col != "emb" || cvi.Lists != 4 || cvi.NProbe != 2 {
		t.Errorf("cvi = %+v", cvi)
	}
	if cvi.Metric != vec.MetricCosine || cvi.Quant != vec.QuantSQ8 {
		t.Errorf("metric/quant = %v/%v", cvi.Metric, cvi.Quant)
	}

	p2 := mustParse(t, "REINDEX INDEX iv;")
	if p2.Stmt.Kind != StmtReindex || p2.Stmt.Reindex == nil || p2.Stmt.Reindex.Name != "iv" {
		t.Errorf("reindex stmt = %+v", p2.Stmt)
	}

	// Defaults: lists=8, nprobe=min(lists,4); explicit lists=2 -> nprobe=2.
	p3 := mustParse(t, "CREATE VECTOR INDEX iv ON docs (emb);")
	if p3.Stmt.CreateVectorIndex.Lists != 8 || p3.Stmt.CreateVectorIndex.NProbe != 4 {
		t.Errorf("defaults = %+v", p3.Stmt.CreateVectorIndex)
	}
	p4 := mustParse(t, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;")
	if p4.Stmt.CreateVectorIndex.NProbe != 2 {
		t.Errorf("nprobe default = %d, want 2", p4.Stmt.CreateVectorIndex.NProbe)
	}
	p5 := mustParse(t, "CREATE VECTOR INDEX IF NOT EXISTS iv ON docs (emb) LISTS 4 METRIC ip QUANTIZE none;")
	if !p5.Stmt.CreateVectorIndex.IfNotExists || p5.Stmt.CreateVectorIndex.Metric != vec.MetricIP || p5.Stmt.CreateVectorIndex.Quant != vec.QuantNone {
		t.Errorf("if not exists cvi = %+v", p5.Stmt.CreateVectorIndex)
	}

	bad := []string{
		"CREATE VECTOR INDEX i ON d (e) LISTS 4 LISTS 4;",
		"CREATE VECTOR INDEX i ON d (e) QUANTIZE pq;",
		"CREATE VECTOR INDEX i ON d (e) METRIC manhattan;",
		"CREATE VECTOR INDEX i ON d (e) NPROBE 9 LISTS 4;",
		"REINDEX TABLE t;",
		"REINDEX;",
	}
	for _, stmt := range bad {
		if p, err := Parse(stmt); err == nil {
			t.Errorf("Parse(%q) unexpectedly accepted: %+v", stmt, p.Stmt)
		}
	}
}

// ---- value model + codecs ----

func TestValueCodecRoundtripsEveryVariant(t *testing.T) {
	vecBytes, err := vec.Encode([]float32{1.5, -2})
	if err != nil {
		t.Fatalf("vec.Encode: %v", err)
	}
	cases := []Value{
		{},
		{Kind: ValueInteger, Integer: -42},
		{Kind: ValueReal, Real: 2.5},
		{Kind: ValueText, Text: []byte("hello")},
		{Kind: ValueBlob, Blob: []byte{0x00, 0xff}},
		{Kind: ValueVec, Vec: vecBytes},
	}
	for _, c := range cases {
		buf, err := EncodeValue(nil, &c)
		if err != nil {
			t.Fatalf("EncodeValue(%+v): %v", c, err)
		}
		pos := 0
		back, err := DecodeValue(buf, &pos)
		if err != nil {
			t.Fatalf("DecodeValue(%+v): %v", c, err)
		}
		if pos != len(buf) {
			t.Errorf("value %+v consumed %d/%d bytes", c, pos, len(buf))
		}
		if !c.Eql(&back) {
			t.Errorf("roundtrip mismatch: %+v -> %+v", c, back)
		}
	}

	// Corrupt forms fail loudly.
	if _, err := DecodeValue([]byte{}, new(int)); !errors.Is(err, ErrCorruption) {
		t.Errorf("empty decode error = %v, want ErrCorruption", err)
	}
	if _, err := DecodeValue([]byte{9}, new(int)); !errors.Is(err, ErrCorruption) {
		t.Errorf("bad tag error = %v, want ErrCorruption", err)
	}
	// Truncated integer payload.
	if _, err := DecodeValue([]byte{1, 0, 0}, new(int)); !errors.Is(err, ErrCorruption) {
		t.Errorf("truncated int error = %v, want ErrCorruption", err)
	}
	// Bad vector payload re-validated on decode.
	badVec := append([]byte{5, 2}, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0) // dims=3 with 8 bytes payload
	if _, err := DecodeValue(badVec, new(int)); !errors.Is(err, ErrCorruption) {
		t.Errorf("bad vec decode error = %v, want ErrCorruption", err)
	}
}

func TestValueOrderPreservingPkEncodingSortsLikeValues(t *testing.T) {
	vals := []Value{
		{Kind: ValueInteger, Integer: -5},
		{Kind: ValueInteger, Integer: 0},
		{Kind: ValueInteger, Integer: 7},
	}
	enc := make([][]byte, len(vals))
	for i := range vals {
		var err error
		enc[i], err = EncodePk(nil, &vals[i])
		if err != nil {
			t.Fatalf("EncodePk(%+v): %v", vals[i], err)
		}
	}
	if !(bytes.Compare(enc[0], enc[1]) < 0 && bytes.Compare(enc[1], enc[2]) < 0) {
		t.Errorf("integer PK encodings out of order: %x %x %x", enc[0], enc[1], enc[2])
	}

	reals := []Value{
		{Kind: ValueReal, Real: -2.5},
		{Kind: ValueReal, Real: 0},
		{Kind: ValueReal, Real: 3.25},
	}
	renc := make([][]byte, len(reals))
	for i := range reals {
		var err error
		renc[i], err = EncodePk(nil, &reals[i])
		if err != nil {
			t.Fatalf("EncodePk(%+v): %v", reals[i], err)
		}
	}
	if !(bytes.Compare(renc[0], renc[1]) < 0 && bytes.Compare(renc[1], renc[2]) < 0) {
		t.Errorf("real PK encodings out of order: %x %x %x", renc[0], renc[1], renc[2])
	}

	// Each encoded type sorts monotonically within its own type.
	for _, badF := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		v := Value{Kind: ValueReal, Real: badF}
		if _, err := EncodeOrdered(nil, &v); !errors.Is(err, ErrNonFinite) {
			t.Errorf("EncodeOrdered(%v) error = %v, want ErrNonFinite", badF, err)
		}
	}
	nullVal := Value{}
	if _, err := EncodePk(nil, &nullVal); !errors.Is(err, ErrNullPk) {
		t.Errorf("EncodePk(NULL) error = %v, want ErrNullPk", err)
	}
	vecVal := Value{Kind: ValueVec, Vec: []byte{1, 0, 0, 0, 0, 0}}
	if _, err := EncodeOrdered(nil, &vecVal); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("EncodeOrdered(vec) error = %v, want ErrTypeMismatch", err)
	}
}

func TestValueSchemaVectorCatalogRoundtripAndFailsLoudly(t *testing.T) {
	schema := &TableSchema{
		Name: "t",
		Cols: []ColSchema{
			{Name: "id", CType: ColTypeInteger, PK: true},
			{Name: "emb", CType: ColTypeVector, VecDims: 3},
		},
		PKIndex: 0,
		Indexes: []IndexDef{
			{
				Name:   "iv",
				Cols:   []string{"emb"},
				Unique: false,
				Vector: &VectorDef{Lists: 4, NProbe: 2, Metric: vec.MetricCosine, Quant: vec.QuantNone},
			},
		},
	}
	enc, err := EncodeSchema(schema)
	if err != nil {
		t.Fatalf("EncodeSchema: %v", err)
	}
	back, err := DecodeSchema("t", enc)
	if err != nil {
		t.Fatalf("DecodeSchema: %v", err)
	}
	if back.Name != "t" || back.PKIndex != 0 || len(back.Cols) != 2 || len(back.Indexes) != 1 {
		t.Fatalf("back = %+v", back)
	}
	if back.Cols[1].VecDims != 3 || back.Cols[1].CType != ColTypeVector {
		t.Errorf("vec col = %+v", back.Cols[1])
	}
	vd := back.Indexes[0].Vector
	if vd == nil || vd.Lists != 4 || vd.NProbe != 2 || vd.Metric != vec.MetricCosine || vd.Quant != vec.QuantNone {
		t.Errorf("vector def = %+v", vd)
	}

	// SQ8 quant tag survives the catalog roundtrip.
	schema.Indexes[0].Vector.Quant = vec.QuantSQ8
	enc2, err := EncodeSchema(schema)
	if err != nil {
		t.Fatalf("EncodeSchema sq8: %v", err)
	}
	back2, err := DecodeSchema("t", enc2)
	if err != nil {
		t.Fatalf("DecodeSchema sq8: %v", err)
	}
	if back2.Indexes[0].Vector == nil || back2.Indexes[0].Vector.Quant != vec.QuantSQ8 {
		t.Errorf("sq8 vector def = %+v", back2.Indexes[0].Vector)
	}

	// Truncation and bad metric/quant tags fail loudly.
	if _, err := DecodeSchema("t", enc[:len(enc)-1]); !errors.Is(err, ErrCorruption) {
		t.Errorf("truncated schema error = %v, want ErrCorruption", err)
	}
	bad := bytes.Clone(enc)
	bad[len(bad)-1] = 9
	if _, err := DecodeSchema("t", bad); !errors.Is(err, ErrCorruption) {
		t.Errorf("bad tag schema error = %v, want ErrCorruption", err)
	}
	// Missing PK is corruption.
	noPK := &TableSchema{Name: "t", Cols: []ColSchema{{Name: "a", CType: ColTypeInteger}}}
	noPKEnc, err := EncodeSchema(noPK)
	if err != nil {
		t.Fatalf("EncodeSchema noPK: %v", err)
	}
	if _, err := DecodeSchema("t", noPKEnc); !errors.Is(err, ErrCorruption) {
		t.Errorf("no-pk schema error = %v, want ErrCorruption", err)
	}
}

func TestValueSchemaDefaultsAndIndexesRoundtrip(t *testing.T) {
	def := Value{Kind: ValueText, Text: []byte("anon")}
	schema := &TableSchema{
		Name: "t",
		Cols: []ColSchema{
			{Name: "id", CType: ColTypeInteger, PK: true, NotNull: true},
			{Name: "name", CType: ColTypeText, Default: &def},
			{Name: "score", CType: ColTypeReal},
			{Name: "data", CType: ColTypeBlob},
		},
		PKIndex: 0,
		Indexes: []IndexDef{
			{Name: "ux_name", Cols: []string{"name"}, Unique: true},
			{Name: "ix_pair", Cols: []string{"score", "name"}},
		},
	}
	enc, err := EncodeSchema(schema)
	if err != nil {
		t.Fatalf("EncodeSchema: %v", err)
	}
	back, err := DecodeSchema("t", enc)
	if err != nil {
		t.Fatalf("DecodeSchema: %v", err)
	}
	if len(back.Indexes) != 2 || !back.Indexes[0].Unique || back.Indexes[0].Vector != nil {
		t.Errorf("indexes = %+v", back.Indexes)
	}
	if back.Cols[1].Default == nil || back.Cols[1].Default.Kind != ValueText || string(back.Cols[1].Default.Text) != "anon" {
		t.Errorf("default = %+v", back.Cols[1].Default)
	}
	if !back.Cols[0].NotNull || back.Cols[0].CType != ColTypeInteger || back.Cols[2].CType != ColTypeReal || back.Cols[3].CType != ColTypeBlob {
		t.Errorf("cols = %+v", back.Cols)
	}
}

func TestValueIndexAndRowKeyHelpers(t *testing.T) {
	schema := &TableSchema{
		Name: "t",
		Cols: []ColSchema{
			{Name: "id", CType: ColTypeInteger, PK: true},
			{Name: "email", CType: ColTypeText},
			{Name: "age", CType: ColTypeInteger},
		},
		PKIndex: 0,
		Indexes: []IndexDef{
			{Name: "ux_email", Cols: []string{"email"}, Unique: true},
			{Name: "ix_age", Cols: []string{"age"}},
		},
	}
	row := []Value{
		{Kind: ValueInteger, Integer: 7},
		{Kind: ValueText, Text: []byte("a@x")},
		{Kind: ValueInteger, Integer: 30},
	}
	rk, err := RowKey("t", &row[0])
	if err != nil {
		t.Fatalf("RowKey: %v", err)
	}
	if !bytes.HasPrefix(rk, []byte(DataPfx+"t/")) {
		t.Errorf("rowkey = %q", rk)
	}
	rpfx, err := RowPrefix("t")
	if err != nil || !bytes.HasPrefix(rk, rpfx) {
		t.Errorf("RowPrefix = %q err=%v", rpfx, err)
	}
	ck, err := CatalogKey("t")
	if err != nil || string(ck) != CatalogPfx+"t" {
		t.Errorf("CatalogKey = %q err=%v", ck, err)
	}
	ipfx, err := IndexRowPrefix("t")
	if err != nil || string(ipfx) != IndexPfx+"t/" {
		t.Errorf("IndexRowPrefix = %q err=%v", ipfx, err)
	}

	// BuildIndexEntry matches IndexEntryKey and exposes the col prefix length.
	be, err := BuildIndexEntry("t", schema, &schema.Indexes[0], row)
	if err != nil || be == nil {
		t.Fatalf("BuildIndexEntry: %+v err=%v", be, err)
	}
	if !bytes.Equal(be.RowKey, rk) {
		t.Errorf("BuiltEntry.RowKey = %x, want %x", be.RowKey, rk)
	}
	cvals, err := IndexColVals(schema, &schema.Indexes[0], row)
	if err != nil || len(cvals) != 1 {
		t.Fatalf("IndexColVals = %+v err=%v", cvals, err)
	}
	if !bytes.HasPrefix(be.Key, ipfx) || !bytes.HasSuffix(be.Key, rk[len(DataPfx)+len("t")+1:]) {
		t.Errorf("entry key = %q", be.Key)
	}
	// The column-encoding prefix ends right before '/' + pkenc.
	if be.Key[be.PfxLen] != '/' {
		t.Errorf("key[pfxlen] = %q, want '/'", be.Key[be.PfxLen])
	}
	pkenc := rk[len(DataPfx)+len("t")+1:]
	direct, err := IndexEntryKey("t", &schema.Indexes[0], cvals, pkenc)
	if err != nil || !bytes.Equal(direct, be.Key) {
		t.Errorf("IndexEntryKey = %x err=%v, want %x", direct, err, be.Key)
	}

	// Unique index with any NULL column is skipped.
	nullRow := []Value{
		{Kind: ValueInteger, Integer: 8},
		{},
		{Kind: ValueInteger, Integer: 31},
	}
	if got, err := BuildIndexEntry("t", schema, &schema.Indexes[0], nullRow); err != nil || got != nil {
		t.Errorf("unique null row = %+v err=%v, want nil,nil", got, err)
	}
	// Non-unique index still gets an entry and IndexPrefix rejects NULL.
	if got, err := BuildIndexEntry("t", schema, &schema.Indexes[1], nullRow); err != nil || got == nil {
		t.Errorf("non-unique null row = %+v err=%v, want entry", got, err)
	}
	ageEntry, err := BuildIndexEntry("t", schema, &schema.Indexes[1], row)
	if err != nil || ageEntry == nil {
		t.Fatalf("BuildIndexEntry age: %+v err=%v", ageEntry, err)
	}
	ageCvals, err := IndexColVals(schema, &schema.Indexes[1], row)
	if err != nil || len(ageCvals) != 1 {
		t.Fatalf("IndexColVals age = %+v err=%v", ageCvals, err)
	}
	pref, err := IndexPrefix("t", &schema.Indexes[1], ageCvals)
	if err != nil || !bytes.HasPrefix(ageEntry.Key, pref) {
		t.Errorf("IndexPrefix = %q err=%v key=%q", pref, err, ageEntry.Key)
	}
	nullCols := []Value{{}}
	if _, err := IndexPrefix("t", &schema.Indexes[1], nullCols); !errors.Is(err, ErrNullInPrefix) {
		t.Errorf("IndexPrefix(NULL) error = %v, want ErrNullInPrefix", err)
	}
	if !IndexHasEntry(&schema.Indexes[1], nullCols) || IndexHasEntry(&schema.Indexes[0], nullCols) {
		t.Errorf("IndexHasEntry null mismatch")
	}

	// Encoded index column tags: NULL is 0x00, non-NULL is 0x01 + body.
	encoded, err := EncodeIndexCols(nil, []Value{{}, {Kind: ValueInteger, Integer: 1}})
	if err != nil || encoded[0] != 0 || encoded[1] != 1 {
		t.Errorf("EncodeIndexCols = %x err=%v", encoded, err)
	}
}

func TestValueHashAndRenderVec(t *testing.T) {
	a := Value{Kind: ValueText, Text: []byte("ab")}
	b := Value{Kind: ValueText, Text: []byte("ab")}
	c := Value{Kind: ValueBlob, Blob: []byte("ab")}
	if !bytes.Equal(a.Hash(nil), b.Hash(nil)) {
		t.Errorf("equal values hash differently")
	}
	if bytes.Equal(a.Hash(nil), c.Hash(nil)) {
		t.Errorf("text and blob hash identically")
	}
	wantHash := []byte{3, 2, 'a', 'b'}
	if !bytes.Equal(a.Hash(nil), wantHash) {
		t.Errorf("text hash = %x, want %x", a.Hash(nil), wantHash)
	}
	intVal := Value{Kind: ValueInteger, Integer: 1}
	if got := intVal.Hash(nil); !bytes.Equal(got, []byte{1, 0, 0, 0, 0, 0, 0, 0, 1}) {
		t.Errorf("int hash = %x", got)
	}

	vb, err := vec.Encode([]float32{1.5, -2})
	if err != nil {
		t.Fatalf("vec.Encode: %v", err)
	}
	rendered, err := RenderVec(vb)
	if err != nil || string(rendered) != "[1.5, -2]" {
		t.Errorf("RenderVec = %q err=%v, want [1.5, -2]", rendered, err)
	}
	// Zig `{d}` uses non-exponent decimal output; 'f' with bitSize 32 matches.
	vb2, err := vec.Encode([]float32{1e6, 1e-5})
	if err != nil {
		t.Fatalf("vec.Encode: %v", err)
	}
	rendered2, err := RenderVec(vb2)
	if err != nil || string(rendered2) != "[1000000, 0.00001]" {
		t.Errorf("RenderVec = %q err=%v, want [1000000, 0.00001]", rendered2, err)
	}
	if _, err := RenderVec([]byte{1}); !errors.Is(err, ErrCorruption) {
		t.Errorf("RenderVec corrupt error = %v, want ErrCorruption", err)
	}
}

// ---- scope ----

func TestScopeResolveMergeAndRescope(t *testing.T) {
	textVal := Value{Kind: ValueText, Text: []byte("ann")}
	s := &Scope{Bindings: []Binding{
		{Table: "users", Col: "id", Val: Value{Kind: ValueInteger, Integer: 1}},
		{Table: "users", Col: "name", Val: textVal},
		{Table: "orders", Col: "id", Val: Value{Kind: ValueInteger, Integer: 2}},
	}}
	v, err := ResolveCol(s, nil, "name")
	if err != nil || v.Kind != ValueText || string(v.Text) != "ann" {
		t.Errorf("unqualified name = %+v err=%v", v, err)
	}
	v, err = ResolveCol(s, ptr("orders"), "id")
	if err != nil || v.Kind != ValueInteger || v.Integer != 2 {
		t.Errorf("qualified orders.id = %+v err=%v", v, err)
	}
	if _, err := ResolveCol(s, nil, "id"); !errors.Is(err, ErrAmbiguousColumn) {
		t.Errorf("ambiguous error = %v, want ErrAmbiguousColumn", err)
	}
	if _, err := ResolveCol(s, ptr("users"), "nope"); !errors.Is(err, ErrNoSuchColumn) {
		t.Errorf("missing error = %v, want ErrNoSuchColumn", err)
	}
	if _, err := ResolveCol(s, nil, "id"); !errors.Is(err, ErrAmbiguousColumn) {
		t.Errorf("second ambiguous error = %v, want ErrAmbiguousColumn", err)
	}

	// Clone deep-copies payloads.
	cs := s.Clone()
	cs.Bindings[1].Val.Text[0] = 'X'
	if string(s.Bindings[1].Val.Text) != "ann" {
		t.Errorf("Clone aliased text payload")
	}

	// Merge preserves order and resolves table-qualified names.
	other := &Scope{Bindings: []Binding{{Table: "orders", Col: "amt", Val: Value{Kind: ValueInteger, Integer: 9}}}}
	m := MergeScopes(&cs, other)
	if len(m.Bindings) != 4 || m.Bindings[3].Table != "orders" || m.Bindings[3].Col != "amt" {
		t.Errorf("merged scope = %+v", m)
	}
	if v, err := ResolveCol(&m, ptr("orders"), "amt"); err != nil || v.Integer != 9 {
		t.Errorf("merged resolve = %+v err=%v", v, err)
	}

	// RescopeAlias retags only single-table bindings.
	one := &Scope{Bindings: []Binding{{Table: "users", Col: "id", Val: Value{Kind: ValueInteger, Integer: 1}}}}
	RescopeAlias(one, "u")
	if one.Bindings[0].Table != "u" || one.Bindings[0].Col != "id" {
		t.Errorf("rescoped = %+v", one.Bindings[0])
	}
	if _, err := ResolveCol(one, ptr("users"), "id"); !errors.Is(err, ErrNoSuchColumn) {
		t.Errorf("old alias still resolves: %v", err)
	}
}

// ---- eval ----

func TestEvalThreeValuedLogicTruthTables(t *testing.T) {
	tr, fal := true, false
	if got := And3(&tr, &tr); got == nil || !*got {
		t.Errorf("And3(T,T) = %v, want T", got)
	}
	if got := And3(&fal, nil); got == nil || *got {
		t.Errorf("And3(F,NULL) = %v, want F", got)
	}
	if got := And3(&tr, nil); got != nil {
		t.Errorf("And3(T,NULL) = %v, want NULL", got)
	}
	if got := Or3(&fal, &tr); got == nil || !*got {
		t.Errorf("Or3(F,T) = %v, want T", got)
	}
	if got := Or3(&tr, nil); got == nil || !*got {
		t.Errorf("Or3(T,NULL) = %v, want T", got)
	}
	if got := Or3(&fal, nil); got != nil {
		t.Errorf("Or3(F,NULL) = %v, want NULL", got)
	}

	one := Value{Kind: ValueInteger, Integer: 1}
	zero := Value{Kind: ValueInteger, Integer: 0}
	null := Value{}
	if b, err := ToBool(&one); err != nil || b == nil || !*b {
		t.Errorf("ToBool(1) = %v err=%v", b, err)
	}
	if b, err := ToBool(&zero); err != nil || b == nil || *b {
		t.Errorf("ToBool(0) = %v err=%v", b, err)
	}
	if b, err := ToBool(&null); err != nil || b != nil {
		t.Errorf("ToBool(NULL) = %v err=%v", b, err)
	}
	text := Value{Kind: ValueText, Text: []byte("x")}
	if _, err := ToBool(&text); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("ToBool(text) error = %v, want ErrTypeMismatch", err)
	}
}

func TestEvalScalarFunctionsWithoutDatabase(t *testing.T) {
	hello := Value{Kind: ValueText, Text: []byte("hello")}
	up, err := EvalScalarFunc("upper", []Value{hello})
	if err != nil || up.Kind != ValueText || string(up.Text) != "HELLO" {
		t.Errorf("upper = %+v err=%v", up, err)
	}
	low, err := EvalScalarFunc("lower", []Value{{Kind: ValueText, Text: []byte("HeLLo")}})
	if err != nil || string(low.Text) != "hello" {
		t.Errorf("lower = %+v err=%v", low, err)
	}
	num := Value{Kind: ValueInteger, Integer: 41}
	plus, err := EvalScalarFunc("abs", []Value{num})
	if err != nil || plus.Kind != ValueInteger || plus.Integer != 41 {
		t.Errorf("abs = %+v err=%v", plus, err)
	}
	neg, err := EvalScalarFunc("ABS", []Value{{Kind: ValueInteger, Integer: -5}})
	if err != nil || neg.Integer != 5 {
		t.Errorf("abs(-5) = %+v err=%v", neg, err)
	}
	if _, err := EvalScalarFunc("abs", nil); !errors.Is(err, ErrArityMismatch) {
		t.Errorf("abs arity error = %v, want ErrArityMismatch", err)
	}
	if _, err := EvalScalarFunc("frobnicate", nil); !errors.Is(err, ErrUnknownFunction) {
		t.Errorf("unknown fn error = %v, want ErrUnknownFunction", err)
	}
	if _, err := EvalScalarFunc("abs", []Value{{Kind: ValueInteger, Integer: math.MinInt64}}); !errors.Is(err, ErrOverflow) {
		t.Errorf("abs(minint) error = %v, want ErrOverflow", err)
	}

	// length / coalesce / NULL propagation.
	lv, err := EvalScalarFunc("length", []Value{{Kind: ValueBlob, Blob: []byte{1, 2, 3}}})
	if err != nil || lv.Kind != ValueInteger || lv.Integer != 3 {
		t.Errorf("length blob = %+v err=%v", lv, err)
	}
	nv, err := EvalScalarFunc("length", []Value{{}})
	if err != nil || nv.Kind != ValueNull {
		t.Errorf("length NULL = %+v err=%v", nv, err)
	}
	if _, err := EvalScalarFunc("length", []Value{{Kind: ValueInteger, Integer: 1}}); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("length int error = %v, want ErrTypeMismatch", err)
	}
	if _, err := EvalScalarFunc("coalesce", nil); !errors.Is(err, ErrArityMismatch) {
		t.Errorf("coalesce empty error = %v, want ErrArityMismatch", err)
	}
	cv, err := EvalScalarFunc("coalesce", []Value{{}, {Kind: ValueInteger, Integer: 7}})
	if err != nil || cv.Kind != ValueInteger || cv.Integer != 7 {
		t.Errorf("coalesce = %+v err=%v", cv, err)
	}
	cvn, err := EvalScalarFunc("coalesce", []Value{{}, {}})
	if err != nil || cvn.Kind != ValueNull {
		t.Errorf("coalesce all null = %+v err=%v", cvn, err)
	}
	uv, err := EvalScalarFunc("upper", []Value{{}})
	if err != nil || uv.Kind != ValueNull {
		t.Errorf("upper NULL = %+v err=%v", uv, err)
	}
}

func TestEvalLikeMatchingBasics(t *testing.T) {
	cases := []struct {
		s, pat string
		want   bool
	}{
		{"abc", "a%", true},
		{"abc", "a_d", false},
		{"abc", "%", true},
		{"", "%", true},
		{"", "_", false},
		{"bob", "b_b", true},
		{"alice", "%a%", true},
		{"carol", "%a%", true},
		{"abc", "abc", true},
		{"abc", "ab", false},
		{"abc", "a%c", true},
		{"abc", "%b%", true},
		{"aaa", "a%a", true},
	}
	for _, tc := range cases {
		if got := LikeMatch([]byte(tc.s), []byte(tc.pat)); got != tc.want {
			t.Errorf("LikeMatch(%q, %q) = %v, want %v", tc.s, tc.pat, got, tc.want)
		}
	}
}

func evalExprSQL(t *testing.T, src string) Value {
	t.Helper()
	p := mustParse(t, "SELECT "+src+";")
	s := p.Stmt.Select
	if s == nil || len(s.Items) != 1 || s.Items[0].Kind != SelectItemExpr {
		t.Fatalf("cannot extract expression from %q", src)
	}
	v, err := EvalExpr(s.Items[0].E, &Scope{})
	if err != nil {
		t.Fatalf("EvalExpr(%q): %v", src, err)
	}
	return v
}

func TestEvalExpressionsPrecedenceAndStrictTyping(t *testing.T) {
	cases := []struct {
		src  string
		kind ValueKind
		ival int64
		rval float64
		sval string
	}{
		{"1 + 2 * 3", ValueInteger, 7, 0, ""},
		{"(1 + 2) * 3", ValueInteger, 9, 0, ""},
		{"7 / 2", ValueInteger, 3, 0, ""},
		{"7 % 3", ValueInteger, 1, 0, ""},
		{"-7 % 3", ValueInteger, 2, 0, ""},
		{"7 % -3", ValueInteger, -2, 0, ""},
		{"1.5 + 1", ValueReal, 0, 2.5, ""},
		{"2 * 1.5", ValueReal, 0, 3.0, ""},
		{"'a' || 'b' || 'c'", ValueText, 0, 0, "abc"},
		{"LENGTH('hello')", ValueInteger, 5, 0, ""},
		{"UPPER('ab')", ValueText, 0, 0, "AB"},
		{"LOWER('AB')", ValueText, 0, 0, "ab"},
		{"ABS(-5)", ValueInteger, 5, 0, ""},
		{"ABS(2.5)", ValueReal, 0, 2.5, ""},
		{"COALESCE(NULL, NULL, 'x')", ValueText, 0, 0, "x"},
		{"COALESCE(NULL, 7)", ValueInteger, 7, 0, ""},
		{"NULL + 1", ValueNull, 0, 0, ""},
		{"'abc' LIKE 'a%'", ValueInteger, 1, 0, ""},
		{"'abc' NOT LIKE '%a%'", ValueInteger, 0, 0, ""},
		{"1 IN (NULL, 1)", ValueInteger, 1, 0, ""},
		{"2 NOT IN (1, 3)", ValueInteger, 1, 0, ""},
		{"5 BETWEEN 1 AND 10", ValueInteger, 1, 0, ""},
		{"5 NOT BETWEEN 1 AND 10", ValueInteger, 0, 0, ""},
		{"NULL IS NULL", ValueInteger, 1, 0, ""},
		{"1 IS NOT NULL", ValueInteger, 1, 0, ""},
		{"NOT 0", ValueInteger, 1, 0, ""},
		{"NOT 1", ValueInteger, 0, 0, ""},
	}
	for _, tc := range cases {
		v := evalExprSQL(t, tc.src)
		if v.Kind != tc.kind {
			t.Errorf("%q kind = %v, want %v (%+v)", tc.src, v.Kind, tc.kind, v)
			continue
		}
		switch tc.kind {
		case ValueInteger:
			if v.Integer != tc.ival {
				t.Errorf("%q = %d, want %d", tc.src, v.Integer, tc.ival)
			}
		case ValueReal:
			if v.Real != tc.rval {
				t.Errorf("%q = %v, want %v", tc.src, v.Real, tc.rval)
			}
		case ValueText:
			if string(v.Text) != tc.sval {
				t.Errorf("%q = %q, want %q", tc.src, v.Text, tc.sval)
			}
		}
	}

	// Three-valued comparisons/in/not return NULL.
	if v := evalExprSQL(t, "NULL = 1"); v.Kind != ValueNull {
		t.Errorf("NULL = 1 = %+v, want NULL", v)
	}
	if v := evalExprSQL(t, "NOT NULL"); v.Kind != ValueNull {
		t.Errorf("NOT NULL = %+v, want NULL", v)
	}
	if v := evalExprSQL(t, "2 IN (1, NULL)"); v.Kind != ValueNull {
		t.Errorf("2 IN (1,NULL) = %+v, want NULL", v)
	}
	if v := evalExprSQL(t, "NULL BETWEEN 1 AND 5"); v.Kind != ValueNull {
		t.Errorf("NULL BETWEEN = %+v, want NULL", v)
	}

	// Error cases: strict typing and checked arithmetic.
	errCases := []struct {
		src  string
		want error
	}{
		{"1 + 'a'", ErrTypeMismatch},
		{"1 = 'a'", ErrTypeMismatch},
		{"'a' AND 1", ErrTypeMismatch},
		{"1 / 0", ErrDivisionByZero},
		{"1 % 0", ErrDivisionByZero},
		{"1.0 / 0", ErrDivisionByZero},
		{"9223372036854775807 + 1", ErrOverflow},
		{"-9223372036854775807 - 2", ErrOverflow},
		{"9223372036854775807 * 2", ErrOverflow},
		{"(-9223372036854775807 - 1) / -1", ErrNumericOverflow},
		{"(-9223372036854775807 - 1) % -1", ErrNumericOverflow},
		{"nosuchfn(1)", ErrUnknownFunction},
		{"1 % 2.0", ErrTypeMismatch},
	}
	for _, tc := range errCases {
		p := mustParse(t, "SELECT "+tc.src+";")
		_, err := EvalExpr(p.Stmt.Select.Items[0].E, &Scope{})
		if !errors.Is(err, tc.want) {
			t.Errorf("EvalExpr(%q) error = %v, want %v", tc.src, err, tc.want)
		}
	}
}

func TestEvalComparisonsAndOrdering(t *testing.T) {
	intVal := Value{Kind: ValueInteger, Integer: 1}
	realVal := Value{Kind: ValueReal, Real: 1.0}
	nullVal := Value{}

	if b, err := CmpValues(&nullVal, &intVal, BinOpEq); err != nil || b != nil {
		t.Errorf("CmpValues(NULL,1) = %v err=%v, want nil,nil", b, err)
	}
	if b, err := CmpValues(&intVal, &realVal, BinOpEq); err != nil || b == nil || !*b {
		t.Errorf("CmpValues(1,1.0) = %v err=%v, want true", b, err)
	}
	if b, err := CmpValues(&intVal, &realVal, BinOpLt); err != nil || b == nil || *b {
		t.Errorf("CmpValues(1,1.0,<) = %v err=%v, want false", b, err)
	}
	txt := Value{Kind: ValueText, Text: []byte("a")}
	if _, err := CmpValues(&txt, &intVal, BinOpEq); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("cross-type cmp error = %v, want ErrTypeMismatch", err)
	}
	blob := Value{Kind: ValueBlob, Blob: []byte("a")}
	if _, err := CmpValues(&txt, &blob, BinOpEq); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("text/blob cmp error = %v, want ErrTypeMismatch", err)
	}
	vecA := Value{Kind: ValueVec, Vec: []byte{2, 0, 0, 0, 0, 0}}
	vecB := Value{Kind: ValueVec, Vec: []byte{2, 0, 0, 0, 0, 0}}
	if _, err := CmpValues(&vecA, &vecB, BinOpEq); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("vec equality should be TypeMismatch, got %v", err)
	}

	// Total order: NULL first, numeric by value, ranks across types.
	if CompareValues(&nullVal, &intVal) != -1 || CompareValues(&intVal, &nullVal) != 1 || CompareValues(&nullVal, &nullVal) != 0 {
		t.Errorf("NULL ordering wrong")
	}
	if CompareValues(&intVal, &realVal) != 0 {
		t.Errorf("1 vs 1.0 total compare = %d, want 0", CompareValues(&intVal, &realVal))
	}
	if CompareValues(&intVal, &txt) != -1 || CompareValues(&txt, &blob) != -1 || CompareValues(&blob, &vecA) != -1 {
		t.Errorf("type rank ordering wrong")
	}
	if CompareValues(&vecA, &vecB) != 0 {
		t.Errorf("vec bytewise compare wrong")
	}
	if TypeRank(&nullVal) != 0 || TypeRank(&intVal) != 1 || TypeRank(&realVal) != 1 ||
		TypeRank(&txt) != 2 || TypeRank(&blob) != 3 || TypeRank(&vecA) != 4 {
		t.Errorf("TypeRank mismatch")
	}
}

func TestEvalWhereUsesThreeValuedLogic(t *testing.T) {
	parseWhere := func(src string) *Expr {
		p := mustParse(t, "SELECT 1 FROM t WHERE "+src+";")
		return p.Stmt.Select.WhereClause
	}
	scope := &Scope{Bindings: []Binding{
		{Table: "t", Col: "a", Val: Value{Kind: ValueInteger, Integer: 1}},
		{Table: "t", Col: "b", Val: Value{Kind: ValueInteger, Integer: 1}},
	}}
	if ok, err := EvalWhere(parseWhere("a = b"), scope); err != nil || !ok {
		t.Errorf("a = b: %v err=%v, want true", ok, err)
	}
	scope.Bindings[1].Val = Value{} // b = NULL
	if ok, err := EvalWhere(parseWhere("a = b"), scope); err != nil || ok {
		t.Errorf("a = NULL: %v err=%v, want false", ok, err)
	}
	if ok, err := EvalWhere(parseWhere("NOT (a = b)"), scope); err != nil || ok {
		t.Errorf("NOT (a = NULL): %v err=%v, want false", ok, err)
	}
	if ok, err := EvalWhere(parseWhere("b IS NULL"), scope); err != nil || !ok {
		t.Errorf("b IS NULL: %v err=%v, want true", ok, err)
	}
	// OR with one true side is true even with unknown other side.
	if ok, err := EvalWhere(parseWhere("a = 1 OR b = 1"), scope); err != nil || !ok {
		t.Errorf("1 OR NULL: %v err=%v, want true", ok, err)
	}
	// AND with false side is false.
	if ok, err := EvalWhere(parseWhere("a = 2 AND b = 1"), scope); err != nil || ok {
		t.Errorf("false AND NULL: %v err=%v, want false", ok, err)
	}
	// Type mismatch surfaces as an error from WHERE.
	scope.Bindings[1].Val = Value{Kind: ValueText, Text: []byte("x")}
	if _, err := EvalWhere(parseWhere("a = b"), scope); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("type mismatch where error = %v, want ErrTypeMismatch", err)
	}
}

func TestEvalVectorDistanceFunctions(t *testing.T) {
	enc := func(vals ...float32) Value {
		b, err := vec.Encode(vals)
		if err != nil {
			t.Fatalf("vec.Encode(%v): %v", vals, err)
		}
		return Value{Kind: ValueVec, Vec: b}
	}
	origin := enc(0, 0)
	threeFour := enc(3, 4)
	probeText := Value{Kind: ValueText, Text: []byte("[0, 0]")}

	d, err := EvalScalarFunc("l2_distance", []Value{threeFour, probeText})
	if err != nil || d.Kind != ValueReal || math.Abs(d.Real-5) > 1e-6 {
		t.Errorf("l2_distance = %+v err=%v, want 5", d, err)
	}
	sq, err := EvalScalarFunc("l2sq_distance", []Value{threeFour, origin})
	if err != nil || math.Abs(sq.Real-5) > 1e-6 {
		t.Errorf("l2sq_distance = %+v err=%v, want 5", sq, err)
	}
	unitX := enc(1, 0)
	unitY := enc(0, 1)
	cos, err := EvalScalarFunc("cosine_distance", []Value{unitX, unitY})
	if err != nil || math.Abs(cos.Real-1) > 1e-6 {
		t.Errorf("cosine_distance = %+v err=%v, want 1", cos, err)
	}
	ip, err := EvalScalarFunc("inner_product", []Value{enc(1, 2), enc(3, 4)})
	if err != nil || math.Abs(ip.Real-(-11)) > 1e-6 {
		t.Errorf("inner_product = %+v err=%v, want -11", ip, err)
	}
	dp, err := EvalScalarFunc("dot_product", []Value{enc(1, 2), enc(3, 4)})
	if err != nil || math.Abs(dp.Real-(-11)) > 1e-6 {
		t.Errorf("dot_product = %+v err=%v, want -11", dp, err)
	}
	// NULL propagates.
	nullRes, err := EvalScalarFunc("l2_distance", []Value{{}, origin})
	if err != nil || nullRes.Kind != ValueNull {
		t.Errorf("l2 NULL = %+v err=%v", nullRes, err)
	}
	// Errors: arity, dim mismatch, zero norm, bad text, wrong type, unknown.
	if _, err := EvalScalarFunc("l2_distance", []Value{origin}); !errors.Is(err, ErrArityMismatch) {
		t.Errorf("arity error = %v, want ErrArityMismatch", err)
	}
	if _, err := EvalScalarFunc("l2_distance", []Value{origin, enc(1, 2, 3)}); !errors.Is(err, ErrDimensionMismatch) {
		t.Errorf("dim mismatch error = %v, want ErrDimensionMismatch", err)
	}
	if _, err := EvalScalarFunc("cosine_distance", []Value{origin, threeFour}); !errors.Is(err, ErrZeroNorm) {
		t.Errorf("zero norm error = %v, want ErrZeroNorm", err)
	}
	if _, err := EvalScalarFunc("l2_distance", []Value{origin, {Kind: ValueText, Text: []byte("nope")}}); !errors.Is(err, ErrBadVector) {
		t.Errorf("bad vector error = %v, want ErrBadVector", err)
	}
	if _, err := EvalScalarFunc("l2_distance", []Value{{Kind: ValueInteger, Integer: 1}, origin}); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("bad type error = %v, want ErrTypeMismatch", err)
	}
	if _, err := EvalScalarFunc("l2_dist", []Value{origin, origin}); !errors.Is(err, ErrUnknownFunction) {
		t.Errorf("l2_dist error = %v, want ErrUnknownFunction", err)
	}

	if m, ok := VecDistanceFunc("COSINE_DISTANCE"); !ok || m != vec.MetricCosine {
		t.Errorf("VecDistanceFunc(COSINE_DISTANCE) = %v,%v", m, ok)
	}
	if m, ok := VecDistanceFunc("inner_product"); !ok || m != vec.MetricIP {
		t.Errorf("VecDistanceFunc(inner_product) = %v,%v", m, ok)
	}
	if _, ok := VecDistanceFunc("l2_dist"); ok {
		t.Errorf("VecDistanceFunc(l2_dist) unexpectedly matched")
	}
	// VecOperand dim expectation is enforced for both vec and text operands.
	if _, err := VecOperand(&threeFour, ptr(uint16(3))); !errors.Is(err, ErrDimensionMismatch) {
		t.Errorf("VecOperand dim error = %v, want ErrDimensionMismatch", err)
	}
	b, err := VecOperand(&probeText, ptr(uint16(2)))
	if err != nil || len(b) != vec.EncodedLen(2) {
		t.Errorf("VecOperand text = %x err=%v", b, err)
	}
}

func TestEvalValueFromLiteral(t *testing.T) {
	litCases := []struct {
		lit  Literal
		kind ValueKind
	}{
		{Literal{Kind: LiteralNull}, ValueNull},
		{Literal{Kind: LiteralInteger, Integer: -3}, ValueInteger},
		{Literal{Kind: LiteralReal, Real: 1.25}, ValueReal},
		{Literal{Kind: LiteralText, Text: "hi"}, ValueText},
		{Literal{Kind: LiteralBlob, Blob: []byte{1, 2}}, ValueBlob},
	}
	for _, tc := range litCases {
		v := ValueFromLiteral(&tc.lit)
		if v.Kind != tc.kind {
			t.Errorf("ValueFromLiteral(%+v) kind = %v, want %v", tc.lit, v.Kind, tc.kind)
		}
	}
	lit := Literal{Kind: LiteralBlob, Blob: []byte{1, 2}}
	v := ValueFromLiteral(&lit)
	v.Blob[0] = 9
	if lit.Blob[0] != 1 {
		t.Errorf("ValueFromLiteral aliased blob payload")
	}
}
