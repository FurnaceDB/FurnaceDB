package sql

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/summer-boythink/furnacedb/vec"
)

func TestSQLSignedZeroIndexSeekMatchesBothZeros(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE a (id INTEGER PRIMARY KEY, r REAL);", 0)
	expectExec(t, s, "INSERT INTO a VALUES (1, 0.0), (2, -0.0);", 2)
	expectExec(t, s, "CREATE INDEX ar ON a (r);", 0)
	expectQuery(t, s, "SELECT id FROM a WHERE r = 0 ORDER BY id;", "1", "2")
	expectQuery(t, s, "SELECT id FROM a WHERE r = 0.0 ORDER BY id;", "1", "2")
	expectQuery(t, s, "SELECT id FROM a WHERE r = -0.0 ORDER BY id;", "1", "2")
	expectQuery(t, s, "SELECT id FROM a WHERE r = 0 AND id = 2;", "2")
	expectQuery(t, s, "SELECT id FROM a WHERE r < 0;")
	expectQuery(t, s, "SELECT id FROM a WHERE r > 0;")
	expectQuery(t, s, "SELECT id FROM a WHERE r < 1 AND id = 2;", "2")

	// Unique enforcement also treats both zero spellings as one value.
	expectExec(t, s, "CREATE TABLE b (id INTEGER PRIMARY KEY, r REAL);", 0)
	expectExec(t, s, "INSERT INTO b VALUES (1, 0.0);", 1)
	expectExec(t, s, "CREATE UNIQUE INDEX ur ON b (r);", 0)
	expectExecErr(t, s, "INSERT INTO b VALUES (2, -0.0);", ErrDuplicateKey)
}

func TestSQLIndexSeekZeroRowsStillRaisesResidualErrors(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r TEXT);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 2, 'a');", 1)
	expectExec(t, s, "CREATE INDEX ix_i ON t (i);", 0)
	expectQueryErr(t, s, "SELECT * FROM t WHERE i = 5 AND r = 10;", ErrTypeMismatch)
	expectQueryErr(t, s, "SELECT * FROM t WHERE i = 5 AND 1/0 = 1;", ErrDivisionByZero)
	// Matching seek still returns rows normally.
	expectQuery(t, s, "SELECT id FROM t WHERE i = 2 AND r = 'a';", "1")
}

func TestSQ8QuantizedVectorIndexBackfillMatchesDecodedCentroids(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(5));", 0)
	rows := [][]string{
		{"-8.508754", "5.6728783", "-1.7489535", "1.2693973", "-20.578918"},
		{"-3.669186", "-7.7686625", "-9.936572", "-4.481452", "-2.0820673"},
		{"4.7615967", "-0.24312867", "-3.6588361", "3.4506059", "7.542796"},
		{"4.514768", "-12.344575", "12.287797", "1.9385288", "12.6474495"},
		{"5.6367393", "14.38172", "-1.5259886", "11.806589", "12.259523"},
		{"-2.2035575", "-9.839694", "-10.288395", "21.27252", "13.697445"},
		{"-1.2958727", "-14.536669", "3.9371238", "0.31491366", "-16.6715"},
		{"10.857411", "-15.201024", "0.2514497", "17.2663", "22.0496"},
		{"-4.417113", "-8.409456", "2.855565", "-20.05123", "-11.615657"},
		{"-11.476242", "-11.85307", "15.5630865", "-9.317986", "-2.099822"},
		{"-2.8791726", "7.9798517", "7.371917", "1.7765763", "-1.9780778"},
		{"-11.521557", "16.1568", "-10.964442", "4.435966", "-11.061104"},
		{"5.644541", "-5.732767", "-19.268688", "-12.407087", "-3.5082507"},
		{"14.725277", "12.094833", "-15.174201", "-23.782572", "17.954456"},
		{"-10.274883", "-4.44627", "-1.7006489", "-11.550174", "8.435065"},
		{"-0.95107746", "-6.626506", "6.8134184", "-10.24633", "15.157418"},
		{"-11.1328745", "-11.047836", "1.0641221", "21.906954", "-0.6835422"},
		{"-9.994524", "5.038586", "4.831812", "-6.049935", "-0.634583"},
		{"-10.404311", "2.4233465", "4.6969624", "10.6581955", "-14.677667"},
		{"-7.4200163", "8.601709", "-2.166167", "-8.10013", "14.055834"},
		{"0.75246507", "-0.90701574", "-4.3156743", "2.1062696", "-2.6444213"},
		{"9.439662", "7.1520314", "-1.4796741", "11.221095", "24.473665"},
		{"19.862877", "8.824901", "-0.44108716", "13.990635", "-3.4195492"},
		{"-2.6459162", "-7.3885164", "4.193698", "-6.9759398", "12.321818"},
		{"11.906633", "4.431036", "-29.893747", "6.281959", "-3.3997464"},
		{"-9.554223", "-4.3258557", "6.6223307", "-5.3617177", "-5.1421185"},
		{"2.6368284", "-19.664791", "-0.5329786", "-10.887443", "-15.11266"},
		{"-10.833154", "9.902017", "8.29371", "12.636017", "6.3228006"},
	}
	var vals []string
	for i, r := range rows {
		vals = append(vals, fmt.Sprintf("(%d, '[%s]')", i+1, strings.Join(r, ",")))
	}
	expectExec(t, s, "INSERT INTO docs VALUES "+strings.Join(vals, ",")+";", uint64(len(rows)))
	expectExec(t, s, "CREATE VECTOR INDEX vx ON docs (emb) LISTS 3 NPROBE 3 METRIC l2 QUANTIZE sq8;", 0)

	schema, err := s.loadSchema("docs")
	if err != nil {
		t.Fatal(err)
	}
	var def *IndexDef
	for i := range schema.Indexes {
		if schema.Indexes[i].Name == "vx" {
			def = &schema.Indexes[i]
		}
	}
	if def == nil || def.Vector == nil {
		t.Fatal("vx index missing from schema")
	}
	cents, err := s.loadVectorCentroids(schema, def)
	if err != nil {
		t.Fatal(err)
	}
	actual := make(map[string][]byte)
	postingHits, err := s.sScan(vec.PostingFamily("docs", "vx"))
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range postingHits {
		actual[string(h.Key)] = h.Value
	}
	expected := make(map[string]string)
	scopes, err := s.scanTable(schema, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var encVecs [][]byte
	for i := range scopes {
		row, err := scopeRow(&scopes[i], len(schema.Cols))
		if err != nil {
			t.Fatal(err)
		}
		encVecs = append(encVecs, bytes.Clone(row[1].Vec))
		vp, err := buildVectorPosting(schema, def, cents, row)
		if err != nil {
			t.Fatal(err)
		}
		expected[string(vp.key)] = string(vp.rowkey)
		if got, ok := actual[string(vp.key)]; !ok || !bytes.Equal(got, vp.rowkey) {
			t.Fatalf("row %d posting missing/mismatched: key=%x got=%x want=%x", i+1, vp.key, got, vp.rowkey)
		}
	}
	if len(actual) != len(expected) {
		t.Fatalf("stored postings=%d expected=%d", len(actual), len(expected))
	}
	// Sanity-check that this dataset actually distinguishes raw trained
	// centroids from their SQ8-decoded image (so the assertion above is
	// meaningful).
	rawCents, err := vec.Train(vec.MetricL2, 5, encVecs, 3)
	if err != nil {
		t.Fatal(err)
	}
	img, err := vec.EncodeCentroids(5, rawCents, vec.QuantSQ8)
	if err != nil {
		t.Fatal(err)
	}
	decCents, err := vec.DecodeCentroids(img, 5, 3, vec.QuantSQ8)
	if err != nil {
		t.Fatal(err)
	}
	differs := false
	for _, eb := range encVecs {
		d, err := vec.Decode(eb)
		if err != nil {
			t.Fatal(err)
		}
		f := make([]float32, 5)
		for j := range f {
			f[j] = d.At(j)
		}
		a, _ := vec.Assign(vec.MetricL2, rawCents, f)
		b, _ := vec.Assign(vec.MetricL2, decCents, f)
		if a != b {
			differs = true
			break
		}
	}
	if !differs {
		t.Fatal("test fixture no longer distinguishes quantized centroids")
	}
	// Maintenance (delete) removes the exact posting built for the row.
	rowScopes, _ := s.scanTable(schema, nil, nil)
	row, _ := scopeRow(&rowScopes[0], len(schema.Cols))
	vp, _ := buildVectorPosting(schema, def, cents, row)
	pkStr := strconv.FormatInt(row[0].Integer, 10)
	expectExec(t, s, "DELETE FROM docs WHERE id = "+pkStr+";", 1)
	if _, ok, err := s.sGet(vp.key); err != nil || ok {
		t.Fatalf("posting for deleted row still present ok=%v err=%v", ok, err)
	}
}

func TestTxnRowBearingDDLConflictsWithConcurrentWrites(t *testing.T) {
	db := openTestSQLDB(t)
	setup := New(db)
	defer setup.Deinit()
	if _, err := setup.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"); err != nil {
		t.Fatal(err)
	}
	if _, err := setup.Exec("INSERT INTO t VALUES (1, 10);"); err != nil {
		t.Fatal(err)
	}
	s1, s2 := New(db), New(db)
	defer s1.Deinit()
	defer s2.Deinit()

	// Concurrent INSERT commits before DROP TABLE's txn -> fence conflict.
	if _, err := s1.Exec("BEGIN;"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("DROP TABLE t;"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec("INSERT INTO t VALUES (2, 20);"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("COMMIT;"); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("DROP TABLE commit err=%v, want ErrWriteConflict", err)
	}
	expectQuery(t, s2, "SELECT id, v FROM t ORDER BY id;", "1|10", "2|20")

	// Reverse order: DROP TABLE commits first; the concurrent insert's schema
	// check aborts instead of recreating an orphan row.
	if _, err := setup.Exec("CREATE TABLE t2 (id INTEGER PRIMARY KEY, v INTEGER);"); err != nil {
		t.Fatal(err)
	}
	if _, err := setup.Exec("INSERT INTO t2 VALUES (1, 1);"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("BEGIN;"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("DROP TABLE t2;"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec("BEGIN;"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec("INSERT INTO t2 VALUES (2, 2);"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("COMMIT;"); err != nil {
		t.Fatalf("DROP TABLE commit: %v", err)
	}
	if _, err := s2.Exec("COMMIT;"); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("concurrent insert commit err=%v, want ErrWriteConflict", err)
	}
	expectQueryErr(t, setup, "SELECT * FROM t2;", ErrTableNotFound)

	// CREATE INDEX backfill cannot commit while a concurrent row slipped in.
	if _, err := setup.Exec("CREATE TABLE t3 (id INTEGER PRIMARY KEY, v INTEGER);"); err != nil {
		t.Fatal(err)
	}
	if _, err := setup.Exec("INSERT INTO t3 VALUES (1, 1);"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("BEGIN;"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("CREATE INDEX ix ON t3 (v);"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec("INSERT INTO t3 VALUES (2, 2);"); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec("COMMIT;"); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("CREATE INDEX commit err=%v, want ErrWriteConflict", err)
	}
	// Index was rolled back and can be created cleanly now, covering both rows.
	if _, err := setup.Exec("CREATE INDEX ix ON t3 (v);"); err != nil {
		t.Fatalf("CREATE INDEX after rollback: %v", err)
	}
	expectQuery(t, setup, "SELECT id FROM t3 WHERE v = 2;", "2")
}

func TestVectorIndexReindexConflictsWithConcurrentWriterReadOfCentroids(t *testing.T) {
	db := openTestSQLDB(t)
	setup := New(db)
	defer setup.Deinit()
	if _, err := setup.Exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"); err != nil {
		t.Fatal(err)
	}
	if _, err := setup.Exec("INSERT INTO docs VALUES (1, '[1,0]'), (2, '[0,1]');"); err != nil {
		t.Fatal(err)
	}
	if _, err := setup.Exec("CREATE VECTOR INDEX vx ON docs (emb) LISTS 2 NPROBE 1;"); err != nil {
		t.Fatal(err)
	}
	s1, s2 := New(db), New(db)
	defer s1.Deinit()
	defer s2.Deinit()
	if _, err := s1.Exec("BEGIN;"); err != nil {
		t.Fatal(err)
	}
	// Buffers a row using the centroid image read at this snapshot.
	if _, err := s1.Exec("INSERT INTO docs VALUES (3, '[0.5,0.5]');"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec("REINDEX INDEX vx;"); err != nil {
		t.Fatalf("REINDEX: %v", err)
	}
	if _, err := s1.Exec("COMMIT;"); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("writer commit after concurrent REINDEX err=%v, want ErrWriteConflict", err)
	}
	expectQuery(t, setup, "SELECT id FROM docs ORDER BY id;", "1", "2")
}
