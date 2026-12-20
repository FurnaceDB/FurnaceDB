// sql_exec_test.go 对应 Zig: src/sql/sql_test.zig
package sql

import (
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/vec"
)

func openTestSQLDB(t *testing.T) *kv.DB {
	t.Helper()
	db, err := kv.Open(t.TempDir(), kv.TestOptions())
	if err != nil {
		t.Fatalf("kv.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func grid(t *testing.T, rs *ResultSet) []string {
	t.Helper()
	out := make([]string, 0, len(rs.Rows))
	const hexDigits = "0123456789ABCDEF"
	for _, row := range rs.Rows {
		var line strings.Builder
		for i := range row {
			if i > 0 {
				line.WriteByte('|')
			}
			v := &row[i]
			switch v.Kind {
			case ValueNull:
				line.WriteString("NULL")
			case ValueInteger:
				line.WriteString(strconv.FormatInt(v.Integer, 10))
			case ValueReal:
				line.WriteString(strconv.FormatFloat(v.Real, 'g', -1, 64))
			case ValueText:
				line.Write(v.Text)
			case ValueBlob:
				for _, c := range v.Blob {
					line.WriteByte(hexDigits[c>>4])
					line.WriteByte(hexDigits[c&0xF])
				}
			case ValueVec:
				rendered, err := RenderVec(v.Vec)
				if err != nil {
					t.Fatalf("RenderVec: %v", err)
				}
				line.Write(rendered)
			default:
				t.Fatalf("unknown value kind %v", v.Kind)
			}
		}
		out = append(out, line.String())
	}
	return out
}

func expectQuery(t *testing.T, s *SQL, q string, want ...string) {
	t.Helper()
	rs, err := s.Query(q)
	if err != nil {
		t.Fatalf("Query(%q): %v", q, err)
	}
	got := grid(t, rs)
	if len(got) != len(want) {
		t.Fatalf("Query(%q) rows = %q, want %q", q, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Query(%q) row[%d] = %q, want %q (all=%q)", q, i, got[i], want[i], got)
		}
	}
}

func expectExec(t *testing.T, s *SQL, stmt string, want uint64) {
	t.Helper()
	got, err := s.Exec(stmt)
	if err != nil {
		t.Fatalf("Exec(%q): %v", stmt, err)
	}
	if got != want {
		t.Fatalf("Exec(%q) = %d, want %d", stmt, got, want)
	}
}

func expectExecErr(t *testing.T, s *SQL, stmt string, want error) {
	t.Helper()
	if _, err := s.Exec(stmt); !errors.Is(err, want) {
		t.Fatalf("Exec(%q) error = %v, want %v", stmt, err, want)
	}
}

func expectQueryErr(t *testing.T, s *SQL, stmt string, want error) {
	t.Helper()
	if _, err := s.Query(stmt); !errors.Is(err, want) {
		t.Fatalf("Query(%q) error = %v, want %v", stmt, err, want)
	}
}

func TestSQLCRUDBasics(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER);", 0)
	expectExec(t, s, "INSERT INTO users VALUES (1, 'ann', 30), (2, 'bob', NULL), (3, 'cy', 25);", 3)
	expectQuery(t, s, "SELECT id, name, age FROM users ORDER BY id;", "1|ann|30", "2|bob|NULL", "3|cy|25")
	expectQuery(t, s, "SELECT name FROM users WHERE age > 26;", "ann")
	expectExec(t, s, "UPDATE users SET age = 31 WHERE name = 'ann';", 1)
	expectQuery(t, s, "SELECT age FROM users WHERE id = 1;", "31")
	expectExec(t, s, "DELETE FROM users WHERE age IS NULL;", 1)
	expectQuery(t, s, "SELECT COUNT(*) FROM users;", "2")
}

func TestSQLDDLErrors(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExecErr(t, s, "CREATE TABLE t (a INTEGER);", ErrNoPrimaryKey)
	expectExecErr(t, s, "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT PRIMARY KEY);", ErrMultiPrimaryKey)
	expectExecErr(t, s, "CREATE TABLE t (a INTEGER PRIMARY KEY, a TEXT);", ErrDuplicateColumn)
	expectExecErr(t, s, "CREATE TABLE sql_catalog (a INTEGER PRIMARY KEY);", ErrReservedName)
	expectExec(t, s, "CREATE TABLE t (a INTEGER PRIMARY KEY);", 0)
	expectExecErr(t, s, "CREATE TABLE t (a INTEGER PRIMARY KEY);", ErrTableExists)
	expectExec(t, s, "CREATE TABLE IF NOT EXISTS t (a INTEGER PRIMARY KEY);", 0)
	expectExecErr(t, s, "DROP TABLE nope;", ErrTableNotFound)
	expectExec(t, s, "DROP TABLE IF EXISTS nope;", 0)
	expectQueryErr(t, s, "SELECT * FROM nope;", ErrTableNotFound)
}

func TestSQLInsertValidation(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL DEFAULT 'anon', score REAL DEFAULT 1.5);", 0)
	expectExec(t, s, "INSERT INTO t (id) VALUES (1);", 1)
	expectQuery(t, s, "SELECT name, score FROM t WHERE id = 1;", "anon|1.5")
	expectExecErr(t, s, "INSERT INTO t (id, name) VALUES (2, NULL);", ErrNotNullViolation)
	expectExecErr(t, s, "INSERT INTO t VALUES (3, 'x', 'not-a-real');", ErrTypeMismatch)
	expectExec(t, s, "INSERT INTO t VALUES (3, 'x', 2);", 1)
	expectQuery(t, s, "SELECT score FROM t WHERE id = 3;", "2")
	expectExecErr(t, s, "INSERT INTO t VALUES (3, 'y', 1.0);", ErrDuplicateKey)
	expectExecErr(t, s, "INSERT INTO t VALUES (4, 'a', 1.0), (4, 'b', 2.0);", ErrDuplicateKey)
	expectExecErr(t, s, "INSERT INTO t VALUES (5, 'a');", ErrColumnCountMismatch)
	expectExecErr(t, s, "INSERT INTO t (nope) VALUES (1);", ErrNoSuchColumn)
	// Failed statements changed nothing.
	expectQuery(t, s, "SELECT COUNT(*) FROM t;", "2")
}

func TestSQLThreeValuedLogic(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 1, 1), (2, 1, NULL), (3, NULL, 1), (4, NULL, NULL);", 4)
	expectQuery(t, s, "SELECT id FROM t WHERE a = b ORDER BY id;", "1")
	expectQuery(t, s, "SELECT id FROM t WHERE NOT (a = b) ORDER BY id;")
	expectQuery(t, s, "SELECT id FROM t WHERE a IS NULL ORDER BY id;", "3", "4")
	expectQuery(t, s, "SELECT id FROM t WHERE b IS NOT NULL ORDER BY id;", "1", "3")
	expectQuery(t, s, "SELECT id FROM t WHERE a = 1 AND b = 1;", "1")
	expectQuery(t, s, "SELECT id FROM t WHERE a = 2 OR b = 2;")
	expectQuery(t, s, "SELECT id FROM t WHERE a = 1 OR b = 1 ORDER BY id;", "1", "2", "3")
	expectQuery(t, s, "SELECT id FROM t WHERE a IN (1) ORDER BY id;", "1", "2")
	expectQuery(t, s, "SELECT id FROM t WHERE a IN (2, NULL) ORDER BY id;")
	expectQuery(t, s, "SELECT id FROM t WHERE a NOT IN (2) ORDER BY id;", "1", "2")
	expectQuery(t, s, "SELECT id FROM t WHERE id BETWEEN 2 AND 3 ORDER BY id;", "2", "3")
	expectQuery(t, s, "SELECT id FROM t WHERE a BETWEEN 0 AND 5 ORDER BY id;", "1", "2")
}

func TestSQLExpressionsFunctionsLike(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectQuery(t, s, "SELECT 1 + 2 * 3, (1 + 2) * 3, 7 / 2, 7 % 3;", "7|9|3|1")
	expectQuery(t, s, "SELECT 'a' || 'b' || 'c', LENGTH('hello'), UPPER('ab'), LOWER('AB');", "abc|5|AB|ab")
	expectQuery(t, s, "SELECT ABS(-5), ABS(2.5), COALESCE(NULL, NULL, 'x'), COALESCE(NULL, 7);", "5|2.5|x|7")
	expectQuery(t, s, "SELECT 1.5 + 1, 2 * 1.5;", "2.5|3")
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');", 3)
	expectQuery(t, s, "SELECT name FROM t WHERE name LIKE 'a%';", "alice")
	expectQuery(t, s, "SELECT name FROM t WHERE name LIKE '%o%' ORDER BY id;", "bob", "carol")
	expectQuery(t, s, "SELECT name FROM t WHERE name LIKE 'b_b';", "bob")
	expectQuery(t, s, "SELECT name FROM t WHERE name NOT LIKE '%a%';", "bob")
	expectQuery(t, s, "SELECT DISTINCT 1, 1;", "1|1")
	expectQuery(t, s, "SELECT DISTINCT 1 FROM t;", "1")
	expectQueryErr(t, s, "SELECT 1 + 'a';", ErrTypeMismatch)
	expectQueryErr(t, s, "SELECT 1 = 'a';", ErrTypeMismatch)
	expectQueryErr(t, s, "SELECT 'a' AND 1;", ErrTypeMismatch)
	expectQueryErr(t, s, "SELECT 1 / 0;", ErrDivisionByZero)
	expectQueryErr(t, s, "SELECT 9223372036854775807 + 1;", ErrOverflow)
	expectQueryErr(t, s, "SELECT nosuchfn(1);", ErrUnknownFunction)
}

func TestSQLJoinAndGroupBy(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);", 0)
	expectExec(t, s, "CREATE TABLE orders (id INTEGER PRIMARY KEY, uid INTEGER, amt INTEGER);", 0)
	expectExec(t, s, "INSERT INTO users VALUES (1, 'ann'), (2, 'bob'), (3, 'cy');", 3)
	expectExec(t, s, "INSERT INTO orders VALUES (10, 1, 100), (11, 1, 50), (12, 2, 75);", 3)
	expectQuery(t, s,
		"SELECT u.name, o.amt FROM users AS u INNER JOIN orders AS o ON o.uid = u.id ORDER BY o.id;",
		"ann|100", "ann|50", "bob|75")
	expectQuery(t, s,
		"SELECT name, COUNT(*), SUM(amt), MIN(amt), MAX(amt), AVG(amt) FROM users JOIN orders ON orders.uid = users.id GROUP BY name ORDER BY name;",
		"ann|2|150|50|100|75", "bob|1|75|75|75|75")
	expectQuery(t, s,
		"SELECT name, COUNT(*) AS c FROM users JOIN orders ON orders.uid = users.id GROUP BY name HAVING c > 1;",
		"ann|2")
	expectQuery(t, s, "SELECT COUNT(*), SUM(amt), AVG(amt) FROM orders;", "3|225|75")
	expectExec(t, s, "DELETE FROM orders;", 3)
	expectQuery(t, s, "SELECT COUNT(*), SUM(amt), AVG(amt), MIN(amt) FROM orders;", "0|NULL|NULL|NULL")
	expectQuery(t, s, "SELECT name, COUNT(*) FROM users GROUP BY name HAVING COUNT(*) > 5;")
	expectQueryErr(t, s, "SELECT amt, COUNT(*) FROM orders;", ErrNotGrouped)
}

func TestSQLUpdateDeletePKMoves(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 10), (2, 20);", 2)
	expectExec(t, s, "UPDATE t SET v = v * 2 WHERE id = 1;", 1)
	expectQuery(t, s, "SELECT v FROM t WHERE id = 1;", "20")
	expectExecErr(t, s, "UPDATE t SET id = 2 WHERE id = 1;", ErrDuplicateKey)
	expectQuery(t, s, "SELECT id, v FROM t ORDER BY id;", "1|20", "2|20")
	expectExec(t, s, "UPDATE t SET id = 5 WHERE id = 1;", 1)
	expectQuery(t, s, "SELECT id FROM t ORDER BY id;", "2", "5")
	expectExec(t, s, "UPDATE t SET v = NULL WHERE id = 2;", 1)
	expectQuery(t, s, "SELECT v FROM t WHERE id = 2;", "NULL")
	expectExec(t, s, "DELETE FROM t WHERE v > 100;", 0)
	expectExec(t, s, "DELETE FROM t;", 2)
	expectQuery(t, s, "SELECT COUNT(*) FROM t;", "0")
}

func TestSQLInsertSelectCatalogOrderLimit(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO a VALUES (3, 30), (1, 10), (2, 20);", 3)
	expectExec(t, s, "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO b SELECT id, v FROM a WHERE v >= 20;", 2)
	expectQuery(t, s, "SELECT id FROM b ORDER BY id;", "2", "3")
	{
		rs, err := s.Query("SELECT id, v + 1 AS w, 1 FROM b ORDER BY id LIMIT 1;")
		if err != nil {
			t.Fatalf("Query cols: %v", err)
		}
		if len(rs.Cols) != 3 {
			t.Fatalf("cols = %d, want 3", len(rs.Cols))
		}
		if rs.Cols[0].Name != "id" || rs.Cols[1].Name != "w" || rs.Cols[2].Name != "?column?" {
			t.Errorf("col names = %q, %q, %q", rs.Cols[0].Name, rs.Cols[1].Name, rs.Cols[2].Name)
		}
	}
	expectQuery(t, s, "SELECT id FROM a ORDER BY id DESC LIMIT 2;", "3", "2")
	expectQuery(t, s, "SELECT id FROM a ORDER BY id LIMIT 1 OFFSET 1;", "2")
	expectQuery(t, s, "SELECT id FROM a ORDER BY 1 LIMIT 2;", "1", "2")
	expectQuery(t, s, "SELECT name FROM sql_catalog ORDER BY name;", "a", "b")
	n, err := s.ExecScript("CREATE TABLE c (id INTEGER PRIMARY KEY, v TEXT DEFAULT 'dflt'); INSERT INTO c (id) VALUES (1);")
	if err != nil {
		t.Fatalf("ExecScript: %v", err)
	}
	if n != 1 {
		t.Fatalf("ExecScript = %d, want 1", n)
	}
	expectQuery(t, s, "SELECT v FROM c;", "dflt")
}

func TestSQLTransactionCommitAndRollback(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 10);", 1)
	expectExecErr(t, s, "COMMIT;", ErrNoTransaction)
	expectExecErr(t, s, "ROLLBACK;", ErrNoTransaction)
	expectExec(t, s, "BEGIN;", 0)
	if !s.InTransaction() {
		t.Fatalf("expected active transaction")
	}
	expectExecErr(t, s, "BEGIN;", ErrAlreadyInTransaction)
	expectExec(t, s, "INSERT INTO t VALUES (2, 20);", 1)
	expectExec(t, s, "UPDATE t SET v = 11 WHERE id = 1;", 1)
	expectQuery(t, s, "SELECT id, v FROM t ORDER BY id;", "1|11", "2|20")
	expectExec(t, s, "ROLLBACK;", 0)
	if s.InTransaction() {
		t.Fatalf("expected no active transaction")
	}
	expectQuery(t, s, "SELECT id, v FROM t ORDER BY id;", "1|10")
	expectExec(t, s, "BEGIN TRANSACTION;", 0)
	expectExec(t, s, "INSERT INTO t VALUES (3, 30);", 1)
	expectExec(t, s, "DELETE FROM t WHERE id = 1;", 1)
	expectExec(t, s, "COMMIT;", 0)
	expectQuery(t, s, "SELECT id, v FROM t ORDER BY id;", "3|30")
}

func TestSQLTransactionIsolationBetweenHandles(t *testing.T) {
	db := openTestSQLDB(t)
	s1 := New(db)
	defer s1.Deinit()
	s2 := New(db)
	defer s2.Deinit()
	expectExec(t, s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (1, 10);", 1)
	expectExec(t, s1, "BEGIN;", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (2, 20);", 1)
	expectQuery(t, s2, "SELECT COUNT(*) FROM t;", "1")
	expectQuery(t, s1, "SELECT COUNT(*) FROM t;", "2")
	expectExec(t, s1, "COMMIT;", 0)
	expectQuery(t, s2, "SELECT COUNT(*) FROM t;", "2")
	expectExec(t, s2, "BEGIN;", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (3, 30);", 1)
	expectQuery(t, s2, "SELECT COUNT(*) FROM t;", "2")
	expectExec(t, s2, "ROLLBACK;", 0)
}

func TestSQLTransactionDDLAndScript(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 1);", 1)
	expectQuery(t, s, "SELECT name FROM sql_catalog;", "t")
	expectExec(t, s, "ROLLBACK;", 0)
	expectQuery(t, s, "SELECT COUNT(*) FROM sql_catalog;", "0")
	n, err := s.ExecScript("BEGIN; CREATE TABLE u (id INTEGER PRIMARY KEY); INSERT INTO u VALUES (7); COMMIT;")
	if err != nil {
		t.Fatalf("ExecScript: %v", err)
	}
	if n != 1 {
		t.Fatalf("ExecScript = %d, want 1", n)
	}
	expectQuery(t, s, "SELECT id FROM u;", "7")
}

func TestSQLTransactionWriteConflict(t *testing.T) {
	db := openTestSQLDB(t)
	s1 := New(db)
	defer s1.Deinit()
	s2 := New(db)
	defer s2.Deinit()
	expectExec(t, s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (1, 10);", 1)
	expectExec(t, s1, "BEGIN;", 0)
	expectExec(t, s2, "BEGIN;", 0)
	expectExec(t, s1, "UPDATE t SET v = 11 WHERE id = 1;", 1)
	expectExec(t, s2, "UPDATE t SET v = 12 WHERE id = 1;", 1)
	expectExec(t, s1, "COMMIT;", 0)
	expectExecErr(t, s2, "COMMIT;", ErrWriteConflict)
	expectQuery(t, s1, "SELECT v FROM t WHERE id = 1;", "11")
	if got := db.GetMetrics().WriteConflicts; got != 1 {
		t.Errorf("WriteConflicts = %d, want 1", got)
	}
}

func TestSQLTransactionSchemaConflict(t *testing.T) {
	db := openTestSQLDB(t)
	s1 := New(db)
	defer s1.Deinit()
	s2 := New(db)
	defer s2.Deinit()
	expectExec(t, s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (1, 10);", 1)
	expectExec(t, s1, "BEGIN;", 0)
	expectQuery(t, s1, "SELECT v FROM t WHERE id = 1;", "10")
	expectExec(t, s1, "INSERT INTO t VALUES (2, 20);", 1)
	expectExec(t, s2, "DROP TABLE t;", 1)
	expectExecErr(t, s1, "COMMIT;", ErrWriteConflict)
	expectExec(t, s1, "BEGIN;", 0)
	expectExec(t, s1, "CREATE TABLE u (id INTEGER PRIMARY KEY);", 0)
	expectExec(t, s1, "INSERT INTO u VALUES (7);", 1)
	expectExec(t, s1, "COMMIT;", 0)
	expectQuery(t, s1, "SELECT id FROM u;", "7")
}

func TestSQLSelectForUpdateLocksRows(t *testing.T) {
	db := openTestSQLDB(t)
	s1 := New(db)
	defer s1.Deinit()
	s2 := New(db)
	defer s2.Deinit()
	expectExec(t, s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (1, 10), (2, 20);", 2)
	expectQueryErr(t, s1, "SELECT v FROM t FOR UPDATE;", ErrNoTransaction)
	expectExec(t, s1, "BEGIN;", 0)
	expectExec(t, s2, "BEGIN;", 0)
	expectQuery(t, s1, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", "10")
	expectQueryErr(t, s2, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", ErrLockConflict)
	expectExecErr(t, s2, "UPDATE t SET v = 11 WHERE id = 1;", ErrLockConflict)
	expectQueryErr(t, s2, "SELECT v FROM t WHERE id = 2 FOR UPDATE;", ErrLockConflict)
	expectExec(t, s2, "ROLLBACK;", 0)
	expectExec(t, s2, "BEGIN;", 0)
	expectQuery(t, s2, "SELECT v FROM t WHERE id = 2 FOR UPDATE;", "20")
	expectExec(t, s1, "UPDATE t SET v = 11 WHERE id = 1;", 1)
	expectExec(t, s1, "COMMIT;", 0)
	expectExec(t, s2, "ROLLBACK;", 0)
	expectExec(t, s2, "BEGIN;", 0)
	expectQuery(t, s2, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", "11")
	expectExec(t, s2, "UPDATE t SET v = 12 WHERE id = 1;", 1)
	expectExec(t, s2, "COMMIT;", 0)
	expectQuery(t, s1, "SELECT v FROM t WHERE id = 1;", "12")
}

func TestSQLForUpdateRestrictions(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "BEGIN;", 0)
	expectQueryErr(t, s, "SELECT * FROM a JOIN b ON a.id = b.id FOR UPDATE;", ErrForUpdateUnsupported)
	expectQueryErr(t, s, "SELECT COUNT(*) FROM a FOR UPDATE;", ErrForUpdateUnsupported)
	expectQueryErr(t, s, "SELECT DISTINCT id FROM a FOR UPDATE;", ErrForUpdateUnsupported)
	expectExec(t, s, "ROLLBACK;", 0)
}

func TestSQLSavepointPartialRollback(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExecErr(t, s, "SAVEPOINT s1;", ErrNoTransaction)
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 10);", 1)
	expectExec(t, s, "SAVEPOINT s1;", 0)
	expectExec(t, s, "INSERT INTO t VALUES (2, 20);", 1)
	expectExec(t, s, "ROLLBACK TO s1;", 0)
	expectQuery(t, s, "SELECT id FROM t ORDER BY id;", "1")
	expectExec(t, s, "RELEASE s1;", 0)
	expectExecErr(t, s, "ROLLBACK TO s1;", ErrNoSuchSavepoint)
	expectExec(t, s, "COMMIT;", 0)
	expectQuery(t, s, "SELECT id FROM t ORDER BY id;", "1")
}

func TestSQLUniqueIndexEnforcement(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT, age INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 'a@x', 1), (2, 'b@x', 2);", 2)
	expectExec(t, s, "CREATE UNIQUE INDEX ux_email ON t (email);", 0)
	expectExecErr(t, s, "INSERT INTO t VALUES (3, 'a@x', 3);", ErrDuplicateKey)
	expectExecErr(t, s, "INSERT INTO t VALUES (4, 'c@x', 4), (5, 'c@x', 5);", ErrDuplicateKey)
	expectExec(t, s, "INSERT INTO t VALUES (6, NULL, 6), (7, NULL, 7);", 2)
	expectExec(t, s, "CREATE INDEX ix_age ON t (age);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (8, 'd@x', 2);", 1)
	expectExecErr(t, s, "UPDATE t SET email = 'a@x' WHERE id = 8;", ErrDuplicateKey)
	expectQuery(t, s, "SELECT email FROM t WHERE id = 8;", "d@x")
	expectExec(t, s, "UPDATE t SET email = 'e@x' WHERE id = 8;", 1)
	expectExec(t, s, "DELETE FROM t WHERE id = 1;", 1)
	expectExec(t, s, "INSERT INTO t VALUES (9, 'a@x', 9);", 1)
}

func TestSQLIndexPlannerAndExplain(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 10, 100), (2, 10, 200), (3, 20, 100);", 3)
	expectExec(t, s, "CREATE INDEX ix_ab ON t (a, b);", 0)
	expectQuery(t, s, "EXPLAIN SELECT * FROM t WHERE a = 10 AND b = 200;", "Index Seek ix_ab ON t (a, b)")
	expectQuery(t, s, "EXPLAIN SELECT * FROM t WHERE a = 10;", "Index Seek ix_ab ON t (a)")
	expectQuery(t, s, "EXPLAIN SELECT * FROM t WHERE b = 100;", "Seq Scan on t")
	expectQuery(t, s, "EXPLAIN SELECT * FROM t;", "Seq Scan on t")
	expectQuery(t, s, "SELECT id FROM t WHERE a = 10 AND b = 200;", "2")
	expectQuery(t, s, "SELECT id FROM t WHERE a = 10 ORDER BY id;", "1", "2")
	expectQuery(t, s, "SELECT id FROM t WHERE b = 100 ORDER BY id;", "1", "3")
	expectQuery(t, s, "EXPLAIN SELECT * FROM t WHERE a = NULL;", "Seq Scan on t")
	expectQuery(t, s, "SELECT id FROM t WHERE a = NULL;")
}

func TestSQLIndexDDLLifecycle(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 1), (2, 2);", 2)
	expectExec(t, s, "INSERT INTO t VALUES (3, 1);", 1)
	expectExecErr(t, s, "CREATE UNIQUE INDEX ux ON t (v);", ErrDuplicateKey)
	expectExec(t, s, "DELETE FROM t WHERE id = 3;", 1)
	expectExec(t, s, "CREATE UNIQUE INDEX ux ON t (v);", 0)
	expectExec(t, s, "CREATE UNIQUE INDEX IF NOT EXISTS ux ON t (v);", 0)
	expectExecErr(t, s, "CREATE INDEX ux ON t (id);", ErrIndexExists)
	expectExecErr(t, s, "CREATE INDEX bad ON t (nope);", ErrNoSuchColumn)
	expectQuery(t, s, "SELECT name, tbl, is_unique, cols FROM sql_indexes;", "ux|t|1|v")
	expectExec(t, s, "DROP INDEX ux;", 0)
	expectExec(t, s, "INSERT INTO t VALUES (4, 1);", 1)
	expectExec(t, s, "DROP INDEX IF EXISTS ux;", 0)
	expectExecErr(t, s, "DROP INDEX ux;", ErrNoSuchIndex)
	expectQuery(t, s, "SELECT COUNT(*) FROM sql_indexes;", "0")
	expectExec(t, s, "DROP TABLE t;", 3)
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 1), (2, 1);", 2)
}

func TestSQLIndexTransactionalBehavior(t *testing.T) {
	db := openTestSQLDB(t)
	s1 := New(db)
	defer s1.Deinit()
	s2 := New(db)
	defer s2.Deinit()
	expectExec(t, s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s1, "CREATE UNIQUE INDEX ux ON t (v);", 0)
	expectExec(t, s1, "BEGIN;", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (1, 100);", 1)
	expectQuery(t, s1, "SELECT id FROM t WHERE v = 100;", "1")
	expectQuery(t, s2, "SELECT id FROM t WHERE v = 100;")
	expectExec(t, s1, "ROLLBACK;", 0)
	expectQuery(t, s1, "SELECT COUNT(*) FROM t;", "0")
	expectExec(t, s1, "BEGIN;", 0)
	expectExec(t, s2, "BEGIN;", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (1, 100);", 1)
	expectExecErr(t, s2, "INSERT INTO t VALUES (2, 100);", ErrLockConflict)
	expectExec(t, s1, "COMMIT;", 0)
	expectExecErr(t, s2, "COMMIT;", ErrLockConflict)
	expectQuery(t, s1, "SELECT id, v FROM t ORDER BY id;", "1|100")
	expectExec(t, s1, "BEGIN;", 0)
	expectExec(t, s1, "SAVEPOINT sp;", 0)
	expectExec(t, s1, "INSERT INTO t VALUES (3, 300);", 1)
	expectExec(t, s2, "BEGIN;", 0)
	expectExecErr(t, s2, "INSERT INTO t VALUES (4, 300);", ErrLockConflict)
	expectExec(t, s1, "ROLLBACK TO sp;", 0)
	expectExec(t, s2, "ROLLBACK;", 0)
	expectExec(t, s2, "BEGIN;", 0)
	expectExec(t, s2, "INSERT INTO t VALUES (4, 300);", 1)
	expectExec(t, s2, "COMMIT;", 0)
	expectExec(t, s1, "COMMIT;", 0)
	expectQuery(t, s1, "SELECT id FROM t ORDER BY id;", "1", "4")
}

func TestSQLPersistenceAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	{
		db, err := kv.Open(dir, kv.TestOptions())
		if err != nil {
			t.Fatalf("kv.Open: %v", err)
		}
		s := New(db)
		expectExec(t, s, "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT);", 0)
		expectExec(t, s, "INSERT INTO a VALUES (1, 'x'), (2, 'y');", 2)
		s.Deinit()
		if err := db.Close(); err != nil {
			t.Fatalf("db.Close: %v", err)
		}
	}
	{
		db, err := kv.Open(dir, kv.TestOptions())
		if err != nil {
			t.Fatalf("kv.Open reopen: %v", err)
		}
		defer func() { _ = db.Close() }()
		s := New(db)
		defer s.Deinit()
		expectQuery(t, s, "SELECT id, v FROM a ORDER BY id;", "1|x", "2|y")
		expectQuery(t, s, "SELECT name, sql FROM sql_catalog;", "a|CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)")
	}
}

func TestVectorDDLValidation(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExecErr(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR);", ErrUnexpectedToken)
	expectExecErr(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(0));", ErrBadLiteral)
	expectExecErr(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(99999));", ErrBadLiteral)
	expectExecErr(t, s, "CREATE TABLE t (e VECTOR(2) PRIMARY KEY);", ErrVectorPrimaryKey)
	expectExecErr(t, s, "CREATE TABLE t (id INTEGER, e VECTOR(2), PRIMARY KEY (e));", ErrVectorPrimaryKey)
	expectExecErr(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(2) DEFAULT '[1,2]');", ErrVectorDefault)
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(2));", 0)
	expectExecErr(t, s, "CREATE INDEX i ON t (e);", ErrVectorPlainIndex)
	expectExecErr(t, s, "CREATE UNIQUE INDEX u ON t (e);", ErrVectorPlainIndex)
}

func TestVectorInsertValidation(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[1, 0]'), (2, NULL);", 2)
	expectExecErr(t, s, "INSERT INTO docs VALUES (3, '[1, 2, 3]');", ErrDimensionMismatch)
	expectExecErr(t, s, "INSERT INTO docs VALUES (3, 'nope');", ErrBadVector)
	expectExecErr(t, s, "INSERT INTO docs VALUES (3, '[nan, 0]');", ErrBadVector)
	expectExecErr(t, s, "INSERT INTO docs VALUES (3, 42);", ErrTypeMismatch)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY id;", "1", "2")
}

func TestVectorExactKNNViaOrderByDistance(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]'), (4, '[3, 4]');", 4)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "2")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "1", "2", "3", "4")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY L2_DISTANCE(emb, '[0,0]') LIMIT 1;", "1")
	expectQueryErr(t, s, "SELECT id FROM docs ORDER BY cosine_distance(emb, '[1, 0]');", ErrZeroNorm)
	expectExec(t, s, "CREATE TABLE ang (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO ang VALUES (1, '[0, 4]'), (2, '[3, 0]'), (3, '[3, 4]');", 3)
	expectQuery(t, s, "SELECT id FROM ang ORDER BY cosine_distance(emb, '[1, 0]');", "2", "3", "1")
	expectExec(t, s, "INSERT INTO docs VALUES (5, NULL);", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1;", "5")
	expectQueryErr(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[1,2,3]');", ErrDimensionMismatch)
	expectQueryErr(t, s, "SELECT l2_dist(emb, '[0,0]') FROM docs;", ErrUnknownFunction)
}

func TestVectorCatalogSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	{
		db, err := kv.Open(dir, kv.TestOptions())
		if err != nil {
			t.Fatalf("kv.Open: %v", err)
		}
		s := New(db)
		expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));", 0)
		expectExec(t, s, "INSERT INTO docs VALUES (1, '[1, 2, 3]');", 1)
		s.Deinit()
		if err := db.Close(); err != nil {
			t.Fatalf("db.Close: %v", err)
		}
	}
	{
		db, err := kv.Open(dir, kv.TestOptions())
		if err != nil {
			t.Fatalf("kv.Open reopen: %v", err)
		}
		defer func() { _ = db.Close() }()
		s := New(db)
		defer s.Deinit()
		expectExecErr(t, s, "INSERT INTO docs VALUES (2, '[1, 2]');", ErrDimensionMismatch)
		expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 2, 3]');", "1")
		expectExec(t, s, "INSERT INTO docs VALUES (2, '[4, 5, 6]');", 1)
		expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 2, 3]');", "1", "2")
	}
}

func TestVectorIndexDDLValidation(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "CREATE TABLE plain (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExecErr(t, s, "CREATE VECTOR INDEX i ON docs (emb) LISTS 0;", ErrBadLiteral)
	expectExecErr(t, s, "CREATE VECTOR INDEX i ON docs (emb) METRIC manhattan;", ErrBadLiteral)
	expectExecErr(t, s, "CREATE VECTOR INDEX i ON docs (emb) NPROBE 9 LISTS 4;", ErrBadLiteral)
	expectExecErr(t, s, "CREATE VECTOR INDEX i ON docs (emb) LISTS 4 LISTS 4;", ErrUnexpectedToken)
	expectExecErr(t, s, "CREATE VECTOR INDEX i ON docs (nope);", ErrNoSuchColumn)
	expectExecErr(t, s, "CREATE VECTOR INDEX i ON plain (v);", ErrTypeMismatch)
	expectExecErr(t, s, "CREATE VECTOR INDEX i ON nope (e);", ErrTableNotFound)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0)
	expectExecErr(t, s, "CREATE VECTOR INDEX iv ON docs (emb);", ErrIndexExists)
	expectExec(t, s, "CREATE VECTOR INDEX IF NOT EXISTS iv ON docs (emb);", 0)
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
		"Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)")
}

func TestVectorIVFRecallOnClusteredData(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	var stmt strings.Builder
	stmt.WriteString("INSERT INTO docs VALUES ")
	for i := 0; i < 20; i++ {
		if i > 0 {
			stmt.WriteString(", ")
		}
		if i < 10 {
			fmt.Fprintf(&stmt, "(%d, '[%d, 0]')", i, i)
		} else {
			fmt.Fprintf(&stmt, "(%d, '[100, %d]')", i, i)
		}
	}
	stmt.WriteByte(';')
	expectExec(t, s, stmt.String(), 20)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[4.4, 0]') LIMIT 3;", "4", "5", "3")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[100, 14.4]') LIMIT 2;", "14", "15")
}

func TestVectorIVFWithFullNProbeEqualsExactSearch(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));", 0)
	// Deterministic points with strictly increasing distances to [7,-3,11]:
	// squared distance is 11*i^2, so ordering is tie-free.
	var stmt strings.Builder
	stmt.WriteString("INSERT INTO docs VALUES ")
	for i := 0; i < 40; i++ {
		if i > 0 {
			stmt.WriteString(", ")
		}
		fmt.Fprintf(&stmt, "(%d, '[%d, %d, %d]')", i, 7+3*i, -3+i, 11-i)
	}
	stmt.WriteByte(';')
	expectExec(t, s, stmt.String(), 40)
	rsBase, err := s.Query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 7;")
	if err != nil {
		t.Fatalf("baseline query: %v", err)
	}
	base := grid(t, rsBase)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4;", 0)
	rsFast, err := s.Query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 7;")
	if err != nil {
		t.Fatalf("indexed query: %v", err)
	}
	fast := grid(t, rsFast)
	if len(base) != len(fast) {
		t.Fatalf("rows: base=%d fast=%d", len(base), len(fast))
	}
	for i := range base {
		if base[i] != fast[i] {
			t.Errorf("row %d: base=%q fast=%q", i, base[i], fast[i])
		}
	}
}

func TestVectorIndexMaintenanceOnWriteDeleteUpdate(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[50, 50]');", 2)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (3, '[0.1, 0]');", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "3")
	expectExec(t, s, "UPDATE docs SET emb = '[51, 51]' WHERE id = 3;", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[50, 50]') LIMIT 2;", "2", "3")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "2")
	expectExec(t, s, "DELETE FROM docs WHERE id = 1;", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "2", "3")
}

func TestVectorPlannerFallbacksStayCorrect(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');", 3)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC cosine;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') DESC;", "3", "2", "1")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "1", "2", "3")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "2")
	expectQuery(t, s, "SELECT id FROM docs WHERE id > 1 ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "2", "3")
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY cosine_distance(emb, '[1,0]') LIMIT 1;",
		"Vector IVF iv ON docs (emb, metric cosine, nprobe 2/2)")
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;", "Seq Scan on docs")
	expectQuery(t, s, "EXPLAIN SELECT DISTINCT id FROM docs ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;", "Seq Scan on docs")
	expectQuery(t, s, "EXPLAIN SELECT id, COUNT(*) FROM docs GROUP BY id ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;", "Seq Scan on docs")
	expectExec(t, s, "UPDATE docs SET emb = NULL WHERE id = 2;", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "2", "1", "3")
	expectExec(t, s, "UPDATE docs SET emb = '[1, 0]' WHERE id = 2;", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1;", "1")
}

func TestVectorIndexUnderTransactions(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[0, 0]');", 1)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0)
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (2, '[0.1, 0]');", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "2")
	expectExec(t, s, "ROLLBACK;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "1")
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (2, '[0.1, 0]');", 1)
	expectExec(t, s, "COMMIT;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "2")
	expectExec(t, s, "BEGIN;", 0)
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1 FOR UPDATE;", "Seq Scan on docs")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1 FOR UPDATE;", "1")
	expectExec(t, s, "COMMIT;", 0)
}

func TestVectorDropIndexAndDropTableCleanPostings(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[9, 9]');", 1)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0)
	expectExec(t, s, "DROP INDEX iv;", 0)
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1;", "Seq Scan on docs")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]');", "1")
	expectExec(t, s, "CREATE VECTOR INDEX iv2 ON docs (emb) LISTS 2;", 0)
	expectExec(t, s, "DROP TABLE docs;", 1)
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (2, '[0, 0]');", 1)
	expectExec(t, s, "CREATE VECTOR INDEX iv3 ON docs (emb) LISTS 2;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[9, 9]');", "2")
}

func TestTopKHeapMatchesFullSortOnTieFreeData(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));", 0)
	// Same tie-free line as the full-nprobe test: squared distance = 11*i^2.
	var stmt strings.Builder
	stmt.WriteString("INSERT INTO docs VALUES ")
	for i := 0; i < 40; i++ {
		if i > 0 {
			stmt.WriteString(", ")
		}
		fmt.Fprintf(&stmt, "(%d, '[%d, %d, %d]')", i, 7+3*i, -3+i, 11-i)
	}
	stmt.WriteByte(';')
	expectExec(t, s, stmt.String(), 40)
	heap, err := s.Query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 5;")
	if err != nil {
		t.Fatalf("heap query: %v", err)
	}
	full, err := s.Query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 40;")
	if err != nil {
		t.Fatalf("full query: %v", err)
	}
	if len(heap.Rows) != 5 {
		t.Fatalf("heap rows = %d, want 5", len(heap.Rows))
	}
	for k := 0; k < 5; k++ {
		if full.Rows[k][0].Integer != heap.Rows[k][0].Integer {
			t.Errorf("row %d: full=%d heap=%d", k, full.Rows[k][0].Integer, heap.Rows[k][0].Integer)
		}
	}
	off, err := s.Query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 3 OFFSET 2;")
	if err != nil {
		t.Fatalf("offset query: %v", err)
	}
	if len(off.Rows) != 3 {
		t.Fatalf("offset rows = %d, want 3", len(off.Rows))
	}
	for k := range off.Rows {
		if full.Rows[k+2][0].Integer != off.Rows[k][0].Integer {
			t.Errorf("offset row %d: full=%d off=%d", k, full.Rows[k+2][0].Integer, off.Rows[k][0].Integer)
		}
	}
}

func TestVectorReindexRebuildsOverDriftedData(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1;", 0)
	expectExec(t, s,
		"INSERT INTO docs VALUES (0, '[0, 0]'), (1, '[1, 0]'), (2, '[2, 0]'), (3, '[3, 0]'), (4, '[4, 0]'), (5, '[100, 0]'), (6, '[101, 0]'), (7, '[102, 0]'), (8, '[103, 0]'), (9, '[104, 0]');",
		10)
	pre, err := s.Query("SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;")
	if err != nil {
		t.Fatalf("pre query: %v", err)
	}
	if len(pre.Rows) != 3 {
		t.Fatalf("pre rows = %d, want 3", len(pre.Rows))
	}
	expectExec(t, s, "REINDEX INDEX iv;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;", "2", "3", "1")
	{
		img, err := db.Get(vec.CentroidsKey("docs", "iv"))
		if err != nil {
			t.Fatalf("centroids Get: %v", err)
		}
		cents, err := vec.DecodeCentroids(img, 2, 2, vec.QuantNone)
		if err != nil {
			t.Fatalf("DecodeCentroids: %v", err)
		}
		lo := cents[0][0]
		hi := cents[1][0]
		if lo > hi {
			lo, hi = hi, lo
		}
		if !(lo < 50 && hi > 50) {
			t.Errorf("trained centroids = [%v, %v], want clusters separated around 0 and 100", lo, hi)
		}
	}
	expectExecErr(t, s, "REINDEX INDEX nope;", ErrNoSuchIndex)
	expectExec(t, s, "CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "CREATE INDEX pi ON p (v);", 0)
	expectExecErr(t, s, "REINDEX INDEX pi;", ErrNotAVectorIndex)
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "REINDEX INDEX iv;", 0)
	expectExec(t, s, "ROLLBACK;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;", "2", "3", "1")
}

func TestVectorQuantizeSQ8EndToEnd(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]'), (4, '[30, 40]');", 4)
	expectExecErr(t, s, "CREATE VECTOR INDEX bad ON docs (emb) QUANTIZE pq;", ErrBadLiteral)
	expectExec(t, s, "CREATE VECTOR INDEX ivq ON docs (emb) LISTS 2 QUANTIZE sq8;", 0)
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
		"Vector IVF ivq ON docs (emb, metric l2, nprobe 2/2, quant sq8)")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "2")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[30, 40]') LIMIT 1;", "4")
}

func TestExplainAnalyzeReportsActuals(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');", 3)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0)
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
		"Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)")
	rs, err := s.Query("EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;")
	if err != nil {
		t.Fatalf("EXPLAIN ANALYZE: %v", err)
	}
	if len(rs.Rows) != 3 {
		t.Fatalf("EXPLAIN ANALYZE rows = %d, want 3", len(rs.Rows))
	}
	var plan, execLine, vecLine string
	for _, row := range rs.Rows {
		text := string(row[0].Text)
		if strings.HasPrefix(text, "Vector IVF") {
			plan = text
		}
		if strings.HasPrefix(text, "Execution: ") {
			execLine = text
		}
		if strings.HasPrefix(text, "Vector: ") {
			vecLine = text
		}
	}
	if plan == "" {
		t.Errorf("missing Vector IVF plan line")
	}
	const prefix = "Execution: 2 rows in "
	if !strings.HasPrefix(execLine, prefix) {
		t.Fatalf("exec line = %q, want prefix %q", execLine, prefix)
	}
	tail := execLine[len(prefix):]
	if !strings.HasSuffix(tail, "us") {
		t.Fatalf("exec tail = %q, want suffix us", tail)
	}
	if _, err := strconv.ParseInt(tail[:len(tail)-2], 10, 64); err != nil {
		t.Fatalf("exec microseconds %q: %v", tail, err)
	}
	if vecLine == "" {
		t.Errorf("missing Vector candidates line")
	}
	expectQueryErr(t, s, "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[1,2,3]');", ErrDimensionMismatch)
}

func TestSQLIndexesViewExposesVectorParams(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2), v INTEGER);", 0)
	expectExec(t, s, "CREATE UNIQUE INDEX ux ON docs (v);", 0)
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4 METRIC cosine NPROBE 2 QUANTIZE sq8;", 0)
	expectQuery(t, s, "SELECT name, tbl, is_unique, cols FROM sql_indexes ORDER BY name;",
		"iv|docs|0|emb", "ux|docs|1|v")
	expectQuery(t, s, "SELECT name, kind, vmetric, vlists, vnprobe, vquant FROM sql_indexes ORDER BY name;",
		"iv|ivf|cosine|4|2|sq8", "ux|btree|NULL|NULL|NULL|NULL")
}

func TestVectorIndexMatchesExactPathWithNullsPresent(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0)
	expectExec(t, s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, NULL), (3, '[3, 0]'), (4, NULL);", 4)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "2", "4", "1", "3")
	expectExec(t, s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "2", "4", "1", "3")
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 3;", "2", "4", "1")
	expectQuery(t, s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1;",
		"Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)")
	expectExec(t, s, "UPDATE docs SET emb = '[0.5, 0]' WHERE id = 2;", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "4", "1")
	expectExec(t, s, "UPDATE docs SET emb = NULL WHERE id = 1;", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", "1", "4")
	expectExec(t, s, "DELETE FROM docs WHERE id = 4;", 1)
	expectQuery(t, s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", "1", "2", "3")
}

func TestSQLPlannerTypeSafety(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, r REAL);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 10, 2.0), (2, 20, 3.5);", 2)
	expectExec(t, s, "CREATE INDEX ix_v ON t (v);", 0)
	expectExec(t, s, "CREATE INDEX ix_r ON t (r);", 0)
	expectQuery(t, s, "EXPLAIN SELECT * FROM t WHERE v = 10;", "Index Seek ix_v ON t (v)")
	expectQuery(t, s, "SELECT id FROM t WHERE v = 10;", "1")
	// int/real cross-type numeric equality keeps working through the seek.
	expectQuery(t, s, "SELECT id FROM t WHERE v = 10.0;", "1")
	expectQuery(t, s, "SELECT id FROM t WHERE r = 2;", "1")
	expectQuery(t, s, "SELECT id FROM t WHERE r = 3.5;", "2")
	// Type-mismatched constants must not silently hide strict type errors.
	expectQuery(t, s, "EXPLAIN SELECT * FROM t WHERE v = '10';", "Seq Scan on t")
	expectQueryErr(t, s, "SELECT id FROM t WHERE v = '10';", ErrTypeMismatch)
	expectQueryErr(t, s, "SELECT id FROM t WHERE r = 'x';", ErrTypeMismatch)
}

func TestSQLTransactionalCreateDrop(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 10);", 1)
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "DROP TABLE t;", 1)
	expectExec(t, s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);", 0)
	expectExec(t, s, "INSERT INTO t VALUES (1, 'x');", 1)
	expectExec(t, s, "COMMIT;", 0)
	expectQuery(t, s, "SELECT id, v FROM t;", "1|x")

	// A table created earlier in the same transaction is visible to a second
	// CREATE TABLE (and failure poisons the transaction until ROLLBACK).
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "CREATE TABLE d (id INTEGER PRIMARY KEY);", 0)
	expectExecErr(t, s, "CREATE TABLE d (id INTEGER PRIMARY KEY);", ErrTableExists)
	expectExecErr(t, s, "INSERT INTO d VALUES (1);", ErrTableExists)
	expectExec(t, s, "ROLLBACK;", 0)
	expectQueryErr(t, s, "SELECT * FROM d;", ErrTableNotFound)
}

func TestSQLGroupByWithoutAggregate(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE g (id INTEGER PRIMARY KEY, k TEXT, v INTEGER);", 0)
	expectExec(t, s, "INSERT INTO g VALUES (1, 'a', 1), (2, 'b', 2), (3, 'a', 3);", 3)
	expectQuery(t, s, "SELECT k FROM g GROUP BY k ORDER BY k;", "a", "b")
	expectQuery(t, s, "SELECT k FROM g GROUP BY k HAVING k = 'a';", "a")
	expectQueryErr(t, s, "SELECT v FROM g GROUP BY k;", ErrNotGrouped)
}

func TestSQLTransactionalUniqueReuseAfterDelete(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	expectExec(t, s, "CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER);", 0)
	expectExec(t, s, "CREATE UNIQUE INDEX ux ON u (v);", 0)
	expectExec(t, s, "INSERT INTO u VALUES (1, 10);", 1)
	expectExec(t, s, "BEGIN;", 0)
	expectExec(t, s, "DELETE FROM u WHERE id = 1;", 1)
	expectExec(t, s, "INSERT INTO u VALUES (2, 10);", 1)
	expectExec(t, s, "COMMIT;", 0)
	expectQuery(t, s, "SELECT id, v FROM u;", "2|10")
}

func TestSQLBadSQLSentinel(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	_, err := s.Exec("SELEC 1;")
	if !errors.Is(err, ErrBadSQL) || !errors.Is(err, ErrUnexpectedToken) {
		t.Fatalf("Exec bad SQL error = %v, want ErrBadSQL and ErrUnexpectedToken", err)
	}
	_, err = s.Query("SELECT 'unterminated")
	if !errors.Is(err, ErrBadSQL) || !errors.Is(err, ErrUnterminatedString) {
		t.Fatalf("Query bad SQL error = %v, want ErrBadSQL and ErrUnterminatedString", err)
	}
	_, err = s.ExecScript("SELECT 1; FROBNICATE")
	if !errors.Is(err, ErrBadSQL) || !errors.Is(err, ErrUnexpectedToken) {
		t.Fatalf("ExecScript bad SQL error = %v, want ErrBadSQL and ErrUnexpectedToken", err)
	}
	_, err = s.Exec("")
	if !errors.Is(err, ErrBadSQL) || !errors.Is(err, ErrEmptyStatement) {
		t.Fatalf("Exec empty error = %v, want ErrBadSQL and ErrEmptyStatement", err)
	}
}

func TestSQLHostileGarbageFragmentsNoPanic(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	if _, err := s.ExecScript("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');"); err != nil {
		t.Fatalf("setup: %v", err)
	}
	frags := []string{
		"SELECT ", " FROM t", " WHERE ", "INSERT INTO t VALUES (", "x'", "''", "(", ")", ",", "*", "=", "<>",
		"NULL", "99999999999999999999999999", "1.5", "JOIN", "GROUP BY", "HAVING", "ORDER BY", "LIMIT -1",
		"'unclosed", "\"quoted", "/*", "--", ";", ".", " OR 1=1", "' OR '1'='1",
	}
	rng := rand.New(rand.NewSource(0x5151))
	for i := 0; i < 200; i++ {
		var b strings.Builder
		n := 1 + rng.Intn(4)
		for k := 0; k < n; k++ {
			b.WriteString(frags[rng.Intn(len(frags))])
		}
		stmt := b.String()
		if rs, err := s.Query(stmt); err == nil {
			_ = grid(t, rs)
		} else {
			_, _ = s.Exec(stmt)
		}
	}
}

func TestVectorSQLHostileGarbageFragmentsNoPanic(t *testing.T) {
	db := openTestSQLDB(t)
	s := New(db)
	defer s.Deinit()
	if _, err := s.ExecScript(
		"CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));" +
			"INSERT INTO docs VALUES (1, '[1, 0]'), (2, '[0, 1]');" +
			"CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;"); err != nil {
		t.Fatalf("setup: %v", err)
	}
	frags := []string{
		"SELECT id FROM docs ORDER BY ", "l2_distance(", "cosine_distance(", "inner_product(", "emb, ", "'[1, 0]')",
		" LIMIT 1", " DESC", "VECTOR(2)", "VECTOR(", "VECTOR", "[", "]", "1.5", "-inf", "nan",
		"CREATE VECTOR INDEX iv2 ON docs (emb)", "LISTS ", "NPROBE ", "METRIC ", "cosine", "l2",
		"manhattan", "INSERT INTO docs VALUES (3, '", "')", "DROP INDEX iv", "REINDEX",
		"NULL", "99999999999999999999999999", "(", ")", ",", "'", ";", " OR 1=1",
	}
	rng := rand.New(rand.NewSource(0x5252))
	for i := 0; i < 200; i++ {
		var b strings.Builder
		n := 1 + rng.Intn(5)
		for k := 0; k < n; k++ {
			b.WriteString(frags[rng.Intn(len(frags))])
		}
		stmt := b.String()
		if rs, err := s.Query(stmt); err == nil {
			_ = grid(t, rs)
		} else {
			_, _ = s.Exec(stmt)
		}
	}
}
