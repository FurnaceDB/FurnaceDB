use furnacedb_kv as kv;
use furnacedb_vec as vec;

use super::support::*;
use crate::*;

#[test]
fn sql_crud_basics() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO users VALUES (1, 'ann', 30), (2, 'bob', NULL), (3, 'cy', 25);",
        3,
    );
    expect_query(
        &mut s,
        "SELECT id, name, age FROM users ORDER BY id;",
        &["1|ann|30", "2|bob|NULL", "3|cy|25"],
    );
    expect_query(&mut s, "SELECT name FROM users WHERE age > 26;", &["ann"]);
    expect_exec(&mut s, "UPDATE users SET age = 31 WHERE name = 'ann';", 1);
    expect_query(&mut s, "SELECT age FROM users WHERE id = 1;", &["31"]);
    expect_exec(&mut s, "DELETE FROM users WHERE age IS NULL;", 1);
    expect_query(&mut s, "SELECT COUNT(*) FROM users;", &["2"]);
}

#[test]
fn sql_ddl_errors() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec_err(&mut s, "CREATE TABLE t (a INTEGER);", Error::NoPrimaryKey);
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT PRIMARY KEY);",
        Error::MultiPrimaryKey,
    );
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (a INTEGER PRIMARY KEY, a TEXT);",
        Error::DuplicateColumn,
    );
    expect_exec_err(
        &mut s,
        "CREATE TABLE sql_catalog (a INTEGER PRIMARY KEY);",
        Error::ReservedName,
    );
    expect_exec(&mut s, "CREATE TABLE t (a INTEGER PRIMARY KEY);", 0);
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (a INTEGER PRIMARY KEY);",
        Error::TableExists,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE IF NOT EXISTS t (a INTEGER PRIMARY KEY);",
        0,
    );
    expect_exec_err(&mut s, "DROP TABLE nope;", Error::TableNotFound);
    expect_exec(&mut s, "DROP TABLE IF EXISTS nope;", 0);
    expect_query_err(&mut s, "SELECT * FROM nope;", Error::TableNotFound);
}

#[test]
fn sql_insert_validation() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL DEFAULT 'anon', score REAL DEFAULT 1.5);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t (id) VALUES (1);", 1);
    expect_query(
        &mut s,
        "SELECT name, score FROM t WHERE id = 1;",
        &["anon|1.5"],
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO t (id, name) VALUES (2, NULL);",
        Error::NotNullViolation,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO t VALUES (3, 'x', 'not-a-real');",
        Error::TypeMismatch,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (3, 'x', 2);", 1);
    expect_query(&mut s, "SELECT score FROM t WHERE id = 3;", &["2"]);
    expect_exec_err(
        &mut s,
        "INSERT INTO t VALUES (3, 'y', 1.0);",
        Error::DuplicateKey,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO t VALUES (4, 'a', 1.0), (4, 'b', 2.0);",
        Error::DuplicateKey,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO t VALUES (5, 'a');",
        Error::ColumnCountMismatch,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO t (nope) VALUES (1);",
        Error::NoSuchColumn,
    );
    expect_query(&mut s, "SELECT COUNT(*) FROM t;", &["2"]);
}

#[test]
fn sql_three_valued_logic() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 1, 1), (2, 1, NULL), (3, NULL, 1), (4, NULL, NULL);",
        4,
    );
    expect_query(&mut s, "SELECT id FROM t WHERE a = b ORDER BY id;", &["1"]);
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE NOT (a = b) ORDER BY id;",
        &[],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a IS NULL ORDER BY id;",
        &["3", "4"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE b IS NOT NULL ORDER BY id;",
        &["1", "3"],
    );
    expect_query(&mut s, "SELECT id FROM t WHERE a = 1 AND b = 1;", &["1"]);
    expect_query(&mut s, "SELECT id FROM t WHERE a = 2 OR b = 2;", &[]);
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 1 OR b = 1 ORDER BY id;",
        &["1", "2", "3"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a IN (1) ORDER BY id;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a IN (2, NULL) ORDER BY id;",
        &[],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a NOT IN (2) ORDER BY id;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id BETWEEN 2 AND 3 ORDER BY id;",
        &["2", "3"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a BETWEEN 0 AND 5 ORDER BY id;",
        &["1", "2"],
    );
}

#[test]
fn sql_expressions_functions_like() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_query(
        &mut s,
        "SELECT 1 + 2 * 3, (1 + 2) * 3, 7 / 2, 7 % 3;",
        &["7|9|3|1"],
    );
    expect_query(
        &mut s,
        "SELECT 'a' || 'b' || 'c', LENGTH('hello'), UPPER('ab'), LOWER('AB');",
        &["abc|5|AB|ab"],
    );
    expect_query(
        &mut s,
        "SELECT ABS(-5), ABS(2.5), COALESCE(NULL, NULL, 'x'), COALESCE(NULL, 7);",
        &["5|2.5|x|7"],
    );
    expect_query(&mut s, "SELECT 1.5 + 1, 2 * 1.5;", &["2.5|3"]);
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');",
        3,
    );
    expect_query(
        &mut s,
        "SELECT name FROM t WHERE name LIKE 'a%';",
        &["alice"],
    );
    expect_query(
        &mut s,
        "SELECT name FROM t WHERE name LIKE '%o%' ORDER BY id;",
        &["bob", "carol"],
    );
    expect_query(
        &mut s,
        "SELECT name FROM t WHERE name LIKE 'b_b';",
        &["bob"],
    );
    expect_query(
        &mut s,
        "SELECT name FROM t WHERE name NOT LIKE '%a%';",
        &["bob"],
    );
    expect_query(&mut s, "SELECT DISTINCT 1, 1;", &["1|1"]);
    expect_query(&mut s, "SELECT DISTINCT 1 FROM t;", &["1"]);
    expect_query_err(&mut s, "SELECT 1 + 'a';", Error::TypeMismatch);
    expect_query_err(&mut s, "SELECT 1 = 'a';", Error::TypeMismatch);
    expect_query_err(&mut s, "SELECT 'a' AND 1;", Error::TypeMismatch);
    expect_query_err(&mut s, "SELECT 1 / 0;", Error::DivisionByZero);
    expect_query_err(&mut s, "SELECT 9223372036854775807 + 1;", Error::Overflow);
    expect_query_err(&mut s, "SELECT nosuchfn(1);", Error::UnknownFunction);
}

#[test]
fn sql_join_and_group_by() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, uid INTEGER, amt INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO users VALUES (1, 'ann'), (2, 'bob'), (3, 'cy');",
        3,
    );
    expect_exec(
        &mut s,
        "INSERT INTO orders VALUES (10, 1, 100), (11, 1, 50), (12, 2, 75);",
        3,
    );
    expect_query(
        &mut s,
        "SELECT u.name, o.amt FROM users AS u INNER JOIN orders AS o ON o.uid = u.id ORDER BY o.id;",
        &["ann|100", "ann|50", "bob|75"],
    );
    expect_query(
        &mut s,
        "SELECT name, COUNT(*), SUM(amt), MIN(amt), MAX(amt), AVG(amt) FROM users JOIN orders ON orders.uid = users.id GROUP BY name ORDER BY name;",
        &["ann|2|150|50|100|75", "bob|1|75|75|75|75"],
    );
    expect_query(
        &mut s,
        "SELECT name, COUNT(*) AS c FROM users JOIN orders ON orders.uid = users.id GROUP BY name HAVING c > 1;",
        &["ann|2"],
    );
    expect_query(
        &mut s,
        "SELECT COUNT(*), SUM(amt), AVG(amt) FROM orders;",
        &["3|225|75"],
    );
    expect_exec(&mut s, "DELETE FROM orders;", 3);
    expect_query(
        &mut s,
        "SELECT COUNT(*), SUM(amt), AVG(amt), MIN(amt) FROM orders;",
        &["0|NULL|NULL|NULL"],
    );
    expect_query(
        &mut s,
        "SELECT name, COUNT(*) FROM users GROUP BY name HAVING COUNT(*) > 5;",
        &[],
    );
    expect_query_err(
        &mut s,
        "SELECT amt, COUNT(*) FROM orders;",
        Error::NotGrouped,
    );
}

#[test]
fn sql_update_delete_pk_moves() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    expect_exec(&mut s, "UPDATE t SET v = v * 2 WHERE id = 1;", 1);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 1;", &["20"]);
    expect_exec_err(
        &mut s,
        "UPDATE t SET id = 2 WHERE id = 1;",
        Error::DuplicateKey,
    );
    expect_query(
        &mut s,
        "SELECT id, v FROM t ORDER BY id;",
        &["1|20", "2|20"],
    );
    expect_exec(&mut s, "UPDATE t SET id = 5 WHERE id = 1;", 1);
    expect_query(&mut s, "SELECT id FROM t ORDER BY id;", &["2", "5"]);
    expect_exec(&mut s, "UPDATE t SET v = NULL WHERE id = 2;", 1);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 2;", &["NULL"]);
    expect_exec(&mut s, "DELETE FROM t WHERE v > 100;", 0);
    expect_exec(&mut s, "DELETE FROM t;", 2);
    expect_query(&mut s, "SELECT COUNT(*) FROM t;", &["0"]);
}

#[test]
fn sql_insert_select_catalog_order_limit() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO a VALUES (3, 30), (1, 10), (2, 20);", 3);
    expect_exec(
        &mut s,
        "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO b SELECT id, v FROM a WHERE v >= 20;",
        2,
    );
    expect_query(&mut s, "SELECT id FROM b ORDER BY id;", &["2", "3"]);
    {
        let rs = s
            .query("SELECT id, v + 1 AS w, 1 FROM b ORDER BY id LIMIT 1;")
            .expect("Query cols");
        assert_eq!(rs.cols.len(), 3);
        assert_eq!(rs.cols[0].name, "id");
        assert_eq!(rs.cols[1].name, "w");
        assert_eq!(rs.cols[2].name, "?column?");
    }
    expect_query(
        &mut s,
        "SELECT id FROM a ORDER BY id DESC LIMIT 2;",
        &["3", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM a ORDER BY id LIMIT 1 OFFSET 1;",
        &["2"],
    );
    expect_query(&mut s, "SELECT id FROM a ORDER BY 1 LIMIT 2;", &["1", "2"]);
    expect_query(
        &mut s,
        "SELECT name FROM sql_catalog ORDER BY name;",
        &["a", "b"],
    );
    let n = s
        .exec_script(
            "CREATE TABLE c (id INTEGER PRIMARY KEY, v TEXT DEFAULT 'dflt'); INSERT INTO c (id) VALUES (1);",
        )
        .expect("ExecScript");
    assert_eq!(n, 1);
    expect_query(&mut s, "SELECT v FROM c;", &["dflt"]);
}

#[test]
fn sql_transaction_commit_and_rollback() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 10);", 1);
    expect_exec_err(&mut s, "COMMIT;", Error::NoTransaction);
    expect_exec_err(&mut s, "ROLLBACK;", Error::NoTransaction);
    expect_exec(&mut s, "BEGIN;", 0);
    assert!(s.in_transaction(), "expected active transaction");
    expect_exec_err(&mut s, "BEGIN;", Error::AlreadyInTransaction);
    expect_exec(&mut s, "INSERT INTO t VALUES (2, 20);", 1);
    expect_exec(&mut s, "UPDATE t SET v = 11 WHERE id = 1;", 1);
    expect_query(
        &mut s,
        "SELECT id, v FROM t ORDER BY id;",
        &["1|11", "2|20"],
    );
    expect_exec(&mut s, "ROLLBACK;", 0);
    assert!(!s.in_transaction(), "expected no active transaction");
    expect_query(&mut s, "SELECT id, v FROM t ORDER BY id;", &["1|10"]);
    expect_exec(&mut s, "BEGIN TRANSACTION;", 0);
    expect_exec(&mut s, "INSERT INTO t VALUES (3, 30);", 1);
    expect_exec(&mut s, "DELETE FROM t WHERE id = 1;", 1);
    expect_exec(&mut s, "COMMIT;", 0);
    expect_query(&mut s, "SELECT id, v FROM t ORDER BY id;", &["3|30"]);
}

#[test]
fn sql_transaction_isolation_between_handles() {
    let t = open_test_sql_db();
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(
        &mut s1,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s1, "INSERT INTO t VALUES (1, 10);", 1);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s1, "INSERT INTO t VALUES (2, 20);", 1);
    expect_query(&mut s2, "SELECT COUNT(*) FROM t;", &["1"]);
    expect_query(&mut s1, "SELECT COUNT(*) FROM t;", &["2"]);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_query(&mut s2, "SELECT COUNT(*) FROM t;", &["2"]);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s1, "INSERT INTO t VALUES (3, 30);", 1);
    expect_query(&mut s2, "SELECT COUNT(*) FROM t;", &["2"]);
    expect_exec(&mut s2, "ROLLBACK;", 0);
}

#[test]
fn sql_transaction_ddl_and_script() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 1);", 1);
    expect_query(&mut s, "SELECT name FROM sql_catalog;", &["t"]);
    expect_exec(&mut s, "ROLLBACK;", 0);
    expect_query(&mut s, "SELECT COUNT(*) FROM sql_catalog;", &["0"]);
    let n = s
        .exec_script(
            "BEGIN; CREATE TABLE u (id INTEGER PRIMARY KEY); INSERT INTO u VALUES (7); COMMIT;",
        )
        .expect("ExecScript");
    assert_eq!(n, 1);
    expect_query(&mut s, "SELECT id FROM u;", &["7"]);
}

#[test]
fn sql_transaction_write_conflict() {
    let t = open_test_sql_db();
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(
        &mut s1,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s1, "INSERT INTO t VALUES (1, 10);", 1);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s1, "UPDATE t SET v = 11 WHERE id = 1;", 1);
    expect_exec(&mut s2, "UPDATE t SET v = 12 WHERE id = 1;", 1);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_exec_err(&mut s2, "COMMIT;", Error::WriteConflict);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1;", &["11"]);
    assert_eq!(t.db.get_metrics().write_conflicts, 1, "WriteConflicts");
}

#[test]
fn sql_transaction_schema_lock_conflict_and_clean_retry() {
    let t = open_test_sql_db();
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(
        &mut s1,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s1, "INSERT INTO t VALUES (1, 10);", 1);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1;", &["10"]);
    expect_exec(&mut s1, "INSERT INTO t VALUES (2, 20);", 1);
    // Autocommit DROP takes an implicit transaction/table X lock and must
    // conflict with the writer's table IX instead of racing schema state.
    expect_exec_err(&mut s2, "DROP TABLE t;", Error::LockConflict);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(&mut s2, "DROP TABLE t;", Error::LockConflict);
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_query(&mut s2, "SELECT id FROM t ORDER BY id;", &["1", "2"]);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s2, "CREATE TABLE u (id INTEGER PRIMARY KEY);", 0);
    expect_exec(&mut s2, "INSERT INTO u VALUES (7);", 1);
    expect_exec(&mut s2, "COMMIT;", 0);
    expect_query(&mut s2, "SELECT id FROM u;", &["7"]);
}

#[test]
fn sql_select_for_update_locks_rows() {
    let t = open_test_sql_db();
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(
        &mut s1,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s1, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    expect_query_err(&mut s1, "SELECT v FROM t FOR UPDATE;", Error::NoTransaction);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", &["10"]);
    expect_query_err(
        &mut s2,
        "SELECT v FROM t WHERE id = 1 FOR UPDATE;",
        Error::LockConflict,
    );
    expect_exec_err(
        &mut s2,
        "UPDATE t SET v = 11 WHERE id = 1;",
        Error::LockConflict,
    );
    expect_query_err(
        &mut s2,
        "SELECT v FROM t WHERE id = 2 FOR UPDATE;",
        Error::LockConflict,
    );
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(&mut s2, "SELECT v FROM t WHERE id = 2 FOR UPDATE;", &["20"]);
    expect_exec(&mut s1, "UPDATE t SET v = 11 WHERE id = 1;", 1);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_query(&mut s2, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", &["11"]);
    expect_exec(&mut s2, "UPDATE t SET v = 12 WHERE id = 1;", 1);
    expect_exec(&mut s2, "COMMIT;", 0);
    expect_query(&mut s1, "SELECT v FROM t WHERE id = 1;", &["12"]);
}

#[test]
fn sql_for_update_restrictions() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "BEGIN;", 0);
    expect_query_err(
        &mut s,
        "SELECT * FROM a JOIN b ON a.id = b.id FOR UPDATE;",
        Error::ForUpdateUnsupported,
    );
    expect_query_err(
        &mut s,
        "SELECT COUNT(*) FROM a FOR UPDATE;",
        Error::ForUpdateUnsupported,
    );
    expect_query_err(
        &mut s,
        "SELECT DISTINCT id FROM a FOR UPDATE;",
        Error::ForUpdateUnsupported,
    );
    expect_exec(&mut s, "ROLLBACK;", 0);
}

#[test]
fn sql_savepoint_partial_rollback() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec_err(&mut s, "SAVEPOINT s1;", Error::NoTransaction);
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 10);", 1);
    expect_exec(&mut s, "SAVEPOINT s1;", 0);
    expect_exec(&mut s, "INSERT INTO t VALUES (2, 20);", 1);
    expect_exec(&mut s, "ROLLBACK TO s1;", 0);
    expect_query(&mut s, "SELECT id FROM t ORDER BY id;", &["1"]);
    expect_exec(&mut s, "RELEASE s1;", 0);
    expect_exec_err(&mut s, "ROLLBACK TO s1;", Error::NoSuchSavepoint);
    expect_exec(&mut s, "COMMIT;", 0);
    expect_query(&mut s, "SELECT id FROM t ORDER BY id;", &["1"]);
}

#[test]
fn sql_unique_index_enforcement() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT, age INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 'a@x', 1), (2, 'b@x', 2);",
        2,
    );
    expect_exec(&mut s, "CREATE UNIQUE INDEX ux_email ON t (email);", 0);
    expect_exec_err(
        &mut s,
        "INSERT INTO t VALUES (3, 'a@x', 3);",
        Error::DuplicateKey,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO t VALUES (4, 'c@x', 4), (5, 'c@x', 5);",
        Error::DuplicateKey,
    );
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (6, NULL, 6), (7, NULL, 7);",
        2,
    );
    expect_exec(&mut s, "CREATE INDEX ix_age ON t (age);", 0);
    expect_exec(&mut s, "INSERT INTO t VALUES (8, 'd@x', 2);", 1);
    expect_exec_err(
        &mut s,
        "UPDATE t SET email = 'a@x' WHERE id = 8;",
        Error::DuplicateKey,
    );
    expect_query(&mut s, "SELECT email FROM t WHERE id = 8;", &["d@x"]);
    expect_exec(&mut s, "UPDATE t SET email = 'e@x' WHERE id = 8;", 1);
    expect_exec(&mut s, "DELETE FROM t WHERE id = 1;", 1);
    expect_exec(&mut s, "INSERT INTO t VALUES (9, 'a@x', 9);", 1);
}

#[test]
fn sql_index_planner_and_explain() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 10, 100), (2, 10, 200), (3, 20, 100);",
        3,
    );
    expect_exec(&mut s, "CREATE INDEX ix_ab ON t (a, b);", 0);
    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE a = 10 AND b = 200;",
        &["Index Seek ix_ab ON t (a, b)"],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE a = 10;",
        &["Index Seek ix_ab ON t (a)"],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE b = 100;",
        &["Seq Scan on t"],
    );
    expect_query(&mut s, "EXPLAIN SELECT * FROM t;", &["Seq Scan on t"]);
    expect_query(&mut s, "SELECT id FROM t WHERE a = 10 AND b = 200;", &["2"]);
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 10 ORDER BY id;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE b = 100 ORDER BY id;",
        &["1", "3"],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE a = NULL;",
        &["Seq Scan on t"],
    );
    expect_query(&mut s, "SELECT id FROM t WHERE a = NULL;", &[]);
}

#[test]
fn sql_index_ddl_lifecycle() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 1), (2, 2);", 2);
    expect_exec(&mut s, "INSERT INTO t VALUES (3, 1);", 1);
    expect_exec_err(
        &mut s,
        "CREATE UNIQUE INDEX ux ON t (v);",
        Error::DuplicateKey,
    );
    expect_exec(&mut s, "DELETE FROM t WHERE id = 3;", 1);
    expect_exec(&mut s, "CREATE UNIQUE INDEX ux ON t (v);", 0);
    expect_exec(&mut s, "CREATE UNIQUE INDEX IF NOT EXISTS ux ON t (v);", 0);
    expect_exec_err(&mut s, "CREATE INDEX ux ON t (id);", Error::IndexExists);
    expect_exec_err(&mut s, "CREATE INDEX bad ON t (nope);", Error::NoSuchColumn);
    expect_query(
        &mut s,
        "SELECT name, tbl, is_unique, cols FROM sql_indexes;",
        &["ux|t|1|v"],
    );
    expect_exec(&mut s, "DROP INDEX ux;", 0);
    expect_exec(&mut s, "INSERT INTO t VALUES (4, 1);", 1);
    expect_exec(&mut s, "DROP INDEX IF EXISTS ux;", 0);
    expect_exec_err(&mut s, "DROP INDEX ux;", Error::NoSuchIndex);
    expect_query(&mut s, "SELECT COUNT(*) FROM sql_indexes;", &["0"]);
    expect_exec(&mut s, "DROP TABLE t;", 3);
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 1), (2, 1);", 2);
}

#[test]
fn sql_index_transactional_behavior() {
    let t = open_test_sql_db();
    let mut s1 = SQL::new(t.db.clone());
    let mut s2 = SQL::new(t.db.clone());
    expect_exec(
        &mut s1,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s1, "CREATE UNIQUE INDEX ux ON t (v);", 0);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s1, "INSERT INTO t VALUES (1, 100);", 1);
    expect_query(&mut s1, "SELECT id FROM t WHERE v = 100;", &["1"]);
    expect_query(&mut s2, "SELECT id FROM t WHERE v = 100;", &[]);
    expect_exec(&mut s1, "ROLLBACK;", 0);
    expect_query(&mut s1, "SELECT COUNT(*) FROM t;", &["0"]);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s1, "INSERT INTO t VALUES (1, 100);", 1);
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (2, 100);",
        Error::LockConflict,
    );
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_exec_err(&mut s2, "COMMIT;", Error::LockConflict);
    expect_query(&mut s1, "SELECT id, v FROM t ORDER BY id;", &["1|100"]);
    expect_exec(&mut s1, "BEGIN;", 0);
    expect_exec(&mut s1, "SAVEPOINT sp;", 0);
    expect_exec(&mut s1, "INSERT INTO t VALUES (3, 300);", 1);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec_err(
        &mut s2,
        "INSERT INTO t VALUES (4, 300);",
        Error::LockConflict,
    );
    expect_exec(&mut s1, "ROLLBACK TO sp;", 0);
    expect_exec(&mut s2, "ROLLBACK;", 0);
    expect_exec(&mut s2, "BEGIN;", 0);
    expect_exec(&mut s2, "INSERT INTO t VALUES (4, 300);", 1);
    expect_exec(&mut s2, "COMMIT;", 0);
    expect_exec(&mut s1, "COMMIT;", 0);
    expect_query(&mut s1, "SELECT id FROM t ORDER BY id;", &["1", "4"]);
}

#[test]
fn sql_persistence_across_reopen() {
    let dir = TempDir::new();
    {
        let db = kv::DB::open(dir.path(), kv::Options::for_tests()).expect("kv.Open");
        let mut s = SQL::new(db.clone());
        expect_exec(
            &mut s,
            "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT);",
            0,
        );
        expect_exec(&mut s, "INSERT INTO a VALUES (1, 'x'), (2, 'y');", 2);
        s.close();
        db.close().expect("db.Close");
    }
    {
        let db = kv::DB::open(dir.path(), kv::Options::for_tests()).expect("kv.Open reopen");
        let mut s = SQL::new(db.clone());
        expect_query(&mut s, "SELECT id, v FROM a ORDER BY id;", &["1|x", "2|y"]);
        expect_query(
            &mut s,
            "SELECT name, sql FROM sql_catalog;",
            &["a|CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)"],
        );
        s.close();
        let _ = db.close();
    }
}

#[test]
fn vector_ddl_validation() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR);",
        Error::UnexpectedToken,
    );
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(0));",
        Error::BadLiteral,
    );
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(99999));",
        Error::BadLiteral,
    );
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (e VECTOR(2) PRIMARY KEY);",
        Error::VectorPrimaryKey,
    );
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (id INTEGER, e VECTOR(2), PRIMARY KEY (e));",
        Error::VectorPrimaryKey,
    );
    expect_exec_err(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(2) DEFAULT '[1,2]');",
        Error::VectorDefault,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(2));",
        0,
    );
    expect_exec_err(&mut s, "CREATE INDEX i ON t (e);", Error::VectorPlainIndex);
    expect_exec_err(
        &mut s,
        "CREATE UNIQUE INDEX u ON t (e);",
        Error::VectorPlainIndex,
    );
}

#[test]
fn vector_insert_validation() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[1, 0]'), (2, NULL);",
        2,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO docs VALUES (3, '[1, 2, 3]');",
        Error::DimensionMismatch,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO docs VALUES (3, 'nope');",
        Error::BadVector,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO docs VALUES (3, '[nan, 0]');",
        Error::BadVector,
    );
    expect_exec_err(
        &mut s,
        "INSERT INTO docs VALUES (3, 42);",
        Error::TypeMismatch,
    );
    expect_query(&mut s, "SELECT id FROM docs ORDER BY id;", &["1", "2"]);
}

#[test]
fn vector_exact_knn_via_order_by_distance() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]'), (4, '[3, 4]');",
        4,
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["1", "2", "3", "4"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY L2_DISTANCE(emb, '[0,0]') LIMIT 1;",
        &["1"],
    );
    expect_query_err(
        &mut s,
        "SELECT id FROM docs ORDER BY cosine_distance(emb, '[1, 0]');",
        Error::ZeroNorm,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE ang (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO ang VALUES (1, '[0, 4]'), (2, '[3, 0]'), (3, '[3, 4]');",
        3,
    );
    expect_query(
        &mut s,
        "SELECT id FROM ang ORDER BY cosine_distance(emb, '[1, 0]');",
        &["2", "3", "1"],
    );
    expect_exec(&mut s, "INSERT INTO docs VALUES (5, NULL);", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1;",
        &["5"],
    );
    expect_query_err(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[1,2,3]');",
        Error::DimensionMismatch,
    );
    expect_query_err(
        &mut s,
        "SELECT l2_dist(emb, '[0,0]') FROM docs;",
        Error::UnknownFunction,
    );
}

#[test]
fn vector_catalog_survives_reopen() {
    let dir = TempDir::new();
    {
        let db = kv::DB::open(dir.path(), kv::Options::for_tests()).expect("kv.Open");
        let mut s = SQL::new(db.clone());
        expect_exec(
            &mut s,
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));",
            0,
        );
        expect_exec(&mut s, "INSERT INTO docs VALUES (1, '[1, 2, 3]');", 1);
        s.close();
        db.close().expect("db.Close");
    }
    {
        let db = kv::DB::open(dir.path(), kv::Options::for_tests()).expect("kv.Open reopen");
        let mut s = SQL::new(db.clone());
        expect_exec_err(
            &mut s,
            "INSERT INTO docs VALUES (2, '[1, 2]');",
            Error::DimensionMismatch,
        );
        expect_query(
            &mut s,
            "SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 2, 3]');",
            &["1"],
        );
        expect_exec(&mut s, "INSERT INTO docs VALUES (2, '[4, 5, 6]');", 1);
        expect_query(
            &mut s,
            "SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 2, 3]');",
            &["1", "2"],
        );
        s.close();
        let _ = db.close();
    }
}

#[test]
fn vector_index_ddl_validation() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE plain (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX i ON docs (emb) LISTS 0;",
        Error::BadLiteral,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX i ON docs (emb) METRIC manhattan;",
        Error::BadLiteral,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX i ON docs (emb) NPROBE 9 LISTS 4;",
        Error::BadLiteral,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX i ON docs (emb) LISTS 4 LISTS 4;",
        Error::UnexpectedToken,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX i ON docs (nope);",
        Error::NoSuchColumn,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX i ON plain (v);",
        Error::TypeMismatch,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX i ON nope (e);",
        Error::TableNotFound,
    );
    expect_exec(&mut s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX iv ON docs (emb);",
        Error::IndexExists,
    );
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX IF NOT EXISTS iv ON docs (emb);",
        0,
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
        &[
            "Limit [limit=2 offset=0]",
            "  Sort [keys=l2_distance(emb, '[0,0]')]",
            "    Project [id]",
            "      Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)",
        ],
    );
}

#[test]
fn vector_ivf_recall_on_clustered_data() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    let mut stmt = String::from("INSERT INTO docs VALUES ");
    for i in 0..20 {
        if i > 0 {
            stmt.push_str(", ");
        }
        if i < 10 {
            stmt.push_str(&format!("({i}, '[{i}, 0]')"));
        } else {
            stmt.push_str(&format!("({i}, '[100, {i}]')"));
        }
    }
    stmt.push(';');
    expect_exec(&mut s, &stmt, 20);
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1;",
        0,
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[4.4, 0]') LIMIT 3;",
        &["4", "5", "3"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[100, 14.4]') LIMIT 2;",
        &["14", "15"],
    );
}

#[test]
fn vector_ivf_with_full_nprobe_equals_exact_search() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));",
        0,
    );
    let mut stmt = String::from("INSERT INTO docs VALUES ");
    for i in 0..40 {
        if i > 0 {
            stmt.push_str(", ");
        }
        stmt.push_str(&format!("({i}, '[{}, {}, {}]')", 7 + 3 * i, -3 + i, 11 - i));
    }
    stmt.push(';');
    expect_exec(&mut s, &stmt, 40);
    let rs_base = s
        .query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 7;")
        .expect("baseline query");
    let base = grid(&rs_base);
    expect_exec(&mut s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4;", 0);
    let rs_fast = s
        .query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 7;")
        .expect("indexed query");
    let fast = grid(&rs_fast);
    assert_eq!(base.len(), fast.len());
    for (i, (b, f)) in base.iter().zip(fast.iter()).enumerate() {
        assert_eq!(b, f, "row {i}");
    }
}

#[test]
fn vector_index_maintenance_on_write_delete_update() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[50, 50]');",
        2,
    );
    expect_exec(&mut s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    expect_exec(&mut s, "INSERT INTO docs VALUES (3, '[0.1, 0]');", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "3"],
    );
    expect_exec(&mut s, "UPDATE docs SET emb = '[51, 51]' WHERE id = 3;", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[50, 50]') LIMIT 2;",
        &["2", "3"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "2"],
    );
    expect_exec(&mut s, "DELETE FROM docs WHERE id = 1;", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["2", "3"],
    );
}

#[test]
fn vector_planner_fallbacks_stay_correct() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');",
        3,
    );
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC cosine;",
        0,
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') DESC;",
        &["3", "2", "1"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["1", "2", "3"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs WHERE id > 1 ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["2", "3"],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY cosine_distance(emb, '[1,0]') LIMIT 1;",
        &[
            "Limit [limit=1 offset=0]",
            "  Sort [keys=cosine_distance(emb, '[1,0]')]",
            "    Project [id]",
            "      Vector IVF iv ON docs (emb, metric cosine, nprobe 2/2)",
        ],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;",
        &[
            "Limit [limit=1 offset=0]",
            "  Sort [keys=l2_distance(emb, '[1,0]')]",
            "    Project [id]",
            "      Seq Scan on docs",
        ],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT DISTINCT id FROM docs ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;",
        &[
            "Limit [limit=1 offset=0]",
            "  Sort [keys=l2_distance(emb, '[1,0]')]",
            "    Distinct",
            "      Project [id]",
            "        Seq Scan on docs",
        ],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT id, COUNT(*) FROM docs GROUP BY id ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;",
        &["Seq Scan on docs"],
    );
    expect_exec(&mut s, "UPDATE docs SET emb = NULL WHERE id = 2;", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["2", "1", "3"],
    );
    expect_exec(&mut s, "UPDATE docs SET emb = '[1, 0]' WHERE id = 2;", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1;",
        &["1"],
    );
}

#[test]
fn vector_index_under_transactions() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(&mut s, "INSERT INTO docs VALUES (1, '[0, 0]');", 1);
    expect_exec(&mut s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "INSERT INTO docs VALUES (2, '[0.1, 0]');", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "2"],
    );
    expect_exec(&mut s, "ROLLBACK;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["1"],
    );
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "INSERT INTO docs VALUES (2, '[0.1, 0]');", 1);
    expect_exec(&mut s, "COMMIT;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "2"],
    );
    expect_exec(&mut s, "BEGIN;", 0);
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1 FOR UPDATE;",
        &["Seq Scan on docs"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1 FOR UPDATE;",
        &["1"],
    );
    expect_exec(&mut s, "COMMIT;", 0);
}

#[test]
fn vector_drop_index_and_drop_table_clean_postings() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(&mut s, "INSERT INTO docs VALUES (1, '[9, 9]');", 1);
    expect_exec(&mut s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    expect_exec(&mut s, "DROP INDEX iv;", 0);
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1;",
        &[
            "Limit [limit=1 offset=0]",
            "  Sort [keys=l2_distance(emb, '[0,0]')]",
            "    Project [id]",
            "      Seq Scan on docs",
        ],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]');",
        &["1"],
    );
    expect_exec(&mut s, "CREATE VECTOR INDEX iv2 ON docs (emb) LISTS 2;", 0);
    expect_exec(&mut s, "DROP TABLE docs;", 1);
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(&mut s, "INSERT INTO docs VALUES (2, '[0, 0]');", 1);
    expect_exec(&mut s, "CREATE VECTOR INDEX iv3 ON docs (emb) LISTS 2;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[9, 9]');",
        &["2"],
    );
}

#[test]
fn top_k_heap_matches_full_sort_on_tie_free_data() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));",
        0,
    );
    let mut stmt = String::from("INSERT INTO docs VALUES ");
    for i in 0..40 {
        if i > 0 {
            stmt.push_str(", ");
        }
        stmt.push_str(&format!("({i}, '[{}, {}, {}]')", 7 + 3 * i, -3 + i, 11 - i));
    }
    stmt.push(';');
    expect_exec(&mut s, &stmt, 40);
    let heap = s
        .query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 5;")
        .expect("heap query");
    let full = s
        .query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 40;")
        .expect("full query");
    assert_eq!(heap.rows.len(), 5);
    for k in 0..5 {
        assert_eq!(
            full.rows[k][0], heap.rows[k][0],
            "row {k}: full={:?} heap={:?}",
            full.rows[k][0], heap.rows[k][0]
        );
    }
    let off = s
        .query("SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 3 OFFSET 2;")
        .expect("offset query");
    assert_eq!(off.rows.len(), 3);
    for k in 0..off.rows.len() {
        assert_eq!(full.rows[k + 2][0], off.rows[k][0], "offset row {k}");
    }
}

#[test]
fn vector_reindex_rebuilds_over_drifted_data() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1;",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (0, '[0, 0]'), (1, '[1, 0]'), (2, '[2, 0]'), (3, '[3, 0]'), (4, '[4, 0]'), (5, '[100, 0]'), (6, '[101, 0]'), (7, '[102, 0]'), (8, '[103, 0]'), (9, '[104, 0]');",
        10,
    );
    let pre = s
        .query("SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;")
        .expect("pre query");
    assert_eq!(pre.rows.len(), 3);
    expect_exec(&mut s, "REINDEX INDEX iv;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;",
        &["2", "3", "1"],
    );
    {
        let img =
            t.db.get(&vec::centroids_key("docs", "iv"))
                .expect("centroids Get");
        let cents = vec::decode_centroids(&img, 2, 2, vec::Quant::None).expect("DecodeCentroids");
        let mut lo = cents[0][0];
        let mut hi = cents[1][0];
        if lo > hi {
            std::mem::swap(&mut lo, &mut hi);
        }
        assert!(
            lo < 50.0 && hi > 50.0,
            "trained centroids = [{lo}, {hi}], want clusters separated around 0 and 100"
        );
    }
    expect_exec_err(&mut s, "REINDEX INDEX nope;", Error::NoSuchIndex);
    expect_exec(
        &mut s,
        "CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "CREATE INDEX pi ON p (v);", 0);
    expect_exec_err(&mut s, "REINDEX INDEX pi;", Error::NotAVectorIndex);
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "REINDEX INDEX iv;", 0);
    expect_exec(&mut s, "ROLLBACK;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;",
        &["2", "3", "1"],
    );
}

#[test]
fn vector_quantize_sq8_end_to_end() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]'), (4, '[30, 40]');",
        4,
    );
    expect_exec_err(
        &mut s,
        "CREATE VECTOR INDEX bad ON docs (emb) QUANTIZE pq;",
        Error::BadLiteral,
    );
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX ivq ON docs (emb) LISTS 2 QUANTIZE sq8;",
        0,
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
        &[
            "Limit [limit=2 offset=0]",
            "  Sort [keys=l2_distance(emb, '[0,0]')]",
            "    Project [id]",
            "      Vector IVF ivq ON docs (emb, metric l2, nprobe 2/2, quant sq8)",
        ],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[30, 40]') LIMIT 1;",
        &["4"],
    );
}

#[test]
fn explain_analyze_reports_actuals() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');",
        3,
    );
    expect_exec(&mut s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;",
        &[
            "Limit [limit=2 offset=0]",
            "  Sort [keys=l2_distance(emb, '[0,0]')]",
            "    Project [id]",
            "      Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)",
        ],
    );
    let rs = s
        .query("EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;")
        .expect("EXPLAIN ANALYZE");
    assert!(rs.rows.len() > 5);
    let mut plan = String::new();
    let mut exec_line = String::new();
    let mut vec_line = String::new();
    let mut scan_line = String::new();
    let mut operator_lines = Vec::new();
    for row in &rs.rows {
        let text = match &row[0] {
            Value::Text(b) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("unexpected explain cell {other:?}"),
        };
        if text.trim_start().starts_with("Vector IVF") {
            plan = text.trim_start().to_string();
        }
        if text.starts_with("Execution: ") {
            exec_line = text.clone();
        }
        if text.starts_with("Vector: ") {
            vec_line = text.clone();
        }
        if text.starts_with("Scan: ") {
            scan_line = text.clone();
        }
        if text.starts_with("Operator ") {
            operator_lines.push(text.clone());
        }
    }
    assert!(!plan.is_empty(), "missing Vector IVF plan line");
    assert!(
        operator_lines
            .iter()
            .any(|l| l.starts_with("Operator Limit:")),
        "missing Limit operator profile: {operator_lines:?}"
    );
    assert!(
        operator_lines
            .iter()
            .any(|l| l.starts_with("Operator Scan docs:")),
        "missing Scan operator profile: {operator_lines:?}"
    );
    assert!(
        scan_line.starts_with("Scan: rows_read="),
        "scan line = {scan_line:?}"
    );
    let profile = s.last_profile().expect("profile after analyze");
    assert_eq!(operator_lines.len(), profile.operators.len());
    assert!(scan_line.contains(&format!("blocks_checked={}", profile.blocks_checked)));
    let prefix = "Execution: 2 rows in ";
    assert!(
        exec_line.starts_with(prefix),
        "exec line = {exec_line:?}, want prefix {prefix:?}"
    );
    let tail = &exec_line.as_bytes()[prefix.len()..];
    let tail = String::from_utf8_lossy(tail).into_owned();
    assert!(tail.ends_with("us"), "exec tail = {tail:?}, want suffix us");
    assert!(
        tail[..tail.len() - 2].parse::<i64>().is_ok(),
        "exec microseconds {tail:?}"
    );
    assert!(!vec_line.is_empty(), "missing Vector candidates line");
    expect_query_err(
        &mut s,
        "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[1,2,3]');",
        Error::DimensionMismatch,
    );
}

#[test]
fn sql_indexes_view_exposes_vector_params() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2), v INTEGER);",
        0,
    );
    expect_exec(&mut s, "CREATE UNIQUE INDEX ux ON docs (v);", 0);
    expect_exec(
        &mut s,
        "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4 METRIC cosine nprobe 2 QUANTIZE sq8;",
        0,
    );
    expect_query(
        &mut s,
        "SELECT name, tbl, is_unique, cols FROM sql_indexes ORDER BY name;",
        &["iv|docs|0|emb", "ux|docs|1|v"],
    );
    expect_query(
        &mut s,
        "SELECT name, kind, vmetric, vlists, vnprobe, vquant FROM sql_indexes ORDER BY name;",
        &["iv|ivf|cosine|4|2|sq8", "ux|btree|NULL|NULL|NULL|NULL"],
    );
}

#[test]
fn vector_index_matches_exact_path_with_nulls_present() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO docs VALUES (1, '[0, 0]'), (2, NULL), (3, '[3, 0]'), (4, NULL);",
        4,
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["2", "4", "1", "3"],
    );
    expect_exec(&mut s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["2", "4", "1", "3"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 3;",
        &["2", "4", "1"],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1;",
        &[
            "Limit [limit=1 offset=0]",
            "  Sort [keys=l2_distance(emb, '[0,0]')]",
            "    Project [id]",
            "      Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)",
        ],
    );
    expect_exec(&mut s, "UPDATE docs SET emb = '[0.5, 0]' WHERE id = 2;", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["4", "1"],
    );
    expect_exec(&mut s, "UPDATE docs SET emb = NULL WHERE id = 1;", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;",
        &["1", "4"],
    );
    expect_exec(&mut s, "DELETE FROM docs WHERE id = 4;", 1);
    expect_query(
        &mut s,
        "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');",
        &["1", "2", "3"],
    );
}

#[test]
fn sql_planner_type_safety() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, r REAL);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 10, 2.0), (2, 20, 3.5);",
        2,
    );
    expect_exec(&mut s, "CREATE INDEX ix_v ON t (v);", 0);
    expect_exec(&mut s, "CREATE INDEX ix_r ON t (r);", 0);
    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE v = 10;",
        &["Index Seek ix_v ON t (v)"],
    );
    expect_query(&mut s, "SELECT id FROM t WHERE v = 10;", &["1"]);
    expect_query(&mut s, "SELECT id FROM t WHERE v = 10.0;", &["1"]);
    expect_query(&mut s, "SELECT id FROM t WHERE r = 2;", &["1"]);
    expect_query(&mut s, "SELECT id FROM t WHERE r = 3.5;", &["2"]);
    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE v = '10';",
        &["Seq Scan on t"],
    );
    expect_query_err(
        &mut s,
        "SELECT id FROM t WHERE v = '10';",
        Error::TypeMismatch,
    );
    expect_query_err(
        &mut s,
        "SELECT id FROM t WHERE r = 'x';",
        Error::TypeMismatch,
    );
}

#[test]
fn sql_transactional_create_drop() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 10);", 1);
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "DROP TABLE t;", 1);
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 'x');", 1);
    expect_exec(&mut s, "COMMIT;", 0);
    expect_query(&mut s, "SELECT id, v FROM t;", &["1|x"]);

    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "CREATE TABLE d (id INTEGER PRIMARY KEY);", 0);
    expect_exec_err(
        &mut s,
        "CREATE TABLE d (id INTEGER PRIMARY KEY);",
        Error::TableExists,
    );
    expect_exec_err(&mut s, "INSERT INTO d VALUES (1);", Error::TableExists);
    expect_exec(&mut s, "ROLLBACK;", 0);
    expect_query_err(&mut s, "SELECT * FROM d;", Error::TableNotFound);
}

#[test]
fn sql_group_by_without_aggregate() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE g (id INTEGER PRIMARY KEY, k TEXT, v INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO g VALUES (1, 'a', 1), (2, 'b', 2), (3, 'a', 3);",
        3,
    );
    expect_query(
        &mut s,
        "SELECT k FROM g GROUP BY k ORDER BY k;",
        &["a", "b"],
    );
    expect_query(&mut s, "SELECT k FROM g GROUP BY k HAVING k = 'a';", &["a"]);
    expect_query_err(&mut s, "SELECT v FROM g GROUP BY k;", Error::NotGrouped);
}

#[test]
fn sql_transactional_unique_reuse_after_delete() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "CREATE UNIQUE INDEX ux ON u (v);", 0);
    expect_exec(&mut s, "INSERT INTO u VALUES (1, 10);", 1);
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "DELETE FROM u WHERE id = 1;", 1);
    expect_exec(&mut s, "INSERT INTO u VALUES (2, 10);", 1);
    expect_exec(&mut s, "COMMIT;", 0);
    expect_query(&mut s, "SELECT id, v FROM u;", &["2|10"]);
}

#[test]
fn sql_bad_sql_sentinel() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    let err = s.exec("SELEC 1;").expect_err("bad sql");
    assert!(err.is_bad_sql(), "err {err:?}");
    assert_eq!(err, Error::UnexpectedToken);
    let err = s.query("SELECT 'unterminated").expect_err("bad sql");
    assert!(err.is_bad_sql(), "err {err:?}");
    assert_eq!(err, Error::UnterminatedString);
    let err = s.exec_script("SELECT 1; FROBNICATE").expect_err("bad sql");
    assert!(err.is_bad_sql(), "err {err:?}");
    assert_eq!(err, Error::UnexpectedToken);
    let err = s.exec("").expect_err("empty");
    assert!(err.is_bad_sql(), "err {err:?}");
    assert_eq!(err, Error::EmptyStatement);
}

#[test]
fn sql_hostile_garbage_fragments_no_panic() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec_script(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');",
    )
    .expect("setup");
    let frags = [
        "SELECT ",
        " FROM t",
        " WHERE ",
        "INSERT INTO t VALUES (",
        "x'",
        "''",
        "(",
        ")",
        ",",
        "*",
        "=",
        "<>",
        "NULL",
        "99999999999999999999999999",
        "1.5",
        "JOIN",
        "GROUP BY",
        "HAVING",
        "ORDER BY",
        "LIMIT -1",
        "'unclosed",
        "\"quoted",
        "/*",
        "--",
        ";",
        ".",
        " OR 1=1",
        "' OR '1'='1",
    ];
    let mut rng = Rng64::new(0x5151);
    for _ in 0..200 {
        let mut stmt = String::new();
        let n = 1 + rng.intn(4);
        for _ in 0..n {
            stmt.push_str(frags[rng.intn(frags.len())]);
        }
        match s.query(&stmt) {
            Ok(rs) => {
                let _ = grid(&rs);
            }
            Err(_) => {
                let _ = s.exec(&stmt);
            }
        }
    }
}

#[test]
fn vector_sql_hostile_garbage_fragments_no_panic() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec_script(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));\
         INSERT INTO docs VALUES (1, '[1, 0]'), (2, '[0, 1]');\
         CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;",
    )
    .expect("setup");
    let frags = [
        "SELECT id FROM docs ORDER BY ",
        "l2_distance(",
        "cosine_distance(",
        "inner_product(",
        "emb, ",
        "'[1, 0]')",
        " LIMIT 1",
        " DESC",
        "VECTOR(2)",
        "VECTOR(",
        "VECTOR",
        "[",
        "]",
        "1.5",
        "-inf",
        "nan",
        "CREATE VECTOR INDEX iv2 ON docs (emb)",
        "LISTS ",
        "NPROBE ",
        "METRIC ",
        "cosine",
        "l2",
        "manhattan",
        "INSERT INTO docs VALUES (3, '",
        "')",
        "DROP INDEX iv",
        "REINDEX",
        "NULL",
        "99999999999999999999999999",
        "(",
        ")",
        ",",
        "'",
        ";",
        " OR 1=1",
    ];
    let mut rng = Rng64::new(0x5252);
    for _ in 0..200 {
        let mut stmt = String::new();
        let n = 1 + rng.intn(5);
        for _ in 0..n {
            stmt.push_str(frags[rng.intn(frags.len())]);
        }
        match s.query(&stmt) {
            Ok(rs) => {
                let _ = grid(&rs);
            }
            Err(_) => {
                let _ = s.exec(&stmt);
            }
        }
    }
}
