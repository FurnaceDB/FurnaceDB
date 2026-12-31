use super::support::*;
use crate::*;

fn seed_int_table(s: &mut SQL, n: i64) {
    expect_exec(s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    let mut vals = Vec::new();
    for i in 1..=n {
        vals.push(format!("({i}, {})", i * 10));
    }
    expect_exec(
        s,
        &format!("INSERT INTO t VALUES {};", vals.join(", ")),
        n as u64,
    );
}

#[test]
fn pk_point_plan_and_ordering() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    seed_int_table(&mut s, 10);

    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE id = 5;",
        &["PkPointScan ON t"],
    );
    expect_query(&mut s, "SELECT v FROM t WHERE id = 5;", &["50"]);
    expect_query(&mut s, "SELECT v FROM t WHERE 5 = id;", &["50"]);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 5.0;", &["50"]);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 3.5;", &[]);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 999;", &[]);
    // IN list is fetched in ascending key order, not literal order.
    expect_query(
        &mut s,
        "SELECT v FROM t WHERE id IN (3, 1, 2);",
        &["10", "20", "30"],
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE id IN (3, 1, 2);",
        &["PkPointScan ON t (3 keys)"],
    );
    expect_query(&mut s, "SELECT v FROM t WHERE id IN (2, 2, NULL);", &["20"]);
    // Conflicting equalities must not optimize to an empty result silently;
    // they simply fall back to the sequential scan and return no rows.
    expect_query(&mut s, "SELECT v FROM t WHERE id = 1 AND id = 2;", &[]);
}

#[test]
fn pk_range_plan_matches_legacy_results() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    seed_int_table(&mut s, 10);

    expect_query(
        &mut s,
        "EXPLAIN SELECT * FROM t WHERE id >= 3 AND id < 6;",
        &["PkRangeScan ON t [id >= 3 AND id < 6]"],
    );
    for (q, want) in [
        (
            "SELECT id FROM t WHERE id >= 3 AND id < 6;",
            vec!["3", "4", "5"],
        ),
        (
            "SELECT id FROM t WHERE id > 3 AND id <= 6;",
            vec!["4", "5", "6"],
        ),
        (
            "SELECT id FROM t WHERE 3 <= id AND id <= 5;",
            vec!["3", "4", "5"],
        ),
        (
            "SELECT id FROM t WHERE id BETWEEN 3 AND 5;",
            vec!["3", "4", "5"],
        ),
        ("SELECT id FROM t WHERE id >= 3 AND id <= 3;", vec!["3"]),
        ("SELECT id FROM t WHERE id >= 5 AND id < 3;", vec![]),
        ("SELECT id FROM t WHERE id > 10;", vec![]),
        ("SELECT id FROM t WHERE id <= 0;", vec![]),
    ] {
        expect_query(&mut s, q, &want);
    }

    // Real bounds on an INTEGER column use conservative integer thresholds.
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id >= 1.5 AND id < 4.5;",
        &["2", "3", "4"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id > 1.5 AND id <= 4.5;",
        &["2", "3", "4"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id >= 2.0 AND id <= 4.0;",
        &["2", "3", "4"],
    );
    expect_query(&mut s, "SELECT id FROM t WHERE id < 2.0;", &["1"]);
    expect_query(&mut s, "SELECT id FROM t WHERE id <= 2.0;", &["1", "2"]);
    expect_query(&mut s, "SELECT id FROM t WHERE id < 2.5;", &["1", "2"]);
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id > 2.5;",
        &["3", "4", "5", "6", "7", "8", "9", "10"],
    );
}

#[test]
fn pk_text_and_blob_equality_only() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(&mut s, "CREATE TABLE s (k TEXT PRIMARY KEY, v INTEGER);", 0);
    expect_exec(
        &mut s,
        "INSERT INTO s VALUES ('a', 1), ('bb', 2), ('ccc', 3);",
        3,
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT v FROM s WHERE k = 'bb';",
        &["PkPointScan ON s"],
    );
    expect_query(&mut s, "SELECT v FROM s WHERE k = 'bb';", &["2"]);
    // Key byte order for Text is (length, bytes), so 'a' < 'bb'.
    expect_query(
        &mut s,
        "SELECT v FROM s WHERE k IN ('bb', 'a');",
        &["1", "2"],
    );
    // A SQL lexicographic range must NOT use key byte-range pruning.
    expect_query(&mut s, "SELECT k FROM s WHERE k > 'a';", &["bb", "ccc"]);
    expect_query(&mut s, "SELECT k FROM s WHERE k >= 'b';", &["bb", "ccc"]);
}

#[test]
fn pk_real_plan() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(&mut s, "CREATE TABLE r (id REAL PRIMARY KEY, tag TEXT);", 0);
    expect_exec(
        &mut s,
        "INSERT INTO r VALUES (-2.5, 'neg'), (0.0, 'zero'), (1.5, 'mid'), (3.25, 'hi');",
        4,
    );
    expect_query(&mut s, "SELECT tag FROM r WHERE id = 0;", &["zero"]);
    expect_query(&mut s, "SELECT tag FROM r WHERE id = 1.5;", &["mid"]);
    expect_query(
        &mut s,
        "SELECT id FROM r WHERE id >= 0.0 AND id < 3.0;",
        &["0", "1.5"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM r WHERE id > -2.5;",
        &["0", "1.5", "3.25"],
    );
}

#[test]
fn pk_plan_preserves_error_semantics_and_txn_overlay() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    seed_int_table(&mut s, 3);

    // Potential residual errors keep the legacy path and still fire even when
    // the primary-key predicate matches nothing.
    expect_query_err(
        &mut s,
        "SELECT v FROM t WHERE id = 999 AND 1/0 = 1;",
        Error::DivisionByZero,
    );
    // Type mismatch in a residual is visible on a matching row and on full
    // scan fallback (expr_may_error rejects the plan).
    expect_query_err(
        &mut s,
        "SELECT v FROM t WHERE id = 1 AND v = 'x';",
        Error::TypeMismatch,
    );
    expect_query(&mut s, "SELECT v FROM t WHERE id = 999 AND v = 1;", &[]);

    // Overlay visibility through the new PK plan inside an explicit txn.
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "INSERT INTO t VALUES (4, 40);", 1);
    expect_exec(&mut s, "UPDATE t SET v = 25 WHERE id = 2;", 1);
    expect_exec(&mut s, "DELETE FROM t WHERE id = 3;", 1);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 4;", &["40"]);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 2;", &["25"]);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 3;", &[]);
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id >= 2 AND id <= 4;",
        &["2", "4"],
    );
    expect_query(&mut s, "SELECT id FROM t WHERE id IN (4, 1);", &["1", "4"]);
    expect_exec(&mut s, "ROLLBACK;", 0);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 2;", &["20"]);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 3;", &["30"]);
    expect_query(&mut s, "SELECT v FROM t WHERE id = 4;", &[]);
}

#[test]
fn secondary_index_range_plan_and_order() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);",
        0,
    );
    expect_exec(&mut s, "CREATE INDEX ix_ab ON t (a, b);", 0);
    expect_exec(&mut s, "CREATE INDEX ix_b ON t (b);", 0);
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 1, 5), (2, 1, 7), (3, 2, 5), (4, 1, NULL), (5, NULL, 9);",
        5,
    );
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM t WHERE a = 1 AND b >= 5;",
        &["IndexRangeScan ix_ab ON t [a = 1 AND b >= 5]"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 1 AND b >= 5;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 1 AND b > 5 AND b <= 7;",
        &["2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 1 AND b BETWEEN 5 AND 7;",
        &["1", "2"],
    );
    expect_query(&mut s, "SELECT id FROM t WHERE a = 1 AND b < 7;", &["1"]);
    // Leading range on a numeric indexed column (equality prefix length 0).
    expect_query(
        &mut s,
        "EXPLAIN SELECT id FROM t WHERE b >= 5 AND b < 8;",
        &["IndexRangeScan ix_b ON t [b >= 5 AND b < 8]"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE b >= 5 AND b < 8;",
        &["1", "3", "2"], // index ib order: b=5 ids 1,3 then b=7 id 2
    );
    // Potential residual errors keep the legacy path and remain visible.
    expect_query_err(
        &mut s,
        "SELECT id FROM t WHERE 1/0 = 1 AND a = 1;",
        Error::DivisionByZero,
    );
}

#[test]
fn streaming_limit_offset_matches_full_slice() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    seed_int_table(&mut s, 30);

    expect_query(
        &mut s,
        "SELECT id, v FROM t WHERE id >= 5 AND id < 25 ORDER BY id LIMIT 4 OFFSET 3;",
        &["8|80", "9|90", "10|100", "11|110"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id > 5 LIMIT 3;",
        &["6", "7", "8"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE id IN (20, 4, 9) ORDER BY id LIMIT 2;",
        &["4", "9"],
    );
    // Opaque expression projection / WHERE must fall back and still error even
    // when LIMIT would otherwise hide the bad row.
    expect_query_err(
        &mut s,
        "SELECT id, 1/0 FROM t LIMIT 1;",
        Error::DivisionByZero,
    );
    expect_query_err(
        &mut s,
        "SELECT id FROM t WHERE id > 0 AND 1/0 = 1 LIMIT 1;",
        Error::DivisionByZero,
    );
    // LIMIT 0 returns correct column metadata without reading rows.
    let rs = s
        .query("SELECT id, v FROM t WHERE id > 100 LIMIT 0;")
        .expect("limit zero");
    assert_eq!(rs.cols.len(), 2);
    assert_eq!(rs.cols[0].name, "id");
    assert_eq!(rs.cols[1].name, "v");
    assert!(rs.rows.is_empty());
}

#[test]
fn streaming_respects_text_pk_order_and_desc_fallback() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(&mut s, "CREATE TABLE s (k TEXT PRIMARY KEY, v INTEGER);", 0);
    expect_exec(
        &mut s,
        "INSERT INTO s VALUES ('z', 1), ('aa', 2), ('b', 3);",
        3,
    );
    // SQL lexicographic order is 'aa' < 'b' < 'z', unlike length-prefixed key
    // byte order ('z' < 'b' < 'aa'); streaming must not use PK order.
    expect_query(&mut s, "SELECT k FROM s ORDER BY k LIMIT 2;", &["aa", "b"]);
    seed_int_table(&mut s, 5);
    expect_query(
        &mut s,
        "SELECT id FROM t ORDER BY id DESC LIMIT 2;",
        &["5", "4"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t ORDER BY id DESC LIMIT 2 OFFSET 1;",
        &["4", "3"],
    );
}

#[test]
fn streaming_secondary_index_range_and_txn_overlay() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);",
        0,
    );
    expect_exec(&mut s, "CREATE INDEX ix ON t (a, b);", 0);
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 1, 2), (2, 1, 3), (3, 2, 1);",
        3,
    );
    expect_exec(&mut s, "BEGIN;", 0);
    expect_exec(&mut s, "INSERT INTO t VALUES (4, 1, 4);", 1);
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 1 AND b >= 2 ORDER BY id LIMIT 2;",
        &["1", "2"],
    );
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 1 AND b >= 2;",
        &["1", "2", "4"],
    );
    expect_exec(&mut s, "ROLLBACK;", 0);
    expect_query(
        &mut s,
        "SELECT id FROM t WHERE a = 1 AND b >= 2;",
        &["1", "2"],
    );
}
