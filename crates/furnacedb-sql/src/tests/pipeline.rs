use super::support::*;
use crate::exec::BatchConfig;
use crate::*;

fn run_with_batch_rows(
    seed: &str,
    setup: &[&str],
    queries: &[&str],
    batch_rows: usize,
) -> Vec<String> {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: batch_rows,
        max_bytes: 1 << 20,
    });
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);",
        0,
    );
    expect_exec(&mut s, "CREATE INDEX ix_a ON t (a);", 0);
    expect_exec(
        &mut s,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, tid INTEGER, label TEXT);",
        0,
    );
    s.set_batch_config(BatchConfig {
        max_rows: batch_rows,
        max_bytes: 1 << 20,
    });
    for stmt in setup {
        s.exec(stmt).unwrap_or_else(|e| panic!("setup {stmt}: {e}"));
    }
    let mut out = Vec::new();
    for q in queries {
        let rs = s
            .query(q)
            .unwrap_or_else(|e| panic!("query {q}: {e} (seed={seed}, batch={batch_rows})"));
        let mut lines = Vec::new();
        for row in rs.rows {
            let mut line = String::new();
            for (i, v) in row.iter().enumerate() {
                if i > 0 {
                    line.push('|');
                }
                match v {
                    Value::Text(b) => line.push_str(&String::from_utf8_lossy(b)),
                    Value::Blob(b) => {
                        line.push_str(&b.iter().map(|x| format!("{x:02X}")).collect::<String>())
                    }
                    other => line.push_str(&other.render().unwrap_or_default()),
                }
            }
            lines.push(line);
        }
        out.push(format!("{q} => {}", lines.join(";")));
    }
    out
}

#[test]
fn pipeline_batch_size_invariance_and_query_shapes() {
    // Seed with data and use INSERT statements with explicit row counts by
    // using setup statements that return 0 expectations is awkward; instead
    // build data via values below using expect_exec directly in helper? Keep
    // the helper's setup counts tolerant by using INSERT ... SELECT? Simpler:
    // populate with a dedicated function.
    let setup = vec![
        "INSERT INTO t VALUES (1, 10, 'alpha', 1.5), (2, 10, 'beta', 2.5), (3, 20, 'alpha', 3.5), (4, 20, 'gamma', 4.5), (5, NULL, 'beta', 5.5), (6, 30, 'delta', 6.5), (7, 30, 'alpha', 7.5), (8, 40, 'omega', 8.5);",
        "INSERT INTO u VALUES (1, 1, 'u1'), (2, 1, 'u2'), (3, 3, 'u3'), (4, 20, 'u4'), (5, 99, 'u5');",
    ];
    let queries = vec![
        "SELECT id, a, b, c FROM t ORDER BY id",
        "SELECT id, a FROM t WHERE a >= 20 ORDER BY a, id",
        "SELECT DISTINCT a FROM t ORDER BY a",
        "SELECT DISTINCT b, a FROM t ORDER BY b, a",
        "SELECT id, b AS label FROM t ORDER BY label, id LIMIT 5 OFFSET 2",
        "SELECT id, a * 2 AS twice FROM t ORDER BY twice, id",
        "SELECT t.id, t.b, u.label FROM t JOIN u ON t.id = u.tid ORDER BY t.id, u.label",
        "SELECT t.id, u.label FROM t JOIN u ON t.id = u.tid AND t.a > 5 ORDER BY t.id",
        "SELECT t.id AS ti, u.id AS ui FROM t, u WHERE t.id = u.tid ORDER BY ti, ui",
        "SELECT * FROM t ORDER BY b DESC, id ASC",
        "SELECT id FROM t WHERE (a >= 10 AND b = 'alpha') OR id = 6 ORDER BY id",
        "SELECT name FROM sql_catalog ORDER BY name",
        "SELECT name, kind FROM sql_indexes ORDER BY name",
    ];
    let baseline = run_with_batch_rows("baseline", &setup, &queries, 1024);
    for batch in [1usize, 2, 3, 7, 32] {
        let got = run_with_batch_rows("batch", &setup, &queries, batch);
        assert_eq!(got, baseline, "batch rows {batch} diverged");
    }
}

#[test]
fn pipeline_batch_size_invariance_data_setup() {
    let setup = [
        "INSERT INTO t VALUES (1, 10, 'alpha', 1.5), (2, 10, 'beta', 2.5), (3, 20, 'alpha', 3.5), (4, 20, 'gamma', 4.5), (5, NULL, 'beta', 5.5);",
        "INSERT INTO u VALUES (1, 1, 'u1'), (2, 1, 'u2'), (3, 3, 'u3');",
    ];
    let queries = [
        "SELECT id, a, b, c FROM t ORDER BY id",
        "SELECT t.id, u.label FROM t JOIN u ON t.id = u.tid ORDER BY t.id, u.label",
    ];
    let baseline = run_query_matrix(&setup, &queries, 1024);
    for batch in [1usize, 2, 5] {
        assert_eq!(run_query_matrix(&setup, &queries, batch), baseline);
    }
}

fn run_query_matrix(setup: &[&str], queries: &[&str], batch_rows: usize) -> Vec<String> {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: batch_rows,
        max_bytes: 1 << 20,
    });
    for stmt in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);",
        "CREATE TABLE u (id INTEGER PRIMARY KEY, tid INTEGER, label TEXT);",
    ] {
        expect_exec(&mut s, stmt, 0);
    }
    s.set_batch_config(BatchConfig {
        max_rows: batch_rows,
        max_bytes: 1 << 20,
    });
    for stmt in setup {
        s.exec(stmt).unwrap_or_else(|e| panic!("setup {stmt}: {e}"));
    }
    let mut out = Vec::new();
    for q in queries {
        let rs = s.query(q).unwrap_or_else(|e| panic!("query {q}: {e}"));
        let mut lines = Vec::new();
        for row in rs.rows {
            lines.push(
                row.iter()
                    .map(|v| v.render().unwrap_or_default())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
        out.push(format!("{q} => {}", lines.join(";")));
    }
    out
}

#[test]
fn pipeline_preserves_error_semantics_for_distinct_limit() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: 1,
        max_bytes: 1 << 20,
    });
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 1), (2, 2);", 2);
    // DISTINCT routes through the pipeline (stream path requires no DISTINCT);
    // even LIMIT 1 must still surface a projection error beyond the window
    // when expressions are not provably total.
    expect_query_err(
        &mut s,
        "SELECT DISTINCT id, 1/0 FROM t LIMIT 1;",
        Error::DivisionByZero,
    );
    expect_query_err(
        &mut s,
        "SELECT DISTINCT id FROM t WHERE 1/0 = 1 LIMIT 1;",
        Error::DivisionByZero,
    );
    expect_query(&mut s, "SELECT DISTINCT v FROM t LIMIT 1;", &["1"]);
    expect_query(&mut s, "SELECT DISTINCT v FROM t LIMIT 1 OFFSET 1;", &["2"]);
}

#[test]
fn pipeline_empty_from_and_star_join() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: 1,
        max_bytes: 1 << 20,
    });
    expect_query(&mut s, "SELECT 1, 2;", &["1|2"]);
    expect_query(&mut s, "SELECT 1 WHERE 1 = 0;", &[]);
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, w TEXT);",
        0,
    );
    expect_exec(&mut s, "INSERT INTO t VALUES (1, 10);", 1);
    expect_exec(&mut s, "INSERT INTO u VALUES (1, 'a');", 1);
    expect_query(
        &mut s,
        "SELECT * FROM t JOIN u ON t.id = u.id;",
        &["1|10|1|a"],
    );
    expect_query(&mut s, "SELECT u.* FROM t JOIN u ON t.id = u.id;", &["1|a"]);
    // Empty result with qualified star still expands from descriptors.
    let rs = s
        .query("SELECT u.* FROM t JOIN u ON t.id = u.id WHERE t.id = 999;")
        .expect("empty join star");
    assert_eq!(
        rs.cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec!["id", "w"]
    );
    assert!(rs.rows.is_empty());
}

#[test]
fn pipeline_aggregate_semantics_batch_invariant() {
    let setup = [
        "CREATE TABLE e (id INTEGER PRIMARY KEY, v INTEGER);",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);",
        "INSERT INTO t VALUES (1, 10, 'alpha', 1.5), (2, 10, 'beta', 2.5), (3, 20, 'alpha', 3.5), (4, 20, 'gamma', 4.5), (5, NULL, 'beta', 5.5), (6, 30, 'delta', 6.5), (7, 30, 'alpha', 7.5), (8, 40, 'omega', 8.5);",
        "INSERT INTO t (id, a, b, c) VALUES (9, 10, 'alpha', NULL);",
    ];
    let queries = [
        "SELECT COUNT(*), COUNT(a), COUNT(c), SUM(a), AVG(a), MIN(a), MAX(a) FROM t",
        "SELECT COUNT(*), SUM(a), AVG(a), MIN(a), MAX(a) FROM t WHERE id < 0",
        "SELECT a, COUNT(*), SUM(c), MIN(c), MAX(c) FROM t GROUP BY a ORDER BY a",
        "SELECT b AS label, COUNT(*) FROM t GROUP BY label ORDER BY label",
        "SELECT a, COUNT(*) FROM t GROUP BY a",
        "SELECT a, COUNT(*) AS n FROM t GROUP BY a HAVING COUNT(*) > 2 ORDER BY a",
        "SELECT a, COUNT(*) AS n FROM t GROUP BY a HAVING n > 2 ORDER BY a",
        "SELECT a, COUNT(*) AS n FROM t GROUP BY 1 ORDER BY 1 LIMIT 3 OFFSET 1",
        "SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY COUNT(*) DESC, a LIMIT 3",
    ];
    let run = |batch_rows: usize| -> Vec<String> {
        let t = open_test_sql_db();
        let mut s = SQL::new(t.db.clone());
        s.set_batch_config(BatchConfig {
            max_rows: batch_rows,
            max_bytes: 1 << 20,
        });
        for stmt in setup {
            // setup statements include CREATE with 0 affected; just exec.
            s.exec(stmt).unwrap_or_else(|e| panic!("setup {stmt}: {e}"));
        }
        let mut out = Vec::new();
        for q in &queries {
            let rs = s.query(q).unwrap_or_else(|e| panic!("query {q}: {e}"));
            out.push(format!(
                "{q} => {}",
                rs.rows
                    .iter()
                    .map(|r| r
                        .iter()
                        .map(|v| v.render().unwrap_or_default())
                        .collect::<Vec<_>>()
                        .join("|"))
                    .collect::<Vec<_>>()
                    .join(";")
            ));
        }
        out
    };
    let base = run(1024);
    for batch in [1usize, 2, 3, 7] {
        assert_eq!(run(batch), base, "aggregate batch {batch} diverged");
    }
}

#[test]
fn pipeline_aggregate_empty_and_grouped_empty() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: 1,
        max_bytes: 1 << 20,
    });
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER);",
        0,
    );
    expect_query(
        &mut s,
        "SELECT COUNT(*), COUNT(a), SUM(a), AVG(a), MIN(a), MAX(a) FROM t;",
        &["0|0|NULL|NULL|NULL|NULL"],
    );
    expect_query(&mut s, "SELECT a, COUNT(*) FROM t GROUP BY a;", &[]);
    expect_query(&mut s, "SELECT DISTINCT COUNT(*) FROM t;", &["0"]);
    expect_query(
        &mut s,
        "SELECT COUNT(*) AS n FROM t HAVING COUNT(*) = 0;",
        &["0"],
    );
    expect_query(
        &mut s,
        "SELECT COUNT(*) AS n FROM t HAVING COUNT(*) > 0;",
        &[],
    );
}

#[test]
fn pipeline_aggregate_errors_are_not_hidden_by_limit() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: 1,
        max_bytes: 1 << 20,
    });
    expect_exec(
        &mut s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO t VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'z');",
        3,
    );
    expect_query_err(
        &mut s,
        "SELECT a, SUM(b) FROM t GROUP BY a LIMIT 1;",
        Error::TypeMismatch,
    );
    expect_query_err(
        &mut s,
        "SELECT id, COUNT(*) FROM t LIMIT 1;",
        Error::NotGrouped,
    );
    expect_query_err(
        &mut s,
        "SELECT a, COUNT(*) FROM t GROUP BY 2;",
        Error::BadGroupBy,
    );
    expect_query_err(
        &mut s,
        "SELECT COUNT(*) FROM t GROUP BY COUNT(*);",
        Error::NestedAggregate,
    );
}
