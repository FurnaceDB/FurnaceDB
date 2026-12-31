use crate::{Error, SQL};

use super::support::{grid, open_test_sql_db};

fn lines(s: &mut SQL, q: &str) -> Vec<String> {
    s.query(q)
        .map(|rs| grid(&rs))
        .unwrap_or_else(|e| panic!("{q}: {e}"))
}

#[test]
fn explain_plan_tree_covers_access_joins_aggregates_and_limits() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER, s TEXT)")
        .unwrap();
    s.exec("CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, tag TEXT)")
        .unwrap();
    s.exec("INSERT INTO a VALUES (1, 1, 'x'), (2, 2, 'y'), (3, 3, 'z')")
        .unwrap();
    s.exec("INSERT INTO b VALUES (10, 1, 'b1'), (11, 2, 'b2')")
        .unwrap();

    // Full operator tree (filter/project/sort/limit around a scan).
    assert_eq!(
        lines(
            &mut s,
            "EXPLAIN SELECT id FROM a WHERE k > 1 ORDER BY id LIMIT 2 OFFSET 1"
        ),
        vec![
            "Limit [limit=2 offset=1]",
            "  Sort [keys=id]",
            "    Project [id]",
            "      Filter [k > 1]",
            "        Seq Scan on a",
        ]
    );

    // Aggregate plan tree.
    assert_eq!(
        lines(
            &mut s,
            "EXPLAIN SELECT k, COUNT(*) FROM a GROUP BY k ORDER BY k LIMIT 2"
        ),
        vec![
            "Limit [limit=2 offset=0]",
            "  Sort [keys=k]",
            "    Aggregate [groups=k]",
            "      Seq Scan on a",
        ]
    );

    // DISTINCT tree.
    assert_eq!(
        lines(&mut s, "EXPLAIN SELECT DISTINCT k FROM a"),
        vec!["Distinct", "  Project [k]", "    Seq Scan on a"]
    );

    // Hash equi-join and nested-loop fallback.
    assert_eq!(
        lines(
            &mut s,
            "EXPLAIN SELECT a.id, b.tag FROM a JOIN b ON a.k = b.k WHERE b.k > 0"
        ),
        vec![
            "Project [id, tag]",
            "  Filter [b.k > 0]",
            "    Hash Join b [keys=a.k = b.k]",
            "      Seq Scan on a",
            "      Seq Scan on b",
        ]
    );
    assert_eq!(
        lines(&mut s, "EXPLAIN SELECT a.id FROM a JOIN b ON a.k + 0 = b.k"),
        vec![
            "Project [id]",
            "  Nested Loop Join b",
            "    Seq Scan on a",
            "    Seq Scan on b",
        ]
    );
    assert_eq!(
        lines(&mut s, "EXPLAIN SELECT a.id FROM a, b"),
        vec![
            "Project [id]",
            "  Nested Loop Join (cross)",
            "    Seq Scan on a",
            "    Seq Scan on b",
        ]
    );

    // Access-path lines retain the compact form for simple scan plans, and
    // range scans show their predicate boundaries.
    assert_eq!(
        lines(&mut s, "EXPLAIN SELECT id FROM a"),
        vec!["Seq Scan on a"]
    );
    assert_eq!(
        lines(&mut s, "EXPLAIN SELECT id FROM a WHERE id >= 2 AND id < 3"),
        vec!["PkRangeScan ON a [id >= 2 AND id < 3]"]
    );
    s.exec("CREATE INDEX idx_k ON a (k)").unwrap();
    assert_eq!(
        lines(&mut s, "EXPLAIN SELECT id FROM a WHERE k = 1"),
        vec!["Index Seek idx_k ON a (k)"]
    );
    assert_eq!(
        lines(&mut s, "EXPLAIN SELECT id FROM a WHERE k >= 1 AND k < 3"),
        vec!["IndexRangeScan idx_k ON a [k >= 1 AND k < 3]"]
    );

    // Results remain unchanged by the plan rendering path.
    assert_eq!(
        grid(
            &s.query("SELECT a.id, b.tag FROM a JOIN b ON a.k = b.k ORDER BY a.id")
                .unwrap()
        ),
        vec!["1|b1", "2|b2"]
    );
}

#[test]
fn explain_does_not_execute_and_analyze_executes_once() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2))")
        .unwrap();
    s.exec("INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]')")
        .unwrap();
    s.exec("CREATE VECTOR INDEX iv ON docs (emb) LISTS 2")
        .unwrap();

    let q = "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2";
    let scans_before = t.db.get_metrics().vec_index_scans;
    let explain_lines = lines(&mut s, &format!("EXPLAIN {q}"));
    let scans_after_explain = t.db.get_metrics().vec_index_scans;
    assert_eq!(
        scans_before, scans_after_explain,
        "plain EXPLAIN must not execute the query"
    );
    assert_eq!(explain_lines.len(), 4);
    let explain_profile = s.last_profile().expect("fallback profile");
    assert!(explain_profile.operators.is_empty());

    let analyze_lines = lines(&mut s, &format!("EXPLAIN ANALYZE {q}"));
    let scans_after_analyze = t.db.get_metrics().vec_index_scans;
    assert_eq!(
        scans_after_explain + 1,
        scans_after_analyze,
        "EXPLAIN ANALYZE must execute the SELECT exactly once"
    );
    let plan_prefix: Vec<String> = analyze_lines
        .iter()
        .take_while(|l| !l.starts_with("Execution: "))
        .cloned()
        .collect();
    assert_eq!(plan_prefix, explain_lines);
    assert!(analyze_lines
        .iter()
        .any(|l| l.starts_with("Execution: 2 rows in ")));
    assert!(analyze_lines.iter().any(|l| l.starts_with("Vector: ")));
    assert!(analyze_lines
        .iter()
        .any(|l| l.starts_with("Scan: rows_read=")));
    let profile = s.last_profile().expect("analyze profile").clone();
    assert!(!profile.operators.is_empty());
    assert_eq!(profile.result_rows, 2);
}

#[test]
fn explain_analyze_profiles_match_lines_and_respect_errors_and_limits() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER)")
        .unwrap();
    s.exec("INSERT INTO t VALUES (1, 10), (2, 10), (3, 20)")
        .unwrap();
    let rs = s
        .query("EXPLAIN ANALYZE SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g LIMIT 2")
        .unwrap();
    let profile = s.last_profile().expect("profile").clone();
    let mut op_lines = Vec::new();
    for row in &rs.rows {
        let crate::Value::Text(b) = &row[0] else {
            panic!("unexpected explain cell");
        };
        let text = String::from_utf8_lossy(b).into_owned();
        if text.starts_with("Operator ") {
            op_lines.push(text);
        }
    }
    assert_eq!(op_lines.len(), profile.operators.len());
    for (line, op) in op_lines.iter().zip(profile.operators.iter().rev()) {
        assert!(
            line.starts_with(&format!("Operator {}: ", op.name)),
            "{line}"
        );
        assert!(
            line.contains(&format!("rows_out={}", op.rows_out)),
            "{line} vs {op:?}"
        );
        assert!(
            line.contains(&format!("batches={}", op.batches_out)),
            "{line} vs {op:?}"
        );
        assert!(
            line.contains(&format!("peak_memory_bytes={}", op.peak_memory_bytes)),
            "{line} vs {op:?}"
        );
    }

    // Errors propagate without partial plan output.
    assert!(matches!(
        s.query("EXPLAIN ANALYZE SELECT * FROM missing"),
        Err(Error::TableNotFound)
    ));
    assert!(s.last_profile().is_none());

    // EXPLAIN ANALYZE output rows are subject to max_result_rows.
    let prep = s.query("SELECT id FROM t").unwrap();
    assert_eq!(prep.rows.len(), 3);
    s.set_limits(crate::QueryLimits {
        max_result_rows: Some(1),
        ..Default::default()
    });
    assert!(matches!(
        s.query("EXPLAIN ANALYZE SELECT id FROM t ORDER BY id LIMIT 2"),
        Err(Error::ResourceExhausted {
            resource: crate::Resource::ResultRows,
            ..
        })
    ));
    s.set_limits(crate::QueryLimits::default());
    assert!(s.last_profile().is_none());

    // Cancellation/timeout guards still protect EXPLAIN ANALYZE.
    let token = crate::CancelToken::new();
    token.cancel();
    let prev_profile_t = t.db.get_metrics().keys_read;
    assert!(matches!(
        s.query_with_options(
            "EXPLAIN ANALYZE SELECT id FROM t",
            crate::QueryOptions {
                limits: crate::QueryLimits::default(),
                cancel: token,
            },
        ),
        Err(Error::QueryCancelled)
    ));
    assert!(t.db.get_metrics().keys_read >= prev_profile_t);
    assert!(s.last_profile().is_none());
}
