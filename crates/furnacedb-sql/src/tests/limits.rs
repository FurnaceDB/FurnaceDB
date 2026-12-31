use std::time::Duration;

use super::support::*;
use crate::exec::BatchConfig;
use crate::*;

fn setup_rows(s: &mut SQL, n: i64) {
    expect_exec(
        s,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, g INTEGER);",
        0,
    );
    let mut vals = Vec::new();
    for i in 1..=n {
        vals.push(format!("({i}, {}, {})", i * 10, i % 5));
    }
    expect_exec(
        s,
        &format!("INSERT INTO t VALUES {};", vals.join(", ")),
        n as u64,
    );
}

#[test]
fn rows_and_result_limits_boundaries() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    setup_rows(&mut s, 20);
    let query = |s: &mut SQL, limits: QueryLimits| {
        s.query_with_options(
            "SELECT id FROM t WHERE v >= 0;",
            QueryOptions {
                limits,
                cancel: CancelToken::new(),
            },
        )
    };
    // max_rows_read counts scanned rows (filter applied afterwards).
    let err = query(
        &mut s,
        QueryLimits {
            max_rows_read: Some(19),
            ..Default::default()
        },
    );
    assert_eq!(
        err,
        Err(Error::ResourceExhausted {
            resource: Resource::RowsRead,
            limit: 19,
            observed: 20
        })
    );
    assert_eq!(
        query(
            &mut s,
            QueryLimits {
                max_rows_read: Some(20),
                ..Default::default()
            }
        )
        .expect("20 rows allowed")
        .rows
        .len(),
        20
    );
    let err = query(
        &mut s,
        QueryLimits {
            max_result_rows: Some(5),
            ..Default::default()
        },
    );
    assert_eq!(
        err,
        Err(Error::ResourceExhausted {
            resource: Resource::ResultRows,
            limit: 5,
            observed: 6
        })
    );
    // Query LIMIT below budget succeeds; query LIMIT above budget still errors.
    let ok = s
        .query_with_options(
            "SELECT id FROM t LIMIT 3;",
            QueryOptions {
                limits: QueryLimits {
                    max_result_rows: Some(5),
                    ..Default::default()
                },
                cancel: CancelToken::new(),
            },
        )
        .expect("3 rows within limit");
    assert_eq!(ok.rows.len(), 3);
    let err = s.query_with_options(
        "SELECT id FROM t LIMIT 10;",
        QueryOptions {
            limits: QueryLimits {
                max_result_rows: Some(5),
                ..Default::default()
            },
            cancel: CancelToken::new(),
        },
    );
    assert_eq!(
        err,
        Err(Error::ResourceExhausted {
            resource: Resource::ResultRows,
            limit: 5,
            observed: 6
        })
    );
    // Session default limits apply to `query()`.
    s.set_limits(QueryLimits {
        max_result_rows: Some(2),
        ..Default::default()
    });
    assert_eq!(
        s.query("SELECT id FROM t;"),
        Err(Error::ResourceExhausted {
            resource: Resource::ResultRows,
            limit: 2,
            observed: 3
        })
    );
    s.set_limits(QueryLimits::default());
    assert_eq!(s.query("SELECT id FROM t;").unwrap().rows.len(), 20);
}

#[test]
fn memory_limits_cover_blocking_operators_and_result_sink() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: 2,
        max_bytes: 1 << 20,
    });
    setup_rows(&mut s, 20);
    let mut limits = QueryLimits {
        max_memory_bytes: Some(10),
        ..Default::default()
    };
    for q in [
        "SELECT id FROM t ORDER BY v;",
        "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g;",
        "SELECT DISTINCT v FROM t;",
        "SELECT id FROM t;",
    ] {
        let res = s.query_with_options(
            q,
            QueryOptions {
                limits: limits.clone(),
                cancel: CancelToken::new(),
            },
        );
        assert!(
            matches!(
                res,
                Err(Error::ResourceExhausted {
                    resource: Resource::MemoryBytes,
                    ..
                })
            ),
            "{q}: {res:?}"
        );
    }
    // Join right-side materialization is also counted.
    expect_exec(
        &mut s,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, w INTEGER);",
        0,
    );
    expect_exec(
        &mut s,
        "INSERT INTO u VALUES (1, 1), (2, 2), (3, 3), (4, 4);",
        4,
    );
    let res = s.query_with_options(
        "SELECT t.id, u.id FROM t, u WHERE t.id = u.id;",
        QueryOptions {
            limits: limits.clone(),
            cancel: CancelToken::new(),
        },
    );
    assert!(matches!(
        res,
        Err(Error::ResourceExhausted {
            resource: Resource::MemoryBytes,
            ..
        })
    ));
    // Generous memory budget succeeds.
    limits.max_memory_bytes = Some(1 << 20);
    let ok = s
        .query_with_options(
            "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g;",
            QueryOptions {
                limits,
                cancel: CancelToken::new(),
            },
        )
        .expect("generous memory");
    assert_eq!(ok.rows.len(), 5);
}

#[test]
fn timeout_and_cancel_checks() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    setup_rows(&mut s, 10);

    let timeout = QueryLimits {
        max_execution_time: Some(Duration::ZERO),
        ..Default::default()
    };
    assert_eq!(
        s.query_with_options(
            "SELECT id FROM t;",
            QueryOptions {
                limits: timeout.clone(),
                cancel: CancelToken::new()
            },
        ),
        Err(Error::QueryTimeout { limit_ms: 0 })
    );
    let token = CancelToken::new();
    token.cancel();
    assert!(token.is_cancelled());
    // Cancel is checked before timeout.
    assert_eq!(
        s.query_with_options(
            "SELECT id FROM t;",
            QueryOptions {
                limits: timeout,
                cancel: token.clone()
            },
        ),
        Err(Error::QueryCancelled)
    );
    // Guard state is restored and the session remains usable.
    s.set_limits(QueryLimits {
        max_result_rows: Some(2),
        ..Default::default()
    });
    let _ = s.query("SELECT id FROM t;").unwrap_err();
    s.set_limits(QueryLimits::default());
    assert_eq!(s.query("SELECT id FROM t;").unwrap().rows.len(), 10);
}

#[test]
fn profile_records_operators_and_clears_on_error() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.set_batch_config(BatchConfig {
        max_rows: 2,
        max_bytes: 1 << 20,
    });
    setup_rows(&mut s, 12);
    let rs = s
        .query("SELECT g, COUNT(*) AS n FROM t GROUP BY g ORDER BY g;")
        .expect("aggregate query");
    assert_eq!(rs.rows.len(), 5);
    let profile = s.last_profile().expect("profile populated").clone();
    assert_eq!(profile.rows_read, 12);
    assert_eq!(profile.result_rows, 5);
    assert!(
        profile.peak_memory_bytes > 0,
        "expected nonzero memory peak"
    );
    assert!(
        profile
            .operators
            .iter()
            .any(|op| op.kind == OperatorKind::Scan && op.rows_out == 12),
        "{:?}",
        profile.operators
    );
    assert!(profile
        .operators
        .iter()
        .any(|op| op.kind == OperatorKind::Aggregate && op.rows_out == 5));
    assert!(profile
        .operators
        .iter()
        .any(|op| op.kind == OperatorKind::Sort && op.batches_out >= 1));
    assert_eq!(
        profile
            .operators
            .iter()
            .map(|o| o.node_id)
            .collect::<Vec<_>>(),
        (0..profile.operators.len()).collect::<Vec<_>>()
    );

    // Failed query clears the previous profile.
    assert_eq!(
        s.query("SELECT id, COUNT(*) FROM t;"),
        Err(Error::NotGrouped)
    );
    assert!(s.last_profile().is_none());

    // EXPLAIN ANALYZE runs under the same limits.
    assert!(matches!(
        s.query_with_options(
            "EXPLAIN ANALYZE SELECT id FROM t ORDER BY id;",
            QueryOptions {
                limits: QueryLimits {
                    max_rows_read: Some(1),
                    ..Default::default()
                },
                cancel: CancelToken::new(),
            },
        ),
        Err(Error::ResourceExhausted {
            resource: Resource::RowsRead,
            ..
        })
    ));
    assert!(s.last_profile().is_none());
}
