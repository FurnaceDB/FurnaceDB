use std::fs;

use furnacedb_kv as kv;

use crate::colstats::{skip_def_key, COLSTATS_PROPERTY};
use crate::parse::{parse, SkipIndexKind, Stmt};
use crate::value::catalog_key;
use crate::{Error, SQL};

use super::support::{grid, open_test_sql_db, TempDir};

#[test]
fn parse_create_and_drop_skip_index() {
    let p = parse("CREATE SKIP INDEX ix ON t (v) TYPE minmax").unwrap();
    match p.stmt {
        Stmt::CreateSkipIndex(ci) => {
            assert_eq!(ci.name, "ix");
            assert_eq!(ci.table, "t");
            assert_eq!(ci.column, "v");
            assert_eq!(ci.kind, SkipIndexKind::MinMax);
            assert!(!ci.if_not_exists);
        }
        other => panic!("unexpected {other:?}"),
    }

    let p = parse("CREATE SKIP INDEX IF NOT EXISTS b ON t (s) TYPE BLOOM_FILTER").unwrap();
    match p.stmt {
        Stmt::CreateSkipIndex(ci) => {
            assert_eq!(ci.kind, SkipIndexKind::BloomFilter);
            assert!(ci.if_not_exists);
        }
        other => panic!("unexpected {other:?}"),
    }

    let p = parse("DROP SKIP INDEX IF EXISTS ix ON t").unwrap();
    match p.stmt {
        Stmt::DropSkipIndex(di) => {
            assert_eq!(di.name, "ix");
            assert_eq!(di.table, "t");
            assert!(di.if_exists);
        }
        other => panic!("unexpected {other:?}"),
    }

    for bad in [
        "CREATE SKIP INDEX ix ON t (v)",
        "CREATE SKIP INDEX ix ON t (v) TYPE ngram",
        "CREATE SKIP INDEX ix ON t (v) TYPE",
        "CREATE SKIP INDEX ix ON t TYPE minmax",
        "DROP SKIP INDEX ix",
        "DROP SKIP INDEX ix ON",
    ] {
        assert!(parse(bad).is_err(), "expected parse error for {bad}");
    }
}

#[test]
fn skip_index_ddl_validation_and_lifecycle() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, r REAL, s TEXT, b BLOB)")
        .unwrap();
    let cat_before = t.db.get(&catalog_key("t")).unwrap();

    s.exec("CREATE SKIP INDEX n_ix ON t (n) TYPE minmax")
        .unwrap();
    s.exec("CREATE SKIP INDEX s_ix ON t (s) TYPE bloom_filter")
        .unwrap();
    // Schema catalog bytes must stay byte-identical (new definitions live in
    // the independent skip-index keyspace).
    assert_eq!(cat_before, t.db.get(&catalog_key("t")).unwrap());
    assert!(t.db.get(&skip_def_key("t", "n_ix")).is_ok());
    let cfg = s.skip_config_snapshot();
    assert_eq!(cfg.defs_for("t").len(), 2);

    // Duplicate / IF NOT EXISTS.
    assert!(matches!(
        s.exec("CREATE SKIP INDEX n_ix ON t (r) TYPE minmax"),
        Err(Error::IndexExists)
    ));
    assert_eq!(
        s.exec("CREATE SKIP INDEX IF NOT EXISTS n_ix ON t (r) TYPE minmax")
            .unwrap(),
        0
    );
    assert_eq!(s.skip_config_snapshot().defs_for("t").len(), 2);

    // Missing table/column and kind/type mismatches.
    assert!(matches!(
        s.exec("CREATE SKIP INDEX x ON missing (n) TYPE minmax"),
        Err(Error::TableNotFound)
    ));
    assert!(matches!(
        s.exec("CREATE SKIP INDEX x ON t (missing) TYPE minmax"),
        Err(Error::NoSuchColumn)
    ));
    assert!(matches!(
        s.exec("CREATE SKIP INDEX x ON t (s) TYPE minmax"),
        Err(Error::TypeMismatch)
    ));
    assert!(matches!(
        s.exec("CREATE SKIP INDEX x ON t (n) TYPE bloom_filter"),
        Err(Error::TypeMismatch)
    ));
    assert!(matches!(
        s.exec("CREATE SKIP INDEX \"bad/name\" ON t (n) TYPE minmax"),
        Err(Error::BadIndexName)
    ));

    // Drop semantics.
    assert!(matches!(
        s.exec("DROP SKIP INDEX nope ON t"),
        Err(Error::NoSuchIndex)
    ));
    assert_eq!(s.exec("DROP SKIP INDEX IF EXISTS nope ON t").unwrap(), 0);
    s.exec("DROP SKIP INDEX s_ix ON t").unwrap();
    assert_eq!(s.skip_config_snapshot().defs_for("t").len(), 1);
    assert!(matches!(
        t.db.get(&skip_def_key("t", "s_ix")),
        Err(kv::Error::NotFound)
    ));

    // Savepoint rollback restores a dropped definition and discards a created
    // one.
    s.exec("BEGIN").unwrap();
    s.exec("SAVEPOINT sp").unwrap();
    s.exec("DROP SKIP INDEX n_ix ON t").unwrap();
    s.exec("CREATE SKIP INDEX r_ix ON t (r) TYPE minmax")
        .unwrap();
    s.exec("ROLLBACK TO sp").unwrap();
    s.exec("COMMIT").unwrap();
    let cfg = s.skip_config_snapshot();
    assert!(cfg.defs_for("t").iter().any(|d| d.name == "n_ix"));
    assert!(!cfg.defs_for("t").iter().any(|d| d.name == "r_ix"));

    // Explicit transaction rollback discards a new definition.
    s.exec("BEGIN").unwrap();
    s.exec("CREATE SKIP INDEX b_ix ON t (b) TYPE bloom_filter")
        .unwrap();
    s.exec("ROLLBACK").unwrap();
    assert!(!s
        .skip_config_snapshot()
        .defs_for("t")
        .iter()
        .any(|d| d.name == "b_ix"));
    assert!(t.db.get(&skip_def_key("t", "b_ix")).is_err());

    // DROP TABLE cleans definitions and allows a same-named table to reuse
    // index names without stale duplicate errors.
    s.exec("DROP TABLE t").unwrap();
    assert!(t.db.get(&skip_def_key("t", "n_ix")).is_err());
    assert!(s.skip_config_snapshot().defs_for("t").is_empty());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    s.exec("CREATE SKIP INDEX n_ix ON t (n) TYPE minmax")
        .unwrap();
}

#[test]
fn skip_index_definitions_survive_reopen_and_feed_sidecar_stats() {
    let dir = TempDir::new();
    let mut opts = kv::Options::for_tests();
    opts.block_size = 32; // one row per data block keeps stats easy to assert
    opts.persist_sst_metadata = true;
    let db = kv::DB::open(dir.path(), opts.clone()).unwrap();
    let mut s = SQL::new(db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, s TEXT)")
        .unwrap();
    s.exec("CREATE SKIP INDEX n_ix ON t (n) TYPE minmax")
        .unwrap();
    s.exec("CREATE SKIP INDEX s_ix ON t (s) TYPE bloom_filter")
        .unwrap();
    // A second session opened after DDL loads committed definitions.
    let s2 = SQL::new(db.clone());
    assert_eq!(s2.skip_config_snapshot().defs_for("t").len(), 2);

    for i in 0..12 {
        s.exec(&format!(
            "INSERT INTO t VALUES ({i}, {}, 'value-{i}')",
            i * 7 - 10
        ))
        .unwrap();
    }
    // Updates and deletes keep multiple physical versions in the memtable.
    s.exec("UPDATE t SET n = n + 1000 WHERE id = 0").unwrap();
    s.exec("DELETE FROM t WHERE id = 1").unwrap();
    let rs = s.query("SELECT id, n, s FROM t ORDER BY id").unwrap();
    assert_eq!(rs.rows.len(), 11);
    assert_eq!(grid(&rs)[0], "0|990|value-0");

    db.flush().unwrap();
    let infos = db.sstables().unwrap();
    assert!(!infos.is_empty());
    let mut blocks_with_stats = 0usize;
    for info in &infos {
        let side = dir.path().join(format!("{}.sst.stats", info.file_num));
        let stats = kv::decode_sst_stats(&fs::read(&side).unwrap()).unwrap();
        assert_eq!(
            stats.summary.block_properties.len(),
            stats.summary.num_blocks as usize
        );
        for props in &stats.summary.block_properties {
            if let Some(p) = props.iter().find(|p| p.name == COLSTATS_PROPERTY) {
                assert!(!p.data.is_empty());
                blocks_with_stats += 1;
            }
        }
    }
    assert!(
        blocks_with_stats >= 10,
        "blocks_with_stats={blocks_with_stats}"
    );
    // Data reads remained correct after flush.
    let rs = s.query("SELECT id, n, s FROM t ORDER BY id").unwrap();
    assert_eq!(rs.rows.len(), 11);
    assert_eq!(grid(&rs)[0], "0|990|value-0");

    // Definitions survive close/reopen (WAL/manifest persisted keyspace).
    drop(s);
    drop(s2);
    db.close().unwrap();
    let db2 = kv::DB::open(dir.path(), opts).unwrap();
    let mut s3 = SQL::new(db2.clone());
    assert_eq!(s3.skip_config_snapshot().defs_for("t").len(), 2);
    let rs = s3.query("SELECT id, n, s FROM t ORDER BY id").unwrap();
    assert_eq!(rs.rows.len(), 11);
    assert_eq!(grid(&rs)[0], "0|990|value-0");
    db2.close().unwrap();
}
