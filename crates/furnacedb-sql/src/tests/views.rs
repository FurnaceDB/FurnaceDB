use std::fs;

use furnacedb_kv as kv;

use crate::value::Value;
use crate::{Error, SQL};

use super::support::{grid, open_test_sql_db, TempDir};

#[test]
fn parts_view_matches_db_parts_and_is_metadata_only() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    s.exec("INSERT INTO t VALUES (1, 'one'), (2, 'two')")
        .unwrap();
    t.db.flush().unwrap();

    let parts = t.db.parts().unwrap();
    assert!(!parts.is_empty());
    let reads_before = t.db.get_metrics().sst_reads;
    let rs = s
        .query(
            "SELECT file_num, level, size_bytes, num_entries, num_blocks, stats_bytes, \
             smallest_key, largest_key, smallest_seq, largest_seq FROM sql_parts ORDER BY file_num",
        )
        .unwrap();
    let reads_after = t.db.get_metrics().sst_reads;
    assert_eq!(
        reads_before, reads_after,
        "sql_parts must not read SST data"
    );
    assert_eq!(rs.rows.len(), parts.len());
    for (row, p) in rs.rows.iter().zip(parts.iter()) {
        assert_eq!(row[0], Value::Integer(p.file_num as i64));
        assert_eq!(row[1], Value::Integer(p.level as i64));
        assert_eq!(row[2], Value::Integer(p.size_bytes as i64));
        assert_eq!(
            row[3],
            p.num_entries
                .map(|v| Value::Integer(v as i64))
                .unwrap_or(Value::Null)
        );
        assert_eq!(
            row[4],
            p.num_blocks
                .map(|v| Value::Integer(v as i64))
                .unwrap_or(Value::Null)
        );
        assert_eq!(
            row[5],
            p.stats_bytes
                .map(|v| Value::Integer(v as i64))
                .unwrap_or(Value::Null)
        );
        assert_eq!(
            row[6],
            p.smallest_user
                .clone()
                .map(Value::Blob)
                .unwrap_or(Value::Null)
        );
        assert_eq!(
            row[7],
            p.largest_user
                .clone()
                .map(Value::Blob)
                .unwrap_or(Value::Null)
        );
        assert_eq!(
            row[8],
            p.smallest_seq
                .map(|v| Value::Integer(v as i64))
                .unwrap_or(Value::Null)
        );
        assert_eq!(
            row[9],
            p.largest_seq
                .map(|v| Value::Integer(v as i64))
                .unwrap_or(Value::Null)
        );
    }

    // Filtering/order/limit and aliases work like a normal table.
    let rs = s
        .query("SELECT file_num AS f FROM sql_parts ORDER BY f DESC LIMIT 1")
        .unwrap();
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(
        rs.rows[0][0],
        Value::Integer(parts.last().unwrap().file_num as i64)
    );
    assert!(!grid(&rs).is_empty());
}

#[test]
fn parts_view_survives_missing_data_file_and_missing_or_corrupt_sidecar() {
    let dir = TempDir::new();
    let mut opts = kv::Options::for_tests();
    opts.persist_sst_metadata = true;
    let db = kv::DB::open(dir.path(), opts).unwrap();
    let mut s = SQL::new(db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    s.exec("INSERT INTO t VALUES (1)").unwrap();
    db.flush().unwrap();
    let parts = db.parts().unwrap();
    assert_eq!(parts.len(), 1);
    let p = &parts[0];
    assert!(p.num_entries.is_some());
    assert!(p.stats_bytes.is_some());

    // Missing sidecar => metadata columns NULL, view still succeeds.
    let side = dir.path().join(format!("{}.sst.stats", p.file_num));
    fs::remove_file(&side).unwrap();
    let rs = s
        .query(
            "SELECT num_entries, num_blocks, stats_bytes, smallest_key, largest_key FROM sql_parts",
        )
        .unwrap();
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(rs.rows[0][0], Value::Null);
    assert_eq!(rs.rows[0][1], Value::Null);
    assert_eq!(rs.rows[0][2], Value::Null);
    assert!(matches!(rs.rows[0][3], Value::Blob(_)));
    assert!(matches!(rs.rows[0][4], Value::Blob(_)));

    // Corrupt sidecar => also NULL, never a guessed value or error.
    fs::write(&side, b"garbage sidecar bytes").unwrap();
    let rs = s
        .query("SELECT num_entries, num_blocks, stats_bytes FROM sql_parts")
        .unwrap();
    assert_eq!(rs.rows[0][0], Value::Null);
    assert_eq!(rs.rows[0][1], Value::Null);
    assert_eq!(rs.rows[0][2], Value::Null);

    // Removing the SST data file still leaves manifest metadata observable.
    let sst = dir.path().join(format!("{}.sst", p.file_num));
    fs::remove_file(&sst).unwrap();
    let rs = s
        .query("SELECT file_num, level, size_bytes FROM sql_parts")
        .unwrap();
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(rs.rows[0][0], Value::Integer(p.file_num as i64));
    assert_eq!(rs.rows[0][2], Value::Integer(p.size_bytes as i64));
    let _ = s;
    let _ = db.close();
}

#[test]
fn levels_and_metrics_views_expose_stable_live_data() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    for i in 0..20 {
        s.exec(&format!("INSERT INTO t VALUES ({i}, {i})")).unwrap();
    }
    t.db.flush().unwrap();

    let levels = t.db.level_infos();
    assert_eq!(levels.len(), kv::NUM_LEVELS);
    let rs = s
        .query("SELECT level, num_files, size_bytes FROM sql_levels ORDER BY level")
        .unwrap();
    assert_eq!(rs.rows.len(), 7);
    for (i, row) in rs.rows.iter().enumerate() {
        assert_eq!(row[0], Value::Integer(i as i64));
        assert_eq!(row[1], Value::Integer(levels[i].num_files as i64));
        assert_eq!(row[2], Value::Integer(levels[i].size_bytes as i64));
    }
    assert!(matches!(rs.rows[0][1], Value::Integer(n) if n >= 1));

    let m = t.db.get_metrics();
    let samples = m.snapshot_pairs();
    assert!(samples.windows(2).all(|w| w[0].name < w[1].name));
    assert!(samples
        .iter()
        .any(|s| s.name == "live_sst_files" && s.kind == kv::MetricKind::Gauge));
    assert!(samples
        .iter()
        .any(|s| s.name == "memtable_hits" && s.kind == kv::MetricKind::Counter));

    let rs = s
        .query("SELECT name, value, kind FROM sql_metrics ORDER BY name")
        .unwrap();
    assert_eq!(rs.rows.len(), samples.len());
    for (row, sample) in rs.rows.iter().zip(samples.iter()) {
        assert_eq!(row[0], Value::Text(sample.name.as_bytes().to_vec()));
        assert_eq!(
            row[2],
            Value::Text(sample.kind.as_str().as_bytes().to_vec())
        );
    }
    let rs = s
        .query("SELECT value FROM sql_metrics WHERE name = 'live_sst_files'")
        .unwrap();
    assert_eq!(rs.rows.len(), 1);
    assert_eq!(
        rs.rows[0][0],
        Value::Integer(t.db.parts().unwrap().len() as i64)
    );
    let rs = s
        .query("SELECT COUNT(*) FROM sql_metrics WHERE kind = 'gauge'")
        .unwrap();
    let gauges = samples
        .iter()
        .filter(|s| s.kind == kv::MetricKind::Gauge)
        .count() as i64;
    assert_eq!(rs.rows[0][0], Value::Integer(gauges));
}

#[test]
fn view_names_are_reserved_and_views_cannot_join() {
    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    for name in [
        "sql_catalog",
        "sql_indexes",
        "sql_parts",
        "sql_levels",
        "sql_metrics",
    ] {
        assert!(matches!(
            s.exec(&format!("CREATE TABLE {name} (id INTEGER PRIMARY KEY)")),
            Err(Error::ReservedName)
        ));
        assert!(s.query(&format!("SELECT * FROM {name}")).is_ok());
    }
    s.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
    assert!(matches!(
        s.query("SELECT * FROM t JOIN sql_parts ON t.id = sql_parts.level"),
        Err(Error::UnsupportedJoin)
    ));
    assert!(matches!(
        s.query("SELECT * FROM sql_metrics JOIN t ON 1 = t.id"),
        Err(Error::UnsupportedJoin)
    ));
    // View columns are known for star expansion even with joins rejected.
    let rs = s.query("SELECT * FROM sql_levels LIMIT 1").unwrap();
    assert_eq!(rs.cols.len(), 3);
    assert_eq!(rs.cols[0].name, "level");
}
