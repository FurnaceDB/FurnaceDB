//! Read-only system views registry.
//!
//! Views are plain virtual tables resolved by name before catalog lookup and
//! materialized through `project`/`finish` like any other table. They cannot
//! be joined or shadowed by `CREATE TABLE`. `sql_catalog`/`sql_indexes` read
//! the catalog keyspace through the session transaction; `sql_parts`,
//! `sql_levels` and `sql_metrics` expose live DB metadata at call time.

use crate::error::Result;
use crate::exec::SQL;
use crate::scope::{Binding, Scope};
use crate::value::Value;

mod catalog;
mod levels;
mod metrics;
mod parts;

pub(super) struct ViewDef {
    pub(super) name: &'static str,
    pub(super) cols: &'static [&'static str],
    pub(super) rows: fn(&mut SQL, &str) -> Result<Vec<Scope>>,
}

pub(super) const CATALOG_COLS: &[&str] = &["name", "sql"];
const INDEXES_COLS: &[&str] = &[
    "name",
    "tbl",
    "is_unique",
    "cols",
    "kind",
    "vmetric",
    "vlists",
    "vnprobe",
    "vquant",
];
const PARTS_COLS: &[&str] = &[
    "file_num",
    "level",
    "size_bytes",
    "num_entries",
    "num_blocks",
    "stats_bytes",
    "smallest_key",
    "largest_key",
    "smallest_seq",
    "largest_seq",
];
const LEVELS_COLS: &[&str] = &["level", "num_files", "size_bytes"];
const METRICS_COLS: &[&str] = &["name", "value", "kind"];

const VIEWS: &[ViewDef] = &[
    ViewDef {
        name: "sql_catalog",
        cols: CATALOG_COLS,
        rows: catalog::catalog_rows,
    },
    ViewDef {
        name: "sql_indexes",
        cols: INDEXES_COLS,
        rows: catalog::index_rows,
    },
    ViewDef {
        name: "sql_parts",
        cols: PARTS_COLS,
        rows: parts::parts_rows,
    },
    ViewDef {
        name: "sql_levels",
        cols: LEVELS_COLS,
        rows: levels::levels_rows,
    },
    ViewDef {
        name: "sql_metrics",
        cols: METRICS_COLS,
        rows: metrics::metrics_rows,
    },
];

/// Looks up a registered system view by exact name.
pub(super) fn find_view(name: &str) -> Option<&'static ViewDef> {
    VIEWS.iter().find(|v| v.name == name)
}

/// Whether `name` is a reserved system view name.
pub(super) fn is_view(name: &str) -> bool {
    find_view(name).is_some()
}

pub(super) fn push_text(bindings: &mut Vec<Binding>, table: &str, col: &str, text: &str) {
    bindings.push(Binding {
        table: table.to_string(),
        col: col.to_string(),
        val: Value::Text(text.as_bytes().to_vec()),
    });
}

pub(super) fn push_int(bindings: &mut Vec<Binding>, table: &str, col: &str, v: i64) {
    bindings.push(Binding {
        table: table.to_string(),
        col: col.to_string(),
        val: Value::Integer(v),
    });
}

pub(super) fn sat_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

pub(super) fn push_u64(bindings: &mut Vec<Binding>, table: &str, col: &str, v: u64) {
    push_int(bindings, table, col, sat_i64(v));
}

pub(super) fn push_opt_u64(bindings: &mut Vec<Binding>, table: &str, col: &str, v: Option<u64>) {
    match v {
        Some(v) => push_u64(bindings, table, col, v),
        None => push_null(bindings, table, col),
    }
}

pub(super) fn push_null(bindings: &mut Vec<Binding>, table: &str, col: &str) {
    bindings.push(Binding {
        table: table.to_string(),
        col: col.to_string(),
        val: Value::Null,
    });
}

pub(super) fn push_opt_blob(
    bindings: &mut Vec<Binding>,
    table: &str,
    col: &str,
    bytes: Option<&[u8]>,
) {
    match bytes {
        Some(b) => bindings.push(Binding {
            table: table.to_string(),
            col: col.to_string(),
            val: Value::Blob(b.to_vec()),
        }),
        None => push_null(bindings, table, col),
    }
}
