//! `sql_metrics`: stable sorted `Metrics::snapshot_pairs()` export.

use crate::error::Result;
use crate::exec::SQL;
use crate::scope::Scope;

use super::{push_text, push_u64};

pub(super) fn metrics_rows(sql: &mut SQL, alias: &str) -> Result<Vec<Scope>> {
    let metrics = sql.db.get_metrics();
    let samples = metrics.snapshot_pairs();
    let mut out = Vec::with_capacity(samples.len());
    for s in samples {
        let mut b = Vec::with_capacity(3);
        push_text(&mut b, alias, "name", s.name);
        push_u64(&mut b, alias, "value", s.value);
        push_text(&mut b, alias, "kind", s.kind.as_str());
        out.push(Scope { bindings: b });
    }
    Ok(out)
}
