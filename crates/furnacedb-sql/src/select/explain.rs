//! EXPLAIN and EXPLAIN ANALYZE rendering.

use std::time::Instant;

use crate::error::{Error, Result};
use crate::exec::SQL;
use crate::parse::Explain;
use crate::value::{Column, OutType, ResultSet, Value};
use crate::vec_glue::{self, Quant};

impl SQL {
    pub(crate) fn exec_explain(&mut self, ex: &Explain) -> Result<ResultSet> {
        let sel = &ex.sel;
        let mut lines: Vec<String> = Vec::new();
        let mut actual_rows: usize = 0;
        let mut actual_us: i64 = 0;
        let mut vec_scans0: u64 = 0;
        let mut vec_cand0: u64 = 0;
        if ex.analyze {
            let m0 = self.db.get_metrics();
            vec_scans0 = m0.vec_index_scans;
            vec_cand0 = m0.vec_candidates;
            let start = Instant::now();
            let rs = self.exec_select(sel)?;
            let elapsed = start.elapsed();
            actual_rows = rs.rows.len();
            actual_us = elapsed.as_micros() as i64;
        }
        if sel.from.is_empty() {
            lines.push("Result".to_string());
        }
        for tr in &sel.from {
            let alias = tr.alias.clone().unwrap_or_else(|| tr.table.clone());
            let seek_ok = sel.from.len() == 1
                && tr.joins.is_empty()
                && tr.table != "sql_catalog"
                && tr.table != "sql_indexes";
            if seek_ok {
                let schema = self.load_schema(&tr.table)?;
                let access = self.plan_single_table_access(
                    &schema,
                    &alias,
                    sel.where_clause.as_ref(),
                    Some(sel),
                )?;
                if let Some(plan) = &access.scan {
                    match &plan.access {
                        crate::select::ScanAccess::PkPoints(keys) => {
                            if keys.len() == 1 {
                                lines.push(format!("PkPointScan ON {alias}"));
                            } else {
                                lines.push(format!("PkPointScan ON {alias} ({} keys)", keys.len()));
                            }
                        }
                        crate::select::ScanAccess::PkRanges(_) => {
                            lines.push(format!("PkRangeScan ON {alias}"));
                        }
                        crate::select::ScanAccess::IndexRanges { def_index, .. } => {
                            let def = schema.indexes.get(*def_index).ok_or(Error::InternalError)?;
                            lines.push(format!("IndexRangeScan {} ON {alias}", def.name));
                        }
                    }
                } else if let Some(use_idx) = &access.index {
                    let def = schema
                        .indexes
                        .get(use_idx.def_index)
                        .ok_or(Error::InternalError)?;
                    let cols = def
                        .cols
                        .iter()
                        .take(use_idx.nprefix)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", ");
                    lines.push(format!("Index Seek {} ON {} ({})", def.name, alias, cols));
                } else if let Some(vu) = &access.vector {
                    let def = schema
                        .indexes
                        .get(vu.def_index)
                        .ok_or(Error::InternalError)?;
                    let vd = def.vector.as_ref().ok_or(Error::InternalError)?;
                    let col0 = def.cols.first().cloned().unwrap_or_default();
                    let mut line = format!(
                        "Vector IVF {} ON {} ({}, metric {}, nprobe {}/{}",
                        def.name,
                        alias,
                        col0,
                        vec_glue::metric_name(vd.metric),
                        vd.nprobe,
                        vd.lists
                    );
                    if vd.quant != Quant::None {
                        line.push_str(", quant ");
                        line.push_str(vec_glue::quant_name(vd.quant));
                    }
                    line.push(')');
                    lines.push(line);
                } else {
                    lines.push(format!("Seq Scan on {alias}"));
                }
                if self
                    .plan_block_filter(
                        &schema,
                        &alias,
                        access.scan.as_ref(),
                        access.index.is_some() || access.vector.is_some(),
                        sel.where_clause.as_ref(),
                    )
                    .is_some()
                {
                    lines.push(format!("SkipIndex ON {alias}"));
                }
            } else {
                lines.push(format!("Seq Scan on {alias}"));
            }
            for j in &tr.joins {
                let ja = j.alias.clone().unwrap_or_else(|| j.table.clone());
                lines.push(format!("  Nested Loop Join {ja}"));
            }
        }
        if ex.analyze {
            lines.push(format!(
                "Execution: {} rows in {}us",
                actual_rows, actual_us
            ));
            let m1 = self.db.get_metrics();
            if m1.vec_index_scans > vec_scans0 {
                lines.push(format!(
                    "Vector: {} candidates in {} scans",
                    m1.vec_candidates.wrapping_sub(vec_cand0),
                    m1.vec_index_scans.wrapping_sub(vec_scans0)
                ));
            }
            let (blocks_checked, blocks_pruned) = self.block_stats_snapshot();
            if blocks_checked > 0 {
                lines.push(format!(
                    "SkipIndex: blocks_checked={blocks_checked} blocks_pruned={blocks_pruned}"
                ));
            }
        }
        let cols = vec![Column {
            name: "plan".to_string(),
            otype: OutType::Text,
        }];
        let rows = lines
            .into_iter()
            .map(|line| vec![Value::Text(line.into_bytes())])
            .collect();
        Ok(ResultSet { cols, rows })
    }
}
