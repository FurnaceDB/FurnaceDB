//! EXPLAIN and EXPLAIN ANALYZE facade.
//!
//! Submodules:
//! - [`plan`]: shared plan rendering and legacy fallback lines;
//! - [`profile`]: per-operator profile and scan summaries.
//!
//! Plain EXPLAIN builds the same logical [`QueryPlan`](crate::select::QueryPlan)
//! the pipeline executes (without running it); ANALYZE executes the query once,
//! captures that exact plan, and appends the execution profile.

use std::time::Instant;

use crate::error::Result;
use crate::exec::SQL;
use crate::parse::Explain;
use crate::value::{Column, OutType, ResultSet, Value};

mod plan;
mod profile;

impl SQL {
    pub(crate) fn exec_explain(&mut self, ex: &Explain) -> Result<ResultSet> {
        let sel = &ex.sel;
        let mut lines: Vec<String> = Vec::new();
        if ex.analyze {
            let m0 = self.db.get_metrics();
            let metrics = profile::AnalyzeMetrics {
                vec_scans0: m0.vec_index_scans,
                vec_cand0: m0.vec_candidates,
            };
            let prev_force = self.force_pipeline();
            self.set_force_pipeline(true);
            let start = Instant::now();
            let res = self.exec_select(sel);
            let elapsed = start.elapsed();
            self.set_force_pipeline(prev_force);
            let rs = res?;
            let actual_rows = rs.rows.len();
            let actual_us = elapsed.as_micros() as i64;
            let profile = self.last_profile().cloned();
            let captured = self.take_last_query_plan();
            lines.extend(plan::render_plan_lines(self, sel, captured)?);
            profile::append_analyze_lines(
                self,
                &mut lines,
                actual_rows,
                actual_us,
                metrics,
                profile.as_ref(),
            );
        } else {
            lines.extend(plan::render_plan_lines(self, sel, None)?);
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
