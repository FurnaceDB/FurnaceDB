//! Shared intermediate row and projection state for SELECT execution.

use crate::parse::Expr;
use crate::scope::Scope;
use crate::value::{TableSchema, Value};

pub(super) struct BoundTable {
    pub(super) alias: String,
    pub(super) schema: Option<TableSchema>,
    pub(super) view_cols: Vec<String>,
    pub(super) rows: Vec<Scope>,
    /// Index-prefix gap range to lock for `SELECT ... FOR ...` when an
    /// equality-index seek was planned.
    pub(super) lock_range: Option<Vec<u8>>,
}

#[derive(Clone)]
pub(super) struct FromCol {
    pub(super) table: String,
    pub(super) name: String,
}

pub(super) struct ExpItem {
    pub(super) expr: Option<Expr>,
    pub(super) alias: Option<String>,
    pub(super) from_col: Option<FromCol>,
}

pub(crate) struct WorkRow {
    pub(crate) scope: Scope,
    pub(crate) vals: Vec<Value>,
    pub(crate) order: Vec<Value>,
}

impl WorkRow {
    pub(crate) fn from_scope(scope: Scope) -> WorkRow {
        WorkRow {
            scope,
            vals: Vec::new(),
            order: Vec::new(),
        }
    }
}

pub(crate) enum OrderKey {
    Output(usize),
    ScopeExpr(Expr),
}

pub(super) struct WorkOut {
    pub(super) names: Vec<String>,
    pub(super) rows: Vec<WorkRow>,
    pub(super) agg: bool,
    pub(super) order_keys: Vec<OrderKey>,
    pub(super) order_descs: Vec<bool>,
}

pub(super) struct AliasDef {
    pub(super) name: String,
    pub(super) passthrough: Option<FromCol>,
    pub(super) expr: Option<Expr>,
}
