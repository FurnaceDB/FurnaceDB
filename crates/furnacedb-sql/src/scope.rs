//! Row-scope model: ordered table/column bindings and resolution.
//!
//! 对应 Go: `sql/sql_scope.go`
//! 对应 Zig: `src/sql/sql_scope.zig`

use crate::error::{Error, Result};
use crate::value::Value;

/// Associates one qualified column name with its evaluated value.
///
/// 对应 Go: `Binding`.
#[derive(Debug, Clone, PartialEq)]
pub struct Binding {
    pub table: String,
    pub col: String,
    pub val: Value,
}

/// The row-scope model: an ordered list of table/column bindings.
///
/// 对应 Go: `Scope`. `Clone` deep-copies byte payloads.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Scope {
    pub bindings: Vec<Binding>,
}

impl Scope {
    /// Creates an empty scope (no column bindings).
    pub fn new() -> Self {
        Scope {
            bindings: Vec::new(),
        }
    }
}

/// Retags every binding in a single-table scope to `alias`
/// (`UPDATE`/`DELETE ... AS`).
///
/// 对应 Go: `RescopeAlias`.
pub fn rescope_alias(scope: &mut Scope, alias: &str) {
    for b in scope.bindings.iter_mut() {
        b.table = alias.to_string();
    }
}

/// Concatenates two scopes in order, cloning every binding.
///
/// 对应 Go: `MergeScopes`.
pub fn merge_scopes(a: &Scope, b: &Scope) -> Scope {
    let mut out = Vec::with_capacity(a.bindings.len() + b.bindings.len());
    for bd in &a.bindings {
        out.push(Binding {
            table: bd.table.clone(),
            col: bd.col.clone(),
            val: bd.val.clone(),
        });
    }
    for bd in &b.bindings {
        out.push(Binding {
            table: bd.table.clone(),
            col: bd.col.clone(),
            val: bd.val.clone(),
        });
    }
    Scope { bindings: out }
}

/// Resolves `table.name` (table optional) in a scope. Qualified mismatches
/// and unknown names return [`Error::NoSuchColumn`]; unqualified ambiguity
/// returns [`Error::AmbiguousColumn`]. The returned value is cloned.
///
/// 对应 Go: `ResolveCol`.
pub fn resolve_col(scope: &Scope, table: Option<&str>, name: &str) -> Result<Value> {
    let mut found: Option<usize> = None;
    for (i, b) in scope.bindings.iter().enumerate() {
        if let Some(t) = table {
            if b.table != t {
                continue;
            }
            if b.col != name {
                continue;
            }
            return Ok(b.val.clone());
        }
        if b.col != name {
            continue;
        }
        if found.is_some() {
            return Err(Error::AmbiguousColumn);
        }
        found = Some(i);
    }
    match found {
        Some(i) => Ok(scope.bindings[i].val.clone()),
        None => Err(Error::NoSuchColumn),
    }
}
