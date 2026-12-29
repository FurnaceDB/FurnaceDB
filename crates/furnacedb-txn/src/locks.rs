//! Lock facade for transactions plus write-path lock conflict checks.
//!
//! Public `Txn` lock methods stay available through `impl Txn` blocks in the
//! focused submodules:
//! - `row`: row-level S/U/X requests and held-mode query;
//! - `table`: table/metadata locks, scoped rows, ranges/prefixes and automatic
//!   table intention locks;
//! - `write_checks`: pre-write conflict checks and cross-namespace weak-lock
//!   upgrades before buffering a mutation;
//! - `tests`: lock hierarchy, wait/deadlock and upgrade regressions.

mod row;
mod table;
#[cfg(test)]
mod tests;
mod write_checks;
