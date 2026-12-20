//! Ported Go replication tests (`replication/*_test.go`) plus internal bridge
//! checks. Kept in a child module so they exercise only the crate's public
//! and `pub(crate)` surface, matching external caller usage.
//!
//! 对应 Zig: src/replication/*.zig embedded tests
//! 对应 Go: replication/repl_core_test.go, chain_test.go,
//! primary_backup_test.go, replication_test.go, ring_test.go, hints_test.go,
//! fix_test.go

mod chain_tests;
mod common;
mod fix_tests;
mod hints_tests;
mod primary_backup_tests;
mod repl_core_tests;
mod replication_tests;
mod ring_tests;
