// Package sql implements FurnaceDB's SQL frontend and execution engine:
// lexing, parsing, the typed value model, schema/catalog codecs, scoped
// expression evaluation, three-valued logic and transaction-aware DDL/DML.
//
// 对应 Zig: src/sql/*.zig
//
// The frontend half (this file, sql_lex.go, sql_parse.go, sql_value.go,
// sql_scope.go and sql_eval.go) is deliberately free of database and
// iterator dependencies so parsing, codecs and expression semantics can be
// tested in isolation. SQL follows strict typing: cross-type comparisons
// and arithmetic fail loudly, NULL propagates with Kleene three-valued
// logic, and vectors are canonical finite-only f32 payloads.
package sql
