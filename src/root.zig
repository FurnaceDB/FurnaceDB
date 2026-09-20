//! furnacedb: FurnaceDB LSM key-value store (zig-modern).
//! Public API re-exports. Run `zig test src/root.zig` or `zig build test`.

const std = @import("std");

// Storage engine layers (bottom-up): encoding -> memory -> log -> tables.
pub const keys = @import("kv/keys.zig");
pub const util = @import("kv/util.zig");
pub const backend = @import("kv/backend.zig");
pub const skiplist = @import("kv/skiplist.zig");
pub const rbtree = @import("kv/rbtree.zig");
pub const memtable = @import("kv/memtable.zig");
pub const wal = @import("kv/wal.zig");
pub const sstable = @import("kv/sstable.zig");
pub const manifest = @import("kv/manifest.zig");
// Database surface and write path.
pub const batch = @import("kv/batch.zig");
pub const iterator = @import("kv/iterator.zig");
pub const db = @import("kv/db.zig");
pub const compaction = @import("kv/compaction.zig");
pub const kv = @import("kv/kv.zig");
pub const options = @import("kv/options.zig");
// Pluggable policies and codecs.
pub const comparer = @import("kv/comparer.zig");
pub const merger = @import("kv/merger.zig");
pub const compression = @import("kv/compression.zig");
pub const snappy = @import("kv/snappy.zig");
pub const lz4 = @import("kv/lz4.zig");
pub const zstd = @import("kv/zstd.zig");
pub const blockprop = @import("kv/blockprop.zig");
// Supporting infrastructure.
pub const filenames = @import("kv/filenames.zig");
pub const vfs = @import("kv/vfs.zig");
pub const events = @import("kv/events.zig");
pub const keyspan = @import("kv/keyspan.zig");
pub const filecache = @import("kv/filecache.zig");
pub const blob = @import("kv/blob.zig");
pub const metamorphic = @import("kv/metamorphic.zig");
// Raft consensus (toydb-inspired): replicated log, node state machine,
// furnace-backed persistence + state machine, deterministic cluster harness.
pub const raft_types = @import("raft/raft_types.zig");
pub const raft_message = @import("raft/raft_message.zig");
pub const raft_log = @import("raft/raft_log.zig");
pub const raft_persist = @import("raft/raft_persist.zig");
pub const raft_store = @import("raft/raft_store.zig");
pub const raft_node = @import("raft/raft_node.zig");
pub const raft_cluster = @import("raft/raft_cluster.zig");
pub const raft_codec = @import("raft/raft_codec.zig");
pub const raft_net = @import("raft/raft_net.zig");
pub const replication = @import("replication/replication.zig");
pub const sql_lex = @import("sql/sql_lex.zig");
pub const sql_parse = @import("sql/sql_parse.zig");
pub const sql_value = @import("sql/sql_value.zig");
pub const sql_exec = @import("sql/sql_exec.zig");
pub const txn = @import("txn/txn.zig");
pub const repl_core = @import("replication/repl_core.zig");
pub const ring = @import("replication/ring.zig");
pub const hints = @import("replication/hints.zig");
pub const chain = @import("replication/chain.zig");
pub const primary_backup = @import("replication/primary_backup.zig");
// Vector search (embeddings + ANN): codec/distances leaf.
pub const vec_codec = @import("vec/vec_codec.zig");
pub const vec_index = @import("vec/vec_index.zig");

// Flat re-exports for the most common API surface.
pub const DB = db.DB;
pub const Options = options.Options;
pub const WriteOptions = options.WriteOptions;
pub const Metrics = options.Metrics;
pub const Snapshot = options.Snapshot;
pub const Batch = db.Batch;
pub const DBIterator = db.DBIterator;
pub const IterOptions = db.IterOptions;
pub const InternalKey = keys.InternalKey;
pub const SequenceNum = keys.SequenceNum;
pub const Kind = keys.Kind;
pub const Comparer = comparer.Comparer;
pub const Merger = merger.Merger;
pub const Compression = compression.Compression;
pub const FormatMajorVersion = manifest.FormatMajorVersion;

test {
    _ = @import("kv/keys.zig");
    _ = @import("kv/util.zig");
    _ = @import("kv/skiplist.zig");
    _ = @import("kv/rbtree.zig");
    _ = @import("kv/memtable.zig");
    _ = @import("kv/wal.zig");
    _ = @import("kv/sstable.zig");
    _ = @import("kv/manifest.zig");
    _ = @import("kv/batch.zig");
    _ = @import("kv/iterator.zig");
    _ = @import("kv/db.zig");
    _ = @import("kv/compaction.zig");
    _ = @import("kv/kv.zig");
    _ = @import("kv/backend.zig");
    _ = @import("kv/db_test.zig");
    _ = @import("kv/comparer.zig");
    _ = @import("kv/merger.zig");
    _ = @import("kv/compression.zig");
    _ = @import("kv/snappy.zig");
    _ = @import("kv/lz4.zig");
    _ = @import("kv/zstd.zig");
    _ = @import("kv/filenames.zig");
    _ = @import("kv/vfs.zig");
    _ = @import("kv/events.zig");
    _ = @import("kv/keyspan.zig");
    _ = @import("kv/filecache.zig");
    _ = @import("kv/blockprop.zig");
    _ = @import("kv/blob.zig");
    _ = @import("kv/metamorphic.zig");
    _ = @import("kv/options.zig");
    _ = @import("raft/raft_types.zig");
    _ = @import("raft/raft_message.zig");
    _ = @import("raft/raft_log.zig");
    _ = @import("raft/raft_persist.zig");
    _ = @import("raft/raft_store.zig");
    _ = @import("raft/raft_node.zig");
    _ = @import("raft/raft_cluster.zig");
    _ = @import("raft/raft_codec.zig");
    _ = @import("raft/raft_net.zig");
    _ = @import("hostile_test.zig");
    _ = @import("txn/txn.zig");
    _ = @import("replication/replication.zig");
    _ = @import("sql/sql_lex.zig");
    _ = @import("sql/sql_parse.zig");
    _ = @import("sql/sql_value.zig");
    _ = @import("sql/sql_scope.zig");
    _ = @import("sql/sql_eval.zig");
    _ = @import("sql/sql_exec.zig");
    _ = @import("sql/sql_test.zig");
    _ = @import("replication/repl_core.zig");
    _ = @import("replication/ring.zig");
    _ = @import("replication/hints.zig");
    _ = @import("vec/vec_codec.zig");
    _ = @import("vec/vec_index.zig");
    _ = @import("replication/chain.zig");
    _ = @import("replication/primary_backup.zig");
}

test "public API smoke" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = std.Io.Dir.cwd();
    const dirname = "test-root-smoke-001";
    dir.deleteTree(io, dirname) catch {};
    try dir.createDirPath(io, dirname);
    defer dir.deleteTree(io, dirname) catch {};
    var database = try DB.open(gpa, io, dirname, Options.forTests());
    defer database.close();
    try database.set("smoke", "ok");
    const v = (try database.get("smoke")).?;
    defer gpa.free(v);
    try std.testing.expectEqualStrings("ok", v);
}
