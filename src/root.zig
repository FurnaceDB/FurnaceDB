//! furnacedb: FurnaceDB LSM key-value store (zig-modern).
//! Public API re-exports. Run `zig test src/root.zig` or `zig build test`.

const std = @import("std");

// Storage engine layers (bottom-up): encoding -> memory -> log -> tables.
pub const keys = @import("keys.zig");
pub const util = @import("util.zig");
pub const backend = @import("backend.zig");
pub const skiplist = @import("skiplist.zig");
pub const rbtree = @import("rbtree.zig");
pub const memtable = @import("memtable.zig");
pub const wal = @import("wal.zig");
pub const sstable = @import("sstable.zig");
pub const manifest = @import("manifest.zig");
// Database surface and write path.
pub const batch = @import("batch.zig");
pub const iterator = @import("iterator.zig");
pub const db = @import("db.zig");
pub const compaction = @import("compaction.zig");
pub const kv = @import("kv.zig");
pub const options = @import("options.zig");
// Pluggable policies and codecs.
pub const comparer = @import("comparer.zig");
pub const merger = @import("merger.zig");
pub const compression = @import("compression.zig");
pub const snappy = @import("snappy.zig");
pub const lz4 = @import("lz4.zig");
pub const zstd = @import("zstd.zig");
pub const blockprop = @import("blockprop.zig");
// Supporting infrastructure.
pub const filenames = @import("filenames.zig");
pub const vfs = @import("vfs.zig");
pub const events = @import("events.zig");
pub const keyspan = @import("keyspan.zig");
pub const filecache = @import("filecache.zig");
pub const blob = @import("blob.zig");
pub const metamorphic = @import("metamorphic.zig");
// Raft consensus (toydb-inspired): replicated log, node state machine,
// furnace-backed persistence + state machine, deterministic cluster harness.
pub const raft_types = @import("raft_types.zig");
pub const raft_message = @import("raft_message.zig");
pub const raft_log = @import("raft_log.zig");
pub const raft_persist = @import("raft_persist.zig");
pub const raft_store = @import("raft_store.zig");
pub const raft_node = @import("raft_node.zig");
pub const raft_cluster = @import("raft_cluster.zig");
pub const raft_codec = @import("raft_codec.zig");
pub const raft_net = @import("raft_net.zig");
pub const replication = @import("replication.zig");
pub const sql_lex = @import("sql_lex.zig");
pub const sql_parse = @import("sql_parse.zig");
pub const sql_exec = @import("sql_exec.zig");
pub const txn = @import("txn.zig");
pub const repl_core = @import("repl_core.zig");
pub const chain = @import("chain.zig");
pub const primary_backup = @import("primary_backup.zig");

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
    _ = @import("keys.zig");
    _ = @import("util.zig");
    _ = @import("skiplist.zig");
    _ = @import("rbtree.zig");
    _ = @import("memtable.zig");
    _ = @import("wal.zig");
    _ = @import("sstable.zig");
    _ = @import("manifest.zig");
    _ = @import("batch.zig");
    _ = @import("iterator.zig");
    _ = @import("db.zig");
    _ = @import("compaction.zig");
    _ = @import("kv.zig");
    _ = @import("backend.zig");
    _ = @import("db_test.zig");
    _ = @import("comparer.zig");
    _ = @import("merger.zig");
    _ = @import("compression.zig");
    _ = @import("snappy.zig");
    _ = @import("lz4.zig");
    _ = @import("zstd.zig");
    _ = @import("filenames.zig");
    _ = @import("vfs.zig");
    _ = @import("events.zig");
    _ = @import("keyspan.zig");
    _ = @import("filecache.zig");
    _ = @import("blockprop.zig");
    _ = @import("blob.zig");
    _ = @import("metamorphic.zig");
    _ = @import("options.zig");
    _ = @import("raft_types.zig");
    _ = @import("raft_message.zig");
    _ = @import("raft_log.zig");
    _ = @import("raft_persist.zig");
    _ = @import("raft_store.zig");
    _ = @import("raft_node.zig");
    _ = @import("raft_cluster.zig");
    _ = @import("raft_codec.zig");
    _ = @import("raft_net.zig");
    _ = @import("hostile_test.zig");
    _ = @import("txn.zig");
    _ = @import("replication.zig");
    _ = @import("sql_lex.zig");
    _ = @import("sql_parse.zig");
    _ = @import("sql_exec.zig");
    _ = @import("sql_test.zig");
    _ = @import("repl_core.zig");
    _ = @import("chain.zig");
    _ = @import("primary_backup.zig");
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
