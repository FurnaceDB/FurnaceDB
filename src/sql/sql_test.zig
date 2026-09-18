//! SQL end-to-end tests (public API only): DDL/DML, three-valued logic,
//! joins, aggregation, strict typing, catalog view, persistence.

const std = @import("std");
const db_mod = @import("../kv/db.zig");
const sql = @import("sql_exec.zig");
const value_mod = @import("sql_value.zig");
const vec_index = @import("../vec/vec_index.zig");

fn openDb(gpa: std.mem.Allocator, io: std.Io, dir: []const u8) !*db_mod.DB {
    const d = std.Io.Dir.cwd();
    d.deleteTree(io, dir) catch {};
    try d.createDirPath(io, dir);
    return db_mod.DB.open(gpa, io, dir, db_mod.Options.forTests());
}

/// Format a result set as "v|v" lines (NULL for null, hex for blobs).
fn grid(gpa: std.mem.Allocator, rs: *sql.ResultSet) ![][]u8 {
    var out: std.ArrayList([]u8) = .empty;
    errdefer {
        for (out.items) |l| gpa.free(l);
        out.deinit(gpa);
    }
    for (rs.rows) |row| {
        var line: std.ArrayList(u8) = .empty;
        errdefer line.deinit(gpa);
        for (row, 0..) |*v, i| {
            if (i > 0) try line.append(gpa, '|');
            switch (v.*) {
                .null => try line.appendSlice(gpa, "NULL"),
                .integer => |x| try line.print(gpa, "{d}", .{x}),
                .real => |x| try line.print(gpa, "{d}", .{x}),
                .text => |s| try line.appendSlice(gpa, s),
                .blob => |s| {
                    for (s) |c| try line.print(gpa, "{X:0>2}", .{c});
                },
                .vec => |s| {
                    const t = try value_mod.renderVec(gpa, s);
                    defer gpa.free(t);
                    try line.appendSlice(gpa, t);
                },
            }
        }
        try out.append(gpa, try line.toOwnedSlice(gpa));
    }
    return out.toOwnedSlice(gpa);
}

fn freeGrid(gpa: std.mem.Allocator, g: [][]u8) void {
    for (g) |l| gpa.free(l);
    gpa.free(g);
}

fn expectQuery(gpa: std.mem.Allocator, s: *sql.SQL, q: []const u8, want: []const []const u8) !void {
    var rs = try s.query(gpa, q);
    defer rs.deinit();
    const got = try grid(gpa, &rs);
    defer freeGrid(gpa, got);
    try std.testing.expectEqual(want.len, got.len);
    for (want, got) |w, g| try std.testing.expectEqualStrings(w, g);
}

fn expectExec(gpa: std.mem.Allocator, s: *sql.SQL, stmt: []const u8, want: u64) !void {
    try std.testing.expectEqual(want, try s.exec(gpa, stmt));
}

test "sql crud basics" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-crud-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-crud-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO users VALUES (1, 'ann', 30), (2, 'bob', NULL), (3, 'cy', 25);", 3);
    try expectQuery(gpa, &s, "SELECT id, name, age FROM users ORDER BY id;", &.{ "1|ann|30", "2|bob|NULL", "3|cy|25" });
    try expectQuery(gpa, &s, "SELECT name FROM users WHERE age > 26;", &.{"ann"});
    try expectExec(gpa, &s, "UPDATE users SET age = 31 WHERE name = 'ann';", 1);
    try expectQuery(gpa, &s, "SELECT age FROM users WHERE id = 1;", &.{"31"});
    try expectExec(gpa, &s, "DELETE FROM users WHERE age IS NULL;", 1);
    try expectQuery(gpa, &s, "SELECT COUNT(*) FROM users;", &.{"2"});
}

test "sql ddl errors" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-ddl-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-ddl-001") catch {};
    }
    var s = sql.SQL.init(db);
    try std.testing.expectError(error.NoPrimaryKey, s.exec(gpa, "CREATE TABLE t (a INTEGER);"));
    try std.testing.expectError(error.MultiPrimaryKey, s.exec(gpa, "CREATE TABLE t (a INTEGER PRIMARY KEY, b TEXT PRIMARY KEY);"));
    try std.testing.expectError(error.DuplicateColumn, s.exec(gpa, "CREATE TABLE t (a INTEGER PRIMARY KEY, a TEXT);"));
    try std.testing.expectError(error.ReservedName, s.exec(gpa, "CREATE TABLE sql_catalog (a INTEGER PRIMARY KEY);"));
    try expectExec(gpa, &s, "CREATE TABLE t (a INTEGER PRIMARY KEY);", 0);
    try std.testing.expectError(error.TableExists, s.exec(gpa, "CREATE TABLE t (a INTEGER PRIMARY KEY);"));
    try expectExec(gpa, &s, "CREATE TABLE IF NOT EXISTS t (a INTEGER PRIMARY KEY);", 0);
    try std.testing.expectError(error.TableNotFound, s.exec(gpa, "DROP TABLE nope;"));
    try expectExec(gpa, &s, "DROP TABLE IF EXISTS nope;", 0);
    try std.testing.expectError(error.TableNotFound, s.query(gpa, "SELECT * FROM nope;"));
}

test "sql insert validation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-ins-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-ins-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL DEFAULT 'anon', score REAL DEFAULT 1.5);", 0);
    try expectExec(gpa, &s, "INSERT INTO t (id) VALUES (1);", 1); // defaults + nulls
    try expectQuery(gpa, &s, "SELECT name, score FROM t WHERE id = 1;", &.{"anon|1.5"});
    try std.testing.expectError(error.NotNullViolation, s.exec(gpa, "INSERT INTO t (id, name) VALUES (2, NULL);"));
    try std.testing.expectError(error.TypeMismatch, s.exec(gpa, "INSERT INTO t VALUES (3, 'x', 'not-a-real');"));
    try expectExec(gpa, &s, "INSERT INTO t VALUES (3, 'x', 2);", 1); // int -> real coercion
    try expectQuery(gpa, &s, "SELECT score FROM t WHERE id = 3;", &.{"2"});
    try std.testing.expectError(error.DuplicateKey, s.exec(gpa, "INSERT INTO t VALUES (3, 'y', 1.0);"));
    try std.testing.expectError(error.DuplicateKey, s.exec(gpa, "INSERT INTO t VALUES (4, 'a', 1.0), (4, 'b', 2.0);"));
    try std.testing.expectError(error.ColumnCountMismatch, s.exec(gpa, "INSERT INTO t VALUES (5, 'a');"));
    try std.testing.expectError(error.NoSuchColumn, s.exec(gpa, "INSERT INTO t (nope) VALUES (1);"));
    // Failed statements changed nothing (atomicity spot-check).
    try expectQuery(gpa, &s, "SELECT COUNT(*) FROM t;", &.{"2"});
}

test "sql three-valued logic" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-3vl-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-3vl-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 1, 1), (2, 1, NULL), (3, NULL, 1), (4, NULL, NULL);", 4);
    // NULL comparisons filter out (unknown is not true).
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a = b ORDER BY id;", &.{"1"});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE NOT (a = b) ORDER BY id;", &.{});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a IS NULL ORDER BY id;", &.{ "3", "4" });
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE b IS NOT NULL ORDER BY id;", &.{ "1", "3" });
    // AND/OR Kleene tables through WHERE.
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a = 1 AND b = 1;", &.{"1"});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a = 2 OR b = 2;", &.{});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a = 1 OR b = 1 ORDER BY id;", &.{ "1", "2", "3" });
    // IN with NULL: no false positives; unknown stays unknown.
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a IN (1) ORDER BY id;", &.{ "1", "2" });
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a IN (2, NULL) ORDER BY id;", &.{});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a NOT IN (2) ORDER BY id;", &.{ "1", "2" });
    // BETWEEN is inclusive; NULL bounds filter.
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE id BETWEEN 2 AND 3 ORDER BY id;", &.{ "2", "3" });
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a BETWEEN 0 AND 5 ORDER BY id;", &.{ "1", "2" });
}

test "sql expressions, functions, like" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-expr-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-expr-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectQuery(gpa, &s, "SELECT 1 + 2 * 3, (1 + 2) * 3, 7 / 2, 7 % 3;", &.{"7|9|3|1"});
    try expectQuery(gpa, &s, "SELECT 'a' || 'b' || 'c', LENGTH('hello'), UPPER('ab'), LOWER('AB');", &.{"abc|5|AB|ab"});
    try expectQuery(gpa, &s, "SELECT ABS(-5), ABS(2.5), COALESCE(NULL, NULL, 'x'), COALESCE(NULL, 7);", &.{"5|2.5|x|7"});
    try expectQuery(gpa, &s, "SELECT 1.5 + 1, 2 * 1.5;", &.{"2.5|3"});
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');", 3);
    try expectQuery(gpa, &s, "SELECT name FROM t WHERE name LIKE 'a%';", &.{"alice"});
    try expectQuery(gpa, &s, "SELECT name FROM t WHERE name LIKE '%o%' ORDER BY id;", &.{ "bob", "carol" });
    try expectQuery(gpa, &s, "SELECT name FROM t WHERE name LIKE 'b_b';", &.{"bob"});
    try expectQuery(gpa, &s, "SELECT name FROM t WHERE name NOT LIKE '%a%';", &.{"bob"});
    try expectQuery(gpa, &s, "SELECT DISTINCT 1, 1;", &.{"1|1"});
    try expectQuery(gpa, &s, "SELECT DISTINCT 1 FROM t;", &.{"1"});
    // Strict typing: no silent cross-type answers.
    try std.testing.expectError(error.TypeMismatch, s.query(gpa, "SELECT 1 + 'a';"));
    try std.testing.expectError(error.TypeMismatch, s.query(gpa, "SELECT 1 = 'a';"));
    try std.testing.expectError(error.TypeMismatch, s.query(gpa, "SELECT 'a' AND 1;"));
    try std.testing.expectError(error.DivisionByZero, s.query(gpa, "SELECT 1 / 0;"));
    try std.testing.expectError(error.Overflow, s.query(gpa, "SELECT 9223372036854775807 + 1;"));
    try std.testing.expectError(error.UnknownFunction, s.query(gpa, "SELECT nosuchfn(1);"));
}

test "sql join and group by" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-join-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-join-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);", 0);
    try expectExec(gpa, &s, "CREATE TABLE orders (id INTEGER PRIMARY KEY, uid INTEGER, amt INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO users VALUES (1, 'ann'), (2, 'bob'), (3, 'cy');", 3);
    try expectExec(gpa, &s, "INSERT INTO orders VALUES (10, 1, 100), (11, 1, 50), (12, 2, 75);", 3);
    try expectQuery(
        gpa,
        &s,
        "SELECT u.name, o.amt FROM users AS u INNER JOIN orders AS o ON o.uid = u.id ORDER BY o.id;",
        &.{ "ann|100", "ann|50", "bob|75" },
    );
    // cy has no orders: inner join drops her.
    try expectQuery(
        gpa,
        &s,
        "SELECT name, COUNT(*), SUM(amt), MIN(amt), MAX(amt), AVG(amt) FROM users JOIN orders ON orders.uid = users.id GROUP BY name ORDER BY name;",
        &.{ "ann|2|150|50|100|75", "bob|1|75|75|75|75" },
    );
    try expectQuery(
        gpa,
        &s,
        "SELECT name, COUNT(*) AS c FROM users JOIN orders ON orders.uid = users.id GROUP BY name HAVING c > 1;",
        &.{"ann|2"},
    );
    try expectQuery(gpa, &s, "SELECT COUNT(*), SUM(amt), AVG(amt) FROM orders;", &.{"3|225|75"});
    // Aggregates over empty input: COUNT=0, rest NULL.
    try expectExec(gpa, &s, "DELETE FROM orders;", 3);
    try expectQuery(gpa, &s, "SELECT COUNT(*), SUM(amt), AVG(amt), MIN(amt) FROM orders;", &.{"0|NULL|NULL|NULL"});
    try expectQuery(gpa, &s, "SELECT name, COUNT(*) FROM users GROUP BY name HAVING COUNT(*) > 5;", &.{});
    // Bare non-grouped column rejected loudly.
    try std.testing.expectError(error.NotGrouped, s.query(gpa, "SELECT amt, COUNT(*) FROM orders;"));
}

test "sql update delete pk moves" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-upd-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-upd-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    try expectExec(gpa, &s, "UPDATE t SET v = v * 2 WHERE id = 1;", 1);
    try expectQuery(gpa, &s, "SELECT v FROM t WHERE id = 1;", &.{"20"});
    // PK move onto a live key fails atomically.
    try std.testing.expectError(error.DuplicateKey, s.exec(gpa, "UPDATE t SET id = 2 WHERE id = 1;"));
    try expectQuery(gpa, &s, "SELECT id, v FROM t ORDER BY id;", &.{ "1|20", "2|20" });
    // PK move onto free key works.
    try expectExec(gpa, &s, "UPDATE t SET id = 5 WHERE id = 1;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM t ORDER BY id;", &.{ "2", "5" });
    try expectExec(gpa, &s, "UPDATE t SET v = NULL WHERE id = 2;", 1);
    try expectQuery(gpa, &s, "SELECT v FROM t WHERE id = 2;", &.{"NULL"});
    try expectExec(gpa, &s, "DELETE FROM t WHERE v > 100;", 0);
    try expectExec(gpa, &s, "DELETE FROM t;", 2);
    try expectQuery(gpa, &s, "SELECT COUNT(*) FROM t;", &.{"0"});
}

test "sql insert select, catalog, order limit" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-misc-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-misc-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO a VALUES (3, 30), (1, 10), (2, 20);", 3);
    try expectExec(gpa, &s, "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO b SELECT id, v FROM a WHERE v >= 20;", 2);
    try expectQuery(gpa, &s, "SELECT id FROM b ORDER BY id;", &.{ "2", "3" });
    // Output column names: aliases, bare columns, then ?column?.
    {
        var rs = try s.query(gpa, "SELECT id, v + 1 AS w, 1 FROM b ORDER BY id LIMIT 1;");
        defer rs.deinit();
        try std.testing.expectEqual(@as(usize, 3), rs.cols.len);
        try std.testing.expectEqualStrings("id", rs.cols[0].name);
        try std.testing.expectEqualStrings("w", rs.cols[1].name);
        try std.testing.expectEqualStrings("?column?", rs.cols[2].name);
    }
    try expectQuery(gpa, &s, "SELECT id FROM a ORDER BY id DESC LIMIT 2;", &.{ "3", "2" });
    try expectQuery(gpa, &s, "SELECT id FROM a ORDER BY id LIMIT 1 OFFSET 1;", &.{"2"});
    try expectQuery(gpa, &s, "SELECT id FROM a ORDER BY 1 LIMIT 2;", &.{ "1", "2" });
    // Catalog view.
    var rs = try s.query(gpa, "SELECT name FROM sql_catalog ORDER BY name;");
    defer rs.deinit();
    const got = try grid(gpa, &rs);
    defer freeGrid(gpa, got);
    try std.testing.expectEqual(@as(usize, 2), got.len);
    try std.testing.expectEqualStrings("a", got[0]);
    try std.testing.expectEqualStrings("b", got[1]);
    // Script runner (multi-statement; returns total affected).
    try std.testing.expectEqual(
        @as(u64, 1),
        try s.execScript(gpa, "CREATE TABLE c (id INTEGER PRIMARY KEY, v TEXT DEFAULT 'dflt'); INSERT INTO c (id) VALUES (1);"),
    );
    try expectQuery(gpa, &s, "SELECT v FROM c;", &.{"dflt"});
}

test "sql transaction commit and rollback" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-txn-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-txn-001") catch {};
    }
    var s = sql.SQL.init(db);
    defer s.deinit();
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 10);", 1);
    // Misuse errors.
    try std.testing.expectError(error.NoTransaction, s.exec(gpa, "COMMIT;"));
    try std.testing.expectError(error.NoTransaction, s.exec(gpa, "ROLLBACK;"));
    try expectExec(gpa, &s, "BEGIN;", 0);
    try std.testing.expect(s.inTransaction());
    try std.testing.expectError(error.AlreadyInTransaction, s.exec(gpa, "BEGIN;"));
    // Read-your-writes inside, invisible outside the txn handle... same
    // handle, but a second handle sees only committed state.
    try expectExec(gpa, &s, "INSERT INTO t VALUES (2, 20);", 1);
    try expectExec(gpa, &s, "UPDATE t SET v = 11 WHERE id = 1;", 1);
    try expectQuery(gpa, &s, "SELECT id, v FROM t ORDER BY id;", &.{ "1|11", "2|20" });
    try expectExec(gpa, &s, "ROLLBACK;", 0);
    try std.testing.expect(!s.inTransaction());
    try expectQuery(gpa, &s, "SELECT id, v FROM t ORDER BY id;", &.{"1|10"});
    // Again, then commit this time.
    try expectExec(gpa, &s, "BEGIN TRANSACTION;", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (3, 30);", 1);
    try expectExec(gpa, &s, "DELETE FROM t WHERE id = 1;", 1);
    try expectExec(gpa, &s, "COMMIT;", 0);
    try expectQuery(gpa, &s, "SELECT id, v FROM t ORDER BY id;", &.{"3|30"});
}

test "sql transaction isolation between handles" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-txn-002");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-txn-002") catch {};
    }
    var s1 = sql.SQL.init(db);
    defer s1.deinit();
    var s2 = sql.SQL.init(db);
    defer s2.deinit();
    try expectExec(gpa, &s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (1, 10);", 1);
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (2, 20);", 1);
    // s2 sees only committed state (snapshot isolation).
    try expectQuery(gpa, &s2, "SELECT COUNT(*) FROM t;", &.{"1"});
    // s1 sees its own write.
    try expectQuery(gpa, &s1, "SELECT COUNT(*) FROM t;", &.{"2"});
    try expectExec(gpa, &s1, "COMMIT;", 0);
    try expectQuery(gpa, &s2, "SELECT COUNT(*) FROM t;", &.{"2"});
    // Repeatable read: s2's new txn pins; s1's later commit invisible.
    try expectExec(gpa, &s2, "BEGIN;", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (3, 30);", 1);
    try expectQuery(gpa, &s2, "SELECT COUNT(*) FROM t;", &.{"2"});
    try expectExec(gpa, &s2, "ROLLBACK;", 0);
}

test "sql transaction ddl and script" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-txn-003");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-txn-003") catch {};
    }
    var s = sql.SQL.init(db);
    defer s.deinit();
    // DDL inside a txn: visible inside, gone after rollback.
    try expectExec(gpa, &s, "BEGIN;", 0);
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 1);", 1);
    try expectQuery(gpa, &s, "SELECT name FROM sql_catalog;", &.{"t"});
    try expectExec(gpa, &s, "ROLLBACK;", 0);
    try expectQuery(gpa, &s, "SELECT COUNT(*) FROM sql_catalog;", &.{"0"});
    // Whole script in one transaction via execScript.
    const n = try s.execScript(gpa, "BEGIN; CREATE TABLE u (id INTEGER PRIMARY KEY); INSERT INTO u VALUES (7); COMMIT;");
    try std.testing.expectEqual(@as(u64, 1), n);
    try expectQuery(gpa, &s, "SELECT id FROM u;", &.{"7"});
}

test "sql transaction write conflict" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-txn-004");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-txn-004") catch {};
    }
    var s1 = sql.SQL.init(db);
    defer s1.deinit();
    var s2 = sql.SQL.init(db);
    defer s2.deinit();
    try expectExec(gpa, &s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (1, 10);", 1);
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectExec(gpa, &s2, "BEGIN;", 0);
    try expectExec(gpa, &s1, "UPDATE t SET v = 11 WHERE id = 1;", 1);
    try expectExec(gpa, &s2, "UPDATE t SET v = 12 WHERE id = 1;", 1);
    try expectExec(gpa, &s1, "COMMIT;", 0);
    // First committer wins; the loser gets WriteConflict and rolls back.
    try std.testing.expectError(error.WriteConflict, s2.exec(gpa, "COMMIT;"));
    try expectQuery(gpa, &s1, "SELECT v FROM t WHERE id = 1;", &.{"11"});
    try std.testing.expectEqual(@as(u64, 1), db.getMetrics().write_conflicts);
}

test "sql transaction schema conflict" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-txn-005");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-txn-005") catch {};
    }
    var s1 = sql.SQL.init(db);
    defer s1.deinit();
    var s2 = sql.SQL.init(db);
    defer s2.deinit();
    try expectExec(gpa, &s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (1, 10);", 1);
    // s1 pins the schema with a read, buffers a write while the schema
    // is intact, then s2 drops the table: the commit must abort loudly
    // instead of landing rows for a dropped table.
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectQuery(gpa, &s1, "SELECT v FROM t WHERE id = 1;", &.{"10"});
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (2, 20);", 1);
    try expectExec(gpa, &s2, "DROP TABLE t;", 1);
    try std.testing.expectError(error.WriteConflict, s1.exec(gpa, "COMMIT;"));
    // Drop + recreate inside ONE txn (no concurrency) commits cleanly.
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectExec(gpa, &s1, "CREATE TABLE u (id INTEGER PRIMARY KEY);", 0);
    try expectExec(gpa, &s1, "INSERT INTO u VALUES (7);", 1);
    try expectExec(gpa, &s1, "COMMIT;", 0);
    try expectQuery(gpa, &s1, "SELECT id FROM u;", &.{"7"});
}

test "sql select for update locks rows" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-forupd-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-forupd-001") catch {};
    }
    var s1 = sql.SQL.init(db);
    defer s1.deinit();
    var s2 = sql.SQL.init(db);
    defer s2.deinit();
    try expectExec(gpa, &s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (1, 10), (2, 20);", 2);
    // Outside a transaction there is nothing to hold locks.
    try std.testing.expectError(error.NoTransaction, s1.query(gpa, "SELECT v FROM t FOR UPDATE;"));
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectExec(gpa, &s2, "BEGIN;", 0);
    try expectQuery(gpa, &s1, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", &.{"10"});
    // s2's locked read and direct write both fail fast (and poison s2).
    try std.testing.expectError(error.LockConflict, s2.query(gpa, "SELECT v FROM t WHERE id = 1 FOR UPDATE;"));
    try std.testing.expectError(error.LockConflict, s2.exec(gpa, "UPDATE t SET v = 11 WHERE id = 1;"));
    // Poisoned txn replays the root error until rolled back.
    try std.testing.expectError(error.LockConflict, s2.query(gpa, "SELECT v FROM t WHERE id = 2 FOR UPDATE;"));
    try expectExec(gpa, &s2, "ROLLBACK;", 0);
    try expectExec(gpa, &s2, "BEGIN;", 0);
    // Unlocked row is unaffected; own txn proceeds.
    try expectQuery(gpa, &s2, "SELECT v FROM t WHERE id = 2 FOR UPDATE;", &.{"20"});
    try expectExec(gpa, &s1, "UPDATE t SET v = 11 WHERE id = 1;", 1);
    try expectExec(gpa, &s1, "COMMIT;", 0);
    // Released — but s2 still sees its old snapshot (repeatable read), so
    // end it and start fresh before locking.
    try expectExec(gpa, &s2, "ROLLBACK;", 0);
    try expectExec(gpa, &s2, "BEGIN;", 0);
    try expectQuery(gpa, &s2, "SELECT v FROM t WHERE id = 1 FOR UPDATE;", &.{"11"});
    try expectExec(gpa, &s2, "UPDATE t SET v = 12 WHERE id = 1;", 1);
    try expectExec(gpa, &s2, "COMMIT;", 0);
    try expectQuery(gpa, &s1, "SELECT v FROM t WHERE id = 1;", &.{"12"});
}

test "sql for update restrictions" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-forupd-002");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-forupd-002") catch {};
    }
    var s = sql.SQL.init(db);
    defer s.deinit();
    try expectExec(gpa, &s, "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "BEGIN;", 0);
    try std.testing.expectError(error.ForUpdateUnsupported, s.query(gpa, "SELECT * FROM a JOIN b ON a.id = b.id FOR UPDATE;"));
    try std.testing.expectError(error.ForUpdateUnsupported, s.query(gpa, "SELECT COUNT(*) FROM a FOR UPDATE;"));
    try std.testing.expectError(error.ForUpdateUnsupported, s.query(gpa, "SELECT DISTINCT id FROM a FOR UPDATE;"));
    try expectExec(gpa, &s, "ROLLBACK;", 0);
}

test "sql savepoint partial rollback" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-sp-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-sp-001") catch {};
    }
    var s = sql.SQL.init(db);
    defer s.deinit();
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    // Savepoints need a transaction.
    try std.testing.expectError(error.NoTransaction, s.exec(gpa, "SAVEPOINT s1;"));
    try expectExec(gpa, &s, "BEGIN;", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 10);", 1);
    try expectExec(gpa, &s, "SAVEPOINT s1;", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (2, 20);", 1);
    try expectExec(gpa, &s, "ROLLBACK TO s1;", 0);
    try expectQuery(gpa, &s, "SELECT id FROM t ORDER BY id;", &.{"1"});
    try expectExec(gpa, &s, "RELEASE s1;", 0);
    try std.testing.expectError(error.NoSuchSavepoint, s.exec(gpa, "ROLLBACK TO s1;"));
    try expectExec(gpa, &s, "COMMIT;", 0);
    try expectQuery(gpa, &s, "SELECT id FROM t ORDER BY id;", &.{"1"});
}

test "sql unique index enforcement" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-idx-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-idx-001") catch {};
    }
    var s = sql.SQL.init(db);
    defer s.deinit();
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT, age INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 'a@x', 1), (2, 'b@x', 2);", 2);
    try expectExec(gpa, &s, "CREATE UNIQUE INDEX ux_email ON t (email);", 0);
    try std.testing.expectError(error.DuplicateKey, s.exec(gpa, "INSERT INTO t VALUES (3, 'a@x', 3);"));
    try std.testing.expectError(error.DuplicateKey, s.exec(gpa, "INSERT INTO t VALUES (4, 'c@x', 4), (5, 'c@x', 5);"));
    // NULLs never conflict (Postgres rule).
    try expectExec(gpa, &s, "INSERT INTO t VALUES (6, NULL, 6), (7, NULL, 7);", 2);
    // Non-unique index allows duplicates.
    try expectExec(gpa, &s, "CREATE INDEX ix_age ON t (age);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (8, 'd@x', 2);", 1);
    // UPDATE onto a taken value fails atomically.
    try std.testing.expectError(error.DuplicateKey, s.exec(gpa, "UPDATE t SET email = 'a@x' WHERE id = 8;"));
    try expectQuery(gpa, &s, "SELECT email FROM t WHERE id = 8;", &.{"d@x"});
    try expectExec(gpa, &s, "UPDATE t SET email = 'e@x' WHERE id = 8;", 1);
    // DELETE frees the value for reuse.
    try expectExec(gpa, &s, "DELETE FROM t WHERE id = 1;", 1);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (9, 'a@x', 9);", 1);
}

test "sql index planner and explain" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-idx-002");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-idx-002") catch {};
    }
    var s = sql.SQL.init(db);
    defer s.deinit();
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 10, 100), (2, 10, 200), (3, 20, 100);", 3);
    try expectExec(gpa, &s, "CREATE INDEX ix_ab ON t (a, b);", 0);
    // Full prefix seeks; non-prefix scans; results identical either way.
    try expectQuery(gpa, &s, "EXPLAIN SELECT * FROM t WHERE a = 10 AND b = 200;", &.{"Index Seek ix_ab ON t (a, b)"});
    try expectQuery(gpa, &s, "EXPLAIN SELECT * FROM t WHERE a = 10;", &.{"Index Seek ix_ab ON t (a)"});
    try expectQuery(gpa, &s, "EXPLAIN SELECT * FROM t WHERE b = 100;", &.{"Seq Scan on t"});
    try expectQuery(gpa, &s, "EXPLAIN SELECT * FROM t;", &.{"Seq Scan on t"});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a = 10 AND b = 200;", &.{"2"});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a = 10 ORDER BY id;", &.{ "1", "2" });
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE b = 100 ORDER BY id;", &.{ "1", "3" });
    // NULL equality never seeks (and never matches).
    try expectQuery(gpa, &s, "EXPLAIN SELECT * FROM t WHERE a = NULL;", &.{"Seq Scan on t"});
    try expectQuery(gpa, &s, "SELECT id FROM t WHERE a = NULL;", &.{});
}

test "sql index ddl lifecycle" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-idx-003");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-idx-003") catch {};
    }
    var s = sql.SQL.init(db);
    defer s.deinit();
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 1), (2, 2);", 2);
    // Backfill over duplicate data fails with nothing applied.
    try expectExec(gpa, &s, "INSERT INTO t VALUES (3, 1);", 1);
    try std.testing.expectError(error.DuplicateKey, s.exec(gpa, "CREATE UNIQUE INDEX ux ON t (v);"));
    try expectExec(gpa, &s, "DELETE FROM t WHERE id = 3;", 1);
    try expectExec(gpa, &s, "CREATE UNIQUE INDEX ux ON t (v);", 0);
    try expectExec(gpa, &s, "CREATE UNIQUE INDEX IF NOT EXISTS ux ON t (v);", 0);
    try std.testing.expectError(error.IndexExists, s.exec(gpa, "CREATE INDEX ux ON t (id);"));
    try std.testing.expectError(error.NoSuchColumn, s.exec(gpa, "CREATE INDEX bad ON t (nope);"));
    // View shows the index.
    try expectQuery(gpa, &s, "SELECT name, tbl, is_unique, cols FROM sql_indexes;", &.{"ux|t|1|v"});
    // Drop re-allows duplicates; drop is idempotent with IF EXISTS.
    try expectExec(gpa, &s, "DROP INDEX ux;", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (4, 1);", 1);
    try expectExec(gpa, &s, "DROP INDEX IF EXISTS ux;", 0);
    try std.testing.expectError(error.NoSuchIndex, s.exec(gpa, "DROP INDEX ux;"));
    try expectQuery(gpa, &s, "SELECT COUNT(*) FROM sql_indexes;", &.{"0"});
    // DROP TABLE cleans index entries (recreate + dup must succeed).
    try expectExec(gpa, &s, "DROP TABLE t;", 3);
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "INSERT INTO t VALUES (1, 1), (2, 1);", 2);
}

test "sql index transactional behavior" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-idx-004");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-idx-004") catch {};
    }
    var s1 = sql.SQL.init(db);
    defer s1.deinit();
    var s2 = sql.SQL.init(db);
    defer s2.deinit();
    try expectExec(gpa, &s1, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s1, "CREATE UNIQUE INDEX ux ON t (v);", 0);
    // Uncommitted index entries are visible in-txn, invisible out.
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (1, 100);", 1);
    try expectQuery(gpa, &s1, "SELECT id FROM t WHERE v = 100;", &.{"1"});
    try expectQuery(gpa, &s2, "SELECT id FROM t WHERE v = 100;", &.{});
    try expectExec(gpa, &s1, "ROLLBACK;", 0);
    try expectQuery(gpa, &s1, "SELECT COUNT(*) FROM t;", &.{"0"});
    // Concurrent duplicate across txns conflicts at commit.
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectExec(gpa, &s2, "BEGIN;", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (1, 100);", 1);
    // Same unique values concurrently: fail-fast NOWAIT at the statement
    // (no waiting for s1's verdict).
    try std.testing.expectError(error.LockConflict, s2.exec(gpa, "INSERT INTO t VALUES (2, 100);"));
    try expectExec(gpa, &s1, "COMMIT;", 0);
    // s2's poisoned txn reports the root cause on COMMIT too.
    try std.testing.expectError(error.LockConflict, s2.exec(gpa, "COMMIT;"));
    try expectQuery(gpa, &s1, "SELECT id, v FROM t ORDER BY id;", &.{"1|100"});
    // Savepoint rollback retracts our own pending claim: a peer blocked
    // before now proceeds.
    try expectExec(gpa, &s1, "BEGIN;", 0);
    try expectExec(gpa, &s1, "SAVEPOINT sp;", 0);
    try expectExec(gpa, &s1, "INSERT INTO t VALUES (3, 300);", 1);
    try expectExec(gpa, &s2, "BEGIN;", 0);
    try std.testing.expectError(error.LockConflict, s2.exec(gpa, "INSERT INTO t VALUES (4, 300);"));
    try expectExec(gpa, &s1, "ROLLBACK TO sp;", 0);
    // s2's poisoned txn must restart before retrying.
    try expectExec(gpa, &s2, "ROLLBACK;", 0);
    try expectExec(gpa, &s2, "BEGIN;", 0);
    try expectExec(gpa, &s2, "INSERT INTO t VALUES (4, 300);", 1);
    try expectExec(gpa, &s2, "COMMIT;", 0);
    try expectExec(gpa, &s1, "COMMIT;", 0);
    try expectQuery(gpa, &s1, "SELECT id FROM t ORDER BY id;", &.{ "1", "4" });
}

test "sql persistence across reopen" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = "test-sql-persist-001";
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    {
        var db = try openDb(gpa, io, dir);
        defer db.close();
        var s = sql.SQL.init(db);
        try expectExec(gpa, &s, "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT);", 0);
        try expectExec(gpa, &s, "INSERT INTO a VALUES (1, 'x'), (2, 'y');", 2);
    }
    {
        var db = try db_mod.DB.open(gpa, io, dir, db_mod.Options.forTests());
        defer db.close();
        var s = sql.SQL.init(db);
        try expectQuery(gpa, &s, "SELECT id, v FROM a ORDER BY id;", &.{ "1|x", "2|y" });
        try expectQuery(gpa, &s, "SELECT name, sql FROM sql_catalog;", &.{"a|CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)"});
    }
}

test "vector ddl validation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vec-ddl-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vec-ddl-001") catch {};
    }
    var s = sql.SQL.init(db);
    // Bare VECTOR without dims, zero dims, over-cap dims: all parse errors.
    try std.testing.expectError(error.UnexpectedToken, s.exec(gpa, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR);"));
    try std.testing.expectError(error.BadLiteral, s.exec(gpa, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(0));"));
    try std.testing.expectError(error.BadLiteral, s.exec(gpa, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(99999));"));
    // Vectors are never PKs and never carry non-NULL defaults.
    try std.testing.expectError(error.VectorPrimaryKey, s.exec(gpa, "CREATE TABLE t (e VECTOR(2) PRIMARY KEY);"));
    try std.testing.expectError(error.VectorPrimaryKey, s.exec(gpa, "CREATE TABLE t (id INTEGER, e VECTOR(2), PRIMARY KEY (e));"));
    try std.testing.expectError(error.VectorDefault, s.exec(gpa, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(2) DEFAULT '[1,2]');"));
    // Plain ordered indexes reject vector columns.
    try expectExec(gpa, &s, "CREATE TABLE t (id INTEGER PRIMARY KEY, e VECTOR(2));", 0);
    try std.testing.expectError(error.VectorPlainIndex, s.exec(gpa, "CREATE INDEX i ON t (e);"));
    try std.testing.expectError(error.VectorPlainIndex, s.exec(gpa, "CREATE UNIQUE INDEX u ON t (e);"));
}

test "vector insert validation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vec-ins-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vec-ins-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[1, 0]'), (2, NULL);", 2);
    // Wrong dims, garbage text, non-finite, wrong value kind: all loud.
    try std.testing.expectError(error.DimensionMismatch, s.exec(gpa, "INSERT INTO docs VALUES (3, '[1, 2, 3]');"));
    try std.testing.expectError(error.BadVector, s.exec(gpa, "INSERT INTO docs VALUES (3, 'nope');"));
    try std.testing.expectError(error.BadVector, s.exec(gpa, "INSERT INTO docs VALUES (3, '[nan, 0]');"));
    try std.testing.expectError(error.TypeMismatch, s.exec(gpa, "INSERT INTO docs VALUES (3, 42);"));
    // Table unchanged by the failed writes.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY id;", &.{ "1", "2" });
}

test "vector exact knn via order by distance" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vec-knn-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vec-knn-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]'), (4, '[3, 4]');", 4);
    // l2 (squared): [3,0]->9, [0,4]->16, [3,4]->25, [0,0]->0.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "2" });
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{ "1", "2", "3", "4" });
    // Alternate spellings agree on this dataset.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY L2_DISTANCE(emb, '[0,0]') LIMIT 1;", &.{"1"});
    // Cosine over a table holding a zero vector fails loudly (no silent 0.0).
    try std.testing.expectError(error.ZeroNorm, s.query(gpa, "SELECT id FROM docs ORDER BY cosine_distance(emb, '[1, 0]');"));
    // ...while on zero-free data it orders by angle: [3,0] first, then [3,4].
    try expectExec(gpa, &s, "CREATE TABLE ang (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO ang VALUES (1, '[0, 4]'), (2, '[3, 0]'), (3, '[3, 4]');", 3);
    try expectQuery(gpa, &s, "SELECT id FROM ang ORDER BY cosine_distance(emb, '[1, 0]');", &.{ "2", "3", "1" });
    // NULL vectors sort first (null < all) and never crash the metric.
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (5, NULL);", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1;", &.{"5"});
    // Query-side dim mismatch is loud, not silently wrong.
    try std.testing.expectError(error.DimensionMismatch, s.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[1,2,3]');"));
    // Unknown function names stay unknown (no prefix shadowing).
    try std.testing.expectError(error.UnknownFunction, s.query(gpa, "SELECT l2_dist(emb, '[0,0]') FROM docs;"));
}

test "vector catalog survives reopen" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const dir = "test-sql-vec-reopen-001";
    const cwd = std.Io.Dir.cwd();
    cwd.deleteTree(io, dir) catch {};
    try cwd.createDirPath(io, dir);
    {
        var db = try db_mod.DB.open(gpa, io, dir, db_mod.Options.forTests());
        var s = sql.SQL.init(db);
        try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));", 0);
        try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[1, 2, 3]');", 1);
        db.close(); // directory kept: catalog + SSTs stay on disk.
    }
    var db = try db_mod.DB.open(gpa, io, dir, db_mod.Options.forTests());
    defer {
        db.close();
        cwd.deleteTree(io, dir) catch {};
    }
    var s = sql.SQL.init(db);
    // Schema dims survived the roundtrip (wrong-dim insert still rejected),
    // and the row itself is intact with correct KNN order.
    try std.testing.expectError(error.DimensionMismatch, s.exec(gpa, "INSERT INTO docs VALUES (2, '[1, 2]');"));
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 2, 3]');", &.{"1"});
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (2, '[4, 5, 6]');", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[1, 2, 3]');", &.{ "1", "2" });
}

test "vector index ddl validation" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-ddl-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-ddl-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "CREATE TABLE plain (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    // Bad options are loud at parse time.
    try std.testing.expectError(error.BadLiteral, s.exec(gpa, "CREATE VECTOR INDEX i ON docs (emb) LISTS 0;"));
    try std.testing.expectError(error.BadLiteral, s.exec(gpa, "CREATE VECTOR INDEX i ON docs (emb) METRIC manhattan;"));
    try std.testing.expectError(error.BadLiteral, s.exec(gpa, "CREATE VECTOR INDEX i ON docs (emb) NPROBE 9 LISTS 4;"));
    try std.testing.expectError(error.UnexpectedToken, s.exec(gpa, "CREATE VECTOR INDEX i ON docs (emb) LISTS 4 LISTS 4;"));
    // Wrong column kinds are loud at plan time.
    try std.testing.expectError(error.NoSuchColumn, s.exec(gpa, "CREATE VECTOR INDEX i ON docs (nope);"));
    try std.testing.expectError(error.TypeMismatch, s.exec(gpa, "CREATE VECTOR INDEX i ON plain (v);"));
    try std.testing.expectError(error.TableNotFound, s.exec(gpa, "CREATE VECTOR INDEX i ON nope (e);"));
    // Duplicates respect IF NOT EXISTS.
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    try std.testing.expectError(error.IndexExists, s.exec(gpa, "CREATE VECTOR INDEX iv ON docs (emb);"));
    try expectExec(gpa, &s, "CREATE VECTOR INDEX IF NOT EXISTS iv ON docs (emb);", 0);
    // EXPLAIN shows the accelerated plan.
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;", &.{"Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)"});
}

test "vector ivf recall on clustered data" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-recall-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-recall-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    // Two tight integer clusters: x-axis 0..9 and the (100, y) column.
    // Queries sit at *.4 offsets so no two distances ever tie (std.sort
    // is not stable; ties would flake).
    var stmt: std.ArrayList(u8) = .empty;
    defer stmt.deinit(gpa);
    try stmt.appendSlice(gpa, "INSERT INTO docs VALUES ");
    var i: u32 = 0;
    while (i < 20) : (i += 1) {
        if (i > 0) try stmt.appendSlice(gpa, ", ");
        if (i < 10) {
            try stmt.print(gpa, "({d}, '[{d}, 0]')", .{ i, i });
        } else {
            try stmt.print(gpa, "({d}, '[100, {d}]')", .{ i, i });
        }
    }
    try stmt.append(gpa, ';');
    try expectExec(gpa, &s, stmt.items, 20);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1;", 0);
    // nprobe=1 on separated clusters: perfect recall, deterministic.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[4.4, 0]') LIMIT 3;", &.{ "4", "5", "3" });
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[100, 14.4]') LIMIT 2;", &.{ "14", "15" });
}

test "vector ivf with full nprobe equals exact search" {
    // Invariant: nprobe == lists scans every list, so IVF must return
    // byte-identical results to the exact path on ANY data.
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-exact-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-exact-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));", 0);
    var stmt: std.ArrayList(u8) = .empty;
    defer stmt.deinit(gpa);
    try stmt.appendSlice(gpa, "INSERT INTO docs VALUES ");
    var prng = std.Random.DefaultPrng.init(0xBE5);
    var rnd = prng.random();
    var i: u32 = 0;
    while (i < 40) : (i += 1) {
        if (i > 0) try stmt.appendSlice(gpa, ", ");
        try stmt.print(gpa, "({d}, '[{d}, {d}, {d}]')", .{ i, rnd.intRangeAtMost(i32, -50, 50), rnd.intRangeAtMost(i32, -50, 50), rnd.intRangeAtMost(i32, -50, 50) });
    }
    try stmt.append(gpa, ';');
    try expectExec(gpa, &s, stmt.items, 40);
    // Baseline without index (exact).
    const base = try s.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 7;");
    defer {
        var b = base;
        b.deinit();
    }
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4;", 0);
    const fast = try s.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 7;");
    defer {
        var f = fast;
        f.deinit();
    }
    try std.testing.expectEqual(base.rows.len, fast.rows.len);
    for (base.rows, fast.rows) |b, f| {
        const bs = try std.fmt.allocPrint(gpa, "{d}", .{b[0].integer});
        defer gpa.free(bs);
        const fs = try std.fmt.allocPrint(gpa, "{d}", .{f[0].integer});
        defer gpa.free(fs);
        try std.testing.expectEqualStrings(bs, fs);
    }
}

test "vector index maintenance on write/delete/update" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-maint-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-maint-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[50, 50]');", 2);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    // Insert-after-create is indexed (found with full nprobe).
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (3, '[0.1, 0]');", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "3" });
    // Update moves the posting: new position found, old one gone.
    try expectExec(gpa, &s, "UPDATE docs SET emb = '[51, 51]' WHERE id = 3;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[50, 50]') LIMIT 2;", &.{ "2", "3" });
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "2" });
    // Delete removes the posting.
    try expectExec(gpa, &s, "DELETE FROM docs WHERE id = 1;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{ "2", "3" });
}

test "vector planner fallbacks stay correct" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-fb-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-fb-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');", 3);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC cosine;", 0);
    // DESC: exact path, correct order.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') DESC;", &.{ "3", "2", "1" });
    // No LIMIT: exact path over all rows.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{ "1", "2", "3" });
    // Metric mismatch with the cosine index: exact l2 results.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "2" });
    // WHERE still filters (recall caveat documented; correctness kept).
    try expectQuery(gpa, &s, "SELECT id FROM docs WHERE id > 1 ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "2", "3" });
    // Matching cosine query accelerates (default lists=8, nprobe=4).
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY cosine_distance(emb, '[1,0]') LIMIT 1;", &.{"Vector IVF iv ON docs (emb, metric cosine, nprobe 2/2)"});
    // Non-matching shapes stay sequential.
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;", &.{"Seq Scan on docs"});
    // DISTINCT / GROUP BY never accelerate (pruning would change groups).
    try expectQuery(gpa, &s, "EXPLAIN SELECT DISTINCT id FROM docs ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;", &.{"Seq Scan on docs"});
    try expectQuery(gpa, &s, "EXPLAIN SELECT id, COUNT(*) FROM docs GROUP BY id ORDER BY l2_distance(emb, '[1,0]') LIMIT 1;", &.{"Seq Scan on docs"});
    // NULL transitions maintain postings both ways.
    try expectExec(gpa, &s, "UPDATE docs SET emb = NULL WHERE id = 2;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{ "2", "1", "3" });
    try expectExec(gpa, &s, "UPDATE docs SET emb = '[1, 0]' WHERE id = 2;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1;", &.{"1"});
}

test "vector index under transactions" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-txn-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-txn-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[0, 0]');", 1);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    // Buffered writes are visible to the txn's own IVF queries, invisible
    // outside; rollback retracts postings atomically with rows.
    try expectExec(gpa, &s, "BEGIN;", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (2, '[0.1, 0]');", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "2" });
    try expectExec(gpa, &s, "ROLLBACK;", 0);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{"1"});
    // ...and commit persists both.
    try expectExec(gpa, &s, "BEGIN;", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (2, '[0.1, 0]');", 1);
    try expectExec(gpa, &s, "COMMIT;", 0);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "2" });
    // FOR UPDATE never accelerates (locked set must be exact) but works.
    try expectExec(gpa, &s, "BEGIN;", 0);
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1 FOR UPDATE;", &.{"Seq Scan on docs"});
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 1 FOR UPDATE;", &.{"1"});
    try expectExec(gpa, &s, "COMMIT;", 0);
}

test "vector drop index and drop table clean postings" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-drop-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-drop-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[9, 9]');", 1);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    try expectExec(gpa, &s, "DROP INDEX iv;", 0);
    // Plan falls back, results still exact.
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1;", &.{"Seq Scan on docs"});
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]');", &.{"1"});
    // Recreate + drop table: stale postings must not haunt the next table.
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv2 ON docs (emb) LISTS 2;", 0);
    try expectExec(gpa, &s, "DROP TABLE docs;", 1);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (2, '[0, 0]');", 1);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv3 ON docs (emb) LISTS 2;", 0);
    // Old row 1's posting is gone: only the new row matches.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[9, 9]');", &.{"2"});
}

test "topk heap matches full sort on tie-free data" {
    // Invariant: heap path (small LIMIT) and full-sort path (huge LIMIT)
    // return byte-identical order on tie-free keys. Random vectors make
    // distance ties measure-zero; the test would flake otherwise.
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-topk-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-topk-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(3));", 0);
    var stmt: std.ArrayList(u8) = .empty;
    defer stmt.deinit(gpa);
    try stmt.appendSlice(gpa, "INSERT INTO docs VALUES ");
    var prng = std.Random.DefaultPrng.init(0x70A1);
    var rnd = prng.random();
    var i: u32 = 0;
    while (i < 40) : (i += 1) {
        if (i > 0) try stmt.appendSlice(gpa, ", ");
        try stmt.print(gpa, "({d}, '[{d}, {d}, {d}]')", .{ i, rnd.intRangeAtMost(i32, -500, 500), rnd.intRangeAtMost(i32, -500, 500), rnd.intRangeAtMost(i32, -500, 500) });
    }
    try stmt.append(gpa, ';');
    try expectExec(gpa, &s, stmt.items, 40);
    // LIMIT 5 of 40 rows: 5 <= 40/4, heap path. LIMIT 40: full sort.
    const heap = try s.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 5;");
    defer {
        var h = heap;
        h.deinit();
    }
    const full = try s.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 40;");
    defer {
        var f = full;
        f.deinit();
    }
    try std.testing.expectEqual(@as(usize, 5), heap.rows.len);
    for (heap.rows, 0..) |h, k| {
        try std.testing.expectEqual(full.rows[k][0].integer, h[0].integer);
    }
    // OFFSET also routes through the heap window correctly.
    const off = try s.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[7, -3, 11]') LIMIT 3 OFFSET 2;");
    defer {
        var o = off;
        o.deinit();
    }
    for (off.rows, 0..) |o, k| {
        try std.testing.expectEqual(full.rows[k + 2][0].integer, o[0].integer);
    }
}

test "vector reindex rebuilds over drifted data" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-reindex-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-reindex-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    // Index the EMPTY table (pseudo-centroids), then bulk-load two clusters.
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 NPROBE 1;", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (0, '[0, 0]'), (1, '[1, 0]'), (2, '[2, 0]'), (3, '[3, 0]'), (4, '[4, 0]'), (5, '[100, 0]'), (6, '[101, 0]'), (7, '[102, 0]'), (8, '[103, 0]'), (9, '[104, 0]');", 10);
    const pre = try s.query(gpa, "SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;");
    defer {
        var p = pre;
        p.deinit();
    }
    try std.testing.expectEqual(@as(usize, 3), pre.rows.len);
    try expectExec(gpa, &s, "REINDEX INDEX iv;", 0);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;", &.{ "2", "3", "1" });
    // REINDEX genuinely re-trained (not a no-op): the centroids image over
    // the bulk-loaded clusters differs from the empty-table pseudo-image.
    // Read it straight off the store (white-box, deterministic).
    {
        const fam = try vec_index.centroidsKey(gpa, "docs", "iv");
        defer gpa.free(fam);
        const got = try db.get(fam);
        defer if (got) |x| gpa.free(x);
        const img = got orelse return error.TestUnexpectedResult;
        const cents = try vec_index.decodeCentroids(gpa, img, 2, 2, .none);
        defer vec_index.freeCentroids(gpa, cents);
        // Fitted centroids separate the clusters (one x<50, one x>50);
        // pseudo-centroids from training seed draw both in [-1, 1].
        const lo = @min(cents[0][0], cents[1][0]);
        const hi = @max(cents[0][0], cents[1][0]);
        try std.testing.expect(lo < 50 and hi > 50);
    }
    // Errors: missing index, plain index, and txn rollback restores.
    try std.testing.expectError(error.NoSuchIndex, s.exec(gpa, "REINDEX INDEX nope;"));
    try expectExec(gpa, &s, "CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER);", 0);
    try expectExec(gpa, &s, "CREATE INDEX pi ON p (v);", 0);
    try std.testing.expectError(error.NotAVectorIndex, s.exec(gpa, "REINDEX INDEX pi;"));
    try expectExec(gpa, &s, "BEGIN;", 0);
    try expectExec(gpa, &s, "REINDEX INDEX iv;", 0);
    try expectExec(gpa, &s, "ROLLBACK;", 0);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[2.4, 0]') LIMIT 3;", &.{ "2", "3", "1" });
}

test "vector quantize sq8 end to end" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-quant-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-quant-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]'), (4, '[30, 40]');", 4);
    try std.testing.expectError(error.BadLiteral, s.exec(gpa, "CREATE VECTOR INDEX bad ON docs (emb) QUANTIZE pq;"));
    try expectExec(gpa, &s, "CREATE VECTOR INDEX ivq ON docs (emb) LISTS 2 QUANTIZE sq8;", 0);
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;", &.{"Vector IVF ivq ON docs (emb, metric l2, nprobe 2/2, quant sq8)"});
    // Quantized centroids still route correctly on separated data.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "2" });
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[30, 40]') LIMIT 1;", &.{"4"});
}

test "explain analyze reports actuals" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-analyze-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-analyze-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]'), (3, '[0, 4]');", 3);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    // Plan-only shape is unchanged (no Execution line).
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;", &.{"Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)"});
    // ANALYZE: plan + actual rows + vector candidates.
    const rs = try s.query(gpa, "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;");
    defer {
        var r = rs;
        r.deinit();
    }
    try std.testing.expectEqual(@as(usize, 3), rs.rows.len);
    var plan: ?[]const u8 = null;
    var exec_line: ?[]const u8 = null;
    var vec_line: ?[]const u8 = null;
    for (rs.rows) |row| {
        const t = row[0].text;
        if (std.mem.startsWith(u8, t, "Vector IVF")) plan = t;
        if (std.mem.startsWith(u8, t, "Execution: ")) exec_line = t;
        if (std.mem.startsWith(u8, t, "Vector: ")) vec_line = t;
    }
    try std.testing.expect(plan != null);
    try std.testing.expect(exec_line != null);
    // "Execution: 2 rows in <N>us" — tail must parse as "<int>us".
    try std.testing.expect(std.mem.startsWith(u8, exec_line.?, "Execution: 2 rows in "));
    const tail = exec_line.?["Execution: 2 rows in ".len..];
    try std.testing.expect(std.mem.endsWith(u8, tail, "us"));
    _ = try std.fmt.parseInt(i128, tail[0 .. tail.len - 2], 10);
    try std.testing.expect(vec_line != null);
    // Failing queries propagate the error, not a partial plan.
    try std.testing.expectError(error.DimensionMismatch, s.query(gpa, "EXPLAIN ANALYZE SELECT id FROM docs ORDER BY l2_distance(emb, '[1,2,3]');"));
}

test "sql_indexes view exposes vector params" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-idxview-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-idxview-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2), v INTEGER);", 0);
    try expectExec(gpa, &s, "CREATE UNIQUE INDEX ux ON docs (v);", 0);
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 4 METRIC cosine NPROBE 2 QUANTIZE sq8;", 0);
    // Legacy explicit-column shape is unchanged.
    try expectQuery(gpa, &s, "SELECT name, tbl, is_unique, cols FROM sql_indexes ORDER BY name;", &.{ "iv|docs|0|emb", "ux|docs|1|v" });
    // Vector params: NULL where not applicable.
    try expectQuery(gpa, &s, "SELECT name, kind, vmetric, vlists, vnprobe, vquant FROM sql_indexes ORDER BY name;", &.{ "iv|ivf|cosine|4|2|sq8", "ux|btree|NULL|NULL|NULL|NULL" });
}

test "vector index matches exact path with nulls present" {
    // Regression: NULL vectors sort first in ORDER BY distance, so an IVF
    // candidate scan must include them — otherwise indexed queries silently
    // drop rows the exact path returns first (wrong rows, not recall loss).
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var db = try openDb(gpa, io, "test-sql-vidx-null-001");
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io, "test-sql-vidx-null-001") catch {};
    }
    var s = sql.SQL.init(db);
    try expectExec(gpa, &s, "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));", 0);
    try expectExec(gpa, &s, "INSERT INTO docs VALUES (1, '[0, 0]'), (2, NULL), (3, '[3, 0]'), (4, NULL);", 4);
    // Exact baseline (no index yet): nulls first, then by distance.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{ "2", "4", "1", "3" });
    try expectExec(gpa, &s, "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2;", 0);
    // Indexed path must return the identical rows in the identical order.
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{ "2", "4", "1", "3" });
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 3;", &.{ "2", "4", "1" });
    try expectQuery(gpa, &s, "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 1;", &.{"Vector IVF iv ON docs (emb, metric l2, nprobe 2/2)"});
    // NULL transitions maintain the null list both ways.
    try expectExec(gpa, &s, "UPDATE docs SET emb = '[0.5, 0]' WHERE id = 2;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "4", "1" });
    try expectExec(gpa, &s, "UPDATE docs SET emb = NULL WHERE id = 1;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]') LIMIT 2;", &.{ "1", "4" });
    try expectExec(gpa, &s, "DELETE FROM docs WHERE id = 4;", 1);
    try expectQuery(gpa, &s, "SELECT id FROM docs ORDER BY l2_distance(emb, '[0, 0]');", &.{ "1", "2", "3" });
}
