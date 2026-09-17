# FurnaceDB (`furnacedb`)

A Zig LSM key-value store with SQL, snapshot-isolated transactions, Raft
consensus, and three replication protocols on top of the KV core — forked
from `pebble-zig` (a Zig port of [cockroachdb/pebble](https://github.com/cockroachdb/pebble)),
a LevelDB/RocksDB-inspired design. Written in zig-modern style (explicit
allocators, unmanaged collections, `std.Io`).

> Rename note (thorough-rename policy): the project, module (`furnace`),
> CLI (`furnacedb`), env seed (`FURNACE_SEED`), default merger
> (`furnace.DefaultAppend`) and blob magic (`__furnace_blob1`) were all
> renamed from their `pebble-*` predecessors. Databases written by
> pebble-zig are **not** forward-compatible (blob handles and merger names
> changed); SST numeric magic is unchanged.

Requires **Zig 0.16.0** (pinned; `minimum_zig_version = "0.16.0"`,
CI uses the same stable release — nightlies get purged, don't track them).

## Feature map

- **KV core**: internal keys (`user ++ trailer` with seq+kind), memtable
  (skiplist default, red-black tree via `Options.memtable_backend`),
  32KB-block CRC-framed WAL, SSTables (prefix compression, bloom filter, CRC),
  7-level versioned manifest, atomic batches, merging iterators + snapshots,
  flush/compaction (levelled/range/universal/FIFO, parallel subcompactions).
- **把它当库用之外的东西**: pluggable merger, `DeleteSized`, indexed-batch
  iteration, `DisableWAL`/`WALDir`/`ReadOnly`, file/block caches, prefix +
  property-filtered iteration, blob value separation with GC,
  Snappy/LZ4/Zstd block compression (Zstd via runtime `dlopen`).
- **SQL**: lexer/parser/executor — DDL/DML, `JOIN`, `GROUP BY`, `EXPLAIN`,
  `UNIQUE` secondary indexes, `BEGIN`/`COMMIT`/`ROLLBACK`, savepoints,
  `SELECT … FOR UPDATE`.
- **Transactions**: snapshot isolation with first-committer-wins conflicts,
  oldest-snapshot version GC, schema-conflict detection.
- **Distribution**: Raft consensus (election/replication/commit/ReadIndex,
  snapshots, deterministic simulator **plus** real TCP transport), and
  primary-backup / chain / sync replication over a shared journal.
- **Proven, not promised**: seeded chaos tests, hostile-input fuzzing battery,
  `kill -9` crash loop, metamorphic conformance runner.

## Layout

Source is split by feature block; each block only depends on blocks listed
above it (`kv` <- `txn`/`sql`, `kv` <- `replication`/`raft` via the `KvStore`
interface — see `src/kv/kv.zig`):

LSM core (`src/kv/`):

- `kv/keys.zig` — internal keys, sequence numbers, comparators
- `kv/skiplist.zig`, `kv/rbtree.zig`, `kv/memtable.zig` (+ `kv/backend.zig` selector) —
  mutable in-memory store with a pluggable ordered index (`Options.memtable_backend`:
  skiplist default, red-black tree alternative; identical contract, invariant-checked)
- `kv/wal.zig` — write-ahead log (32KB blocked, CRC-framed records)
- `kv/sstable.zig` — sorted string tables (prefix compression, bloom filter, CRC,
  on-demand block reads with scratch ring)
- `kv/manifest.zig` — 7-level version metadata + atomic persistence
- `kv/batch.zig` — atomic write batches (point/range/range-key/LogData ops)
- `kv/iterator.zig`, `kv/db.zig` — merging iterators, snapshots, flush/compaction
- `kv/compaction.zig` — pure file-building step (size-rolled SST images, chunking)
- `kv/kv.zig` — `KvStore` interface + DB adapter + memory fake (the seam upper
  layers program against instead of the concrete DB)
- `kv/keyspan.zig` — range deletions + range keys
- `kv/merger.zig` — pluggable merge operators (`Options.merger_name`)
- `kv/blob.zig` — large-value separation + GC

Compression (`src/kv/` too: `compression.zig` facade + `snappy`/`lz4`/`zstd`):

- `kv/snappy.zig`, `kv/lz4.zig` — self-contained codecs with heap tables
- `kv/zstd.zig` — runtime `dlopen` of system libzstd (no build-time dep);
  without libc/libzstd it cleanly reports `UnsupportedCompression`

Distribution (`src/raft/`, toydb-inspired):

- `raft/raft_types.zig`, `raft/raft_message.zig`, `raft/raft_log.zig` — types, envelopes, log
- `raft/raft_node.zig` — node state machine (election/replication/commit/ReadIndex,
  exact-once reply routing, no-spurious-abdication voting)
- `raft/raft_cluster.zig` — deterministic in-process harness (kill/restart/partition scripts)
- `raft/raft_store.zig`, `raft/raft_persist.zig` — furnace-backed state machine + persistence
- `raft/raft_codec.zig`, `raft/raft_net.zig` — wire format v1 + loopback TCP mesh
  (length-prefixed frames, 64MB cap, reconnect; loss-tolerant by Raft design)

Replication (`src/replication/`: `replication.zig` facade + `repl_core`/`chain`/`primary_backup`):

- roles with live lookup, tiered reads, lag accounting, receipts, failover
  preserving acknowledged writes; seeded chaos coverage

SQL (`src/sql/`) + transactions (`src/txn/`):

- `sql/sql_lex.zig`, `sql/sql_parse.zig`, `sql/sql_exec.zig` — SELECT/INSERT/
  UPDATE/DELETE, DDL, JOIN, GROUP BY, EXPLAIN, three-valued logic
- `txn/txn.zig` — snapshot-isolated transactions over the public API + SQL

Infra, options, tests:

- `kv/options.zig` — configuration leaf types (no DB imports)
- `kv/comparer.zig`, `kv/events.zig`, `kv/vfs.zig` — comparer, listeners, VFS (disk + mem)
- `kv/blockprop.zig`, `kv/filecache.zig`, `kv/filenames.zig` — properties, handle cache, names
- `kv/util.zig` — varint, CRC32C, bloom filter, seeded RNG (`FURNACE_SEED`)
- `kv/db_test.zig`, `sql/sql_test.zig` — integration tests (public API only)
- `kv/metamorphic.zig` — deterministic seeded conformance vs a reference model
- `src/hostile_test.zig` — hostile-input battery (truncation/garbage/overflow → `Corruption`, never panic/OOM)
- `src/main.zig` — the `furnacedb` CLI (12 verbs, testable `run()`)
- `src/root.zig` — library root (re-exports every block)

## Build & test

```sh
zig build          # library + CLI -> zig-out/
zig build test     # unit tests (leak-checked, 200+ cases)
zig build check    # typecheck only
zig build run      # run the CLI
zig fmt --check src/ build.zig   # CI enforces this
FURNACE_SEED=3 zig build test     # deterministic seed override (CI sweeps 1..6)
./scripts/crash-loop.sh 10       # kill -9 loop, batch-prefix assertions
python3 scripts/serve-docs.py    # docs site at http://127.0.0.1:8000/
```

CI (`.github/workflows/ci.yml`): `fmt` + `build test` + `build` on pinned
Zig 0.16.0; `crash-loop.sh 10`; seed matrix 1–6.

## CLI (12 verbs)

```sh
./zig-out/bin/furnacedb put /tmp/demo hello world
./zig-out/bin/furnacedb get /tmp/demo hello
./zig-out/bin/furnacedb delete /tmp/demo hello
./zig-out/bin/furnacedb scan /tmp/demo [prefix]
./zig-out/bin/furnacedb compact /tmp/demo [start] [end]
./zig-out/bin/furnacedb checkpoint /tmp/demo <dst>
./zig-out/bin/furnacedb ingest /tmp/demo <file> [file...]
./zig-out/bin/furnacedb verify /tmp/demo
./zig-out/bin/furnacedb dump /tmp/demo
./zig-out/bin/furnacedb bench /tmp/demo [n]
./zig-out/bin/furnacedb check /tmp/demo
./zig-out/bin/furnacedb sql /tmp/demo "SELECT * FROM t;"
```

## SQL quickstart

```sh
./zig-out/bin/furnacedb sql /tmp/sqldb "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);"
./zig-out/bin/furnacedb sql /tmp/sqldb "INSERT INTO t VALUES (1, 7), (2, 14);"
./zig-out/bin/furnacedb sql /tmp/sqldb "SELECT * FROM t WHERE v > 10 ORDER BY id;"
./zig-out/bin/furnacedb sql /tmp/sqldb "BEGIN; UPDATE t SET v = 21 WHERE id = 1; COMMIT;"
./zig-out/bin/furnacedb sql /tmp/sqldb "EXPLAIN SELECT * FROM t;"
```

Supports `JOIN … ON`, `GROUP BY`, `UNIQUE` indexes, savepoints,
`SELECT … FOR UPDATE`. No subqueries/outer joins (see `docs/21-*`).

## Transactions

Snapshot isolation over the public API (`src/txn/txn.zig`) and SQL:
`BEGIN` takes a snapshot, writes buffer privately, `COMMIT` runs
first-committer-wins conflict checks against everything committed after the
snapshot. Later committer aborts and retries. Old versions are GC'd once no
snapshot can see them. SI does **not** promise serializability (write skew
is possible) — see `docs/22-*`.

## Vectors (exact KNN + IVF index)

`VECTOR(n)` columns store validated embeddings (finite-only, fixed dims);
`l2_distance` / `cosine_distance` / `inner_product` accept columns or
`'[..]'` literals, `NULL` propagates, mismatches fail loudly:

```sh
./zig-out/bin/furnacedb sql /tmp/vdb "CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(2));"
./zig-out/bin/furnacedb sql /tmp/vdb "INSERT INTO docs VALUES (1, '[0, 0]'), (2, '[3, 0]');"
./zig-out/bin/furnacedb sql /tmp/vdb "SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
./zig-out/bin/furnacedb sql /tmp/vdb "CREATE VECTOR INDEX iv ON docs (emb) LISTS 2 METRIC l2 NPROBE 1;"
./zig-out/bin/furnacedb sql /tmp/vdb "EXPLAIN SELECT id FROM docs ORDER BY l2_distance(emb, '[0,0]') LIMIT 2;"
```

`CREATE VECTOR INDEX` trains seeded-deterministic IVF centroids over existing
rows and maintains postings transactionally on every write. Matching
`ORDER BY dist LIMIT` queries scan only `NPROBE` lists (see the `Vector IVF`
plan); anything else — `DESC`, no `LIMIT`, metric mismatch, `DISTINCT` /
`GROUP BY` / `FOR UPDATE` — falls back to the exact path with identical
results. Bulk-load before indexing for best recall; centroids are immutable
(no `REINDEX` yet). Layout: `src/vec/` (`vec_codec` + `vec_index`).

## Raft & replication

Two transports, one node implementation (`inbox`/`outbox`/`tick` is
transport-agnostic):

- **Deterministic simulator** (`raft_cluster.zig`): `tick`-driven, fully
  reproducible — the primary tested path (election, replication,
  kill/re-elect/restart, minority partition, snapshot catch-up, seeded chaos).
- **Real TCP** (`raft_codec.zig` + `raft_net.zig`): loopback mesh covering
  elect/replicate/read/failover/restart end to end; 64MB frame cap, so very
  large snapshots don't fit yet; no membership changes/TLS/backoff (see
  `.commit/1caac21-*`).

Deliberate deltas vs toydb: counter `RequestID` with `reply_to` rewriting for
exact-once local delivery; same-term claims step down instead of panicking;
snapshots exist. Picking between Raft / chain / primary-backup:
`docs/19-*` (shared journal, fail-stop assumption).

## Learning docs (start here if you're new)

- `junior-backend-guide.html` — 7-stage junior-backend roadmap (stages, labs,
  interview questions, graduation checklist), double-click to open.
- `docs/` (29 files) — course-style handbook: internals, labs, Raft, SQL,
  replication, crash forensics, FAQ.
- `.commit/` (38 notes) — **one design note per commit**: why, rejected
  alternatives, mechanism, bugs caught, verification, honest limits.
- `.data-structures/` + `.algorithms/` — 15+14 handbook pages with maps.
- `python3 scripts/serve-docs.py` — browsable site rendering every `.md`.

Convention: every `git commit` gets a `.commit/<shorthash>-<slug>.md`
explaining the design reasoning (see `.commit/README.md`).

## Scope notes (honest deltas vs upstream Pebble)

- **File formats are original** (SST footer/magic, WAL batch encoding, MANIFEST
  snapshot): databases are **not** interchangeable with Pebble or RocksDB files.
- **Merge operators are pluggable** (`Options.merger_name`, default
  comma-append); see `docs/pluggable-merger.md`. `DeleteSized` behaves as a
  tombstone; its size is recorded in the WAL only (advisory, unused by GC
  heuristics).
- **Iterators are detached snapshots** built at `newIter` time; `setBounds`
  only tightens (keys filtered at construction cannot come back).
- **Mostly single-threaded**: subcompaction chunk builds run on Io workers
  (deterministic ordered publish); no async flush. Block reads are hybrid:
  point lookups decode at most two blocks via a scratch ring (open only
  parses footer/filter/index); full scans still decode once via
  `ensureEntries`; decoded blocks are intentionally **not** cached yet.
- Supported extras beyond a minimal port: range-bounded `compact(start, end)`,
  `DeleteSized`, indexed-batch iteration, `DisableWAL`/`WALDir`/`ReadOnly`,
  Snappy/LZ4/Zstd table compression, blob value separation with GC,
  universal/FIFO compaction styles, parallel subcompactions, file/block caches,
  prefix + property-filtered iteration, SQL + SI transactions + UNIQUE indexes,
  Raft + 3 replication protocols, crash/chaos/hostile test batteries.
