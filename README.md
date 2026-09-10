# pebble-zig

A Zig port of [cockroachdb/pebble](https://github.com/cockroachdb/pebble),
a LevelDB/RocksDB-inspired LSM key-value store. Written in zig-modern style
(explicit allocators, unmanaged collections, `std.Io`, Juicy Main).

Requires Zig 0.16.0+ (`minimum_zig_version = "0.16.0"`).

## Layout

- `src/keys.zig` — internal keys (`user ++ trailer`), sequence numbers, comparators
- `src/skiplist.zig`, `src/memtable.zig` — mutable in-memory store
- `src/wal.zig` — write-ahead log (32KB blocked, CRC-framed records)
- `src/sstable.zig` — sorted string tables (prefix compression, bloom filter, CRC)
- `src/manifest.zig` — 7-level version metadata + persistence
- `src/batch.zig` — atomic write batches (point/range/range-key/LogData ops)
- `src/iterator.zig`, `src/db.zig` — merging iterators, snapshots, flush/compaction
- `src/options.zig` — configuration and observability leaf types (no DB imports)
- `src/db_test.zig` — DB-level integration tests (public API only)
- `src/keyspan.zig` — range deletions + range keys
- `src/snappy.zig`, `src/lz4.zig`, `src/compression.zig` — block codecs
- `src/blob.zig` — large-value separation + GC
- `src/blockprop.zig`, `src/filecache.zig`, `src/filenames.zig` — table properties, handle cache, name parsing
- `src/comparer.zig`, `src/events.zig`, `src/vfs.zig` — pluggable comparer, listeners, VFS (disk + mem)
- `src/metamorphic.zig` — deterministic seeded conformance runner vs a reference model
- `src/raft_*.zig` — Raft consensus (toydb-inspired): replicated log, node
  state machine (election/replication/commit/ReadIndex), pebble-backed
  persistence + KV state machine with snapshots, deterministic cluster harness
- `src/main.zig` — `pebble-zig` CLI (`put/get/delete/scan/bench/check`)

## Build & test

```sh
zig build          # library + CLI -> zig-out/
zig build test     # unit tests (leak-checked)
zig build check    # typecheck only
zig build run      # run the CLI
./zig-out/bin/pebble-zig put /tmp/demo hello world
./zig-out/bin/pebble-zig get /tmp/demo hello
```

## Raft (toydb-inspired, in `src/raft_*.zig`)

Leader election, log replication, commit/apply, ReadIndex linearizable
reads, client forwarding with abort, snapshots with log compaction, and
crash recovery — all persisted in pebble itself under a reserved key prefix.
Timing is tick-based and transport is in-process, so clusters are fully
deterministic under test (`raft_cluster.zig`: election, replication,
kill/re-elect/restart, minority partition, snapshot catch-up).

Deliberate deltas vs toydb: `RequestID` is a counter (not UUID); client
requests carry `reply_to`, rewritten by forwarders so answers complete
exactly once locally (untracked arrivals are dropped); same-term leader
*claims* step down instead of panicking while same-term campaigns are
fast-denied (no spurious abdication); and snapshots exist (toydb has none).
Out of scope (as in toydb): membership changes, leases/pre-vote, snapshot
chunking. Real network transport exists as a separate layer
(`raft_codec.zig` wire format v1 + `raft_net.zig` loopback TCP mesh with
reconnect; loss-tolerant by Raft design, 64MB frame cap): the deterministic
simulator stays the primary tested path, live-socket clusters cover
elect/replicate/read/failover/restart end to end.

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
  `ensureEntries` (`BlockCache` caches raw table bytes).
- Supported extras beyond a minimal port: range-bounded `compact(start, end)`,
  `DeleteSized`, indexed-batch iteration, `DisableWAL`/`WALDir`/`ReadOnly`,
  Snappy+LZ4 table compression, blob value separation with GC, universal/FIFO
  compaction styles, parallel subcompactions, file/block caches, prefix +
  property-filtered iteration.
