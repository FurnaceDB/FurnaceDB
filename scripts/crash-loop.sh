#!/usr/bin/env bash
# Power-fault crash loop: random SIGKILL point, deterministic assertions.
#
# Invariants (must hold for EVERY kill point, including before the first
# write and after the last):
#  1. The database reopens cleanly (`verify` exits 0, SELECT works).
#  2. Batch prefix property: each multi-row INSERT is one atomic batch.
#     Batches are sequential, so for some K: batches [0..K] fully present,
#     batches (K..N] fully absent. A partial batch = torn commit = FAIL.
#  3. Every present row satisfies v == id*7 (no torn values).
#
# Usage: BIN=./target/release/furnacedb DIR=/tmp/crashdb ./scripts/crash-loop.sh [iters]
# Build first: cargo build --release --workspace

set -u
# Job control on: each background subshell gets its OWN process group
# (pgid == $!). The kill below must take the whole group — `kill -9 $WPID`
# alone only kills the subshell and ORPHANS the in-flight `$BIN sql` writer,
# which then races verify/select/rm -rf while sharing the fixed MANIFEST.tmp
# name (one rename consumes the other's temp file -> FileNotFound) and leaks
# writers across iterations. Kill the group, never just the parent.
set -m
BIN="${BIN:-./target/release/furnacedb}"
DIR="${DIR:-/tmp/crashdb}"
ITERS="${1:-10}"
BATCH=50
NBATCH=40

fail() { echo "CRASH-TEST FAIL: $1" >&2; exit 1; }

for ((i = 1; i <= ITERS; i++)); do
    rm -rf "$DIR"
    "$BIN" sql "$DIR" "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER);" >/dev/null \
        || fail "iter $i: setup failed"
    (
        b=0
        while [ $b -lt $NBATCH ]; do
            vals=""
            base=$((b * BATCH))
            for ((k = 0; k < BATCH; k++)); do
                id=$((base + k))
                vals="$vals($id,$((id * 7))),"
            done
            "$BIN" sql "$DIR" "INSERT INTO t VALUES ${vals%,};" >/dev/null 2>&1
            b=$((b + 1))
        done
    ) &
    WPID=$!
    sleep "0.$((RANDOM % 45 + 5))"
    # Negative PID = whole process group (see `set -m` above): the loop shell
    # AND any in-flight `$BIN sql` child die together. No writer may survive
    # past this point — that is the crash point the assertions assume.
    kill -9 -- -$WPID 2>/dev/null
    wait $WPID 2>/dev/null
    # SIGKILL is asynchronous: `wait` only reaps the loop subshell, while its
    # in-flight `$BIN sql` child (same process group) can still be exiting on
    # a loaded runner. Wait for the whole group to vanish before verify opens
    # the directory; otherwise the dying writer and verify can race on the
    # fixed MANIFEST.tmp name / CURRENT rewrite and fail with ENOENT.
    for ((w = 0; w < 500; w++)); do
        if ! kill -0 -- -$WPID 2>/dev/null; then
            break
        fi
        sleep 0.01
    done
    if kill -0 -- -$WPID 2>/dev/null; then
        fail "iter $i: writer process group survived SIGKILL"
    fi

    "$BIN" verify "$DIR" >/dev/null || fail "iter $i: verify failed"
    "$BIN" sql "$DIR" "SELECT id, v FROM t ORDER BY id;" > /tmp/crashrows.txt \
        || fail "iter $i: select failed"
    awk -v nb=$NBATCH -v bs=$BATCH '
        BEGIN { FS = "|" }
        NR == 1 { next }
        {
            id = $1 + 0; v = $2 + 0
            if ($1 != id || $2 != v) { print "non-numeric row:", $0 > "/dev/stderr"; exit 1 }
            if (v != id * 7) { print "torn value at id", id > "/dev/stderr"; exit 1 }
            if (id < 0 || id >= nb * bs) { print "out-of-range id", id > "/dev/stderr"; exit 1 }
            if (seen[id]++) { print "duplicate id", id > "/dev/stderr"; exit 1 }
        }
        END {
            # valid states: full x k then empty x (n-k). Anything else fails.
            phase = "full"
            for (b = 0; b < nb; b++) {
                p = 0
                for (k = 0; k < bs; k++) if (seen[b * bs + k]) p++
                if (p == bs) st = "full"; else if (p == 0) st = "empty"; else st = "PARTIAL"
                if (phase == "full") {
                    if (st == "full") continue
                    if (st == "empty") { phase = "empty"; continue }
                    print "PARTIAL batch", b > "/dev/stderr"; exit 1
                } else {
                    if (st == "empty") continue
                    print "HOLE: batch", b, "present after absent" > "/dev/stderr"; exit 1
                }
            }
        }
    ' /tmp/crashrows.txt || fail "iter $i: prefix property violated"
    echo "iter $i ok"
done
echo "ALL $ITERS ITERS PASSED"
