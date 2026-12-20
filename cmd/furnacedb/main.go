// Command furnacedb is the FurnaceDB CLI (对应 Zig: src/main.zig).
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/summer-boythink/furnacedb/kv"
	"github.com/summer-boythink/furnacedb/sql"
)

var (
	errUsage       = errors.New("usage")
	errKeyNotFound = errors.New("key not found")
)

func usage(w io.Writer) {
	fmt.Fprintln(w, `usage:
  furnacedb put <dir> <key> <value>
  furnacedb get <dir> <key>
  furnacedb delete <dir> <key>
  furnacedb scan <dir> [prefix]
  furnacedb compact <dir> [start] [end]
  furnacedb checkpoint <dir> <dst>
  furnacedb ingest <dir> <file> [file...]
  furnacedb verify <dir>
  furnacedb dump <dir>
  furnacedb bench <dir> [n]
  furnacedb vecbench <dir> [n]
  furnacedb check <dir>
  furnacedb sql <dir> <statement...>`)
}

func main() {
	out := bufio.NewWriter(os.Stdout)
	err := run(os.Args, out)
	_ = out.Flush()
	if err == nil {
		return
	}
	if errors.Is(err, errUsage) {
		usage(os.Stderr)
		os.Exit(2)
	}
	if errors.Is(err, errKeyNotFound) {
		fmt.Fprintln(os.Stdout, "not found")
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func open(dir string) (*kv.DB, error) {
	return kv.Open(dir, kv.DefaultOptions())
}

func run(args []string, out io.Writer) error {
	if len(args) < 3 {
		return errUsage
	}
	cmd := args[1]
	dir := args[2]
	switch cmd {
	case "put":
		if len(args) != 5 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := db.Set([]byte(args[3]), []byte(args[4])); err != nil {
			return err
		}
		if _, err := io.WriteString(out, "ok\n"); err != nil {
			return err
		}
		return db.SyncAll()
	case "get":
		if len(args) != 4 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		v, err := db.Get([]byte(args[3]))
		if errors.Is(err, kv.ErrNotFound) {
			return errKeyNotFound
		}
		if err != nil {
			return err
		}
		if _, err := out.Write(v); err != nil {
			return err
		}
		if _, err := io.WriteString(out, "\n"); err != nil {
			return err
		}
		return db.SyncAll()
	case "delete":
		if len(args) != 4 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := db.Delete([]byte(args[3])); err != nil {
			return err
		}
		if _, err := io.WriteString(out, "ok\n"); err != nil {
			return err
		}
		return db.SyncAll()
	case "scan":
		if len(args) > 4 {
			return errUsage
		}
		var prefix []byte
		if len(args) == 4 {
			prefix = []byte(args[3])
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		it, err := db.NewIter(kv.IterOptions{Prefix: prefix})
		if err != nil {
			return err
		}
		defer it.Deinit()
		it.SeekToFirst()
		n := 0
		for it.Valid() {
			if _, err := fmt.Fprintf(out, "%s\t%s\n", it.Key(), it.Value()); err != nil {
				return err
			}
			n++
			it.Next()
		}
		if err := it.Err(); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "info: scanned %d keys\n", n)
		return db.SyncAll()
	case "compact":
		if len(args) != 3 && len(args) != 5 {
			return errUsage
		}
		var start, end []byte
		if len(args) == 5 {
			start = []byte(args[3])
			end = []byte(args[4])
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := db.Compact(start, end); err != nil {
			return err
		}
		if _, err := io.WriteString(out, "ok\n"); err != nil {
			return err
		}
		return db.SyncAll()
	case "checkpoint":
		if len(args) != 4 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := db.Checkpoint(args[3]); err != nil {
			return err
		}
		if _, err := io.WriteString(out, "ok\n"); err != nil {
			return err
		}
		return db.SyncAll()
	case "ingest":
		if len(args) < 4 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := db.Ingest(args[3:]); err != nil {
			return err
		}
		if _, err := io.WriteString(out, "ok\n"); err != nil {
			return err
		}
		return db.SyncAll()
	case "verify":
		if len(args) != 3 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		st, err := db.CheckLevels()
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(out, "ok: %d levels, %d files, %d entries\n", st.LevelsChecked, st.FilesChecked, st.EntriesChecked); err != nil {
			return err
		}
		return db.SyncAll()
	case "dump":
		if len(args) != 3 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		infos, err := db.SSTables()
		if err != nil {
			return err
		}
		for _, s := range infos {
			if _, err := fmt.Fprintf(out, "L%d #%d entries=%d bytes=%d [%s..%s]\n", s.Level, s.FileNum, s.NumEntries, s.SizeBytes, s.SmallestUser, s.LargestUser); err != nil {
				return err
			}
		}
		return db.SyncAll()
	case "bench":
		n := 10000
		if len(args) >= 4 {
			v, err := strconv.Atoi(args[3])
			if err != nil || v < 0 {
				return errUsage
			}
			n = v
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		t0 := time.Now()
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("bench-%08d", i)
			if err := db.Set([]byte(k), []byte("bench-value-padding-1234567890")); err != nil {
				return err
			}
		}
		t1 := time.Now()
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("bench-%08d", i)
			if _, err := db.Get([]byte(k)); err != nil && !errors.Is(err, kv.ErrNotFound) {
				return err
			}
		}
		t2 := time.Now()
		nn := n
		if nn < 1 {
			nn = 1
		}
		wNs := t1.Sub(t0).Nanoseconds()
		rNs := t2.Sub(t1).Nanoseconds()
		if _, err := fmt.Fprintf(out, "writes: %d ops in %dns (%dns/op)\nreads: %d ops in %dns (%dns/op)\n", n, wNs, wNs/int64(nn), n, rNs, rNs/int64(nn)); err != nil {
			return err
		}
		return db.SyncAll()
	case "vecbench":
		n := 2000
		if len(args) >= 4 {
			v, err := strconv.Atoi(args[3])
			if err != nil || v == 0 || v > 100000 {
				return errUsage
			}
			n = v
		}
		return runVecBench(dir, n, out)
	case "check":
		if len(args) != 3 {
			return errUsage
		}
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		m := db.GetMetrics()
		it, err := db.NewIter(kv.IterOptions{})
		if err != nil {
			return err
		}
		defer it.Deinit()
		it.SeekToFirst()
		n := 0
		for it.Valid() {
			n++
			it.Next()
		}
		if err := it.Err(); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(out, "keys: %d\nsst_files: %d\nflushes: %d\ncompactions: %d\nformat: %s\n", n, m.LiveSSTFiles, m.Flushes, m.Compactions, db.FormatMajorVersion().Name()); err != nil {
			return err
		}
		return db.SyncAll()
	case "sql":
		if len(args) < 4 {
			return errUsage
		}
		stmt := strings.Join(args[3:], " ")
		db, err := open(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		sqldb := sql.New(db)
		defer sqldb.Close()
		rs, qerr := sqldb.Query(stmt)
		if qerr != nil {
			// Query rejects non-SELECT singletons with ErrNotAQuery and
			// multi-statement scripts at parse time (ErrBadSQL). Both are
			// "anything else" and belong on the ExecScript path. Runtime
			// errors from a valid SELECT stay loud and are not re-run.
			if errors.Is(qerr, sql.ErrNotAQuery) || errors.Is(qerr, sql.ErrBadSQL) {
				cnt, err := sqldb.ExecScript(stmt)
				if err != nil {
					return err
				}
				if _, err := fmt.Fprintf(out, "ok: %d\n", cnt); err != nil {
					return err
				}
				return db.SyncAll()
			}
			return qerr
		}
		for i, c := range rs.Cols {
			if i > 0 {
				io.WriteString(out, "|")
			}
			io.WriteString(out, c.Name)
		}
		io.WriteString(out, "\n")
		for _, row := range rs.Rows {
			for i := range row {
				if i > 0 {
					io.WriteString(out, "|")
				}
				v := &row[i]
				switch v.Kind {
				case sql.ValueNull:
					io.WriteString(out, "NULL")
				case sql.ValueInteger:
					fmt.Fprintf(out, "%d", v.Integer)
				case sql.ValueReal:
					fmt.Fprintf(out, "%g", v.Real)
				case sql.ValueText:
					out.Write(v.Text)
				case sql.ValueBlob:
					for _, b := range v.Blob {
						fmt.Fprintf(out, "%02X", b)
					}
				case sql.ValueVec:
					rendered, err := sql.RenderVec(v.Vec)
					if err != nil {
						return err
					}
					out.Write(rendered)
				}
			}
			io.WriteString(out, "\n")
		}
		return db.SyncAll()
	default:
		return errUsage
	}
}

// runVecBench 对应 Zig cli vecbench：确定性召回/延迟矩阵。
func runVecBench(dir string, n int, out io.Writer) error {
	const dims = 8
	const lists = 8
	const k = 10
	const nq = 20
	db, err := open(dir)
	if err != nil {
		return err
	}
	defer db.Close()
	s := sql.New(db)
	if _, err := s.Exec("CREATE TABLE docs (id INTEGER PRIMARY KEY, emb VECTOR(8));"); err != nil {
		return err
	}
	rng := rand.New(rand.NewSource(0xBE4C4))
	var cents [8][8]float32
	for ci := range cents {
		cents[ci][ci%8] = 10
	}
	inserted := 0
	for inserted < n {
		var sb strings.Builder
		sb.WriteString("INSERT INTO docs VALUES ")
		batch := n - inserted
		if batch > 200 {
			batch = 200
		}
		for b := 0; b < batch; b++ {
			if b > 0 {
				sb.WriteString(", ")
			}
			c := &cents[rng.Intn(8)]
			fmt.Fprintf(&sb, "(%d, '[", inserted+b)
			for j := 0; j < dims; j++ {
				if j > 0 {
					sb.WriteString(", ")
				}
				fmt.Fprintf(&sb, "%g", float64(c[j]+(rng.Float32()-0.5)))
			}
			sb.WriteString("]')")
		}
		sb.WriteString(";")
		if _, err := s.Exec(sb.String()); err != nil {
			return err
		}
		inserted += batch
	}
	probes := make([]string, 0, nq)
	for q := 0; q < nq; q++ {
		var sb strings.Builder
		sb.WriteString("[")
		for j := 0; j < dims; j++ {
			if j > 0 {
				sb.WriteString(", ")
			}
			fmt.Fprintf(&sb, "%g", rng.Float64()*20-10)
		}
		sb.WriteString("]")
		probes = append(probes, sb.String())
	}
	baseline := make([][]int64, 0, nq)
	t0 := time.Now()
	for _, p := range probes {
		rs, err := s.Query(fmt.Sprintf("SELECT id FROM docs ORDER BY l2_distance(emb, '%s') LIMIT %d;", p, k))
		if err != nil {
			return err
		}
		ids := make([]int64, len(rs.Rows))
		for i, row := range rs.Rows {
			ids[i] = row[0].Integer
		}
		baseline = append(baseline, ids)
	}
	t1 := time.Now()
	if _, err := s.Exec("CREATE VECTOR INDEX iv ON docs (emb) LISTS 8;"); err != nil {
		return err
	}
	m := db.GetMetrics()
	candBefore := m.VecCandidates - 0
	hits, denom := 0, 0
	t2 := time.Now()
	for qi, p := range probes {
		got := k
		if len(baseline[qi]) < got {
			got = len(baseline[qi])
		}
		denom += got
		rs, err := s.Query(fmt.Sprintf("SELECT id FROM docs ORDER BY l2_distance(emb, '%s') LIMIT %d;", p, k))
		if err != nil {
			return err
		}
		for _, row := range rs.Rows {
			for _, want := range baseline[qi] {
				if row[0].Integer == want {
					hits++
					break
				}
			}
		}
	}
	t3 := time.Now()
	m2 := db.GetMetrics()
	if m2.VecIndexScans < nq {
		return errors.New("vector index unused")
	}
	exactUs := (t1.Sub(t0).Microseconds()) / nq
	ivfUs := (t3.Sub(t2).Microseconds()) / nq
	scans := m2.VecIndexScans
	if scans == 0 {
		scans = 1
	}
	cands := m2.VecCandidates - candBefore
	_ = cands
	fmt.Fprintf(out, "n,dims,lists,k,queries,recall_at_k,exact_us_per_q,ivf_us_per_q,candidates_per_q\n")
	fmt.Fprintf(out, "%d,%d,%d,%d,%d,%.4f,%d,%d,%d\n", n, dims, lists, k, nq, float64(hits)/float64(max(denom, 1)), exactUs, ivfUs, m2.VecCandidates/scans)
	return db.SyncAll()
}
