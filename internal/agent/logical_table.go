package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// parallel runs fn for 0..n-1 with several workers and stops at the first error.
func parallel(ctx context.Context, workers, n int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	next := make(chan int)
	var wg sync.WaitGroup
	for range min(workers, n) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				if err := fn(ctx, i); err != nil {
					cancel(err)
					return
				}
			}
		}()
	}
feed:
	for i := range n {
		select {
		case next <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(next)
	wg.Wait()
	return context.Cause(ctx)
}

// ---- backup ------------------------------------------------------------------

func (o *op) backupTables(ctx context.Context, src pgcopy.DB, r LogicalBackupRequest, m *LogicalManifest) error {
	o.step("list tables", 0)
	found, err := src.List(ctx, nil, r.Tables, pgcopy.ListOptions{})
	if err != nil {
		return err
	}
	lock := make([]pgcopy.Rel, len(found))
	for i, t := range found {
		lock[i] = t.Rel
	}
	snap, err := src.ExportSnapshot(ctx, lock)
	if err != nil {
		return err
	}
	defer snap.Close()
	m.Snapshot = time.Now().UTC()
	tables, err := src.List(ctx, snap, lock, pgcopy.ListOptions{})
	if err != nil {
		return err
	}
	for _, t := range tables {
		m.SourceBytes += t.Size
	}

	// The definitions of the whole database: a table can need types,
	// functions and roles that pg_dump -t leaves out. Without data, so small.
	o.step("definitions", 0)
	size, err := writeStored(filepath.Join(o.l.dir(m.ID), "schema.tmp"), o.conn.Cipher, false, func(w io.Writer) error {
		cmd := src.Tool(ctx, src.Name, "pg_dump", "--format=custom", "--schema-only", "--snapshot="+snap.ID, "--exclude-schema=_timescaledb_*", "--no-subscriptions", "--no-publications")
		return runTool(cmd, nil, w)
	}, func() string { return filepath.Join(o.l.dir(m.ID), "schema.dump") })
	if err != nil {
		return fmt.Errorf("dump the definitions: %w", err)
	}
	m.StoredBytes, m.NewBytes = size, size

	type job struct{ t, p int }
	var jobs []job
	for i, t := range tables {
		m.Tables = append(m.Tables, &TableBackup{Table: t, Stored: make([]StoredPiece, len(t.Pieces)), Slices: o.chunkSlices(ctx, src, t)})
		for p := range t.Pieces {
			jobs = append(jobs, job{i, p})
		}
	}
	// Big pieces first, so that no worker ends alone with the largest one.
	slices.SortStableFunc(jobs, func(a, b job) int {
		return int(min(max(tables[b.t].Pieces[b.p].Size-tables[a.t].Pieces[a.p].Size, -1), 1))
	})
	o.step("copy data", m.SourceBytes)
	var mu sync.Mutex
	seen := map[string]bool{}
	err = parallel(ctx, r.Workers, len(jobs), func(ctx context.Context, i int) error {
		tb, p := m.Tables[jobs[i].t], jobs[i].p
		dw := pgcopy.NewDigestWriter()
		size, err := writeStored(filepath.Join(o.l.B.path(o.l.work()), fmt.Sprintf("piece-%d", i)), o.conn.Cipher, true, func(w io.Writer) error {
			return src.CopyOut(ctx, snap, tb.Table, tb.Pieces[p], io.MultiWriter(dw, w))
		}, func() string {
			dst := o.l.piecePath(dw.SHA256(), m.Encrypted)
			if _, err := os.Stat(dst); err == nil {
				return ""
			}
			return dst
		})
		if err != nil {
			return err
		}
		sp := StoredPiece{SHA256: dw.SHA256(), Size: size, Digest: dw.Digest()}
		fresh := true
		if fi, err := os.Stat(o.l.piecePath(sp.SHA256, m.Encrypted)); err == nil && fi.ModTime().Before(m.Started) {
			sp.Size, fresh = fi.Size(), false
		}
		mu.Lock()
		if !seen[sp.SHA256] {
			seen[sp.SHA256] = true
			m.StoredBytes += sp.Size
			if fresh {
				m.NewBytes += sp.Size
			}
		}
		tb.Stored[p] = sp
		mu.Unlock()
		o.progress(tb.Pieces[p].Size)
		return nil
	})
	if err != nil {
		return err
	}
	for _, t := range m.Tables {
		for _, s := range t.Stored {
			t.Digest.Add(s.Digest)
		}
		m.Rows += t.Digest.Rows
	}
	o.logf("copied %d tables in %d pieces: %d rows, %s in the database, %s stored (%s new)", len(m.Tables), len(jobs), m.Rows, bytesText(m.SourceBytes), bytesText(m.StoredBytes), bytesText(m.NewBytes))
	return nil
}

// ---- definitions -------------------------------------------------------------

// tableDDL is one table's definition for its new place.
type tableDDL struct {
	into      pgcopy.Rel
	pre, post string
	// after are its foreign keys and triggers, for the original name.
	after []string
}

// loadDefinitions restores the backup's definitions into database db of the
// throwaway PostgreSQL. Objects that cannot exist there (a continuous
// aggregate without its internal tables) are skipped; the selected tables
// must exist.
func (o *op) loadDefinitions(ctx context.Context, m *LogicalManifest, db string, tables []*TableBackup) error {
	o.step("definitions", 0)
	r, err := openStored(filepath.Join(o.l.dir(m.ID), "schema.dump"), o.cipher(m), false)
	if err != nil {
		return err
	}
	raw, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		return fmt.Errorf("definitions: %w", err)
	}
	if err := o.workFile("schema.dump", raw); err != nil {
		return err
	}
	d := o.scratchDB(db)
	// pg_restore exits with 1 when it skipped something.
	rerr := runTool(d.Tool(ctx, db, "pg_restore", "--dbname="+connName(db), "--no-tablespaces", "--no-publications", "--no-subscriptions", "/work/schema.dump"), nil, io.Discard)
	for _, t := range tables {
		out, err := d.Query(ctx, "SELECT pg_catalog.to_regclass("+quoteLiteral(t.SQL())+") IS NOT NULL;")
		if err != nil {
			return err
		}
		if out != "t" {
			return fmt.Errorf("the definition of %s cannot be created: %v", t.Rel, rerr)
		}
	}
	return nil
}

// connName is a database name for a -d option, which reads "a=b" as a
// connection string.
func connName(db string) string {
	return "dbname='" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(db) + "'"
}

// cipher is the passphrase for m's files.
func (o *op) cipher(m *LogicalManifest) string {
	if m.Encrypted {
		return o.conn.Cipher
	}
	return ""
}

// relocate moves the empty tables of scratch database db into new schemas
// (named by schemaFor), without foreign keys and triggers, and returns their
// definitions there. PostgreSQL itself rewrites every name this way.
func (o *op) relocate(ctx context.Context, db string, tables []*TableBackup, schemaFor func(string) string) ([]tableDDL, error) {
	d := o.scratchDB(db)
	out := make([]tableDDL, len(tables))
	// Read all of them first: moving a table drops the foreign keys that point to it.
	extras := make([][]string, len(tables))
	for i, t := range tables {
		if err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(q ORDER BY o, q), '[]') FROM (
 SELECT 1 AS o, pg_catalog.format('ALTER TABLE %s ADD CONSTRAINT %I %s', `+quoteLiteral(t.SQL())+`, conname, pg_catalog.pg_get_constraintdef(oid)) AS q
   FROM pg_catalog.pg_constraint WHERE conrelid = `+quoteLiteral(t.SQL())+`::pg_catalog.regclass AND contype = 'f' AND conparentid = 0
 UNION ALL SELECT 2, pg_catalog.pg_get_triggerdef(g.oid) FROM pg_catalog.pg_trigger g JOIN pg_catalog.pg_proc p ON p.oid = g.tgfoid JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE g.tgrelid = `+quoteLiteral(t.SQL())+`::pg_catalog.regclass AND NOT g.tgisinternal AND g.tgparentid = 0 AND n.nspname !~ '^_timescaledb_') x;`, &extras[i]); err != nil {
			return nil, err
		}
	}
	made := map[string]bool{}
	for i, t := range tables {
		schema := schemaFor(t.Schema)
		into := pgcopy.Rel{Schema: schema, Name: t.Name}
		var sql strings.Builder
		sql.WriteString("SET client_min_messages = error;\n")
		if !made[schema] {
			made[schema] = true
			sql.WriteString("CREATE SCHEMA " + quoteIdent(schema) + ";\n")
		}
		fmt.Fprintf(&sql, `DO $pgf$ DECLARE r record; BEGIN
 FOR r IN SELECT c.oid::pg_catalog.regclass AS t, k.conname FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
   WHERE k.contype = 'f' AND k.conparentid = 0 AND (k.conrelid = %[1]s::pg_catalog.regclass OR k.confrelid = %[1]s::pg_catalog.regclass) LOOP
  EXECUTE pg_catalog.format('ALTER TABLE %%s DROP CONSTRAINT %%I', r.t, r.conname); END LOOP;
 FOR r IN SELECT tgname FROM pg_catalog.pg_trigger WHERE tgrelid = %[1]s::pg_catalog.regclass AND NOT tgisinternal AND tgparentid = 0 LOOP
  EXECUTE pg_catalog.format('DROP TRIGGER %%I ON %%s', r.tgname, %[1]s); END LOOP;
 FOR r IN SELECT %[1]s::pg_catalog.regclass AS t UNION SELECT relid FROM pg_catalog.pg_partition_tree(%[1]s::pg_catalog.regclass) LOOP
  EXECUTE pg_catalog.format('ALTER TABLE %%s SET SCHEMA %%I', r.t, %[2]s); END LOOP;
END $pgf$;`, quoteLiteral(t.SQL()), quoteLiteral(schema))
		if _, err := d.Query(ctx, sql.String()); err != nil {
			return nil, fmt.Errorf("prepare the definition of %s: %w", t.Rel, err)
		}
		dump := func(section string) (string, error) {
			var b strings.Builder
			err := runTool(d.Tool(ctx, db, "pg_dump", "--schema-only", "--section="+section, "--no-publications", "--no-subscriptions", "--no-tablespaces",
				"--table-and-children="+quoteIdent(into.Schema)+"."+quoteIdent(into.Name)), nil, &b)
			return b.String(), err
		}
		x := tableDDL{into: into, after: extras[i]}
		var err error
		if x.pre, err = dump("pre-data"); err != nil {
			return nil, err
		}
		if x.post, err = dump("post-data"); err != nil {
			return nil, err
		}
		out[i] = x
	}
	return out, nil
}

// timescaleFunc finds the schema of one of TimescaleDB's internal functions,
// which moved between versions; "" when there is none.
func timescaleFunc(ctx context.Context, d pgcopy.DB, name string) string {
	s, err := d.Query(ctx, `SELECT pg_catalog.quote_ident(n.nspname) FROM pg_catalog.pg_proc f JOIN pg_catalog.pg_namespace n ON n.oid = f.pronamespace WHERE f.proname = `+quoteLiteral(name)+` AND n.nspname ~ '^_timescaledb_' ORDER BY n.nspname = '_timescaledb_functions' DESC LIMIT 1;`)
	if err != nil {
		return ""
	}
	return s
}

// chunkSlices returns the bounds of t's chunks. They only make a restore
// faster, so an error does not matter.
func (o *op) chunkSlices(ctx context.Context, d pgcopy.DB, t *pgcopy.Table) []json.RawMessage {
	if t.Hyper == nil {
		return nil
	}
	fn := timescaleFunc(ctx, d, "show_chunk")
	if fn == "" {
		return nil
	}
	var out []json.RawMessage
	if err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(s.slices), '[]') FROM timescaledb_information.chunks k, `+fn+`.show_chunk(pg_catalog.format('%I.%I', k.chunk_schema, k.chunk_name)::pg_catalog.regclass) s
WHERE k.hypertable_schema = `+quoteLiteral(t.Schema)+` AND k.hypertable_name = `+quoteLiteral(t.Name)+`;`, &out); err != nil {
		return nil
	}
	return out
}

// makeChunks creates the chunks before the data comes: a transaction that
// creates a chunk blocks every other one that needs a new chunk of the table
// until it ends, so parallel loads would run one after the other. What is not
// created here, the load creates.
func (o *op) makeChunks(ctx context.Context, d pgcopy.DB, into pgcopy.Rel, bounds []json.RawMessage) {
	if len(bounds) == 0 {
		return
	}
	fn := timescaleFunc(ctx, d, "create_chunk")
	if fn == "" {
		return
	}
	var sql strings.Builder
	for _, b := range bounds {
		fmt.Fprintf(&sql, "SELECT 1 FROM %s.create_chunk(%s, %s);\n", fn, quoteLiteral(into.SQL()), quoteLiteral(string(b)))
	}
	if _, err := d.Query(ctx, sql.String()); err != nil && o.l.B.Log != nil {
		o.l.B.Log.Info("chunks not created before the load", "table", into.String(), "err", err)
	}
}

// ---- load --------------------------------------------------------------------

type loadJob struct{ table, piece int }

// loadTables creates the tables on dst, loads the chosen pieces (nil: all of
// them), compares every table with the backup, and returns the rows loaded.
func (o *op) loadTables(ctx context.Context, m *LogicalManifest, dst pgcopy.DB, tables []*TableBackup, ddl []tableDDL, only map[loadJob]bool, workers int) (int64, error) {
	ts, err := dst.TimescaleSchema(ctx)
	if err != nil {
		return 0, err
	}
	schemas := map[string]bool{}
	for i, t := range tables {
		if !schemas[ddl[i].into.Schema] {
			schemas[ddl[i].into.Schema] = true
			if _, err := dst.Query(ctx, "CREATE SCHEMA "+quoteIdent(ddl[i].into.Schema)+";"); err != nil {
				return 0, err
			}
		}
		if _, err := dst.Query(ctx, ddl[i].pre); err != nil {
			return 0, fmt.Errorf("create %s: %w", t.Rel, err)
		}
		if t.Hyper == nil {
			continue
		}
		if ts == "" {
			return 0, fmt.Errorf("%s is a hypertable and database %s has no timescaledb extension", t.Rel, dst.Name)
		}
		// Unique indexes cannot be added to a hypertable once it has
		// compressed chunks, so its indexes come before the data; and before
		// create_hypertable, which refuses pg_dump's ALTER TABLE ONLY after it.
		if _, err := dst.Query(ctx, ddl[i].post+"\n"+strings.Join(t.Hyper.CreateSQL(ts, ddl[i].into), ";\n")+";"); err != nil {
			return 0, fmt.Errorf("create hypertable %s: %w", t.Rel, err)
		}
		if sql := t.Hyper.CompressionSQL(ddl[i].into); sql != "" {
			if _, err := dst.Query(ctx, sql+";"); err != nil {
				return 0, fmt.Errorf("compression settings of %s: %w", t.Rel, err)
			}
		}
	}

	if only == nil {
		o.step("create chunks", 0)
		for i, t := range tables {
			o.makeChunks(ctx, dst, ddl[i].into, t.Slices)
		}
	}

	var jobs []loadJob
	var total int64
	want := make([]pgcopy.Digest, len(tables))
	for i, t := range tables {
		for p := range t.Pieces {
			if only != nil && !only[loadJob{i, p}] {
				continue
			}
			jobs = append(jobs, loadJob{i, p})
			total += t.Pieces[p].Size
			want[i].Add(t.Stored[p].Digest)
		}
	}
	into := make([]pgcopy.Rel, len(ddl))
	for i := range ddl {
		into[i] = ddl[i].into
	}
	quiet, err := o.holdAutovacuum(ctx, dst, into)
	if err != nil {
		return 0, err
	}
	o.step("load data", total)
	unthrottle := o.throttle()
	err = parallel(ctx, workers, len(jobs), func(ctx context.Context, n int) error {
		t, piece := tables[jobs[n].table], tables[jobs[n].table].Pieces[jobs[n].piece]
		into := ddl[jobs[n].table].into
		sp := t.Stored[jobs[n].piece]
		f, err := o.openPiece(m, sp)
		if err != nil {
			return fmt.Errorf("%s: %w", piece, err)
		}
		defer f.Close()
		dw := pgcopy.NewDigestWriter()
		r := &errReader{r: f}
		if err := dst.CopyIn(ctx, pgcopy.Load{Into: into, Columns: t.CopyColumns()}, io.TeeReader(r, dw)); r.err != nil && ctx.Err() == nil {
			return &damagedPiece{sha: sp.SHA256, of: piece.String(), why: r.err}
		} else if err != nil {
			return err
		}
		if dw.SHA256() != sp.SHA256 {
			return &damagedPiece{sha: sp.SHA256, of: piece.String()}
		}
		if piece.Compressed && piece.Kind == pgcopy.PieceRange {
			if err := dst.CompressRange(ctx, ts, into, piece, o.compressTurn); err != nil {
				return fmt.Errorf("compress %s: %w", piece, err)
			}
		}
		o.progress(piece.Size)
		return nil
	})
	unthrottle()
	if err != nil {
		return 0, err
	}

	if err := o.markLoaded(ctx, dst, into); err != nil {
		return 0, err
	}
	if err := alterEach(ctx, dst, quiet, "RESET (autovacuum_enabled)"); err != nil {
		return 0, err
	}
	o.step("indexes and constraints", 0)
	err = parallel(ctx, o.indexWorkers(workers), len(tables), func(ctx context.Context, i int) error {
		var sql strings.Builder
		sql.WriteString("SET maintenance_work_mem = '512MB';\n")
		if tables[i].Hyper == nil {
			sql.WriteString(o.apart(ddl[i].post) + "\n")
		}
		for _, s := range tables[i].Sequences {
			if s.Last != nil {
				fmt.Fprintf(&sql, "SELECT pg_catalog.setval(%s, %d);\n", quoteLiteral(pgcopy.Rel{Schema: ddl[i].into.Schema, Name: s.Name}.SQL()), *s.Last)
			}
		}
		sql.WriteString("ANALYZE " + ddl[i].into.SQL() + ";\n")
		if _, err := dst.Query(ctx, sql.String()); err != nil {
			return fmt.Errorf("indexes and constraints of %s: %w", tables[i].Rel, err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}

	// Read everything back and compare.
	sel := make([]pgcopy.Rel, len(tables))
	index := map[pgcopy.Rel]int{}
	for i := range tables {
		sel[i], index[ddl[i].into] = ddl[i].into, i
	}
	back, err := dst.List(ctx, nil, sel, pgcopy.ListOptions{})
	if err != nil {
		return 0, err
	}
	type check struct {
		t *pgcopy.Table
		p pgcopy.Piece
	}
	var checks []check
	total = 0
	for _, t := range back {
		for _, p := range t.Pieces {
			checks = append(checks, check{t, p})
			total += p.Size
		}
	}
	o.step("compare with the backup", total)
	got := make([]pgcopy.Digest, len(tables))
	var mu sync.Mutex
	err = parallel(ctx, workers, len(checks), func(ctx context.Context, i int) error {
		dw := pgcopy.NewDigestWriter()
		if err := dst.CopyOut(ctx, nil, checks[i].t, checks[i].p, dw); err != nil {
			return err
		}
		mu.Lock()
		got[index[checks[i].t.Rel]].Add(dw.Digest())
		mu.Unlock()
		o.progress(checks[i].p.Size)
		return nil
	})
	if err != nil {
		return 0, err
	}
	var rows int64
	for i, t := range tables {
		if !got[i].Same(want[i]) {
			return 0, fmt.Errorf("%s differs after the restore: %d rows (sum %s) in the backup, %d rows (sum %s) restored", t.Rel, want[i].Rows, want[i].Sum, got[i].Rows, got[i].Sum)
		}
		rows += got[i].Rows
	}
	return rows, nil
}

// ---- restore test ------------------------------------------------------------

// testTables restores into a throwaway PostgreSQL: every definition, and all
// data up to limit bytes (random pieces, at least one per table, beyond it).
func (o *op) testTables(ctx context.Context, m *LogicalManifest, t *LogicalTest, limit int64, workers int) error {
	return o.l.setAside(m, o.loadTest(ctx, m, t, limit, workers))
}

// setAside renames the piece that a test found damaged. A backup writes only
// pieces that the store does not have, so every later one would refer to it.
func (l *Logical) setAside(m *LogicalManifest, err error) error {
	var d *damagedPiece
	if !errors.As(err, &d) {
		return err
	}
	p := l.piecePath(d.sha, m.Encrypted)
	if rerr := os.Rename(p, p+damagedSuffix); rerr != nil {
		return fmt.Errorf("%w (it cannot be put aside: %v)", err, rerr)
	}
	return fmt.Errorf("%w. It is put aside, so the next backup stores it again", err)
}

func (o *op) loadTest(ctx context.Context, m *LogicalManifest, t *LogicalTest, limit int64, workers int) error {
	o.step("start a separate PostgreSQL for the restore test", 0)
	if err := o.startScratch(ctx, m.Info, "definitions"); err != nil {
		return err
	}
	defer o.stopScratch()
	if err := o.loadDefinitions(ctx, m, "definitions", m.Tables); err != nil {
		return err
	}
	// The target has the same types and functions, as the cluster would.
	if _, err := o.scratchDB("postgres").Query(ctx, "CREATE DATABASE restored TEMPLATE definitions;"); err != nil {
		return err
	}
	ddl, err := o.relocate(ctx, "definitions", m.Tables, func(s string) string { return short(s, "_restored") })
	if err != nil {
		return err
	}
	only := samplePieces(m.Tables, limit)
	for _, x := range m.Tables {
		t.Total += len(x.Pieces)
	}
	t.Tested = len(only)
	t.Rows, err = o.loadTables(ctx, m, o.scratchDB("restored"), m.Tables, ddl, only, workers)
	if err != nil {
		return err
	}
	if t.Tested == t.Total {
		return nil
	}
	return o.readPieces(ctx, m, only, workers)
}

// damagedPiece is a stored piece that cannot be read back as it was written.
type damagedPiece struct {
	sha, of string
	why     error
}

func (d *damagedPiece) Error() string {
	s := "the stored data of " + d.of + " is damaged"
	if d.why != nil {
		s += ": " + d.why.Error()
	}
	return s
}

func (d *damagedPiece) Unwrap() error { return d.why }

// errReader remembers why its reader failed.
type errReader struct {
	r   io.Reader
	err error
}

func (e *errReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil && err != io.EOF {
		e.err = err
	}
	return n, err
}

// openPiece opens a stored piece, whose file exists or is known to be damaged.
func (o *op) openPiece(m *LogicalManifest, sp StoredPiece) (io.ReadCloser, error) {
	p := o.l.piecePath(sp.SHA256, m.Encrypted)
	r, err := openStored(p, o.cipher(m), true)
	var file *os.PathError
	switch {
	case err == nil:
		return r, nil
	case !errors.As(err, &file): // it opens, but does not begin like a stored piece
		return nil, &damagedPiece{sha: sp.SHA256, of: "piece " + sp.SHA256, why: err}
	case errors.Is(err, os.ErrNotExist):
		if _, serr := os.Stat(p + damagedSuffix); serr == nil {
			return nil, errors.New("the stored data is damaged; the next backup stores it again if the table still has these rows")
		}
	}
	return nil, err
}

func (o *op) stopScratch() {
	_ = o.l.docker(context.Background(), "rm", "-f", o.l.B.own(logicalScratch)).Run()
	_ = os.RemoveAll(o.l.B.path(o.l.work() + "/scratch"))
}

// samplePieces picks one random piece of every table, then random others
// while they fit into limit. Over time every piece is tested.
func samplePieces(tables []*TableBackup, limit int64) map[loadJob]bool {
	only := map[loadJob]bool{}
	var rest []loadJob
	for i, t := range tables {
		if len(t.Pieces) == 0 {
			continue
		}
		first := rand.IntN(len(t.Pieces))
		for p := range t.Pieces {
			if p == first {
				only[loadJob{i, p}] = true
				limit -= t.Pieces[p].Size
			} else {
				rest = append(rest, loadJob{i, p})
			}
		}
	}
	rand.Shuffle(len(rest), func(a, b int) { rest[a], rest[b] = rest[b], rest[a] })
	for _, j := range rest {
		if s := tables[j.table].Pieces[j.piece].Size; s <= limit {
			only[j] = true
			limit -= s
		}
	}
	return only
}

// readPieces reads the stored pieces that were not loaded and compares their
// hashes, so every byte of the backup is known to be readable.
func (o *op) readPieces(ctx context.Context, m *LogicalManifest, except map[loadJob]bool, workers int) error {
	var todo []StoredPiece
	var total int64
	for i, t := range m.Tables {
		for p, s := range t.Stored {
			if !except[loadJob{i, p}] {
				todo = append(todo, s)
				total += s.Size
			}
		}
	}
	o.step("read the rest of the backup", total)
	return parallel(ctx, workers, len(todo), func(ctx context.Context, i int) error {
		r, err := o.openPiece(m, todo[i])
		if err != nil {
			return err
		}
		defer r.Close()
		dw := pgcopy.NewDigestWriter()
		if _, err := io.Copy(dw, ctxReader{ctx, r}); err != nil && ctx.Err() != nil {
			return err
		} else if err != nil {
			return &damagedPiece{sha: todo[i].SHA256, of: "piece " + todo[i].SHA256, why: err}
		}
		if dw.SHA256() != todo[i].SHA256 || !dw.Digest().Same(todo[i].Digest) {
			return &damagedPiece{sha: todo[i].SHA256, of: "piece " + todo[i].SHA256}
		}
		o.progress(todo[i].Size)
		return nil
	})
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// ---- restore into the cluster ------------------------------------------------

func (o *op) restoreTablesLive(ctx context.Context, m *LogicalManifest, r LogicalRestoreRequest) error {
	tables := m.Tables
	if len(r.Tables) > 0 {
		tables = nil
		for _, w := range r.Tables {
			i := slices.IndexFunc(m.Tables, func(t *TableBackup) bool { return t.Rel == w })
			if i < 0 {
				return fmt.Errorf("the backup has no table %s", w)
			}
			tables = append(tables, m.Tables[i])
		}
	}
	name := r.Database
	if name == "" {
		name = m.Database
	}
	dst := o.db(name)
	if err := o.needRoles(ctx, m); err != nil {
		return err
	}
	var plan []replacePlan
	if r.Mode == RestoreReplace {
		var err error
		if plan, err = o.planReplace(ctx, dst, tables, r.Overwrite); err != nil {
			return err
		}
	}

	if r.Mode == RestoreReplace {
		if err := o.overwriteFits(ctx, r.Brake, tables, plan, r.SlowOK); err != nil {
			return err
		}
	}

	o.step("start a separate PostgreSQL for the definitions", 0)
	if err := o.startScratch(ctx, m.Info, "definitions"); err != nil {
		return err
	}
	defer o.stopScratch()
	if err := o.loadDefinitions(ctx, m, "definitions", tables); err != nil {
		return err
	}
	stamp := time.Now().UTC().Format("20060102_150405")
	schemaFor := func(s string) string { return short(s, "_restored_"+stamp) }
	ddl, err := o.relocate(ctx, "definitions", tables, schemaFor)
	if err != nil {
		return err
	}
	o.stopScratch()
	if what, n := largestPiece(tables, ddl); what != "" {
		if err := o.slowFits(ctx, what, n, r.SlowOK); err != nil {
			return err
		}
	}
	made := map[string]bool{}
	for _, x := range ddl {
		made[x.into.Schema] = true
	}
	release, err := o.brake(ctx, r.Brake)
	if err != nil {
		return err
	}
	rows, err := o.loadTables(ctx, m, dst, tables, ddl, nil, r.Workers)
	release()
	if err != nil {
		// Only the new schemas were touched.
		var sql strings.Builder
		for s := range made {
			sql.WriteString("DROP SCHEMA IF EXISTS " + quoteIdent(s) + " CASCADE;\n")
		}
		if _, derr := dst.Query(context.WithoutCancel(ctx), sql.String()); derr != nil {
			o.warnf("could not remove the unfinished copy: %v", derr)
		}
		return fmt.Errorf("%w (the live tables were not touched)", err)
	}
	o.logf("restored %d tables, %d rows, and compared them with the backup: identical", len(tables), rows)
	if r.Mode == RestoreCopy {
		var names []string
		for _, x := range ddl {
			names = append(names, x.into.String())
		}
		o.setResult(fmt.Sprintf("restored next to the live tables in database %s: %s", name, strings.Join(names, ", ")))
		return nil
	}
	return o.replaceTables(ctx, dst, tables, ddl, plan, stamp)
}

func (o *op) setResult(s string) {
	o.l.mu.Lock()
	defer o.l.mu.Unlock()
	o.run.Result = s
}

// needRoles creates the roles of the backup that the cluster lost, without
// login, so that owners and grants can be restored.
func (o *op) needRoles(ctx context.Context, m *LogicalManifest) error {
	admin := o.db("postgres")
	var have []string
	if err := admin.QueryJSON(ctx, "SELECT pg_catalog.jsonb_agg(rolname) FROM pg_catalog.pg_roles;", &have); err != nil {
		return err
	}
	var missing []string
	for _, r := range m.Info.Roles {
		if !slices.Contains(have, r) {
			missing = append(missing, r)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if _, err := admin.Query(ctx, DBInfo{Roles: missing}.createRolesSQL()); err != nil {
		return err
	}
	o.warnf("created roles that no longer existed, without login: %s", strings.Join(missing, ", "))
	return nil
}

type replacePlan struct {
	exists bool
	// uses are the objects that refer to the live table; such a table keeps
	// its identity and gets the rows of the backup.
	uses []string
}

// planReplace decides, before anything is loaded, how each table is replaced.
func (o *op) planReplace(ctx context.Context, dst pgcopy.DB, tables []*TableBackup, overwrite bool) ([]replacePlan, error) {
	out := make([]replacePlan, len(tables))
	var refused []string
	var names []string
	for _, t := range tables {
		names = append(names, quoteLiteral(t.SQL()))
	}
	ts, err := dst.TimescaleSchema(ctx)
	if err != nil {
		return nil, err
	}
	for i, t := range tables {
		kind, err := dst.Query(ctx, "SELECT coalesce((SELECT relkind::text FROM pg_catalog.pg_class WHERE oid = pg_catalog.to_regclass("+quoteLiteral(t.SQL())+")), '');")
		if err != nil {
			return nil, err
		}
		if kind == "" {
			continue
		}
		if kind != "r" && kind != "p" {
			return nil, fmt.Errorf("%s exists and is not a table", t.Rel)
		}
		rel := quoteLiteral(t.SQL()) + "::pg_catalog.regclass"
		q := `SELECT DISTINCT 'view ' || w.ev_class::pg_catalog.regclass::text AS u FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_rewrite w ON w.oid = d.objid
   WHERE d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass AND d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.refobjid = ` + rel + ` AND w.ev_class <> d.refobjid
 UNION SELECT 'foreign key of ' || conrelid::pg_catalog.regclass::text FROM pg_catalog.pg_constraint WHERE contype = 'f' AND conparentid = 0 AND confrelid = ` + rel + ` AND conrelid <> confrelid
   AND conrelid <> ALL (SELECT pg_catalog.to_regclass(x) FROM pg_catalog.unnest(ARRAY[` + strings.Join(names, ", ") + `]::text[]) x WHERE pg_catalog.to_regclass(x) IS NOT NULL)
 UNION SELECT 'publication ' || p.pubname FROM pg_catalog.pg_publication_rel r JOIN pg_catalog.pg_publication p ON p.oid = r.prpubid WHERE r.prrelid = ` + rel
		if ts != "" {
			q += ` UNION SELECT 'continuous aggregate ' || view_schema || '.' || view_name FROM timescaledb_information.continuous_aggregates WHERE hypertable_schema = ` + quoteLiteral(t.Schema) + ` AND hypertable_name = ` + quoteLiteral(t.Name)
		}
		p := replacePlan{exists: true}
		if err := dst.QueryJSON(ctx, "SELECT coalesce(pg_catalog.jsonb_agg(u ORDER BY u), '[]') FROM ("+q+") x;", &p.uses); err != nil {
			return nil, err
		}
		if len(p.uses) > 0 && !overwrite {
			refused = append(refused, t.String()+" is used by "+strings.Join(p.uses, ", "))
		}
		out[i] = p
	}
	if len(refused) > 0 {
		return nil, errors.New("cannot swap: " + strings.Join(refused, "; ") + ". Restore a copy instead, or allow overwrite: the rows are then replaced inside the live table and its current rows are not kept")
	}
	return out, nil
}

// replaceTables puts the loaded and compared tables in place. A table that
// nothing refers to is swapped by moving schemas, and the live one stays in
// <schema>_before_<time>. One that is in use gets its rows replaced.
func (o *op) replaceTables(ctx context.Context, dst pgcopy.DB, tables []*TableBackup, ddl []tableDDL, plan []replacePlan, stamp string) error {
	o.step("put the tables in place", 0)
	ts, err := dst.TimescaleSchema(ctx)
	if err != nil {
		return err
	}
	var sql strings.Builder
	sql.WriteString("SET client_min_messages = error;\nBEGIN;\nSET LOCAL lock_timeout = '60s';\n")
	made := map[string]bool{}
	schema := func(s string) {
		if !made[s] {
			made[s] = true
			sql.WriteString("CREATE SCHEMA IF NOT EXISTS " + quoteIdent(s) + ";\n")
		}
	}
	move := func(r pgcopy.Rel, to string) {
		fmt.Fprintf(&sql, `DO $pgf$ DECLARE r record; BEGIN FOR r IN SELECT %[1]s::pg_catalog.regclass AS t UNION SELECT relid FROM pg_catalog.pg_partition_tree(%[1]s::pg_catalog.regclass) LOOP
 EXECUTE pg_catalog.format('ALTER TABLE %%s SET SCHEMA %%I', r.t, %[2]s); END LOOP; END $pgf$;
`, quoteLiteral(r.SQL()), quoteLiteral(to))
	}
	var kept, overwritten []string
	for i, t := range tables {
		into := ddl[i].into
		// Never hand out a number again that was used after the backup.
		for _, s := range t.Sequences {
			live, next := s.SQL(), pgcopy.Rel{Schema: into.Schema, Name: s.Name}.SQL()
			to, from := next, live
			if len(plan[i].uses) > 0 {
				to, from = live, next
			}
			fmt.Fprintf(&sql, `DO $pgf$ DECLARE v bigint; BEGIN IF pg_catalog.to_regclass(%[2]s) IS NOT NULL AND pg_catalog.to_regclass(%[1]s) IS NOT NULL THEN
 v := pg_catalog.pg_sequence_last_value(pg_catalog.to_regclass(%[2]s)); IF v > coalesce(pg_catalog.pg_sequence_last_value(%[1]s::pg_catalog.regclass), 0) THEN PERFORM pg_catalog.setval(%[1]s::pg_catalog.regclass, v); END IF; END IF; END $pgf$;
`, quoteLiteral(to), quoteLiteral(from))
		}
		if len(plan[i].uses) == 0 {
			if plan[i].exists {
				before := short(t.Schema, "_before_"+stamp)
				schema(before)
				move(t.Rel, before)
				kept = append(kept, before+"."+t.Name)
			}
			schema(t.Schema)
			move(into, t.Schema)
			continue
		}
		overwritten = append(overwritten, t.String())
		cols := identsSQL(t.CopyColumns())
		fmt.Fprintf(&sql, "LOCK TABLE %s IN ACCESS EXCLUSIVE MODE;\n", t.SQL())
		if t.Hyper == nil {
			// Rows of other tables may refer to rows that are deleted and
			// come back; the foreign keys are checked at the end instead.
			fmt.Fprintf(&sql, "SET LOCAL session_replication_role = replica;\nDELETE FROM %s;\n", t.SQL())
		} else {
			fmt.Fprintf(&sql, "TRUNCATE %s;\n", t.SQL())
		}
		fmt.Fprintf(&sql, "INSERT INTO %s (%s) OVERRIDING SYSTEM VALUE SELECT %s FROM %s;\n", t.SQL(), cols, cols, into.SQL())
		fmt.Fprintf(&sql, "SET LOCAL session_replication_role = origin;\n")
		fmt.Fprintf(&sql, `DO $pgf$ DECLARE k record; n bigint; c text; BEGIN
 SELECT pg_catalog.count(*) INTO n FROM %[1]s; IF n <> %[2]d THEN RAISE EXCEPTION '%% rows instead of %[2]d', n; END IF;
 FOR k IN SELECT * FROM pg_catalog.pg_constraint WHERE contype = 'f' AND conparentid = 0 AND convalidated AND (confrelid = %[3]s::pg_catalog.regclass OR conrelid = %[3]s::pg_catalog.regclass) LOOP
  SELECT pg_catalog.string_agg(pg_catalog.format('c.%%I = p.%%I', a.attname, b.attname), ' AND ') INTO c FROM unnest(k.conkey, k.confkey) u(x, y)
   JOIN pg_catalog.pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = u.x JOIN pg_catalog.pg_attribute b ON b.attrelid = k.confrelid AND b.attnum = u.y;
  EXECUTE pg_catalog.format('SELECT count(*) FROM %%s c WHERE ROW(%%s) IS NOT NULL AND NOT EXISTS (SELECT 1 FROM %%s p WHERE %%s)', k.conrelid::pg_catalog.regclass,
   (SELECT pg_catalog.string_agg(pg_catalog.format('c.%%I', a.attname), ', ') FROM pg_catalog.pg_attribute a WHERE a.attrelid = k.conrelid AND a.attnum = ANY (k.conkey)),
   k.confrelid::pg_catalog.regclass, c) INTO n;
  IF n > 0 THEN RAISE EXCEPTION 'foreign key %% of %%: %% rows would refer to rows that the backup does not have', k.conname, k.conrelid::pg_catalog.regclass, n; END IF;
 END LOOP; END $pgf$;
`, t.SQL(), t.Digest.Rows, quoteLiteral(t.SQL()))
		fmt.Fprintf(&sql, "DROP TABLE %s;\n", into.SQL())
	}
	staging := map[string]bool{}
	for _, x := range ddl {
		if !staging[x.into.Schema] {
			staging[x.into.Schema] = true
			fmt.Fprintf(&sql, "DROP SCHEMA %s;\n", quoteIdent(x.into.Schema))
		}
	}
	sql.WriteString("COMMIT;\n")
	if _, err := dst.Query(ctx, sql.String()); err != nil {
		return fmt.Errorf("the live tables were not changed; the restored copy is in %s: %w", ddl[0].into.Schema, err)
	}

	// Foreign keys, triggers and TimescaleDB jobs of the swapped tables. A
	// problem here leaves good data in place, so it is a warning.
	for i, t := range tables {
		if len(plan[i].uses) > 0 {
			continue
		}
		after := ddl[i].after
		if t.Hyper != nil {
			sql, skipped := t.Hyper.PolicySQL(ts, t.Rel)
			after = append(after, sql...)
			if len(skipped) > 0 {
				o.warnf("%s: add these jobs again by hand: %s", t.Rel, strings.Join(skipped, ", "))
			}
		}
		for _, s := range after {
			if _, err := dst.Query(ctx, s+";"); err != nil {
				o.warnf("%s: not restored: %s: %v", t.Rel, s, err)
			}
		}
	}
	res := "restored in place"
	if len(kept) > 0 {
		res += "; the tables from before are kept as " + strings.Join(kept, ", ") + " until you drop them"
	}
	if len(overwritten) > 0 {
		res += "; the rows of " + strings.Join(overwritten, ", ") + " were replaced"
	}
	o.setResult(res)
	return nil
}

func identsSQL(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = quoteIdent(n)
	}
	return strings.Join(q, ", ")
}
