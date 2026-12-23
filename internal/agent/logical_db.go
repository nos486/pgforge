package agent

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// runTool runs a client program and adds the end of its messages to an error.
func runTool(cmd *exec.Cmd, in io.Reader, out io.Writer) error {
	var errb bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, &errb
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(tail(errb.String(), 4096)))
	}
	return nil
}

// tocLine is one line of `pg_restore --list`.
type tocLine struct {
	id   int
	text string // without the id
	// rest is "schema name owner" of a TABLE DATA line. Names can contain
	// spaces, so it is matched against the known tables, never split.
	data bool
	rest string
}

var (
	tocRE     = regexp.MustCompile(`^([0-9]+); [0-9]+ [0-9]+ (.*)$`)
	datFileRE = regexp.MustCompile(`^([0-9]+)\.dat\.zst$`)
)

func parseTOC(list string) []tocLine {
	var out []tocLine
	for _, l := range strings.Split(list, "\n") {
		m := tocRE.FindStringSubmatch(l)
		if m == nil {
			continue
		}
		id, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		t := tocLine{id: id, text: m[2]}
		t.rest, t.data = strings.CutPrefix(m[2], "TABLE DATA ")
		out = append(out, t)
	}
	return out
}

// timescaleCatalog reports the data of TimescaleDB's own catalog, which has to
// be restored first and one relation after the other.
func timescaleCatalog(schema string) bool {
	return schema == "_timescaledb_catalog" || schema == "_timescaledb_config"
}

// ---- backup ------------------------------------------------------------------

func (o *op) backupDatabase(ctx context.Context, src pgcopy.DB, r LogicalBackupRequest, m *LogicalManifest) error {
	size, err := src.Query(ctx, "SELECT pg_catalog.pg_database_size(pg_catalog.current_database());")
	if err != nil {
		return err
	}
	m.SourceBytes, _ = strconv.ParseInt(size, 10, 64)
	o.step("dump the database", 0)
	m.Snapshot = time.Now().UTC()
	err = runTool(src.Tool(ctx, src.Name, "pg_dump", "--format=directory", "--file=/work/dump", "--jobs="+strconv.Itoa(r.Workers),
		"--compress=zstd:3", "--lock-wait-timeout=60000", "--no-sync"), nil, io.Discard)
	if err != nil {
		return fmt.Errorf("pg_dump: %w", err)
	}

	dump := o.l.B.path(o.l.work() + "/dump")
	toc, err := o.toc(ctx)
	if err != nil {
		return err
	}
	names, err := o.dataNames(ctx, src)
	if err != nil {
		return err
	}
	rels := map[int]pgcopy.Rel{}
	for _, t := range toc {
		if !t.data {
			continue
		}
		rel, ok := names[t.rest]
		if !ok {
			return fmt.Errorf("the dump has data of an unknown table: %s", t.rest)
		}
		rels[t.id] = rel
	}
	ents, err := os.ReadDir(dump)
	if err != nil {
		return err
	}
	var total int64
	files := make([]StoredFile, len(ents))
	for i, e := range ents {
		fi, err := e.Info()
		if err != nil {
			return err
		}
		files[i] = StoredFile{Name: e.Name(), Size: fi.Size()}
		total += fi.Size()
	}
	// Move every file into the store, encrypted if wanted, one by one so that
	// the dump never exists twice; and compute the digest of each table.
	o.step("store the dump", total)
	var mu sync.Mutex
	err = parallel(ctx, r.Workers, len(ents), func(ctx context.Context, i int) error {
		path := filepath.Join(dump, files[i].Name)
		plain := files[i].Size
		if x := datFileRE.FindStringSubmatch(files[i].Name); x != nil {
			id, _ := strconv.Atoi(x[1])
			if rel, ok := rels[id]; ok {
				d, err := datDigest(ctx, path)
				if err != nil {
					return fmt.Errorf("read the dump of %s: %w", rel, err)
				}
				mu.Lock()
				m.Data = append(m.Data, DumpData{Rel: rel, DumpID: id, Size: plain, Digest: d})
				mu.Unlock()
			}
		}
		size, err := o.storeFile(ctx, path, filepath.Join(o.l.dir(m.ID), "dump", files[i].Name))
		if err != nil {
			return err
		}
		files[i].Size = size
		mu.Lock()
		m.StoredBytes += size
		mu.Unlock()
		o.progress(plain)
		return nil
	})
	if err != nil {
		return err
	}
	m.Files, m.NewBytes = files, m.StoredBytes
	slices.SortFunc(m.Data, func(a, b DumpData) int { return a.DumpID - b.DumpID })
	for _, d := range m.Data {
		// Rows of compressed chunks are batches; TimescaleDB's catalog has none of the user's.
		if !timescaleCatalog(d.Schema) {
			m.Rows += d.Digest.Rows
		}
	}
	o.logf("dumped database %s: %d relations with data, %s in the database, %s stored", m.Database, len(m.Data), bytesText(m.SourceBytes), bytesText(m.StoredBytes))
	return nil
}

func (o *op) toc(ctx context.Context) ([]tocLine, error) {
	var b bytes.Buffer
	if err := runTool(o.tool(o.anyContainer(ctx))(ctx, "postgres", "pg_restore", "--list", "/work/dump"), nil, &b); err != nil {
		return nil, fmt.Errorf("read the dump: %w", err)
	}
	return parseTOC(b.String()), nil
}

// anyContainer is a running container with the client programs.
func (o *op) anyContainer(ctx context.Context) string {
	if out, err := o.l.dockerRun(ctx, "inspect", "-f", "{{.State.Running}}", o.l.B.own(logicalScratch)); err == nil && strings.TrimSpace(out) == "true" {
		return o.l.B.own(logicalScratch)
	}
	return o.l.B.own(logicalContainer)
}

// dataNames maps "schema name owner", as pg_restore lists it, to tables.
func (o *op) dataNames(ctx context.Context, d pgcopy.DB) (map[string]pgcopy.Rel, error) {
	var rows []struct {
		pgcopy.Rel
		Owner string `json:"owner"`
	}
	if err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', n.nspname, 'name', c.relname, 'owner', pg_catalog.pg_get_userbyid(c.relowner))), '[]')
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p', 'f');`, &rows); err != nil {
		return nil, err
	}
	out := make(map[string]pgcopy.Rel, len(rows))
	for _, r := range rows {
		out[r.Schema+" "+r.Name+" "+r.Owner] = r.Rel
	}
	return out, nil
}

// storeFile moves a file into the store.
func (o *op) storeFile(ctx context.Context, from, to string) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(to), 0o700); err != nil {
		return 0, err
	}
	if o.conn.Cipher == "" {
		f, err := os.Open(from)
		if err != nil {
			return 0, err
		}
		defer f.Close()
		if err := f.Sync(); err != nil {
			return 0, err
		}
		fi, err := f.Stat()
		if err != nil {
			return 0, err
		}
		return fi.Size(), os.Rename(from, to)
	}
	n, err := writeStored(to+".tmp", o.conn.Cipher, false, func(w io.Writer) error {
		f, err := os.Open(from)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(w, ctxReader{ctx, f})
		return err
	}, func() string { return to })
	if err != nil {
		return 0, err
	}
	return n, os.Remove(from)
}

// datDigest is the digest of a data file of a directory dump: COPY text that
// ends with a "\." line and two empty lines.
func datDigest(ctx context.Context, path string) (pgcopy.Digest, error) {
	f, err := os.Open(path)
	if err != nil {
		return pgcopy.Digest{}, err
	}
	defer f.Close()
	return copyDigest(ctx, f)
}

func copyDigest(ctx context.Context, r io.Reader) (pgcopy.Digest, error) {
	z, err := zstd.NewReader(bufio.NewReaderSize(ctxReader{ctx, r}, 1<<20), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return pgcopy.Digest{}, err
	}
	defer z.Close()
	const end = "\\.\n\n\n"
	dw := pgcopy.NewDigestWriter()
	buf := make([]byte, 0, 1<<20)
	for {
		n, err := z.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			break
		}
		if err != nil {
			return pgcopy.Digest{}, err
		}
		if keep := len(end); len(buf) > cap(buf)/2 {
			_, _ = dw.Write(buf[:len(buf)-keep])
			buf = buf[:copy(buf, buf[len(buf)-keep:])]
		}
	}
	rows, ok := bytes.CutSuffix(buf, []byte(end))
	if !ok {
		return pgcopy.Digest{}, errors.New("the data has no end mark")
	}
	_, _ = dw.Write(rows)
	return dw.Digest(), nil
}

// ---- restore -----------------------------------------------------------------

// openDump puts the dump's files into /work/dump: decrypted, or for a plain
// backup as links to the stored files. want limits the data files (nil: all).
func (o *op) openDump(ctx context.Context, m *LogicalManifest, want map[int]bool, workers int) error {
	dir := o.l.B.path(o.l.work() + "/dump")
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	_ = os.Chown(dir, 999, 999)
	var todo []StoredFile
	var total int64
	for _, f := range m.Files {
		if x := datFileRE.FindStringSubmatch(f.Name); x != nil && want != nil {
			if id, _ := strconv.Atoi(x[1]); !want[id] {
				continue
			}
		}
		todo = append(todo, f)
		total += f.Size
	}
	o.step("open the backup", total)
	return parallel(ctx, workers, len(todo), func(ctx context.Context, i int) error {
		from, to := filepath.Join(o.l.dir(m.ID), "dump", todo[i].Name), filepath.Join(dir, todo[i].Name)
		if !m.Encrypted {
			if err := os.Link(from, to); err != nil {
				return err
			}
			o.progress(todo[i].Size)
			return nil
		}
		r, err := openStored(from, o.cipher(m), false)
		if err != nil {
			return err
		}
		defer r.Close()
		f, err := os.OpenFile(to, os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_ = f.Chown(999, 999)
		if _, err := io.Copy(f, ctxReader{ctx, r}); err != nil {
			_ = f.Close()
			return fmt.Errorf("%s: %w", todo[i].Name, err)
		}
		o.progress(todo[i].Size)
		return f.Close()
	})
}

// loadDatabase restores /work/dump into the empty database d and compares the
// data with the backup. only limits the data (nil: all of it). Afterwards
// TimescaleDB's jobs run only when jobs is set.
func (o *op) loadDatabase(ctx context.Context, m *LogicalManifest, d pgcopy.DB, only map[int]bool, workers int, jobs bool) (int64, error) {
	toc, err := o.toc(ctx)
	if err != nil {
		return 0, err
	}
	data := map[int]DumpData{}
	for _, x := range m.Data {
		data[x.DumpID] = x
	}
	tsSchema := "public"
	for _, e := range m.Info.Extensions {
		if e.Name == "timescaledb" {
			tsSchema = e.Schema
		}
	}
	var pre, catalog, rows, post strings.Builder
	for _, t := range toc {
		line := fmt.Sprintf("%d; 0 0 %s\n", t.id, t.text)
		x, isRel := data[t.id]
		switch {
		case t.data && (!isRel || (only != nil && !only[t.id])):
		case t.data && timescaleCatalog(x.Schema):
			catalog.WriteString(line)
		case strings.HasPrefix(t.text, "FK CONSTRAINT ") && only != nil:
			// The referenced rows may not be in the sample.
		case tsSchema != "public" && strings.HasPrefix(t.text, "SCHEMA - "+tsSchema+" "):
			// Created below, before the extension.
		default:
			// pg_restore keeps only the entries of the section it runs.
			for _, b := range []*strings.Builder{&pre, &rows, &post} {
				b.WriteString(line)
			}
		}
	}
	restore := func(step, section, list string, jobs int) error {
		if list == "" {
			return nil
		}
		o.step(step, 0)
		if err := o.workFile("list", []byte(list)); err != nil {
			return err
		}
		return runTool(d.Tool(ctx, d.Name, "pg_restore", "--dbname="+connName(d.Name), "--section="+section, "--use-list=/work/list", "--exit-on-error",
			"--no-tablespaces", "--no-subscriptions", "--jobs="+strconv.Itoa(jobs), "/work/dump"), nil, io.Discard)
	}
	ts := m.Info.extension("timescaledb")
	if ts != "" {
		if _, err := d.Query(ctx, "CREATE SCHEMA IF NOT EXISTS "+quoteIdent(tsSchema)+";"); err != nil {
			return 0, err
		}
		if _, err := d.Query(ctx, "CREATE EXTENSION timescaledb SCHEMA "+quoteIdent(tsSchema)+" VERSION "+quoteLiteral(ts)+";"); err != nil {
			return 0, fmt.Errorf("the backup needs TimescaleDB %s: %w", ts, err)
		}
		if _, err := d.Query(ctx, "SELECT "+quoteIdent(tsSchema)+".timescaledb_pre_restore();"); err != nil {
			return 0, err
		}
	}
	if err := restore("definitions", "pre-data", pre.String(), 1); err != nil {
		return 0, fmt.Errorf("definitions: %w", err)
	}
	if err := restore("TimescaleDB catalog", "data", catalog.String(), 1); err != nil {
		return 0, fmt.Errorf("TimescaleDB catalog: %w", err)
	}
	var loaded []pgcopy.Rel
	for _, x := range m.Data {
		if !timescaleCatalog(x.Schema) && (only == nil || only[x.DumpID]) {
			loaded = append(loaded, x.Rel)
		}
	}
	quiet, err := o.holdAutovacuum(ctx, d, loaded)
	if err != nil {
		return 0, err
	}
	unthrottle := o.throttle()
	err = restore("load data", "data", rows.String(), workers)
	unthrottle()
	if err != nil {
		return 0, fmt.Errorf("data: %w", err)
	}
	if err := o.markLoaded(ctx, d, loaded); err != nil {
		return 0, err
	}
	if err := alterEach(ctx, d, quiet, "RESET (autovacuum_enabled)"); err != nil {
		return 0, err
	}

	// Compare before TimescaleDB's jobs can change anything.
	var own []pgcopy.Rel
	if err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', n.nspname, 'name', c.relname)), '[]') FROM pg_catalog.pg_depend e
 JOIN pg_catalog.pg_class c ON c.oid = e.objid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE e.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND e.deptype = 'e';`, &own); err != nil {
		return 0, err
	}
	ext := map[pgcopy.Rel]bool{}
	for _, r := range own {
		ext[r] = true // configuration tables of extensions: a dump has only a part of their rows
	}
	var checks []DumpData
	var total int64
	for _, x := range m.Data {
		if !ext[x.Rel] && (only == nil || only[x.DumpID]) {
			checks = append(checks, x)
			total += x.Size
		}
	}
	o.step("compare with the backup", total)
	var mu sync.Mutex
	var n int64
	err = parallel(ctx, workers, len(checks), func(ctx context.Context, i int) error {
		dw := pgcopy.NewDigestWriter()
		if err := d.CopyRelation(ctx, checks[i].Rel, dw); err != nil {
			return err
		}
		if got := dw.Digest(); !got.Same(checks[i].Digest) {
			return fmt.Errorf("%s differs after the restore: %d rows (sum %s) in the backup, %d rows (sum %s) restored", checks[i].Rel, checks[i].Digest.Rows, checks[i].Digest.Sum, got.Rows, got.Sum)
		}
		mu.Lock()
		n += checks[i].Digest.Rows
		mu.Unlock()
		o.progress(checks[i].Size)
		return nil
	})
	if err != nil {
		return 0, err
	}
	if err := restore("indexes and constraints", "post-data", post.String(), o.indexWorkers(workers)); err != nil {
		return 0, fmt.Errorf("indexes and constraints: %w", err)
	}
	if ts != "" {
		// Jobs of a copy stay off: its retention policy would delete the old
		// rows someone restored it for.
		sql := "BEGIN;\n"
		if !jobs {
			sql += "SELECT j.job_id FROM timescaledb_information.jobs j, LATERAL " + quoteIdent(tsSchema) + ".alter_job(j.job_id, scheduled => false) a WHERE j.job_id >= 1000;\n"
		}
		if _, err := d.Query(ctx, sql+"SELECT "+quoteIdent(tsSchema)+".timescaledb_post_restore();\nCOMMIT;"); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// testDatabase restores into a throwaway PostgreSQL: every definition, and
// all data up to limit bytes of dump files, or a random part of it.
func (o *op) testDatabase(ctx context.Context, m *LogicalManifest, t *LogicalTest, limit int64, workers int) error {
	var only map[int]bool
	var total int64
	for _, x := range m.Data {
		total += x.Size
	}
	t.Total = len(m.Data)
	t.Tested = t.Total
	if total > limit {
		only = map[int]bool{}
		for _, i := range rand.Perm(len(m.Data)) {
			x := m.Data[i]
			if timescaleCatalog(x.Schema) || x.Size <= limit {
				only[x.DumpID] = true
				limit -= x.Size
			}
		}
		t.Tested = len(only)
	}
	if err := o.openDump(ctx, m, only, workers); err != nil {
		return err
	}
	o.step("start a separate PostgreSQL for the restore test", 0)
	if err := o.startScratch(ctx, m.Info, "restored"); err != nil {
		return err
	}
	defer o.stopScratch()
	rows, err := o.loadDatabase(ctx, m, o.scratchDB("restored"), only, workers, false)
	t.Rows = rows
	if err != nil || only == nil {
		return err
	}
	return o.readDump(ctx, m, only, workers)
}

// readDump reads the data files that were not loaded and compares their digests.
func (o *op) readDump(ctx context.Context, m *LogicalManifest, except map[int]bool, workers int) error {
	var todo []DumpData
	var total int64
	for _, x := range m.Data {
		if !except[x.DumpID] {
			todo = append(todo, x)
			total += x.Size
		}
	}
	o.step("read the rest of the backup", total)
	return parallel(ctx, workers, len(todo), func(ctx context.Context, i int) error {
		r, err := openStored(filepath.Join(o.l.dir(m.ID), "dump", strconv.Itoa(todo[i].DumpID)+".dat.zst"), o.cipher(m), false)
		if err != nil {
			return err
		}
		defer r.Close()
		d, err := copyDigest(ctx, r)
		if err != nil {
			return fmt.Errorf("%s: %w", todo[i].Rel, err)
		}
		if !d.Same(todo[i].Digest) {
			return fmt.Errorf("the stored data of %s is damaged", todo[i].Rel)
		}
		o.progress(todo[i].Size)
		return nil
	})
}

func (o *op) restoreDatabaseLive(ctx context.Context, m *LogicalManifest, r LogicalRestoreRequest) error {
	admin := o.db("postgres")
	stamp := time.Now().UTC().Format("20060102_150405")
	final := m.Database
	target := r.Database
	switch {
	case r.Mode == RestoreReplace:
		if r.Database != "" && r.Database != m.Database {
			return errors.New("replace restores into the database's own name; use copy for another name")
		}
		if err := dbOK(final); err != nil {
			return err
		}
		target = short(final, "_restoring_"+stamp)
	case target == "":
		target = short(m.Database, "_restored_"+stamp)
	}
	exists := func(name string) (bool, error) {
		out, err := admin.Query(ctx, "SELECT pg_catalog.count(*) FROM pg_catalog.pg_database WHERE datname = "+quoteLiteral(name)+";")
		return out == "1", err
	}
	if ok, err := exists(target); err != nil {
		return err
	} else if ok {
		return fmt.Errorf("database %s exists; choose another name", target)
	}
	if ts := m.Info.extension("timescaledb"); ts != "" {
		// TimescaleDB restores a dump only into the version it came from.
		out, err := admin.Query(ctx, "SELECT pg_catalog.count(*) FROM pg_catalog.pg_available_extension_versions WHERE name = 'timescaledb' AND version = "+quoteLiteral(ts)+";")
		if err != nil {
			return err
		}
		if out != "1" {
			return fmt.Errorf("the backup needs TimescaleDB %s, which this image does not have; table backups can be restored into any version", ts)
		}
	}
	if err := o.needRoles(ctx, m); err != nil {
		return err
	}
	var largest DumpData
	for _, x := range m.Data {
		if x.Size > largest.Size && !timescaleCatalog(x.Schema) {
			largest = x
		}
	}
	if err := o.slowFits(ctx, "an index of "+largest.Rel.String(), indexWAL(largest.Size), r.SlowOK); err != nil {
		return err
	}
	if err := o.openDump(ctx, m, nil, r.Workers); err != nil {
		return err
	}
	if _, err := admin.Query(ctx, m.Info.createDatabaseSQL(target)); err != nil {
		return err
	}
	release, err := o.brake(ctx, r.Brake)
	var rows int64
	if err == nil {
		rows, err = o.loadDatabase(ctx, m, o.db(target), nil, r.Workers, r.Mode == RestoreReplace)
		release()
	}
	if err == nil {
		_, err = admin.Query(ctx, m.Info.propertiesSQL(target)+"SELECT 1;")
	}
	if err != nil {
		if _, derr := admin.Query(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+quoteIdent(target)+" WITH (FORCE);"); derr != nil {
			o.warnf("could not remove the unfinished database %s: %v", target, derr)
		}
		return fmt.Errorf("%w (the live database was not touched)", err)
	}
	o.logf("restored %d relations, %d rows, and compared them with the backup: identical", len(m.Data), rows)
	if r.Mode == RestoreCopy {
		if m.Info.extension("timescaledb") != "" {
			o.warnf("the TimescaleDB jobs (retention, compression, refresh) of the copy are off")
		}
		o.setResult("restored as database " + target)
		return nil
	}

	o.step("switch to the restored database", 0)
	live, err := exists(final)
	if err != nil {
		return err
	}
	if !live {
		if err := o.renameDatabase(ctx, target, final); err != nil {
			return fmt.Errorf("the restored database is %s: %w", target, err)
		}
		o.setResult("restored as database " + final)
		return nil
	}
	before := short(final, "_before_"+stamp)
	if err := o.renameDatabase(ctx, final, before); err != nil {
		return fmt.Errorf("the live database was not changed; the restored one is %s: %w", target, err)
	}
	if err := o.renameDatabase(ctx, target, final); err != nil {
		if uerr := o.renameDatabase(context.WithoutCancel(ctx), before, final); uerr != nil {
			return fmt.Errorf("%w; the live database is now named %s and could not be renamed back: %v", err, before, uerr)
		}
		return fmt.Errorf("the live database is back in place; the restored one is %s: %w", target, err)
	}
	// Closed, so nothing writes to it and its TimescaleDB jobs do not run.
	if _, err := admin.Query(ctx, "ALTER DATABASE "+quoteIdent(before)+" ALLOW_CONNECTIONS false;"); err != nil {
		o.warnf("could not close %s: %v", before, err)
	}
	o.setResult(fmt.Sprintf("restored in place; the database from before is kept, closed, as %s until you drop it", before))
	return nil
}

// renameDatabase closes a database for a moment, ends its sessions and
// renames it.
func (o *op) renameDatabase(ctx context.Context, from, to string) error {
	admin := o.db("postgres")
	if _, err := admin.Query(ctx, "ALTER DATABASE "+quoteIdent(from)+" ALLOW_CONNECTIONS false;"); err != nil {
		return err
	}
	var err error
	name := from
	for i := 0; i < 20; i++ {
		if _, err = admin.Query(ctx, "SELECT pg_catalog.count(pg_catalog.pg_terminate_backend(pid, 5000)) FROM pg_catalog.pg_stat_activity WHERE datname = "+quoteLiteral(from)+";\nALTER DATABASE "+quoteIdent(from)+" RENAME TO "+quoteIdent(to)+";"); err == nil {
			name = to
			break
		}
		select {
		case <-ctx.Done():
			i = 20
		case <-time.After(500 * time.Millisecond):
		}
	}
	if _, aerr := admin.Query(context.WithoutCancel(ctx), "ALTER DATABASE "+quoteIdent(name)+" ALLOW_CONNECTIONS true;"); err == nil {
		err = aerr
	}
	return err
}
