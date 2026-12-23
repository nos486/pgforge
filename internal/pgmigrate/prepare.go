package pgmigrate

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// foreignKey is created at the switch, not validated where that is possible:
// the rows are a copy of rows that fulfil it.
type foreignKey struct {
	Table    string `json:"table"`
	Name     string `json:"name"`
	Def      string `json:"def"`
	NotValid bool   `json:"not_valid"` // on the source
	// Leaves are the partitions that got the key one by one, because this
	// version of PostgreSQL cannot add it to the whole table unvalidated.
	Leaves []string `json:"leaves,omitempty"`
}

// prepare creates the target database with the source's schema, or picks up
// an earlier run.
func (e *Engine) prepare(ctx context.Context) error {
	exists, err := e.Admin.Query(ctx, `SELECT pg_catalog.count(*) FROM pg_catalog.pg_database WHERE datname = `+pgcopy.Literal(e.Dst.Name)+`;`)
	if err != nil {
		return fmt.Errorf("target: %w", err)
	}
	if exists == "1" {
		if e.run, err = e.loadRun(ctx); err != nil {
			return fmt.Errorf("target: %w", err)
		}
	}
	switch {
	case e.run != nil && e.run.Source != e.SourceID:
		return fmt.Errorf("database %s holds a migration from %s; drop it to start another one", e.Dst.Name, e.run.Source)
	case e.run != nil && (e.run.Phase == PhaseSwitched || e.run.Phase == PhaseSwitching):
		return nil // the source is not needed any more
	case e.run != nil:
		if _, err := e.Dst.Query(ctx, stateDDL); err != nil {
			return err
		}
	case e.run == nil:
		if err := e.create(ctx, exists == "1"); err != nil {
			return err
		}
	}
	if !e.run.Prepared {
		if err := e.restoreSchema(ctx); err != nil {
			return err
		}
	} else if err := e.checkShapes(ctx); err != nil {
		return err
	}
	if err := e.checkAccess(ctx); err != nil {
		return err
	}
	if len(e.run.Failed) > 0 {
		// Created by hand, or possible now.
		if err := e.retryFailed(ctx); err != nil {
			return err
		}
		if len(e.run.Failed) > 0 && !e.Opt.AcceptProblems {
			e.set(func(s *Status) { s.Problems = e.problems() })
			return fmt.Errorf("%s of the source could not be created on the target; create them in database %s by hand and start again, or start and accept the problems", plural(len(e.run.Failed), "object"), e.Dst.Name)
		}
	}
	e.set(func(s *Status) {
		s.Problems, s.Started = e.problems(), e.run.Started
		if s.Phase = e.run.Phase; s.Phase == "" {
			s.Phase = PhaseCopying
		}
	})
	if e.run.Phase == "" {
		e.run.Phase = PhaseCopying
	}
	return e.saveRun(ctx)
}

func (e *Engine) problems() []string {
	var out []string
	for _, k := range slices.Sorted(maps.Keys(e.run.Failed)) {
		out = append(out, e.run.Failed[k])
	}
	out = append(append(out, e.run.Notes...), e.run.Access...)
	if e.run.Changed != "" {
		out = append(out, e.run.Changed)
	}
	return out
}

const rolesSQL = `SELECT coalesce(pg_catalog.jsonb_agg(DISTINCT pg_catalog.pg_get_userbyid(o)), '[]') FROM (
 SELECT c.relowner AS o FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE ` + notUser + ` AND c.relkind IN ('r','p','v','m','S','f')
 UNION SELECT n.nspowner FROM pg_catalog.pg_namespace n WHERE ` + notUser + `
 UNION SELECT p.proowner FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace WHERE ` + notUser + `
 UNION SELECT datdba FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()
 UNION SELECT x.grantee FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace, pg_catalog.aclexplode(c.relacl) x WHERE ` + notUser + `
 UNION SELECT x.grantee FROM pg_catalog.pg_namespace n, pg_catalog.aclexplode(n.nspacl) x WHERE ` + notUser + `
) q WHERE o <> 0 AND pg_catalog.pg_get_userbyid(o) !~ '^pg_';`

// create makes the target database and dumps the source's schema.
func (e *Engine) create(ctx context.Context, exists bool) error {
	var roles, have, exts, avail []string
	const extSQL = `SELECT coalesce(pg_catalog.jsonb_agg(extname), '[]') FROM pg_catalog.pg_extension;`
	for _, q := range []struct {
		d   pgcopy.DB
		sql string
		v   *[]string
	}{
		{e.Src, rolesSQL, &roles}, {e.Admin, `SELECT pg_catalog.jsonb_agg(rolname) FROM pg_catalog.pg_roles;`, &have},
		{e.Src, extSQL, &exts}, {e.Admin, `SELECT pg_catalog.jsonb_agg(name) FROM pg_catalog.pg_available_extensions;`, &avail},
	} {
		if err := q.d.QueryJSON(ctx, q.sql, q.v); err != nil {
			return err
		}
	}
	missing := func(want, have []string) []string {
		return slices.DeleteFunc(want, func(s string) bool { return slices.Contains(have, s) })
	}
	if m := missing(roles, have); len(m) > 0 {
		return fmt.Errorf("create these roles in the cluster first, they own or use objects of the source: %s", strings.Join(m, ", "))
	}
	if m := missing(exts, avail); len(m) > 0 {
		return fmt.Errorf("the cluster does not have these extensions of the source: %s", strings.Join(m, ", "))
	}
	var src struct {
		Encoding, Collate, Ctype, Owner string
		LargeObjects                    int64 `json:"large_objects"`
	}
	if err := e.Src.QueryJSON(ctx, `SELECT pg_catalog.jsonb_build_object('encoding', pg_catalog.pg_encoding_to_char(encoding), 'collate', datcollate, 'ctype', datctype, 'owner', pg_catalog.pg_get_userbyid(datdba),
 'large_objects', (SELECT pg_catalog.count(*) FROM pg_catalog.pg_largeobject_metadata)) FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database();`, &src); err != nil {
		return err
	}
	run := &runState{Source: e.SourceID, Started: time.Now().UTC(), Failed: map[string]string{}, Indexed: map[string]bool{}, Indexes: map[string][]string{}}
	if src.LargeObjects > 0 {
		run.Notes = append(run.Notes, fmt.Sprintf("%d large objects are not copied", src.LargeObjects))
	}
	name := pgcopy.Ident(e.Dst.Name)
	if exists {
		n, err := e.Dst.Query(ctx, `SELECT pg_catalog.count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE `+notUser+` AND `+notExtension+`;`)
		if err != nil {
			return err
		}
		if n != "0" {
			return fmt.Errorf("database %s already exists in the cluster and is not empty", e.Dst.Name)
		}
	} else {
		create := `CREATE DATABASE ` + name + ` OWNER ` + pgcopy.Ident(src.Owner) + ` TEMPLATE template0 ENCODING ` + pgcopy.Literal(src.Encoding)
		_, err := e.Admin.Query(ctx, create+` LOCALE_PROVIDER libc LC_COLLATE `+pgcopy.Literal(src.Collate)+` LC_CTYPE `+pgcopy.Literal(src.Ctype)+`;`)
		if err != nil && strings.Contains(err.Error(), "locale") {
			run.Notes = append(run.Notes, fmt.Sprintf("the target has no locale %s, so text sorts with the cluster's default locale", src.Collate))
			_, err = e.Admin.Query(ctx, create+`;`)
		}
		if err != nil {
			return fmt.Errorf("create database %s: %w", e.Dst.Name, err)
		}
	}
	// Nobody should write here before the switch. The engine's own sessions
	// override it.
	if _, err := e.Admin.Query(ctx, `ALTER DATABASE `+name+` SET default_transaction_read_only = on;`); err != nil {
		return err
	}
	if _, err := e.Dst.Query(ctx, stateDDL); err != nil {
		return err
	}
	var err error
	if run.Shapes, err = shapes(ctx, e.Src, false); err != nil {
		return err
	}
	if run.Missing, err = missingValues(ctx, e.Src); err != nil {
		return err
	}
	if run.Defs, err = definitions(ctx, e.Src); err != nil {
		return err
	}
	if run.Archive, err = e.dump(ctx); err != nil {
		return err
	}
	after, err := shapes(ctx, e.Src, false)
	if err != nil {
		return err
	}
	if c := changedShapes(run.Shapes, after); len(c) > 0 {
		return fmt.Errorf("the source's schema changed while it was read (%s); start again", listSome(c, 5))
	}
	e.run = run
	return e.saveRun(ctx)
}

func (e *Engine) dump(ctx context.Context) ([]byte, error) {
	cmd := e.Src.Tool(ctx, e.Src.Name, "pg_dump", "-Fc", "--schema-only", "--no-publications", "--no-subscriptions", "--no-tablespaces", "-N", "_timescaledb_*", "-N", StateSchema)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("read the source's schema: %w: %s", err, strings.TrimSpace(errb.String()))
	}
	return out.Bytes(), nil
}

// tocEntry is a line of pg_restore -l.
type tocEntry struct {
	ID, Class, OID, Line string
}

var (
	tocRE    = regexp.MustCompile(`^(\d+); (\d+) (\d+) (.*)$`)
	failedRE = regexp.MustCompile(`from TOC entry (\d+);`)
)

func parseTOC(s string) []tocEntry {
	var out []tocEntry
	for _, l := range strings.Split(s, "\n") {
		if m := tocRE.FindStringSubmatch(l); m != nil {
			out = append(out, tocEntry{m[1], m[2], m[3], m[4]})
		}
	}
	return out
}

// restoreScript reads the list of entries, base64 on the first line of stdin,
// and passes the archive behind it on to pg_restore. Only -v names the entry
// an error belongs to.
const restoreScript = `set -e; L=$(mktemp); trap 'rm -f "$L"' EXIT; IFS= read -r B; printf %s "$B" | base64 -d > "$L"; pg_restore -v -L "$L" --no-tablespaces -d "$PGDATABASE"`

func (e *Engine) toc(ctx context.Context, section string) ([]tocEntry, error) {
	cmd := e.Dst.Tool(ctx, e.Dst.Name, "pg_restore", "-l", "--section="+section)
	var out, errb bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(e.run.Archive), &out, &errb
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("pg_restore: %w: %s", err, strings.TrimSpace(errb.String()))
	}
	return parseTOC(out.String()), nil
}

// restore creates archive entries and returns the message of each one that
// failed. An object that is already there is fine: an earlier run made it.
func (e *Engine) restore(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	list := base64.StdEncoding.EncodeToString([]byte(strings.Join(ids, ";\n") + ";\n"))
	cmd := e.Dst.Tool(ctx, e.Dst.Name, "bash", "-c", restoreScript)
	var errb bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = io.MultiReader(strings.NewReader(list+"\n"), bytes.NewReader(e.run.Archive)), io.Discard, &errb
	err := cmd.Run()
	failed, perr := parseRestoreErrors(errb.String())
	if perr != nil {
		return nil, perr
	}
	if err != nil && !strings.Contains(errb.String(), "errors ignored on restore") {
		return nil, fmt.Errorf("pg_restore: %w: %s", err, strings.TrimSpace(errb.String()))
	}
	return failed, nil
}

func alreadyThere(msg string) bool {
	return strings.Contains(msg, "already exists") || strings.Contains(msg, "multiple primary keys")
}

// parseRestoreErrors reads pg_restore's messages. An error without its entry
// is returned as it is, so that no object can go missing unnoticed.
func parseRestoreErrors(s string) (map[string]string, error) {
	out := map[string]string{}
	id, name := "", ""
	for _, l := range strings.Split(s, "\n") {
		if m := failedRE.FindStringSubmatch(l); m != nil {
			id = m[1]
			name = l[strings.Index(l, "TOC entry ")+len("TOC entry "+id+"; "):]
			// Drop the two object IDs.
			if f := strings.SplitN(name, " ", 3); len(f) == 3 {
				name = f[2]
			}
			continue
		}
		_, msg, ok := strings.Cut(l, "error: could not execute query: ERROR:")
		switch {
		case !ok || alreadyThere(msg):
		case id == "":
			return nil, fmt.Errorf("pg_restore: %s", strings.TrimSpace(msg))
		case out[id] == "":
			out[id] = name + ": " + strings.TrimSpace(msg)
		}
	}
	return out, nil
}

// tableObjects maps the OIDs of the archive's entries to their tables.
type tableObjects struct {
	Indexes     map[string]string `json:"indexes"`     // index or constraint: its table, for a partition the root
	Foreign     []string          `json:"foreign_ids"` // constraint OIDs
	Keys        []foreignKey      `json:"foreign"`
	TimescaleTr []string          `json:"ts_triggers"`
	Views       map[string]string `json:"views"` // view name: OID
	// Constraints are the statements for hypertables, by OID: pg_dump writes
	// ALTER TABLE ONLY, which a hypertable refuses.
	Constraints map[string]string `json:"constraints"`
	Identities  []string          `json:"identities"` // indexes that are a replica identity
}

const tableObjectsSQL = `SELECT pg_catalog.jsonb_build_object(
 'indexes', (SELECT coalesce(pg_catalog.jsonb_object_agg(q.o, ` + relName + `), '{}') FROM (
    SELECT i.indexrelid AS o, i.indrelid AS r FROM pg_catalog.pg_index i UNION ALL SELECT k.oid, k.conrelid FROM pg_catalog.pg_constraint k WHERE k.contype NOT IN ('f', 't') AND k.conrelid <> 0) q
   JOIN pg_catalog.pg_class c ON c.oid = coalesce(pg_catalog.pg_partition_root(q.r)::pg_catalog.oid, q.r) JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE ` + notUser + `),
 'foreign_ids', (SELECT coalesce(pg_catalog.jsonb_agg(k.oid::text), '[]') FROM pg_catalog.pg_constraint k WHERE k.contype = 'f'),
 'foreign', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('table', ` + relName + `, 'name', k.conname, 'def', pg_catalog.pg_get_constraintdef(k.oid),
     'not_valid', NOT k.convalidated) ORDER BY k.oid), '[]')
   FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class c ON c.oid = k.conrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE k.contype = 'f' AND k.conparentid = 0 AND ` + notUser + `),
 'identities', (SELECT coalesce(pg_catalog.jsonb_agg(i.indexrelid::text), '[]') FROM pg_catalog.pg_index i WHERE i.indisreplident),
 'constraints', (SELECT coalesce(pg_catalog.jsonb_object_agg(k.oid, 'ALTER TABLE ' || ` + relName + ` || ' ADD CONSTRAINT ' || pg_catalog.quote_ident(k.conname) || ' ' || pg_catalog.pg_get_constraintdef(k.oid)), '{}')
   FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class c ON c.oid = k.conrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE k.contype IN ('p', 'u', 'x', 'c') AND ` + notUser + `),
 'ts_triggers', (SELECT coalesce(pg_catalog.jsonb_agg(t.oid::text), '[]') FROM pg_catalog.pg_trigger t WHERE t.tgname IN ('ts_insert_blocker', 'ts_cagg_invalidation_trigger')),
 'views', (SELECT coalesce(pg_catalog.jsonb_object_agg(` + relName + `, c.oid::text), '{}') FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'v' AND ` + notUser + `));`

// restoreSchema creates everything that must exist before the rows: tables,
// hypertables with their indexes and compression, continuous aggregates.
// Every step can run again after a crash.
func (e *Engine) restoreSchema(ctx context.Context) error {
	r := e.run
	ts, err := e.Src.TimescaleSchema(ctx)
	if err != nil {
		return err
	}
	var obj tableObjects
	if err := e.Src.QueryJSON(ctx, tableObjectsSQL, &obj); err != nil {
		return err
	}
	r.Foreign, r.Caggs = obj.Keys, nil
	if ts != "" {
		schema := ""
		if ts != "public" {
			schema = "CREATE SCHEMA IF NOT EXISTS " + pgcopy.Ident(ts) + ";\n"
		}
		if _, err := e.Dst.Query(ctx, schema+"CREATE EXTENSION IF NOT EXISTS timescaledb SCHEMA "+pgcopy.Ident(ts)+";"); err != nil {
			return err
		}
		if r.Caggs, err = readCaggs(ctx, e.Src); err != nil {
			return fmt.Errorf("read the continuous aggregates: %w", err)
		}
	}
	skip := map[string]bool{}
	for _, a := range r.Caggs {
		if !a.Finalized {
			return fmt.Errorf("continuous aggregate %s has the old format of TimescaleDB before 2.7; run CALL cagg_migrate(%s) on the source first", a.Rel, pgcopy.Literal(a.SQL()))
		}
		if rangeTypes[a.Type] == "" {
			return fmt.Errorf("continuous aggregate %s is bucketed by a column of type %s, which is not supported", a.Rel, a.Type)
		}
		skip[obj.Views[a.SQL()]] = true
	}
	pre, err := e.toc(ctx, "pre-data")
	if err != nil {
		return err
	}
	var ids []string
	lines := map[string]string{}
	for _, t := range pre {
		lines[t.ID] = t.Line
		if t.Class == "1259" && skip[t.OID] {
			continue
		}
		ids = append(ids, t.ID)
	}
	if r.Failed, err = e.restore(ctx, ids); err != nil {
		return err
	}
	if r.Failed == nil {
		r.Failed = map[string]string{}
	}

	tables, err := e.Src.List(ctx, nil, []pgcopy.Selector{{Schema: "*", Name: "*"}}, pgcopy.ListOptions{})
	if err != nil {
		return err
	}
	hyper, known := map[string]*pgcopy.Table{}, map[string]bool{}
	for _, t := range tables {
		known[t.SQL()] = true
		if t.Hyper != nil {
			hyper[t.SQL()] = t
		}
	}
	post, err := e.toc(ctx, "post-data")
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, t := range pre {
		seen[t.ID] = true
	}
	var early, constraints []string
	r.Indexes, r.Keys, r.Late, r.Final = map[string][]string{}, map[string][]string{}, nil, nil
	for _, t := range post {
		table := obj.Indexes[t.OID]
		switch {
		case seen[t.ID], slices.Contains(obj.Foreign, t.OID) && t.Class == "2606", slices.Contains(obj.TimescaleTr, t.OID) && t.Class == "2620":
		case known[table] && (t.Class == "1259" || t.Class == "2606"):
			if hyper[table] != nil && t.Class == "2606" {
				constraints = append(constraints, obj.Constraints[t.OID])
			} else if hyper[table] != nil {
				early = append(early, t.ID)
			} else {
				r.Indexes[table] = append(r.Indexes[table], t.ID)
				if t.Class == "2606" || slices.Contains(obj.Identities, t.OID) {
					r.Keys[table] = append(r.Keys[table], t.ID)
				}
			}
		case t.Class == "2620" || t.Class == "3466": // triggers and event triggers
			r.Final = append(r.Final, t.ID)
		default:
			r.Late = append(r.Late, t.ID)
		}
	}

	dstTS, err := e.Dst.TimescaleSchema(ctx)
	if err != nil {
		return err
	}
	have := map[string]bool{}
	if len(hyper) > 0 {
		var l []pgcopy.Rel
		if err := e.Dst.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', hypertable_schema, 'name', hypertable_name)), '[]') FROM timescaledb_information.hypertables;`, &l); err != nil {
			return err
		}
		for _, n := range l {
			have[n.SQL()] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(hyper)) {
		if have[name] {
			continue
		}
		t := hyper[name]
		if _, err := e.Dst.Query(ctx, "BEGIN;\n"+strings.Join(t.Hyper.CreateSQL(dstTS, t.Rel), ";\n")+";\nCOMMIT;"); err != nil {
			return fmt.Errorf("create hypertable %s: %w", t.Rel, err)
		}
	}
	for _, q := range constraints {
		if _, err := e.Dst.Query(ctx, q+";"); err != nil && !alreadyThere(err.Error()) {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	failed, err := e.restore(ctx, early)
	if err != nil {
		return err
	}
	maps.Copy(r.Failed, failed)
	for _, name := range slices.Sorted(maps.Keys(hyper)) {
		if q := hyper[name].Hyper.CompressionSQL(hyper[name].Rel); q != "" && !have[name] {
			if _, err := e.Dst.Query(ctx, q+";"); err != nil {
				return fmt.Errorf("compression settings of %s: %w", hyper[name].Rel, err)
			}
		}
	}
	for i := range r.Caggs {
		if err := e.createCagg(ctx, dstTS, &r.Caggs[i]); err != nil {
			return fmt.Errorf("continuous aggregate %s: %w", r.Caggs[i].Rel, err)
		}
	}
	r.Prepared = true
	return e.saveRun(ctx)
}

// retryFailed creates objects that failed because something they use, such as
// a continuous aggregate, came later.
func (e *Engine) retryFailed(ctx context.Context) error {
	for len(e.run.Failed) > 0 {
		before := len(e.run.Failed)
		// In archive order, which respects dependencies.
		var ids []string
		for _, sec := range []string{"pre-data", "post-data"} {
			toc, err := e.toc(ctx, sec)
			if err != nil {
				return err
			}
			for _, t := range toc {
				if _, ok := e.run.Failed[t.ID]; ok && !slices.Contains(ids, t.ID) {
					ids = append(ids, t.ID)
				}
			}
		}
		failed, err := e.restore(ctx, ids)
		if err != nil {
			return err
		}
		if e.run.Failed = failed; e.run.Failed == nil {
			e.run.Failed = map[string]string{}
		}
		if len(failed) >= before {
			break
		}
	}
	return e.saveRun(ctx)
}

func (e *Engine) createCagg(ctx context.Context, ts string, a *cagg) error {
	find := `SELECT pg_catalog.jsonb_build_object('schema', materialization_hypertable_schema, 'name', materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_schema = ` +
		pgcopy.Literal(a.Schema) + ` AND view_name = ` + pgcopy.Literal(a.Name) + `;`
	out, err := e.Dst.Query(ctx, find)
	if err != nil {
		return err
	}
	if out == "" {
		q := "CREATE MATERIALIZED VIEW " + a.SQL() + " WITH (timescaledb.continuous, timescaledb.materialized_only = " + strconv.FormatBool(a.Materialized) + ") AS " +
			strings.TrimSuffix(strings.TrimSpace(a.Definition), ";") + " WITH NO DATA;\n"
		if _, err := e.Dst.Query(ctx, q); err != nil {
			return err
		}
		if out, err = e.Dst.Query(ctx, find); err != nil {
			return err
		}
	}
	if err := json.Unmarshal([]byte(out), &a.Target); err != nil {
		return err
	}
	q := "ALTER MATERIALIZED VIEW " + a.SQL() + " OWNER TO " + pgcopy.Ident(a.Owner) + ";\n"
	interval := pgcopy.Literal(a.Interval) + "::pg_catalog.interval"
	if a.Interval == "" {
		interval = strconv.FormatInt(a.Integer, 10) + "::pg_catalog.int8"
	}
	q += "SELECT " + pgcopy.Ident(ts) + ".set_chunk_time_interval(" + pgcopy.Literal(a.Target.SQL()) + ", " + interval + ");\n"
	if a.Compressed {
		o := []string{"timescaledb.compress = true"}
		if a.SegmentBy != "" {
			o = append(o, "timescaledb.compress_segmentby = "+pgcopy.Literal(a.SegmentBy))
		}
		if a.OrderBy != "" {
			o = append(o, "timescaledb.compress_orderby = "+pgcopy.Literal(a.OrderBy))
		}
		q += "ALTER MATERIALIZED VIEW " + a.SQL() + " SET (" + strings.Join(o, ", ") + ");\n"
	}
	if _, err := e.Dst.Query(ctx, q); err != nil {
		return err
	}
	src, err := columnsOf(ctx, e.Src, a.Mat)
	if err != nil {
		return err
	}
	dst, err := columnsOf(ctx, e.Dst, a.Target)
	if err != nil {
		return err
	}
	if !slices.Equal(src, dst) {
		return errors.New("its stored columns differ between the two TimescaleDB versions")
	}
	return nil
}

// checkShapes stops the run when the source's tables changed since the start.
func (e *Engine) checkShapes(ctx context.Context) error {
	now, err := shapes(ctx, e.Src, false)
	if err != nil {
		return err
	}
	c := changedShapes(e.run.Shapes, now)
	if len(c) == 0 {
		return nil
	}
	if !e.Opt.AcceptSchema {
		if err := e.holdLogical(ctx, c); err != nil {
			return err
		}
		return fatal{fmt.Errorf("the source's tables changed since the copy began: %s. Make the same change in database %s, then start again and accept the schema change", listSome(c, 5), e.Dst.Name)}
	}
	src, err := shapes(ctx, e.Src, true)
	if err != nil {
		return err
	}
	dst, err := shapes(ctx, e.Dst, true)
	if err != nil {
		return err
	}
	if d := changedShapes(dst, src); len(d) > 0 {
		return fatal{fmt.Errorf("these tables still differ between source and target: %s", listSome(d, 5))}
	}
	missing, err := missingValues(ctx, e.Src)
	if err != nil {
		return err
	}
	if e.run.Missing != nil {
		have, err := missingValues(ctx, e.Dst)
		if err != nil {
			return err
		}
		if d := changedMissing(e.run.Missing, missing, have); len(d) > 0 {
			if e.run.Applied {
				// Rows that replication wrote into the column go with it.
				e.run.Timeline = ""
				if err := e.saveRun(ctx); err != nil {
					return err
				}
			}
			return fatal{fmt.Errorf("the default of a new column gave the existing rows other values here than on the source: %s. Drop the column here and add it again with exactly that value as its default, then set the real default", listSome(d, 5))}
		}
	}
	e.run.Shapes, e.run.Missing, e.run.Applied = now, missing, false
	e.Opt.AcceptSchema = false
	return e.saveRun(ctx)
}
