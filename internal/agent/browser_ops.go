package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Table operations of the database browser. The controller sends structured
// requests and the SQL is built here. A statement runs as the owner of the
// table, not as the superuser, so code attached to a table by an application
// (index expressions, triggers) never runs with superuser rights.

// BrowseRoles carries the SCRAM verifiers of the two browser roles.
type BrowseRoles struct {
	Read  string `json:"read"`
	Write string `json:"write"`
}

// BrowseRolesSQL creates or refreshes the roles. The write role joins the
// owner of each database unless that role is, or can become, a superuser or
// a role with access to the server's files or replication.
func BrowseRolesSQL(q BrowseRoles) (string, error) {
	if !scramVerifier.MatchString(q.Read) || !scramVerifier.MatchString(q.Write) {
		return "", errors.New("two SCRAM-SHA-256 verifiers are required")
	}
	return `BEGIN;
DO $pgf$
DECLARE r record;
BEGIN
  IF pg_is_in_recovery() THEN RAISE EXCEPTION 'not the primary'; END IF;
  FOR r IN SELECT unnest(ARRAY['` + BrowseReadRole + `', '` + BrowseWriteRole + `']) AS name LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r.name) THEN EXECUTE format('CREATE ROLE %I', r.name); END IF;
    EXECUTE format('ALTER ROLE %I WITH LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 10', r.name);
    EXECUTE format('ALTER ROLE %I SET temp_file_limit = ''2GB''', r.name);
    EXECUTE format('ALTER ROLE %I SET max_parallel_workers_per_gather = 0', r.name);
    EXECUTE format('GRANT pg_read_all_data, pg_read_all_stats TO %I', r.name);
  END LOOP;
  GRANT pg_write_all_data TO ` + BrowseWriteRole + `;
  FOR r IN SELECT d.datname, o.oid, o.rolname,
      NOT EXISTS (
        WITH RECURSIVE m(oid) AS (SELECT o.oid UNION SELECT a.roleid FROM pg_auth_members a JOIN m ON a.member = m.oid)
        SELECT 1 FROM m JOIN pg_roles x ON x.oid = m.oid
        WHERE x.rolsuper OR x.rolreplication OR x.rolbypassrls OR x.rolcreaterole
          OR x.rolname IN ('pg_execute_server_program', 'pg_write_server_files', 'pg_read_server_files')) AS safe
    FROM pg_database d JOIN pg_roles o ON o.oid = d.datdba WHERE d.datallowconn AND NOT d.datistemplate LOOP
    IF NOT has_database_privilege('` + BrowseReadRole + `', r.datname, 'CONNECT') THEN EXECUTE format('GRANT CONNECT ON DATABASE %I TO ` + BrowseReadRole + `', r.datname); END IF;
    IF NOT has_database_privilege('` + BrowseWriteRole + `', r.datname, 'CONNECT') THEN EXECUTE format('GRANT CONNECT ON DATABASE %I TO ` + BrowseWriteRole + `', r.datname); END IF;
    IF r.safe AND r.rolname <> '` + BrowseWriteRole + `' AND NOT pg_has_role('` + BrowseWriteRole + `', r.oid, 'MEMBER') THEN
      EXECUTE format('GRANT %I TO ` + BrowseWriteRole + `', r.rolname);
    ELSIF NOT r.safe AND EXISTS (SELECT 1 FROM pg_auth_members a WHERE a.roleid = r.oid AND a.member = '` + BrowseWriteRole + `'::regrole) THEN
      EXECUTE format('REVOKE %I FROM ` + BrowseWriteRole + `', r.rolname);
    END IF;
  END LOOP;
END $pgf$;
ALTER ROLE ` + BrowseReadRole + ` PASSWORD ` + quoteLiteral(q.Read) + `;
ALTER ROLE ` + BrowseWriteRole + ` PASSWORD ` + quoteLiteral(q.Write) + `;
COMMIT;
`, nil
}

// BrowseRoles runs BrowseRolesSQL on the primary.
func (o *Ops) BrowseRoles(ctx context.Context, q BrowseRoles) error {
	sql, err := BrowseRolesSQL(q)
	if err != nil {
		return err
	}
	_, err = o.psqlInput(ctx, "postgres", sql)
	return err
}

// IndexColumn is one column of a new index.
type IndexColumn struct {
	Name string `json:"name"`
	Desc bool   `json:"desc,omitempty"`
}

// TableOp is one operation on a table, its index or its chunk.
type TableOp struct {
	Database   string             `json:"database"`
	Schema     string             `json:"schema"`
	Table      string             `json:"table"`
	Op         string             `json:"op"`
	Chunk      string             `json:"chunk,omitempty"`
	ChunkIn    string             `json:"chunk_schema,omitempty"`
	NewName    string             `json:"new_name,omitempty"`
	Comment    string             `json:"comment,omitempty"`
	Role       string             `json:"role,omitempty"`
	Privileges []string           `json:"privileges,omitempty"`
	Options    map[string]*string `json:"options,omitempty"` // null resets
	Interval   string             `json:"interval,omitempty"`
	Index      string             `json:"index,omitempty"`
	Columns    []IndexColumn      `json:"columns,omitempty"`
	Method     string             `json:"method,omitempty"`
	Unique     bool               `json:"unique,omitempty"`
	Confirm    string             `json:"confirm,omitempty"` // drop_old: the table's name
	// SlowOK starts an index build that commits of applications wait for,
	// because the link to the synchronous replica is slow.
	SlowOK bool `json:"slow_ok,omitempty"`
}

// TableOpRun is the state of a started operation.
type TableOpRun struct {
	ID      string    `json:"id"`
	Running bool      `json:"running"`
	Error   string    `json:"error,omitempty"`
	Output  string    `json:"output,omitempty"`
	Started time.Time `json:"started"`
}

// tableInfo is what the statements depend on, read from the live table.
type tableInfo struct {
	Kind       string `json:"kind"`
	Owner      string `json:"owner"`
	Hypertable bool   `json:"hypertable"`
	Extension  string `json:"extension"` // quoted schema of timescaledb, "" without it
	Found      bool   `json:"found"`     // the named chunk or index belongs to the table
	Constraint string `json:"constraint"`
	Comment    string `json:"comment"`
}

var (
	tablePrivileges = []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"}
	indexMethods    = []string{"btree", "hash", "gin", "gist", "brin"}
	tableOptions    = map[string]*regexp.Regexp{}
)

func init() {
	number := regexp.MustCompile(`^[0-9]{1,10}(\.[0-9]{1,6})?$`)
	for _, n := range []string{"fillfactor", "autovacuum_vacuum_threshold", "autovacuum_vacuum_scale_factor", "autovacuum_vacuum_insert_threshold",
		"autovacuum_vacuum_insert_scale_factor", "autovacuum_analyze_threshold", "autovacuum_analyze_scale_factor", "autovacuum_vacuum_cost_delay",
		"autovacuum_vacuum_cost_limit", "autovacuum_freeze_max_age", "toast_tuple_target", "parallel_workers"} {
		tableOptions[n] = number
	}
	tableOptions["autovacuum_enabled"] = regexp.MustCompile(`^(true|false)$`)
}

// indexName is PostgreSQL's usual name for an index.
func indexName(op TableOp) string {
	if op.NewName != "" {
		return op.NewName
	}
	parts := []string{op.Table}
	for _, c := range op.Columns {
		parts = append(parts, c.Name)
	}
	n := strings.Join(parts, "_")
	for len(n) > 59 {
		n = n[:len(n)-1]
	}
	return strings.ToValidUTF8(n, "") + "_idx"
}

// TableOpSQL builds the statement. asOwner is false where the statement needs
// rights beyond the table owner's: a new owner, or USAGE on the schema.
func TableOpSQL(op TableOp, t tableInfo) (sql string, asOwner bool, err error) {
	rel, err := relName(op.Schema, op.Table)
	if err != nil {
		return "", true, err
	}
	fail := func(f string, a ...any) (string, bool, error) { return "", true, fmt.Errorf(f, a...) }
	name := func(n string) bool { return n != "" && validName(n) }
	kind := map[string]string{"v": "VIEW", "m": "MATERIALIZED VIEW", "f": "FOREIGN TABLE"}[t.Kind]
	if kind == "" {
		kind = "TABLE"
	}
	plain := t.Kind == "r" && !t.Hypertable
	isTable := t.Kind == "r" || t.Kind == "p" || t.Kind == "m"
	ownRole := func() error {
		if op.Role == "PUBLIC" {
			return nil
		}
		return roleOK(op.Role)
	}
	switch op.Op {
	case "compress_chunk", "decompress_chunk":
		if !t.Hypertable || !t.Found || !name(op.ChunkIn) || !name(op.Chunk) {
			return fail("%s is not a chunk of %s", op.Chunk, op.Table)
		}
		chunk := quoteLiteral(quoteIdent(op.ChunkIn)+"."+quoteIdent(op.Chunk)) + "::regclass"
		if op.Op == "compress_chunk" {
			return "SELECT " + t.Extension + ".compress_chunk(" + chunk + ", if_not_compressed => true);", true, nil
		}
		return "SELECT " + t.Extension + ".decompress_chunk(" + chunk + ", if_compressed => true);", true, nil
	case "set_chunk_interval":
		if !t.Hypertable {
			return fail("%s is not a hypertable", op.Table)
		}
		iv, err := intervalLit(op.Interval, "chunk interval")
		if err != nil {
			return "", true, err
		}
		return "SELECT " + t.Extension + ".set_chunk_time_interval(" + quoteLiteral(rel) + "::regclass, " + iv + ");", true, nil
	case "analyze":
		if !isTable {
			return fail("only tables can be analyzed")
		}
		return "ANALYZE " + rel + ";", true, nil
	case "vacuum":
		if !isTable {
			return fail("only tables can be vacuumed")
		}
		return gentleVacuum + "VACUUM (ANALYZE) " + rel + ";", true, nil
	case "drop_old":
		if t.Kind != "r" || !strings.HasPrefix(t.Comment, convertMark) {
			return fail("%s is not the old copy of a converted table", op.Table)
		}
		if op.Confirm != op.Table {
			return fail("deleting the old copy needs confirm to repeat its name, %s", op.Table)
		}
		return "DROP TABLE " + rel + ";", true, nil
	case "rename_table":
		if !name(op.NewName) {
			return fail("invalid name %q", op.NewName)
		}
		return "ALTER " + kind + " " + rel + " RENAME TO " + quoteIdent(op.NewName) + ";", true, nil
	case "comment":
		if strings.ContainsRune(op.Comment, 0) || len(op.Comment) > 10000 {
			return fail("invalid comment")
		}
		if strings.HasPrefix(op.Comment, convertMark) || strings.HasPrefix(t.Comment, convertMark) {
			return fail("this comment marks the old copy of a converted table, which may be deleted; it is not set or changed here")
		}
		v := "NULL"
		if op.Comment != "" {
			v = quoteLiteral(op.Comment)
		}
		return "COMMENT ON " + kind + " " + rel + " IS " + v + ";", true, nil
	case "set_owner":
		if err := roleOK(op.Role); err != nil {
			return "", true, err
		}
		return "ALTER " + kind + " " + rel + " OWNER TO " + quoteIdent(op.Role) + ";", false, nil
	case "grant", "revoke":
		if err := ownRole(); err != nil {
			return "", true, err
		}
		if len(op.Privileges) == 0 {
			return fail("choose at least one privilege")
		}
		for _, p := range op.Privileges {
			if !slices.Contains(tablePrivileges, p) {
				return fail("unknown privilege %q", p)
			}
		}
		role := "PUBLIC"
		if op.Role != "PUBLIC" {
			role = quoteIdent(op.Role)
		}
		if op.Op == "grant" {
			// Without USAGE on the schema a table grant has no effect; the
			// schema can belong to another role than the table.
			return "GRANT USAGE ON SCHEMA " + quoteIdent(op.Schema) + " TO " + role + ";\nSET ROLE " + quoteIdent(t.Owner) + ";\nGRANT " +
				strings.Join(op.Privileges, ", ") + " ON " + rel + " TO " + role + ";", false, nil
		}
		return "REVOKE " + strings.Join(op.Privileges, ", ") + " ON " + rel + " FROM " + role + ";", true, nil
	case "set_options":
		if t.Kind != "r" {
			return fail("these settings exist only on tables")
		}
		var set, reset []string
		for _, k := range sortedKeysOf(op.Options) {
			re, v := tableOptions[k], op.Options[k]
			switch {
			case re == nil:
				return fail("unknown setting %q", k)
			case v == nil:
				reset = append(reset, k)
			case !re.MatchString(*v):
				return fail("%s: %q is not a valid value", k, *v)
			default:
				set = append(set, k+" = "+*v)
			}
		}
		var out []string
		if len(set) > 0 {
			out = append(out, "ALTER TABLE "+rel+" SET ("+strings.Join(set, ", ")+");")
		}
		if len(reset) > 0 {
			out = append(out, "ALTER TABLE "+rel+" RESET ("+strings.Join(reset, ", ")+");")
		}
		if len(out) == 0 {
			return fail("nothing to change")
		}
		return strings.Join(out, "\n"), true, nil
	case "create_index":
		if !isTable {
			return fail("only tables have indexes")
		}
		method := op.Method
		if method == "" {
			method = "btree"
		}
		if !slices.Contains(indexMethods, method) || (op.Unique && method != "btree") {
			return fail("index method %q cannot be used here", method)
		}
		var cols []string
		for _, c := range op.Columns {
			if !name(c.Name) {
				return fail("invalid column %q", c.Name)
			}
			col := quoteIdent(c.Name)
			if c.Desc && method == "btree" {
				col += " DESC"
			}
			cols = append(cols, col)
		}
		n := indexName(op)
		if len(cols) == 0 || !name(n) {
			return fail("choose at least one column")
		}
		if t.Found {
			return fail("%s already exists in schema %s", n, op.Schema)
		}
		b := "CREATE "
		if op.Unique {
			b += "UNIQUE "
		}
		b += "INDEX "
		if plain || t.Kind == "m" {
			b += "CONCURRENTLY "
		}
		b += quoteIdent(n) + " ON " + rel + " USING " + method + " (" + strings.Join(cols, ", ") + ")"
		if t.Hypertable && !op.Unique {
			b += " WITH (timescaledb.transaction_per_chunk)" // locks one chunk at a time
		}
		return b + ";", true, nil
	case "drop_index", "rename_index", "reindex":
		if !t.Found || !name(op.Index) {
			return fail("%s has no index %q", op.Table, op.Index)
		}
		idx := quoteIdent(op.Schema) + "." + quoteIdent(op.Index)
		switch op.Op {
		case "rename_index":
			if !name(op.NewName) {
				return fail("invalid name %q", op.NewName)
			}
			return "ALTER INDEX " + idx + " RENAME TO " + quoteIdent(op.NewName) + ";", true, nil
		case "reindex":
			if !plain && t.Kind != "m" {
				return fail("an index of a hypertable or partitioned table cannot be rebuilt in one step without blocking writes")
			}
			return "REINDEX INDEX CONCURRENTLY " + idx + ";", true, nil
		}
		if t.Constraint != "" {
			return fail("the index belongs to the constraint %s, which keeps the data unique; it is not dropped here", t.Constraint)
		}
		if plain || t.Kind == "m" {
			return "DROP INDEX CONCURRENTLY " + idx + ";", true, nil
		}
		return "DROP INDEX " + idx + ";", true, nil
	}
	return fail("unknown operation %q", op.Op)
}

// gentleVacuum gives a VACUUM the pace of autovacuum. At full speed its WAL
// holds up commits that wait for a synchronous replica.
const gentleVacuum = "SET vacuum_cost_delay = '2ms';\nSET vacuum_cost_limit = 200;\n"

func (o *Ops) tableInfo(ctx context.Context, op TableOp) (tableInfo, error) {
	var t tableInfo
	rel, err := relName(op.Schema, op.Table)
	if err != nil {
		return t, err
	}
	if op.Database == "" || !validName(op.Database) {
		return t, errors.New("a database is required")
	}
	out, err := o.psqlInput(ctx, op.Database, `SET search_path = pg_catalog;
SELECT coalesce((SELECT quote_ident(n.nspname) FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'timescaledb'), '');`)
	if err != nil {
		return t, err
	}
	ext := strings.TrimSpace(out)
	hyper, found := "false", "false"
	if ext != "" {
		hyper = `EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`
	}
	constraint := "''"
	switch op.Op {
	case "compress_chunk", "decompress_chunk":
		if ext != "" {
			found = `EXISTS (SELECT 1 FROM timescaledb_information.chunks k WHERE k.hypertable_schema = n.nspname AND k.hypertable_name = c.relname
  AND k.chunk_schema = ` + quoteLiteral(op.ChunkIn) + ` AND k.chunk_name = ` + quoteLiteral(op.Chunk) + `)`
		}
	case "create_index":
		found = `EXISTS (SELECT 1 FROM pg_class x WHERE x.relnamespace = n.oid AND x.relname = ` + quoteLiteral(indexName(op)) + `)`
	case "drop_index", "rename_index", "reindex":
		sel := ` FROM pg_index i JOIN pg_class x ON x.oid = i.indexrelid WHERE i.indrelid = c.oid AND x.relname = ` + quoteLiteral(op.Index)
		found = `EXISTS (SELECT 1` + sel + `)`
		constraint = `coalesce((SELECT k.conname FROM pg_constraint k WHERE k.contype IN ('p', 'u', 'x') AND k.conindid IN (SELECT i.indexrelid` + sel + `) LIMIT 1), '')`
	}
	out, err = o.psqlInput(ctx, op.Database, `SET search_path = pg_catalog;
SELECT json_build_object('kind', c.relkind, 'owner', pg_get_userbyid(c.relowner), 'hypertable', `+hyper+`, 'extension', `+quoteLiteral(ext)+`,
  'found', `+found+`, 'constraint', `+constraint+`, 'comment', coalesce(obj_description(c.oid, 'pg_class'), ''))
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.oid = to_regclass(`+quoteLiteral(rel)+`) AND n.nspname !~ '^(pg_|_timescaledb_|timescaledb_|information_schema$|pgforge$)';`)
	if err != nil {
		return t, err
	}
	if strings.TrimSpace(out) == "" {
		return t, fmt.Errorf("no table %s.%s in %s", op.Schema, op.Table, op.Database)
	}
	return t, json.Unmarshal([]byte(strings.TrimSpace(out)), &t)
}

type tableRuns struct {
	mu   sync.Mutex
	runs map[string]*TableOpRun
}

// StartTableOp checks an operation and runs it. A quick one is finished in
// the answer; a long one (an index on a large table, a vacuum) goes on and
// is read with TableOpRun.
func (o *Ops) StartTableOp(ctx context.Context, op TableOp) (*TableOpRun, error) {
	t, err := o.tableInfo(ctx, op)
	if err != nil {
		return nil, err
	}
	stmt, asOwner, err := TableOpSQL(op, t)
	if err != nil {
		return nil, err
	}
	// CONCURRENTLY waits for old transactions with a lock that stops nobody.
	// Giving up there would throw away hours of work.
	wait := "5s"
	if strings.Contains(stmt, " CONCURRENTLY ") {
		wait = "0"
	}
	script := "SET lock_timeout = '" + wait + "';\nSET search_path = pg_catalog;\nSET application_name = 'pgforge-browser';\n"
	switch op.Op {
	case "compress_chunk", "create_index", "reindex":
		script += awaitSync
	case "decompress_chunk":
		if l, err := o.chunkLayout(ctx, op); err != nil {
			return nil, err
		} else if l != nil {
			script += l.decompressScript(op, t.Owner)
		}
	}
	if asOwner {
		script += "SET ROLE " + quoteIdent(t.Owner) + ";\n"
	}
	script += stmt + "\n"

	return o.startRun(op.Database, script, func(err error) error {
		if err != nil && op.Op == "create_index" {
			return errors.Join(err, o.dropInvalidIndex(op.Database, op.Schema, indexName(op)))
		}
		if err != nil && op.Op == "reindex" {
			return errors.Join(err, o.dropRebuiltIndex(op))
		}
		return err
	})
}

// startRun runs a psql script in the background. It waits a moment, so a
// short one is answered at once.
func (o *Ops) startRun(db, script string, after func(error) error) (*TableOpRun, error) {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	run := &TableOpRun{ID: hex.EncodeToString(b), Running: true, Started: time.Now().UTC()}
	o.tableRuns.mu.Lock()
	if o.tableRuns.runs == nil {
		o.tableRuns.runs = map[string]*TableOpRun{}
	}
	for id, r := range o.tableRuns.runs {
		if !r.Running && time.Since(r.Started) > 24*time.Hour {
			delete(o.tableRuns.runs, id)
		}
	}
	o.tableRuns.runs[run.ID] = run
	o.tableRuns.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer working("work on a table in database %s", db)()
		out, err := o.psqlInput(context.Background(), db, script)
		if after != nil {
			err = after(err)
		}
		o.tableRuns.mu.Lock()
		run.Running, run.Output = false, strings.TrimSpace(out)
		if err != nil {
			run.Error = psqlErr(err)
		}
		o.tableRuns.mu.Unlock()
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}
	return o.TableOpRun(run.ID)
}

var psqlError = regexp.MustCompile(`(?s)ERROR:\s*(.*)`)

// psqlErr is PostgreSQL's own message, without the docker command around it.
func psqlErr(err error) string {
	if m := psqlError.FindStringSubmatch(err.Error()); m != nil {
		return strings.TrimSpace(m[1])
	}
	return err.Error()
}

// dropInvalidIndex removes what a failed CREATE INDEX CONCURRENTLY leaves
// behind: an index that slows writes down and serves no query.
func (o *Ops) dropInvalidIndex(db, schema, name string) error {
	idx := quoteIdent(schema) + "." + quoteIdent(name)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := o.psql(ctx, db, `SELECT count(*) FROM pg_catalog.pg_index WHERE indexrelid = pg_catalog.to_regclass(`+quoteLiteral(idx)+`) AND NOT indisvalid`)
	if err != nil {
		return err
	}
	if n, _ := strconv.Atoi(strings.TrimSpace(out)); n == 0 {
		return nil
	}
	if _, err := o.psqlInput(ctx, db, "SET lock_timeout = '30s';\nDROP INDEX CONCURRENTLY "+idx+";\n"); err != nil {
		return fmt.Errorf("the unfinished index %s is still there, drop it: %w", name, err)
	}
	return nil
}

// dropRebuiltIndex removes the half-built copy (_ccnew), or the replaced
// original (_ccold), that a failed REINDEX CONCURRENTLY leaves behind.
func (o *Ops) dropRebuiltIndex(op TableOp) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	rel, err := relName(op.Schema, op.Table)
	if err != nil {
		return err
	}
	out, err := o.psqlInput(ctx, op.Database, `SET search_path = pg_catalog;
SELECT coalesce(json_agg(x.relname), '[]') FROM pg_index i JOIN pg_class x ON x.oid = i.indexrelid WHERE i.indrelid = to_regclass(`+quoteLiteral(rel)+`) AND NOT i.indisvalid
  AND x.relname ~ '_cc(new|old)[0-9]*$' AND (regexp_replace(x.relname, '_cc(new|old)[0-9]*$', '') = `+quoteLiteral(op.Index)+` OR length(x.relname) > 60 AND starts_with(`+quoteLiteral(op.Index)+`, regexp_replace(x.relname, '_cc(new|old)[0-9]*$', '')));`)
	if err != nil {
		return err
	}
	var left []string
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &left); err != nil {
		return err
	}
	for _, name := range left {
		err = errors.Join(err, o.dropInvalidIndex(op.Database, op.Schema, name))
	}
	return err
}

// TableOpRun returns the state of an operation.
func (o *Ops) TableOpRun(id string) (*TableOpRun, error) {
	o.tableRuns.mu.Lock()
	defer o.tableRuns.mu.Unlock()
	r, ok := o.tableRuns.runs[id]
	if !ok {
		return nil, errors.New("this operation is not known; the agent was restarted, so check the table for the result")
	}
	cp := *r
	return &cp, nil
}
