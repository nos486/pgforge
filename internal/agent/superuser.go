package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// The agent works as the superuser postgres in every database, also in those
// that belong to an application's role. The owner of a database can create
// functions and views in it and set its search_path, so a name that PostgreSQL
// has to look up could lead to code of the owner, which would then run as the
// superuser. Every session therefore starts with a search_path that has only
// PostgreSQL's own objects; anything else is written with its schema.

// trustedPath is the environment of psql that sets this search_path. A value
// from the client goes before the settings of the database and the role.
const trustedPath = "PGOPTIONS=-c search_path=pg_catalog"

// psqlDB is a database for psql's -d option, which reads a name such as "a=b"
// as a connection string.
func psqlDB(db string) string {
	if strings.Contains(db, "=") || strings.Contains(db, "://") {
		return connName(db)
	}
	return db
}

// psql runs one statement list as the superuser of the local PostgreSQL.
func (o *Ops) psql(ctx context.Context, db, q string) (string, error) {
	return o.X.Exec(ctx, "docker", "exec", "-e", trustedPath, "-u", "postgres", "postgres",
		"psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-h", "/var/run/postgresql", "-d", psqlDB(db), "-c", q)
}

// psqlCatalog is psql for queries of the system catalogs. TimescaleDB is not
// loaded: after a change of the image a database whose extension waits for its
// update refuses every other query.
func (o *Ops) psqlCatalog(ctx context.Context, db, q string) (string, error) {
	return o.X.Exec(ctx, "docker", "exec", "-e", trustedPath+" -c timescaledb.disable_load=on", "-u", "postgres", "postgres",
		"psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-h", "/var/run/postgresql", "-d", psqlDB(db), "-c", q)
}

// psqlInput runs SQL from stdin, so password verifiers never appear in a
// process list.
func (o *Ops) psqlInput(ctx context.Context, db, q string) (string, error) {
	return o.X.ExecInput(ctx, []byte(q), "docker", "exec", "-i", "-e", trustedPath, "-u", "postgres", "postgres",
		"psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-h", "/var/run/postgresql", "-d", psqlDB(db), "-f", "-")
}

// hasConversions is true in a database with PGForge's list of table
// conversions. A view of that name would run its owner's code.
const hasConversions = `EXISTS (SELECT 1 FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner WHERE c.oid = to_regclass('pgforge_convert.jobs') AND c.relkind = 'r' AND r.rolsuper)`

// psqlOwnPath is psqlInput with the search_path of the database, which says in
// what schema CREATE EXTENSION puts its objects. q must not call anything.
func (o *Ops) psqlOwnPath(ctx context.Context, db, q string) (string, error) {
	return o.X.ExecInput(ctx, []byte(q), "docker", "exec", "-i", "-u", "postgres", "postgres",
		"psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-h", "/var/run/postgresql", "-d", psqlDB(db), "-f", "-")
}

// tsCalled are the functions of TimescaleDB that the agent calls.
var tsCalled = []string{"add_compression_policy", "add_continuous_aggregate_policy", "add_retention_policy", "alter_job",
	"approximate_row_count", "by_range", "chunk_compression_stats", "chunks_detailed_size", "create_hypertable", "drop_chunks",
	"hypertable_approximate_size", "hypertable_compression_stats", "hypertable_detailed_size", "hypertable_size", "remove_compression_policy",
	"remove_continuous_aggregate_policy", "remove_retention_policy", "show_chunks"}

// timescaleSQL finds the schema of the extension and functions that somebody
// put beside the ones the agent calls under the same name: PostgreSQL could
// choose one of those, for its better matching parameters.
var timescaleSQL = `SELECT coalesce((SELECT json_build_object('schema', quote_ident(n.nspname), 'foreign', (
  SELECT string_agg(DISTINCT p.proname, ', ') FROM pg_proc p WHERE p.pronamespace = e.extnamespace
    AND p.oid NOT IN (SELECT d.objid FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass AND d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid AND d.deptype = 'e')
    AND p.proname IN ('` + strings.Join(tsCalled, "', '") + `')))
 FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'timescaledb'), '{}')`

// A schema name that can stand anywhere in a statement, also inside a quoted
// DO block.
var plainSchema = regexp.MustCompile(`^([a-z_][a-z0-9_$]*|"[^"'\\[:cntrl:]]+")$`)

// timescaleIn returns the quoted schema of the timescaledb extension of a
// database, or "" when the database does not have it.
func (o *Ops) timescaleIn(ctx context.Context, db string) (string, error) {
	out, err := o.psql(ctx, db, timescaleSQL)
	if err != nil {
		return "", err
	}
	return timescaleSchema(db, out)
}

// timescaleSchema reads the answer to timescaleSQL.
func timescaleSchema(db, out string) (string, error) {
	var r struct{ Schema, Foreign string }
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &r); err != nil {
		return "", fmt.Errorf("unexpected psql output: %w", err)
	}
	switch {
	case r.Schema == "":
		return "", nil
	case !plainSchema.MatchString(r.Schema):
		return "", fmt.Errorf("the timescaledb extension of %s is in the schema %s, a name PGForge does not work with", db, r.Schema)
	case r.Foreign != "":
		return "", fmt.Errorf("%s has functions with the names of TimescaleDB's own beside them (%s in the schema %s). PGForge does not call them as the superuser: rename or drop the ones that are not part of the extension", db, r.Foreign, r.Schema)
	}
	return r.Schema, nil
}

var errNoTimescale = errors.New("this database does not have the timescaledb extension")

// timescale runs q in a database with TimescaleDB; {ts} in q stands for the
// schema of the extension and goes before each of its functions.
func (o *Ops) timescale(ctx context.Context, db, q string) (string, error) {
	ts, err := o.timescaleIn(ctx, db)
	if err != nil {
		return "", err
	}
	if ts == "" {
		return "", errNoTimescale
	}
	return o.psqlInput(ctx, db, strings.ReplaceAll(q, "{ts}", ts))
}
