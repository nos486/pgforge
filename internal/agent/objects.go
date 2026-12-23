package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
)

// Databases, roles and extensions (plan §7.3 Extensions page, wizard step 8
// users and databases). The controller sends structured operations; the SQL
// is built here with quoted identifiers and literals, so no SQL text comes
// from the request.

// PGObjects is the live state of the instance.
type PGObjects struct {
	Databases []PGDatabase     `json:"databases"`
	Roles     []PGRole         `json:"roles"`
	Available []PGAvailableExt `json:"available"`
}

// PGDatabase is one non-template database with its installed extensions.
type PGDatabase struct {
	Name       string        `json:"name"`
	Owner      string        `json:"owner"`
	SizeBytes  int64         `json:"size_bytes"`
	ConnLimit  int           `json:"conn_limit"`
	AllowConn  bool          `json:"allow_conn"`
	Extensions []PGExtension `json:"extensions"`
	// Collations are collations whose rules changed since the database was
	// built with them (another glibc or ICU): text indexes may be wrong.
	Collations []string `json:"collations,omitempty"`
	// Locales are the operating system's locales the database needs: without
	// one of them PostgreSQL refuses connections or queries.
	Locales []string `json:"locales,omitempty"`
}

// PGExtension is an installed extension.
type PGExtension struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	Schema         string `json:"schema"`
	DefaultVersion string `json:"default_version"`
}

// PGRole is a role (pg_* roles are left out).
type PGRole struct {
	Name        string   `json:"name"`
	Login       bool     `json:"login"`
	Superuser   bool     `json:"superuser"`
	CreateDB    bool     `json:"createdb"`
	CreateRole  bool     `json:"createrole"`
	Replication bool     `json:"replication"`
	ConnLimit   int      `json:"conn_limit"`
	MemberOf    []string `json:"member_of"`
}

// PGAvailableExt is an extension the image ships.
type PGAvailableExt struct {
	Name           string `json:"name"`
	DefaultVersion string `json:"default_version"`
	Comment        string `json:"comment"`
}

// ObjectOp is one change. Op is one of create_role, alter_role,
// set_password, grant_role, revoke_role, create_database, alter_database,
// create_extension, update_extension, drop_extension, drop_database,
// drop_role.
type ObjectOp struct {
	Op         string `json:"op"`
	Name       string `json:"name"`               // role, database or extension
	Database   string `json:"database,omitempty"` // extension ops
	Owner      string `json:"owner,omitempty"`
	Role       string `json:"role,omitempty"` // grant/revoke: the group role
	Login      *bool  `json:"login,omitempty"`
	CreateDB   *bool  `json:"createdb,omitempty"`
	CreateRole *bool  `json:"createrole,omitempty"`
	ConnLimit  *int   `json:"conn_limit,omitempty"`
	Password   string `json:"password,omitempty"` // SCRAM-SHA-256 verifier only
	Schema     string `json:"schema,omitempty"`
	Version    string `json:"version,omitempty"`
	Cascade    bool   `json:"cascade,omitempty"`
}

// ObjectsRequest runs operations in order, stopping at the first failure.
type ObjectsRequest struct {
	Ops []ObjectOp `json:"ops"`
}

// ObjectResult reports one operation.
type ObjectResult struct {
	Op    ObjectOp `json:"op"`
	OK    bool     `json:"ok"`
	Error string   `json:"error,omitempty"`
}

// ExtensionDeps is the dry run of DROP EXTENSION: objects outside the
// extension that depend on it, and extensions that need it.
type ExtensionDeps struct {
	Objects    []string `json:"objects"`
	Extensions []string `json:"extensions"`
}

// ProtectedRoles and ProtectedDatabases are owned by PGForge and Patroni.
var (
	ProtectedRoles     = map[string]bool{"postgres": true, "replicator": true, "rewind_user": true, "pgbouncer_auth": true, "pgforge_monitor": true, "pgforge_browse_read": true, "pgforge_browse_write": true, spec.MoveRole: true}
	ProtectedDatabases = map[string]bool{"postgres": true, "template0": true, "template1": true}
	extName            = regexp.MustCompile(`^[a-z0-9_][a-z0-9_-]{0,62}$`)
	extVersion         = regexp.MustCompile(`^[A-Za-z0-9._-]{1,32}$`)
	scramVerifier      = regexp.MustCompile(`^SCRAM-SHA-256\$[0-9]+:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+$`)
)

func roleOK(n string) error {
	if n == "" || !validName(n) || strings.HasPrefix(n, "pg_") {
		return fmt.Errorf("invalid role name %q", n)
	}
	if ProtectedRoles[n] || strings.HasPrefix(n, spec.EntryRolePrefix) {
		return fmt.Errorf("role %s is managed by PGForge", n)
	}
	return nil
}

func dbOK(n string) error {
	if n == "" || !validName(n) {
		return fmt.Errorf("invalid database name %q", n)
	}
	if ProtectedDatabases[n] {
		return fmt.Errorf("database %s is managed by PGForge", n)
	}
	return nil
}

func roleAttrs(op ObjectOp) string {
	var b strings.Builder
	flag := func(p *bool, yes, no string) {
		if p != nil {
			if *p {
				b.WriteString(" " + yes)
			} else {
				b.WriteString(" " + no)
			}
		}
	}
	flag(op.Login, "LOGIN", "NOLOGIN")
	flag(op.CreateDB, "CREATEDB", "NOCREATEDB")
	flag(op.CreateRole, "CREATEROLE", "NOCREATEROLE")
	if op.ConnLimit != nil {
		b.WriteString(" CONNECTION LIMIT " + strconv.Itoa(*op.ConnLimit))
	}
	if op.Password != "" {
		b.WriteString(" PASSWORD " + quoteLiteral(op.Password))
	}
	return b.String()
}

// ObjectSQL returns the database to connect to and the statement(s) of one
// operation. Every statement fails on a standby (read-only transaction).
func ObjectSQL(op ObjectOp) (db, sql string, err error) {
	if op.Password != "" && !scramVerifier.MatchString(op.Password) {
		return "", "", errors.New("password must be a SCRAM-SHA-256 verifier")
	}
	if op.ConnLimit != nil && *op.ConnLimit < -1 {
		return "", "", errors.New("connection limit must be -1 or more")
	}
	ext := func() error {
		if !extName.MatchString(op.Name) {
			return fmt.Errorf("invalid extension name %q", op.Name)
		}
		if op.Database == "" || !validName(op.Database) || op.Database == "template0" {
			return fmt.Errorf("invalid database %q", op.Database)
		}
		return nil
	}
	switch op.Op {
	case "entry_role":
		return entryRoleSQL(op)
	case "create_role", "alter_role", "set_password", "drop_role":
		if err := roleOK(op.Name); err != nil {
			return "", "", err
		}
		switch op.Op {
		case "create_role":
			return "postgres", "CREATE ROLE " + quoteIdent(op.Name) + " WITH" + roleAttrs(op) + ";", nil
		case "alter_role":
			a := roleAttrs(ObjectOp{Login: op.Login, CreateDB: op.CreateDB, CreateRole: op.CreateRole, ConnLimit: op.ConnLimit})
			if a == "" {
				return "", "", errors.New("alter_role: nothing to change")
			}
			return "postgres", "ALTER ROLE " + quoteIdent(op.Name) + " WITH" + a + ";", nil
		case "set_password":
			if op.Password == "" {
				return "", "", errors.New("set_password: no verifier")
			}
			return "postgres", "ALTER ROLE " + quoteIdent(op.Name) + " WITH PASSWORD " + quoteLiteral(op.Password) + ";", nil
		default:
			return "postgres", "DROP ROLE " + quoteIdent(op.Name) + ";", nil
		}
	case "grant_role", "revoke_role":
		if err := roleOK(op.Name); err != nil {
			return "", "", err
		}
		if op.Role == "" || !validName(op.Role) || ProtectedRoles[op.Role] || op.Role == op.Name {
			return "", "", fmt.Errorf("invalid group role %q", op.Role)
		}
		if op.Op == "grant_role" {
			return "postgres", "GRANT " + quoteIdent(op.Role) + " TO " + quoteIdent(op.Name) + ";", nil
		}
		return "postgres", "REVOKE " + quoteIdent(op.Role) + " FROM " + quoteIdent(op.Name) + ";", nil
	case "create_database", "alter_database", "drop_database":
		if err := dbOK(op.Name); err != nil {
			return "", "", err
		}
		if op.Owner != "" && (!validName(op.Owner) || (op.Owner != "postgres" && roleOK(op.Owner) != nil)) {
			return "", "", fmt.Errorf("invalid owner %q", op.Owner)
		}
		switch op.Op {
		case "create_database":
			q := "CREATE DATABASE " + quoteIdent(op.Name)
			if op.Owner != "" {
				q += " OWNER " + quoteIdent(op.Owner)
			}
			if op.ConnLimit != nil {
				q += " CONNECTION LIMIT " + strconv.Itoa(*op.ConnLimit)
			}
			return "postgres", q + ";", nil
		case "alter_database":
			var parts []string
			if op.Owner != "" {
				parts = append(parts, "ALTER DATABASE "+quoteIdent(op.Name)+" OWNER TO "+quoteIdent(op.Owner)+";")
			}
			if op.ConnLimit != nil {
				parts = append(parts, "ALTER DATABASE "+quoteIdent(op.Name)+" CONNECTION LIMIT "+strconv.Itoa(*op.ConnLimit)+";")
			}
			if len(parts) == 0 {
				return "", "", errors.New("alter_database: nothing to change")
			}
			return "postgres", strings.Join(parts, "\n"), nil
		default:
			return "postgres", "DROP DATABASE " + quoteIdent(op.Name) + ";", nil
		}
	case "create_extension":
		if err := ext(); err != nil {
			return "", "", err
		}
		q := "CREATE EXTENSION IF NOT EXISTS " + quoteIdent(op.Name)
		if op.Schema != "" {
			if !validName(op.Schema) {
				return "", "", fmt.Errorf("invalid schema %q", op.Schema)
			}
			q += " SCHEMA " + quoteIdent(op.Schema)
		}
		if op.Cascade {
			q += " CASCADE"
		}
		return op.Database, q + ";", nil
	case "update_extension":
		if err := ext(); err != nil {
			return "", "", err
		}
		q := "ALTER EXTENSION " + quoteIdent(op.Name) + " UPDATE"
		if op.Version != "" {
			if !extVersion.MatchString(op.Version) {
				return "", "", fmt.Errorf("invalid version %q", op.Version)
			}
			q += " TO " + quoteLiteral(op.Version)
		}
		return op.Database, q + ";", nil
	case "drop_extension":
		if err := ext(); err != nil {
			return "", "", err
		}
		if op.Name == "timescaledb" || op.Name == "plpgsql" {
			return "", "", fmt.Errorf("%s cannot be dropped from the panel", op.Name)
		}
		q := "DROP EXTENSION " + quoteIdent(op.Name)
		if op.Cascade {
			q += " CASCADE"
		}
		return op.Database, q + ";", nil
	}
	return "", "", fmt.Errorf("unknown operation %q", op.Op)
}

const objectsQuery = `SELECT json_build_object(
 'databases', (SELECT coalesce(json_agg(json_build_object('name', d.datname, 'owner', pg_get_userbyid(d.datdba),
    'size_bytes', CASE WHEN d.datallowconn THEN pg_database_size(d.oid) ELSE 0 END, 'conn_limit', d.datconnlimit,
    'allow_conn', d.datallowconn, 'locales', json_build_array(d.datcollate, d.datctype)) ORDER BY d.datname), '[]') FROM pg_database d WHERE NOT d.datistemplate),
 'roles', (SELECT coalesce(json_agg(json_build_object('name', r.rolname, 'login', r.rolcanlogin, 'superuser', r.rolsuper,
    'createdb', r.rolcreatedb, 'createrole', r.rolcreaterole, 'replication', r.rolreplication, 'conn_limit', r.rolconnlimit,
    'member_of', (SELECT coalesce(json_agg(g.rolname ORDER BY g.rolname), '[]') FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid WHERE m.member = r.oid))
    ORDER BY r.rolname), '[]') FROM pg_roles r WHERE r.rolname !~ '^pg_'),
 'available', (SELECT coalesce(json_agg(json_build_object('name', name, 'default_version', coalesce(default_version, ''), 'comment', coalesce(comment, '')) ORDER BY name), '[]') FROM pg_available_extensions))`

const extensionsQuery = `SELECT coalesce(json_agg(json_build_object('name', e.extname, 'version', e.extversion, 'schema', n.nspname,
  'default_version', coalesce(a.default_version, '')) ORDER BY e.extname), '[]')
FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace LEFT JOIN pg_available_extensions a ON a.name = e.extname`

// collationsQuery compares the version PostgreSQL recorded with the one of the
// library it runs with, for the database and the collations its columns use.
const collationsQuery = `SELECT coalesce(json_agg(x.n ORDER BY x.n), '[]') FROM (
  SELECT 'the default collation of the database (' || d.datcollversion || ' to ' || pg_database_collation_actual_version(d.oid) || ')' AS n
    FROM pg_database d WHERE d.datname = current_database() AND d.datcollversion <> pg_database_collation_actual_version(d.oid)
  UNION ALL
  SELECT quote_ident(c.collname) || ' (' || c.collversion || ' to ' || pg_collation_actual_version(c.oid) || ')'
    FROM pg_collation c WHERE c.collversion <> pg_collation_actual_version(c.oid)
     AND EXISTS (SELECT 1 FROM pg_index i WHERE c.oid = ANY (i.indcollation::oid[]))) x`

// localesQuery lists the locales of the database and of its columns' collations.
const localesQuery = `SELECT json_agg(DISTINCT x.l) FROM (
  SELECT unnest(ARRAY[datcollate, datctype]::text[]) AS l FROM pg_database WHERE datname = current_database()
  UNION ALL
  SELECT unnest(ARRAY[c.collcollate, c.collctype]::text[]) FROM pg_collation c
   WHERE c.collprovider = 'c' AND EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attcollation = c.oid AND a.attrelid >= 16384)) x WHERE x.l IS NOT NULL`

// Objects reads databases, roles, available extensions and the extensions
// installed in every database that accepts connections.
func (o *Ops) Objects(ctx context.Context) (*PGObjects, error) {
	out, err := o.psql(ctx, "postgres", objectsQuery)
	if err != nil {
		return nil, err
	}
	var res PGObjects
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &res); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	for i := range res.Databases {
		d := &res.Databases[i]
		d.Extensions = []PGExtension{}
		if !d.AllowConn {
			continue
		}
		out, err := o.psqlCatalog(ctx, d.Name, extensionsQuery)
		if err != nil {
			return nil, fmt.Errorf("extensions of %s: %w", d.Name, err)
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &d.Extensions); err != nil {
			return nil, fmt.Errorf("extensions of %s: %w", d.Name, err)
		}
		if out, err := o.psqlCatalog(ctx, d.Name, collationsQuery); err == nil {
			_ = json.Unmarshal([]byte(strings.TrimSpace(out)), &d.Collations)
		}
		if out, err := o.psqlCatalog(ctx, d.Name, localesQuery); err == nil {
			_ = json.Unmarshal([]byte(strings.TrimSpace(out)), &d.Locales)
		}
	}
	return &res, nil
}

// ApplyObjects runs the operations in order and stops at the first error.
func (o *Ops) ApplyObjects(ctx context.Context, req ObjectsRequest) ([]ObjectResult, error) {
	out := []ObjectResult{}
	for _, op := range req.Ops {
		db, q, err := ObjectSQL(op)
		if err == nil {
			run := o.psqlInput
			if op.Op == "create_extension" {
				run = o.psqlOwnPath
			}
			_, err = run(ctx, db, q)
		}
		res := ObjectResult{Op: op, OK: err == nil}
		res.Op.Password = ""
		if err != nil {
			res.Error = err.Error()
			out = append(out, res)
			return out, fmt.Errorf("%s %s: %w", op.Op, op.Name, err)
		}
		out = append(out, res)
	}
	return out, nil
}

// ExtensionDependents lists what DROP EXTENSION would also remove (or
// refuse without CASCADE).
func (o *Ops) ExtensionDependents(ctx context.Context, db, name string) (*ExtensionDeps, error) {
	if !extName.MatchString(name) || db == "" || !validName(db) {
		return nil, errors.New("invalid database or extension")
	}
	q := `WITH ext AS (SELECT oid FROM pg_extension WHERE extname = ` + quoteLiteral(name) + `),
members AS (SELECT classid, objid FROM pg_depend WHERE refclassid = 'pg_extension'::regclass AND refobjid = (SELECT oid FROM ext) AND deptype = 'e')
SELECT json_build_object(
 'objects', (SELECT coalesce(json_agg(DISTINCT pg_describe_object(d.classid, d.objid, 0)), '[]')
   FROM pg_depend d JOIN members m ON d.refclassid = m.classid AND d.refobjid = m.objid
   WHERE d.deptype = 'n' AND d.classid NOT IN ('pg_amop'::regclass, 'pg_amproc'::regclass)
     AND NOT EXISTS (SELECT 1 FROM pg_depend x WHERE x.classid = d.classid AND x.objid = d.objid AND x.deptype = 'e')),
 'extensions', (SELECT coalesce(json_agg(e.extname ORDER BY e.extname), '[]')
   FROM pg_depend d JOIN pg_extension e ON e.oid = d.objid
   WHERE d.classid = 'pg_extension'::regclass AND d.refclassid = 'pg_extension'::regclass AND d.refobjid = (SELECT oid FROM ext)))`
	out, err := o.psql(ctx, db, q)
	if err != nil {
		return nil, err
	}
	var res ExtensionDeps
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &res); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	return &res, nil
}
