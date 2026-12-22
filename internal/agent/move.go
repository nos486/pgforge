package agent

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/pgmigrate"
	"github.com/nos486/pgforge/internal/spec"
)

// Moving a database to another cluster of the same controller. The copy is a
// migration (migratecopy.go) that the target's primary runs. Here is the
// rest: the source opens itself for the copy and stops its writers, the
// target gets the roles and settings, and the shared address holds the
// database's queries while it changes.

// MoveRole is a role the database uses, with its password verifier.
type MoveRole struct {
	Name       string `json:"name"`
	Login      bool   `json:"login"`
	Superuser  bool   `json:"superuser"`
	Inherit    bool   `json:"inherit"`
	CreateDB   bool   `json:"createdb"`
	CreateRole bool   `json:"createrole"`
	BypassRLS  bool   `json:"bypassrls"`
	ConnLimit  int    `json:"conn_limit"`
	ValidUntil string `json:"valid_until,omitempty"`
	Verifier   string `json:"verifier,omitempty"`
	// Settings are the name=value pairs of ALTER ROLE ... SET.
	Settings []string    `json:"settings,omitempty"`
	MemberOf []MoveGrant `json:"member_of,omitempty"`
}

// MoveGrant is a membership. Inherit and Set exist since PostgreSQL 16.
type MoveGrant struct {
	Role    string `json:"role"`
	Admin   bool   `json:"admin"`
	Inherit *bool  `json:"inherit"`
	Set     *bool  `json:"set"`
}

// MoveSettings are the parts of a database that a copy of its schema leaves out.
type MoveSettings struct {
	ConnLimit int `json:"conn_limit"`
	// ACL is nil while the database has the default privileges.
	ACL []MoveACL `json:"acl"`
	// Settings by role; "" is ALTER DATABASE ... SET.
	Settings map[string][]string `json:"settings"`
}

// MoveACL is one privilege on the database; an empty role is PUBLIC.
type MoveACL struct {
	Role      string `json:"role"`
	Privilege string `json:"privilege"`
	Grantable bool   `json:"grantable"`
}

// MoveSource is what a database looks like before it moves.
type MoveSource struct {
	Facts    *MigrationFacts `json:"facts"`
	Roles    []MoveRole      `json:"roles"`
	Settings MoveSettings    `json:"settings"`
	Prepared int             `json:"prepared"` // prepared transactions
}

// moveRolesSQL finds the roles that own something in the database, have a
// privilege or a setting there or use it now, their members, and the groups
// of all of them.
const moveRolesSQL = `WITH RECURSIVE db AS (SELECT oid, datdba FROM pg_database WHERE datname = current_database()),
used AS (
 SELECT s.refobjid AS oid FROM pg_shdepend s, db WHERE s.refclassid = 'pg_authid'::regclass AND (s.dbid = db.oid OR (s.dbid = 0 AND s.classid = 'pg_database'::regclass AND s.objid = db.oid))
 UNION SELECT datdba FROM db
 UNION SELECT s.setrole FROM pg_db_role_setting s, db WHERE s.setdatabase = db.oid AND s.setrole <> 0
 UNION SELECT a.usesysid FROM pg_stat_activity a, db WHERE a.datid = db.oid AND a.usesysid IS NOT NULL
), members AS (SELECT oid FROM used UNION SELECT m.member FROM pg_auth_members m JOIN members ON m.roleid = members.oid),
wanted AS (SELECT oid FROM members UNION SELECT m.roleid FROM pg_auth_members m JOIN wanted ON m.member = wanted.oid)
SELECT coalesce(json_agg(json_build_object('name', a.rolname, 'login', a.rolcanlogin, 'superuser', a.rolsuper, 'inherit', a.rolinherit,
 'createdb', a.rolcreatedb, 'createrole', a.rolcreaterole, 'bypassrls', a.rolbypassrls, 'conn_limit', a.rolconnlimit,
 'valid_until', coalesce(a.rolvaliduntil::text, ''), 'verifier', coalesce(a.rolpassword, ''),
 'settings', (SELECT coalesce(to_json(s.setconfig), '[]') FROM (SELECT 1) one LEFT JOIN pg_db_role_setting s ON s.setrole = a.oid AND s.setdatabase = 0),
 'member_of', (SELECT coalesce(json_agg(json_build_object('role', g.rolname, 'admin', m.admin_option,
    'inherit', (to_jsonb(m) ->> 'inherit_option')::bool, 'set', (to_jsonb(m) ->> 'set_option')::bool) ORDER BY g.rolname), '[]')
   FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid WHERE m.member = a.oid)) ORDER BY a.rolname), '[]')
FROM pg_authid a WHERE a.oid IN (SELECT oid FROM wanted) AND a.rolname !~ '^pg_';`

const moveSettingsSQL = `SELECT json_build_object('conn_limit', d.datconnlimit,
 'acl', CASE WHEN d.datacl IS NOT NULL THEN (SELECT coalesce(json_agg(json_build_object('role', CASE WHEN x.grantee = 0 THEN '' ELSE pg_get_userbyid(x.grantee) END,
    'privilege', x.privilege_type, 'grantable', x.is_grantable)), '[]') FROM aclexplode(d.datacl) x) END,
 'settings', (SELECT coalesce(json_object_agg(CASE WHEN s.setrole = 0 THEN '' ELSE pg_get_userbyid(s.setrole) END, s.setconfig), '{}') FROM pg_db_role_setting s WHERE s.setdatabase = d.oid))
FROM pg_database d WHERE d.datname = current_database();`

func ownRole(n string) bool {
	return ProtectedRoles[n] || strings.HasPrefix(n, spec.EntryRolePrefix)
}

func (o *Ops) moveJSON(ctx context.Context, db, q string, v any) error {
	out, err := o.psqlInput(ctx, db, q)
	if err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), v); err != nil {
		return fmt.Errorf("unexpected psql output: %w", err)
	}
	return nil
}

// MoveInspect reads a database of this primary and what belongs to it. It
// changes nothing.
func (o *Ops) MoveInspect(ctx context.Context, database string, port int) (*MoveSource, error) {
	if err := dbOK(database); err != nil {
		return nil, err
	}
	// The server's own socket, as postgres.
	facts, err := o.inspect(ctx, MigrationSource{Host: "/var/run/postgresql", Port: port, Database: database, User: "postgres", SSLMode: "disable"})
	if err != nil {
		return nil, err
	}
	m := &MoveSource{Facts: facts}
	if err := o.moveJSON(ctx, database, moveRolesSQL, &m.Roles); err != nil {
		return nil, err
	}
	m.Roles = slices.DeleteFunc(m.Roles, func(r MoveRole) bool { return ownRole(r.Name) })
	for i := range m.Roles {
		r := &m.Roles[i]
		r.MemberOf = slices.DeleteFunc(r.MemberOf, func(g MoveGrant) bool { return ownRole(g.Role) })
	}
	if err := o.moveJSON(ctx, database, moveSettingsSQL, &m.Settings); err != nil {
		return nil, err
	}
	return m, o.moveJSON(ctx, database, `SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database();`, &m.Prepared)
}

// MoveSourceRequest changes the source. Actions, in the order of a move:
//
//	open   creates the role the copy reads with, and the publication
//	lock   stops the writers: read-only, and every session ends
//	unlock takes lock back
//	seal   refuses every connection to the old copy
//	close  removes the role and the publication
type MoveSourceRequest struct {
	Database string `json:"database"`
	Action   string `json:"action"`
	Password string `json:"password,omitempty"` // open: a SCRAM verifier
	// Tables are kept in sync with logical replication (open).
	Tables []pgcopy.Rel `json:"tables,omitempty"`
}

const dropMovePublication = "DROP PUBLICATION IF EXISTS " + pgmigrate.Publication + ";"

// MoveSource runs one action on the source.
func (o *Ops) MoveSource(ctx context.Context, r MoveSourceRequest) error {
	if err := dbOK(r.Database); err != nil {
		return err
	}
	run := func(db, q string) error {
		// The database may be closed for writes, also for this session.
		_, err := o.psqlInput(ctx, db, "SET default_transaction_read_only = off;\n"+q)
		return err
	}
	db, lit := quoteIdent(r.Database), quoteLiteral(r.Database)
	switch r.Action {
	case "open":
		if !scramVerifier.MatchString(r.Password) {
			return errors.New("password must be a SCRAM-SHA-256 verifier")
		}
		// It reads every row, also behind row level security, and sees who
		// uses the database.
		q := "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = '" + spec.MoveRole + "') THEN CREATE ROLE " + spec.MoveRole + "; END IF; END $$;\n" +
			"ALTER ROLE " + spec.MoveRole + " LOGIN REPLICATION BYPASSRLS PASSWORD " + quoteLiteral(r.Password) + ";\n" +
			"GRANT pg_read_all_data, pg_monitor TO " + spec.MoveRole + ";\n" +
			"GRANT CONNECT ON DATABASE " + db + " TO " + spec.MoveRole + ";"
		if err := run("postgres", q); err != nil {
			return err
		}
		q = dropMovePublication
		if len(r.Tables) > 0 {
			q += "\n" + pgmigrate.PublicationSQL(r.Tables)
		}
		return run(r.Database, q)
	case "lock", "unlock":
		var ts string
		if err := o.moveJSON(ctx, r.Database, `SELECT to_json(coalesce((SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'), ''));`, &ts); err != nil {
			return err
		}
		if r.Action == "unlock" {
			return run(r.Database, pgmigrate.ResumeSQL(r.Database, ts))
		}
		return run(r.Database, pgmigrate.StopSQL(r.Database, ts))
	case "seal":
		return run("postgres", "ALTER DATABASE "+db+" WITH ALLOW_CONNECTIONS false;\nSELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = "+lit+";")
	case "close":
		var open bool
		if err := o.moveJSON(ctx, "postgres", `SELECT to_json(coalesce((SELECT datallowconn FROM pg_database WHERE datname = `+lit+`), false));`, &open); err != nil {
			return err
		}
		if open {
			if err := run(r.Database, dropMovePublication); err != nil {
				return err
			}
		}
		return run("postgres", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '"+spec.MoveRole+"';\n"+
			"DO $$ DECLARE d name; BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = '"+spec.MoveRole+"') THEN\n"+
			"FOR d IN SELECT datname FROM pg_catalog.pg_database WHERE datacl::text LIKE '%"+spec.MoveRole+"=%' LOOP\n"+
			"EXECUTE pg_catalog.format('REVOKE ALL ON DATABASE %I FROM "+spec.MoveRole+"', d); END LOOP;\n"+
			"DROP ROLE "+spec.MoveRole+"; END IF; END $$;")
	}
	return errors.New("action must be open, lock, unlock, seal or close")
}

// MoveRoles is what the target did with the roles.
type MoveRoles struct {
	// Conflicts are login roles that are here with another password.
	Conflicts []string `json:"conflicts"`
	Missing   []string `json:"missing"`
	Created   []string `json:"created"`
}

// MoveRolesRequest compares roles with those of this primary, and with
// Create makes the missing ones. Update names roles that an earlier request
// created: they follow a password change.
type MoveRolesRequest struct {
	Roles  []MoveRole `json:"roles"`
	Create bool       `json:"create"`
	Update []string   `json:"update,omitempty"`
}

var settingName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.$]{0,127}$`)

// listSettings hold a list that is already quoted, like pg_dump treats them.
var listSettings = []string{"local_preload_libraries", "search_path", "session_preload_libraries", "shared_preload_libraries", "temp_tablespaces", "unix_socket_directories"}

func settingSQL(target, kv string) (string, error) {
	k, v, ok := strings.Cut(kv, "=")
	if !ok || !settingName.MatchString(k) {
		return "", fmt.Errorf("invalid setting %q", kv)
	}
	if slices.Contains(listSettings, strings.ToLower(k)) {
		parts, err := splitList(v)
		if err != nil {
			return "", fmt.Errorf("setting %s: %w", k, err)
		}
		v = strings.Join(parts, ", ")
	} else {
		v = quoteLiteral(v)
	}
	return target + " SET " + k + " = " + v + ";\n", nil
}

// splitList reads a list setting and quotes every element again.
func splitList(v string) ([]string, error) {
	var out []string
	for rest := strings.TrimSpace(v); rest != ""; {
		var e string
		if rest[0] == '"' {
			i := 1
			for ; i < len(rest); i++ {
				if rest[i] == '"' {
					if i+1 < len(rest) && rest[i+1] == '"' {
						i++
					} else {
						break
					}
				}
				e += string(rest[i])
			}
			if i >= len(rest) {
				return nil, errors.New("unbalanced quotes")
			}
			rest = strings.TrimSpace(rest[i+1:])
			if rest != "" && rest[0] != ',' {
				return nil, errors.New("unexpected text after a quoted element")
			}
		} else {
			i := strings.IndexByte(rest, ',')
			if i < 0 {
				i = len(rest)
			}
			e, rest = strings.TrimSpace(rest[:i]), rest[i:]
		}
		out = append(out, quoteLiteral(e))
		rest = strings.TrimSpace(strings.TrimPrefix(rest, ","))
	}
	if out == nil {
		out = []string{"''"}
	}
	return out, nil
}

func moveRoleSQL(r MoveRole) (string, error) {
	flag := func(on bool, s string) string {
		if on {
			return " " + s
		}
		return " NO" + s
	}
	name := quoteIdent(r.Name)
	q := "CREATE ROLE " + name + " WITH" + flag(r.Login, "LOGIN") + flag(r.Inherit, "INHERIT") + flag(r.CreateDB, "CREATEDB") +
		flag(r.CreateRole, "CREATEROLE") + flag(r.BypassRLS, "BYPASSRLS") + " CONNECTION LIMIT " + strconv.Itoa(r.ConnLimit)
	if r.Verifier != "" {
		q += " PASSWORD " + quoteLiteral(r.Verifier)
	}
	if r.ValidUntil != "" {
		q += " VALID UNTIL " + quoteLiteral(r.ValidUntil)
	}
	q += ";\n"
	for _, s := range r.Settings {
		x, err := settingSQL("ALTER ROLE "+name, s)
		if err != nil {
			return "", fmt.Errorf("role %s: %w", r.Name, err)
		}
		q += x
	}
	return q, nil
}

func grantSQL(r MoveRole, g MoveGrant) string {
	q := "GRANT " + quoteIdent(g.Role) + " TO " + quoteIdent(r.Name)
	if g.Inherit != nil && g.Set != nil {
		return q + fmt.Sprintf(" WITH ADMIN %t, INHERIT %t, SET %t;\n", g.Admin, *g.Inherit, *g.Set)
	}
	if g.Admin {
		q += " WITH ADMIN OPTION"
	}
	return q + ";\n"
}

// MoveRoles compares and creates roles on the target. The password verifiers
// are taken over as they are: the shared address logs in with what its
// clients proved against the old server, which only works with the same one.
func (o *Ops) MoveRoles(ctx context.Context, r MoveRolesRequest) (*MoveRoles, error) {
	var have map[string]*struct {
		Login    bool   `json:"login"`
		Verifier string `json:"verifier"`
	}
	if err := o.moveJSON(ctx, "postgres", `SELECT json_object_agg(rolname, json_build_object('login', rolcanlogin, 'verifier', coalesce(rolpassword, ''))) FROM pg_authid;`, &have); err != nil {
		return nil, err
	}
	out := &MoveRoles{Conflicts: []string{}, Missing: []string{}, Created: []string{}}
	create, grants, update := "", "", ""
	for _, x := range r.Roles {
		if err := roleOK(x.Name); err != nil {
			return nil, err
		}
		h := have[x.Name]
		switch {
		case h == nil:
			out.Missing = append(out.Missing, x.Name)
			q, err := moveRoleSQL(x)
			if err != nil {
				return nil, err
			}
			create += q
			for _, g := range x.MemberOf {
				if ownRole(g.Role) || !validName(g.Role) {
					return nil, fmt.Errorf("role %s: invalid group %q", x.Name, g.Role)
				}
				grants += grantSQL(x, g)
			}
		case x.Login && x.Verifier != "" && h.Verifier != x.Verifier && slices.Contains(r.Update, x.Name):
			update += "ALTER ROLE " + quoteIdent(x.Name) + " PASSWORD " + quoteLiteral(x.Verifier) + ";\n"
		case x.Login && x.Verifier != "" && (!h.Login || h.Verifier != x.Verifier):
			out.Conflicts = append(out.Conflicts, x.Name)
		}
	}
	if !r.Create || create+update == "" || len(out.Conflicts) > 0 {
		return out, nil
	}
	if _, err := o.psqlInput(ctx, "postgres", "BEGIN;\nSET LOCAL log_statement = 'none';\nSET LOCAL log_min_error_statement = 'panic';\n"+create+grants+update+"COMMIT;"); err != nil {
		return nil, err
	}
	out.Created = out.Missing
	return out, nil
}

// MoveSettingsRequest brings privileges and settings to the copy.
type MoveSettingsRequest struct {
	Database string `json:"database"`
	MoveSettings
}

var moveACLs = map[string]bool{"CREATE": true, "CONNECT": true, "TEMPORARY": true}

// MoveSettings applies them to the target database. It can run again.
func (o *Ops) MoveSettings(ctx context.Context, r MoveSettingsRequest) error {
	if err := dbOK(r.Database); err != nil {
		return err
	}
	db := quoteIdent(r.Database)
	q := "BEGIN;\nALTER DATABASE " + db + " CONNECTION LIMIT " + strconv.Itoa(r.ConnLimit) + ";\n"
	if r.ACL != nil {
		q += "REVOKE ALL ON DATABASE " + db + " FROM PUBLIC;\n"
	}
	for _, a := range r.ACL {
		if !moveACLs[a.Privilege] {
			return fmt.Errorf("unknown privilege %q", a.Privilege)
		}
		if a.Role != "" && (ownRole(a.Role) || !validName(a.Role)) {
			continue
		}
		who := "PUBLIC"
		if a.Role != "" {
			who = quoteIdent(a.Role)
		}
		q += "GRANT " + a.Privilege + " ON DATABASE " + db + " TO " + who
		if a.Grantable && a.Role != "" {
			q += " WITH GRANT OPTION"
		}
		q += ";\n"
	}
	for role, l := range r.Settings {
		if role != "" && (ownRole(role) || !validName(role)) {
			continue
		}
		target := "ALTER DATABASE " + db
		if role != "" {
			target = "ALTER ROLE " + quoteIdent(role) + " IN DATABASE " + db
		}
		for _, kv := range l {
			// The copy uses this one itself, and lifts it at the switch.
			if role == "" && strings.HasPrefix(kv, "default_transaction_read_only=") {
				continue
			}
			x, err := settingSQL(target, kv)
			if err != nil {
				return err
			}
			q += x
		}
	}
	_, err := o.psqlInput(ctx, "postgres", q+"COMMIT;")
	return err
}

// EntryPauseRequest holds one database in the pooler of the shared address,
// or lets it go on.
type EntryPauseRequest struct {
	Database string `json:"database"`
	Action   string `json:"action"` // pause, reload, resume
	// Kill ends the sessions instead of waiting for them. Session pooling
	// needs it: such a client keeps its server until it leaves.
	Kill bool `json:"kill,omitempty"`
	// WaitSeconds is how long open transactions may take.
	WaitSeconds int `json:"wait_seconds,omitempty"`
	// Host and Port are where the database must lead after reload.
	Host string `json:"host,omitempty"`
	Port int    `json:"port,omitempty"`
}

var (
	entryConfigDir = "/app/" + spec.EntryProject + "/config"
	entryDatabase  = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}$`)
	entryUser      = regexp.MustCompile(`^"([^"]+)" "([^"]+)"`)
)

// entryConsole connects to the admin console of the local pooler. Its user is
// the first of the user list.
func entryConsole(ctx context.Context) (*pgconn.PgConn, error) {
	ini, err := os.ReadFile(filepath.Join(entryConfigDir, "pgbouncer.ini"))
	if err != nil {
		return nil, fmt.Errorf("this server does not have the shared address: %w", err)
	}
	users, err := os.ReadFile(filepath.Join(entryConfigDir, "userlist.txt"))
	if err != nil {
		return nil, err
	}
	pem, err := os.ReadFile(filepath.Join(entryConfigDir, "certs", "ca.crt"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(pem)
	u := entryUser.FindSubmatch(users)
	if u == nil {
		return nil, errors.New("the pooler of the shared address has no user")
	}
	keys := map[string]string{}
	for sc := bufio.NewScanner(bytes.NewReader(ini)); sc.Scan(); {
		if k, v, ok := strings.Cut(sc.Text(), " = "); ok {
			keys[k] = v
		}
	}
	port, err := strconv.ParseUint(keys["listen_port"], 10, 16)
	if err != nil {
		return nil, errors.New("the pooler of the shared address has no port")
	}
	cfg, err := pgconn.ParseConfig("")
	if err != nil {
		return nil, err
	}
	// Nothing may come from PG* variables of the environment.
	cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database = keys["listen_addr"], uint16(port), string(u[1]), string(u[2]), "pgbouncer"
	cfg.Fallbacks, cfg.RuntimeParams, cfg.ConnectTimeout = nil, map[string]string{}, 5*time.Second
	cfg.DialFunc = (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	cfg.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: keys["listen_addr"]}
	return pgconn.ConnectConfig(ctx, cfg)
}

// EntryPause pauses, reloads or resumes one database. After pause returns, no
// query of it runs through this pooler, and new ones wait.
func (o *Ops) EntryPause(ctx context.Context, r EntryPauseRequest) error {
	if !entryDatabase.MatchString(r.Database) || r.Database == "pgbouncer" {
		return fmt.Errorf("invalid database %q", r.Database)
	}
	if r.WaitSeconds == 0 {
		r.WaitSeconds = 30
	}
	db := quoteIdent(r.Database)
	conn, err := entryConsole(ctx)
	if err != nil {
		return fmt.Errorf("shared address: %w", err)
	}
	defer func() { closeQuietly(conn) }()
	run := func(ctx context.Context, q string) ([]*pgconn.Result, error) { return conn.Exec(ctx, q).ReadAll() }
	resume := func(ctx context.Context) error {
		if _, err := run(ctx, "RESUME "+db); err != nil && !strings.Contains(err.Error(), "not paused") && !strings.Contains(err.Error(), "no such database") {
			return err
		}
		return nil
	}
	switch r.Action {
	case "pause":
		cmd := "PAUSE "
		if r.Kill {
			cmd = "KILL "
		}
		pctx, cancel := context.WithTimeout(ctx, time.Duration(r.WaitSeconds)*time.Second)
		defer cancel()
		_, err := run(pctx, cmd+db)
		switch {
		case err == nil, strings.Contains(err.Error(), "already"):
			return nil
		case strings.Contains(err.Error(), "no such database"):
			return nil // nobody used it since the pooler started
		}
		// The console is still waiting: let the queries go on.
		waited := pctx.Err() != nil
		closeQuietly(conn)
		rctx, cancel2 := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel2()
		if conn, err2 := entryConsole(rctx); err2 == nil {
			_, _ = conn.Exec(rctx, "RESUME "+db).ReadAll()
			closeQuietly(conn)
		}
		if waited {
			return fmt.Errorf("a transaction in %s was still open after %d seconds", r.Database, r.WaitSeconds)
		}
		return err
	case "reload":
		if _, err := run(ctx, "RELOAD"); err != nil {
			return err
		}
		res, err := run(ctx, "SHOW DATABASES")
		if err != nil || len(res) == 0 {
			return fmt.Errorf("the pooler does not show its databases: %v", err)
		}
		col := map[string]int{}
		for i, f := range res[0].FieldDescriptions {
			col[f.Name] = i
		}
		for _, row := range res[0].Rows {
			if string(row[col["name"]]) != r.Database {
				continue
			}
			if h, p := string(row[col["host"]]), string(row[col["port"]]); h != r.Host || p != strconv.Itoa(r.Port) {
				return fmt.Errorf("the pooler still sends %s to %s:%s", r.Database, h, p)
			}
			return nil
		}
		return fmt.Errorf("the pooler does not know %s after the reload", r.Database)
	case "resume":
		return resume(ctx)
	}
	return errors.New("action must be pause, reload or resume")
}

func closeQuietly(c *pgconn.PgConn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = c.Close(ctx)
}

func (s *Server) moveRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/move/source", func(w http.ResponseWriter, r *http.Request) {
		port, _ := strconv.Atoi(r.URL.Query().Get("port"))
		out, err := s.Ops.MoveInspect(r.Context(), r.URL.Query().Get("database"), port)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/move/source", func(w http.ResponseWriter, r *http.Request) {
		var req MoveSourceRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "move of "+req.Database+": "+req.Action, map[string]bool{"done": true}, s.Ops.MoveSource(r.Context(), req))
	})
	mux.HandleFunc("POST /v1/move/roles", func(w http.ResponseWriter, r *http.Request) {
		var req MoveRolesRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.MoveRoles(r.Context(), req)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/move/settings", func(w http.ResponseWriter, r *http.Request) {
		var req MoveSettingsRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "settings of "+req.Database+" taken over", map[string]bool{"done": true}, s.Ops.MoveSettings(r.Context(), req))
	})
	mux.HandleFunc("POST /v1/entry/database", func(w http.ResponseWriter, r *http.Request) {
		var req EntryPauseRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "shared address: "+req.Action+" "+req.Database, map[string]bool{"done": true}, s.Ops.EntryPause(r.Context(), req))
	})
}
