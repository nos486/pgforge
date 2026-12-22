package agent

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// DBInfo is what a dump does not carry but a restore needs: the properties of
// the database itself, the roles its objects belong to, and versions.
type DBInfo struct {
	Version    string        `json:"version"`
	Major      int           `json:"major"`
	Preload    string        `json:"preload"`
	Extensions []PGExtension `json:"extensions"`
	Roles      []string      `json:"roles"`
	Owner      string        `json:"owner"`
	Encoding   string        `json:"encoding"`
	// Provider is c (libc), i (ICU) or b (builtin).
	Provider  string      `json:"provider"`
	Collate   string      `json:"collate"`
	CType     string      `json:"ctype"`
	Locale    string      `json:"locale,omitempty"`
	ConnLimit int         `json:"conn_limit"`
	Settings  []DBSetting `json:"settings,omitempty"`
	// Grants on the database; Default means nobody changed them.
	DefaultACL bool      `json:"default_acl"`
	Grants     []DBGrant `json:"grants,omitempty"`
}

// DBSetting is an ALTER DATABASE ... SET (Role empty) or ALTER ROLE ... IN DATABASE ... SET.
type DBSetting struct {
	Role  string `json:"role,omitempty"`
	Name  string `json:"name"`
	Value string `json:"value"`
}

// DBGrant is a privilege on the database; Role empty is PUBLIC.
type DBGrant struct {
	Role      string `json:"role,omitempty"`
	Privilege string `json:"privilege"`
	Grantable bool   `json:"grantable,omitempty"`
}

func (i DBInfo) extension(name string) string {
	for _, e := range i.Extensions {
		if e.Name == name {
			return e.Version
		}
	}
	return ""
}

func (o *op) dbInfo(ctx context.Context, d pgcopy.DB, i *DBInfo) error {
	err := d.QueryJSON(ctx, `SELECT pg_catalog.jsonb_build_object(
 'version', pg_catalog.current_setting('server_version'), 'major', pg_catalog.current_setting('server_version_num')::int / 10000,
 'preload', pg_catalog.current_setting('shared_preload_libraries'),
 'extensions', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', e.extname, 'version', e.extversion, 'schema', n.nspname) ORDER BY e.extname), '[]')
   FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace),
 'roles', (SELECT coalesce(pg_catalog.jsonb_agg(rolname ORDER BY rolname), '[]') FROM pg_catalog.pg_roles WHERE rolname !~ '^pg_'),
 'owner', pg_catalog.pg_get_userbyid(b.datdba), 'encoding', pg_catalog.pg_encoding_to_char(b.encoding),
 'provider', coalesce(pg_catalog.to_jsonb(b)->>'datlocprovider', 'c'), 'collate', b.datcollate, 'ctype', b.datctype,
 'locale', coalesce(pg_catalog.to_jsonb(b)->>'datlocale', pg_catalog.to_jsonb(b)->>'daticulocale', ''), 'conn_limit', b.datconnlimit,
 'settings', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('role', coalesce(r.rolname, ''), 'name', pg_catalog.split_part(v, '=', 1), 'value', pg_catalog.substr(v, pg_catalog.strpos(v, '=') + 1))), '[]')
   FROM pg_catalog.pg_db_role_setting s LEFT JOIN pg_catalog.pg_roles r ON r.oid = s.setrole, pg_catalog.unnest(s.setconfig) v
   WHERE s.setdatabase = b.oid AND v !~ '^timescaledb\.restoring='),
 'default_acl', b.datacl IS NULL,
 'grants', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('role', coalesce(r.rolname, ''), 'privilege', a.privilege_type, 'grantable', a.is_grantable)), '[]')
   FROM pg_catalog.aclexplode(b.datacl) a LEFT JOIN pg_catalog.pg_roles r ON r.oid = a.grantee WHERE a.grantee = 0 OR r.oid IS NOT NULL)
) FROM pg_catalog.pg_database b WHERE b.datname = pg_catalog.current_database();`, i)
	if err != nil {
		return fmt.Errorf("read the database's properties: %w", err)
	}
	if i.Major < 16 {
		return fmt.Errorf("table and database backups need PostgreSQL 16 or newer, this is %s", i.Version)
	}
	return nil
}

// createRolesSQL creates the roles that do not exist, without login.
func (i DBInfo) createRolesSQL() string {
	var b strings.Builder
	for _, r := range i.Roles {
		fmt.Fprintf(&b, "DO $pgf$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = %s) THEN EXECUTE pg_catalog.format('CREATE ROLE %%I NOLOGIN', %s); END IF; END $pgf$;\n", quoteLiteral(r), quoteLiteral(r))
	}
	return b.String() + "SELECT 1;"
}

// createDatabaseSQL creates an empty database with the same encoding and locale.
func (i DBInfo) createDatabaseSQL(name string) string {
	q := "CREATE DATABASE " + quoteIdent(name) + " TEMPLATE template0 OWNER " + quoteIdent(i.Owner) + " ENCODING " + quoteLiteral(i.Encoding) +
		" LC_COLLATE " + quoteLiteral(i.Collate) + " LC_CTYPE " + quoteLiteral(i.CType)
	switch i.Provider {
	case "i":
		q += " LOCALE_PROVIDER icu ICU_LOCALE " + quoteLiteral(i.Locale)
	case "b":
		q += " LOCALE_PROVIDER builtin BUILTIN_LOCALE " + quoteLiteral(i.Locale)
	}
	return q + ";"
}

// propertiesSQL sets the connection limit, settings and grants on database name.
func (i DBInfo) propertiesSQL(name string) string {
	var b strings.Builder
	db := quoteIdent(name)
	if i.ConnLimit >= 0 {
		fmt.Fprintf(&b, "ALTER DATABASE %s CONNECTION LIMIT %d;\n", db, i.ConnLimit)
	}
	for _, s := range i.Settings {
		who := "DATABASE " + db
		if s.Role != "" {
			who = "ROLE " + quoteIdent(s.Role) + " IN DATABASE " + db
		}
		// FROM CURRENT stores the value exactly as it was, lists included.
		fmt.Fprintf(&b, "BEGIN; DO $pgf$ BEGIN PERFORM pg_catalog.set_config(%s, %s, true); END $pgf$; ALTER %s SET %s FROM CURRENT; COMMIT;\n",
			quoteLiteral(s.Name), quoteLiteral(s.Value), who, settingIdent(s.Name))
	}
	if !i.DefaultACL {
		fmt.Fprintf(&b, "REVOKE ALL ON DATABASE %s FROM PUBLIC;\n", db)
		for _, g := range i.Grants {
			to, opt := "PUBLIC", ""
			if g.Role != "" {
				to = quoteIdent(g.Role)
			}
			if g.Grantable {
				opt = " WITH GRANT OPTION"
			}
			fmt.Fprintf(&b, "GRANT %s ON DATABASE %s TO %s%s;\n", dbPrivilege(g.Privilege), db, to, opt)
		}
	}
	return b.String()
}

// settingIdent quotes both parts of a "extension.setting" name.
func settingIdent(n string) string {
	p := strings.Split(n, ".")
	for i := range p {
		p[i] = quoteIdent(p[i])
	}
	return strings.Join(p, ".")
}

func dbPrivilege(p string) string {
	switch p {
	case "CREATE", "CONNECT", "TEMPORARY":
		return p
	}
	return "CONNECT"
}

// short cuts an identifier so that suffix still fits into 63 bytes.
func short(name, suffix string) string {
	if n := 63 - len(suffix); len(name) > n {
		name = strings.ToValidUTF8(name[:n], "")
	}
	return name + suffix
}

func bytesText(n int64) string {
	const unit = 1024
	if n < unit {
		return strconv.FormatInt(n, 10) + " B"
	}
	v, u := float64(n)/unit, 0
	for v >= unit && u < 4 {
		v, u = v/unit, u+1
	}
	return strconv.FormatFloat(v, 'f', 1, 64) + " " + [...]string{"KiB", "MiB", "GiB", "TiB", "PiB"}[u]
}
