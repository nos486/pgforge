package spec

import "strings"

// ReservedRoles and ReservedDatabases belong to PGForge and Patroni.
var (
	ReservedRoles     = map[string]bool{"postgres": true, "replicator": true, "rewind_user": true, "pgbouncer_auth": true, "pgforge_monitor": true, "pgforge_browse_read": true, "pgforge_browse_write": true, MoveRole: true}
	ReservedDatabases = map[string]bool{"postgres": true, "template0": true, "template1": true}
)

// Extensions are the extensions of the standard image (plan §7.3, §7.5) and
// the library each needs in shared_preload_libraries ("" for none).
var Extensions = map[string]string{
	"timescaledb": "timescaledb", "timescaledb_toolkit": "", "pg_stat_statements": "pg_stat_statements",
	"pgaudit": "pgaudit", "pg_wait_sampling": "pg_wait_sampling", "pg_qualstats": "pg_qualstats",
	"pg_stat_kcache": "pg_stat_kcache", "credcheck": "credcheck", "pg_partman": "", "pg_repack": "",
	"vector": "", "postgis": "", "postgis_topology": "", "postgis_raster": "", "postgis_sfcgal": "",
	"address_standardizer": "", "pgrouting": "", "h3": "", "h3_postgis": "", "hypopg": "",
	"pg_trgm": "", "btree_gin": "", "btree_gist": "", "hstore": "", "citext": "", "uuid-ossp": "",
	"pgcrypto": "", "unaccent": "", "tablefunc": "", "intarray": "", "ltree": "", "fuzzystrmatch": "",
	"cube": "", "earthdistance": "", "pg_buffercache": "", "pg_prewarm": "", "pgstattuple": "",
	"pg_visibility": "", "amcheck": "", "pageinspect": "", "pg_freespacemap": "", "pgrowlocks": "",
	"pg_walinspect": "", "postgres_fdw": "", "dblink": "", "file_fdw": "",
}

// PreloadNeeded lists the libraries the declared extensions need that the
// given shared_preload_libraries value lacks.
func (c *Cluster) PreloadNeeded(preload string) map[string][]string {
	have := map[string]bool{}
	for _, l := range strings.Split(preload, ",") {
		have[strings.TrimSpace(l)] = true
	}
	out := map[string][]string{}
	for _, d := range c.Databases {
		for _, e := range d.Extensions {
			if lib := Extensions[e]; lib != "" && !have[lib] {
				out[lib] = append(out[lib], d.Name)
			}
		}
	}
	return out
}

func (c *Cluster) validateObjects(add func(Severity, string, string, ...any)) {
	users := map[string]bool{}
	for _, u := range c.Users {
		switch {
		case u.Name == "" || !validIdent(u.Name):
			add(Blocker, "users", "user %q needs a plain name (at most 63 characters, no double quote)", u.Name)
		case ReservedRoles[u.Name] || strings.HasPrefix(u.Name, "pg_") || strings.HasPrefix(u.Name, EntryRolePrefix):
			add(Blocker, "users", "user %s is reserved for PGForge or PostgreSQL", u.Name)
		case users[u.Name]:
			add(Blocker, "users", "user %s is listed twice", u.Name)
		}
		users[u.Name] = true
		if u.ConnectionLimit < 0 {
			add(Blocker, "users", "%s: connection_limit must not be negative (0 = no limit)", u.Name)
		}
		if u.CreateRole {
			add(Warning, "users", "%s: createrole lets the role create and change other roles", u.Name)
		}
	}
	for _, u := range c.Users {
		for _, g := range u.MemberOf {
			switch {
			case g == u.Name:
				add(Blocker, "users", "%s cannot be a member of itself", u.Name)
			case ReservedRoles[g]:
				add(Blocker, "users", "%s: membership in %s is not allowed", u.Name, g)
			case !users[g] && !strings.HasPrefix(g, "pg_"):
				add(Blocker, "users", "%s: member_of %s is neither a listed user nor a predefined pg_ role", u.Name, g)
			}
		}
	}
	dbs := map[string]bool{}
	for _, d := range c.Databases {
		switch {
		case d.Name == "" || !validIdent(d.Name):
			add(Blocker, "databases", "database %q needs a plain name", d.Name)
		case ReservedDatabases[d.Name]:
			add(Blocker, "databases", "database %s is managed by PGForge", d.Name)
		case dbs[d.Name]:
			add(Blocker, "databases", "database %s is listed twice", d.Name)
		}
		dbs[d.Name] = true
		if d.Owner != "" && d.Owner != "postgres" && !users[d.Owner] {
			add(Blocker, "databases", "%s: owner %s is not a listed user", d.Name, d.Owner)
		}
		if d.ConnectionLimit < 0 {
			add(Blocker, "databases", "%s: connection_limit must not be negative (0 = no limit)", d.Name)
		}
		seen := map[string]bool{}
		for _, e := range d.Extensions {
			lib, known := Extensions[e]
			switch {
			case seen[e]:
				add(Blocker, "extensions", "%s: extension %s is listed twice", d.Name, e)
			case e == "pg_cron":
				add(Blocker, "extensions", "%s: pg_cron lives in the postgres database (cron.database_name); use cron.schedule_in_database for jobs here", d.Name)
			case !known:
				add(Warning, "extensions", "%s: %s is not in the standard image; it must have been added to the image (Extensions page, pgforge extension add)", d.Name, e)
			case e == "file_fdw" || e == "dblink":
				add(Warning, "extensions", "%s: %s reaches outside the database; allow it only on purpose", d.Name, e)
			}
			_ = lib
			seen[e] = true
		}
	}
}
