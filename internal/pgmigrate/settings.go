package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// A database behaves differently under other settings: search_path finds other
// tables, TimeZone gives other days. pg_dump leaves them out, so they are
// read at the last copy and set right before the new database opens.

type setting struct {
	Role  string `json:"role,omitempty"` // "" is everybody
	Name  string `json:"name"`
	Value string `json:"value"`
}

// settings are those that act on one database of a server.
type settings struct {
	// Server are values that change results, in the order they are listed.
	Server []setting `json:"server"`
	// Database belong to the database, also those of a role in it.
	Database []setting `json:"database"`
	// Roles are the settings of roles in every database.
	Roles []setting `json:"roles"`
	Known []string  `json:"known"` // all roles
}

const settingsSQL = `SELECT pg_catalog.jsonb_build_object(
 'server', (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', name, 'value', reset_val) ORDER BY name) FROM pg_catalog.pg_settings
   WHERE name IN ('TimeZone', 'DateStyle', 'IntervalStyle', 'default_text_search_config', 'default_transaction_isolation', 'bytea_output', 'standard_conforming_strings')),
 'database', (SELECT coalesce(pg_catalog.jsonb_agg(` + settingJSON + ` ORDER BY s.setrole, c), '[]') FROM pg_catalog.pg_db_role_setting s
   JOIN pg_catalog.pg_database d ON d.oid = s.setdatabase AND d.datname = pg_catalog.current_database() LEFT JOIN pg_catalog.pg_roles r ON r.oid = s.setrole, pg_catalog.unnest(s.setconfig) c),
 'roles', (SELECT coalesce(pg_catalog.jsonb_agg(` + settingJSON + ` ORDER BY r.rolname, c), '[]') FROM pg_catalog.pg_db_role_setting s
   JOIN pg_catalog.pg_roles r ON r.oid = s.setrole AND NOT r.rolsuper, pg_catalog.unnest(s.setconfig) c WHERE s.setdatabase = 0),
 'known', (SELECT pg_catalog.jsonb_agg(rolname) FROM pg_catalog.pg_roles));`

const settingJSON = `pg_catalog.jsonb_build_object('role', coalesce(r.rolname, ''), 'name', pg_catalog.split_part(c, '=', 1), 'value', pg_catalog.substr(c, pg_catalog.strpos(c, '=') + 1))`

func readSettings(ctx context.Context, d pgcopy.DB) (*settings, error) {
	s := &settings{}
	return s, d.QueryJSON(ctx, settingsSQL, s)
}

// byHand are settings that could keep every session out of the new database,
// or name things that it may not have.
var byHand = []string{"local_preload_libraries", "session_preload_libraries", "default_tablespace", "temp_tablespaces", "default_table_access_method", "role", "session_authorization"}

// sameValue compares two values. UTC has several names.
func sameValue(name, a, b string) bool {
	utc := func(s string) string {
		if slices.Contains([]string{"utc", "etc/utc", "etc/uct", "uct", "gmt", "etc/gmt", "zulu", "etc/zulu"}, strings.ToLower(s)) {
			return "utc"
		}
		return strings.ToLower(s)
	}
	return a == b || name == "TimeZone" && utc(a) == utc(b)
}

func hasSetting(l []setting, role, name string) bool {
	return slices.ContainsFunc(l, func(s setting) bool { return s.Role == role && strings.EqualFold(s.Name, name) })
}

// wantedSettings returns what the new database must get to work like the
// source, and what the user has to look at. A setting that somebody already
// made for the new database stays.
func wantedSettings(src, dst *settings) (set []setting, notes []string) {
	for _, s := range src.Database {
		switch {
		case s.Role == "" && s.Name == "default_transaction_read_only", hasSetting(dst.Database, s.Role, s.Name):
		case s.Role != "" && !slices.Contains(dst.Known, s.Role): // checkAccess names the role
		case slices.Contains(byHand, s.Name):
			who := "the database"
			if s.Role != "" {
				who = "role " + s.Role + " in the database"
			}
			notes = append(notes, fmt.Sprintf("%s has %s = %s on the source; set it here by hand if it is needed", who, s.Name, s.Value))
		default:
			set = append(set, s)
		}
	}
	for _, s := range src.Server {
		i := slices.IndexFunc(dst.Server, func(d setting) bool { return d.Name == s.Name })
		if i >= 0 && !sameValue(s.Name, s.Value, dst.Server[i].Value) && !hasSetting(set, "", s.Name) && !hasSetting(dst.Database, "", s.Name) {
			set = append(set, s)
		}
	}
	// A role's own settings also act on the other databases of the cluster,
	// so they are only named. The values may be secrets of an application.
	var l []string
	for _, s := range src.Roles {
		if slices.Contains(dst.Known, s.Role) && !slices.Contains(dst.Roles, s) {
			l = append(l, s.Role+": "+s.Name)
		}
	}
	if len(l) > 0 {
		notes = append(notes, "settings of roles that differ from the source (ALTER ROLE ... SET, list them with SELECT rolname, rolconfig FROM pg_roles): "+listSome(l, 20))
	}
	return set, notes
}

func (s setting) sql(database string) string {
	target := "DATABASE " + pgcopy.Ident(database)
	if s.Role != "" {
		target = "ROLE " + pgcopy.Ident(s.Role) + " IN " + target
	}
	name := strings.Split(s.Name, ".")
	for i := range name {
		name[i] = pgcopy.Ident(name[i])
	}
	value := pgcopy.Literal(s.Value)
	if s.Name == "search_path" {
		l := splitNames(s.Value)
		for i := range l {
			l[i] = pgcopy.Literal(l[i])
		}
		value = strings.Join(l, ", ")
	}
	return "ALTER " + target + " SET " + strings.Join(name, ".") + " TO " + value
}

// splitNames splits a list of names like that of search_path.
func splitNames(s string) []string {
	var out []string
	var b strings.Builder
	quoted, was := false, false
	end := func() {
		n := b.String()
		if !was {
			n = strings.ToLower(strings.TrimSpace(n))
		}
		out = append(out, n)
		b.Reset()
		was = false
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case quoted && c == '"' && i+1 < len(s) && s[i+1] == '"':
			b.WriteByte('"')
			i++
		case c == '"':
			if !quoted {
				b.Reset() // spaces before the name
			}
			quoted, was = !quoted, true
		case c == ',' && !quoted:
			end()
		case !quoted && was: // spaces after the name
		default:
			b.WriteByte(c)
		}
	}
	end()
	return out
}

// checkSettings reads what the new database needs. Nothing is set yet: the
// engine's own sessions would get it too.
func (e *Engine) checkSettings(ctx context.Context) error {
	src, err := readSettings(ctx, e.Src)
	if err != nil {
		return fmt.Errorf("read the source's settings: %w", err)
	}
	dst, err := readSettings(ctx, e.Dst)
	if err != nil {
		return err
	}
	var notes []string
	e.run.Settings, notes = wantedSettings(src, dst)
	e.run.Access = append(e.run.Access, notes...)
	return nil
}

// applySettings is part of the switch.
func (e *Engine) applySettings(ctx context.Context) error {
	var set []string
	for _, s := range e.run.Settings {
		what := s.Name
		if s.Role != "" {
			what += " of role " + s.Role
		}
		before := len(e.run.Notes)
		if err := e.try(ctx, "setting "+what, s.sql(e.Dst.Name)); err != nil {
			return err
		}
		if len(e.run.Notes) == before {
			set = append(set, what)
		}
	}
	if len(set) > 0 {
		e.note("settings", errors.New("the database got these from the source, nothing to do: "+listSome(set, 20)))
	}
	return nil
}
