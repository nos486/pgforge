package pgmigrate

import (
	"context"
	"fmt"
	"slices"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// access is who may use a server and its database. None of it is part of the
// database's own schema, so the copy does not bring it along.
type access struct {
	Logins  []string     `json:"logins"`
	Members []membership `json:"members"`
	Grants  []grant      `json:"grants"`
	Cron    bool         `json:"cron"`
}

type membership struct {
	Role   string `json:"role"`
	Member string `json:"member"`
}

type grant struct {
	Role      string `json:"role"` // "" is PUBLIC
	Privilege string `json:"privilege"`
}

func readAccess(ctx context.Context, d pgcopy.DB) (*access, error) {
	a := &access{}
	err := d.QueryJSON(ctx, `SELECT pg_catalog.jsonb_build_object(
 'logins', (SELECT coalesce(pg_catalog.jsonb_agg(rolname ORDER BY rolname), '[]') FROM pg_catalog.pg_roles WHERE rolcanlogin AND NOT rolsuper AND rolname <> current_user),
 'members', (SELECT coalesce(pg_catalog.jsonb_agg(DISTINCT pg_catalog.jsonb_build_object('role', r.rolname, 'member', m.rolname)), '[]') FROM pg_catalog.pg_auth_members a
   JOIN pg_catalog.pg_roles r ON r.oid = a.roleid JOIN pg_catalog.pg_roles m ON m.oid = a.member WHERE m.rolname !~ '^pg_' AND m.rolname <> current_user AND NOT m.rolsuper),
 'grants', (SELECT coalesce(pg_catalog.jsonb_agg(DISTINCT pg_catalog.jsonb_build_object('role', coalesce(r.rolname, ''), 'privilege', x.privilege_type)), '[]')
   FROM pg_catalog.pg_database d, pg_catalog.aclexplode(coalesce(d.datacl, pg_catalog.acldefault('d', d.datdba))) x LEFT JOIN pg_catalog.pg_roles r ON r.oid = x.grantee
   WHERE d.datname = pg_catalog.current_database() AND x.grantee <> d.datdba),
 'cron', EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_cron') OR EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = 'cron.database_name'));`, a)
	return a, err
}

// missingAccess says what the target lacks, with the SQL that adds it.
func missingAccess(src, dst *access, database string) []string {
	var out []string
	if l := slices.DeleteFunc(slices.Clone(src.Logins), func(r string) bool { return slices.Contains(dst.Logins, r) }); len(l) > 0 {
		out = append(out, "roles that can log in to the source but not to the cluster, create those your applications use: "+listSome(l, 20))
	}
	var sql []string
	for _, m := range src.Members {
		if !slices.Contains(dst.Members, m) {
			sql = append(sql, fmt.Sprintf("GRANT %s TO %s;", pgcopy.Ident(m.Role), pgcopy.Ident(m.Member)))
		}
	}
	if len(sql) > 0 {
		out = append(out, "role memberships the cluster does not have: "+listSome(sql, 20))
	}
	sql = nil
	name := func(g grant) string {
		if g.Role == "" {
			return "PUBLIC"
		}
		return pgcopy.Ident(g.Role)
	}
	for _, g := range src.Grants {
		if !slices.Contains(dst.Grants, g) {
			sql = append(sql, fmt.Sprintf("GRANT %s ON DATABASE %s TO %s;", g.Privilege, pgcopy.Ident(database), name(g)))
		}
	}
	for _, g := range dst.Grants {
		if g.Role == "" && !slices.Contains(src.Grants, g) {
			sql = append(sql, fmt.Sprintf("REVOKE %s ON DATABASE %s FROM PUBLIC;", g.Privilege, pgcopy.Ident(database)))
		}
	}
	if len(sql) > 0 {
		out = append(out, "privileges on the database that differ: "+listSome(sql, 20))
	}
	if src.Cron {
		out = append(out, "the source uses pg_cron; its jobs are not copied, list them there with SELECT jobname, schedule, database, command FROM cron.job")
	}
	return out
}

// checkAccess notes what is missing now, so that nothing of it is a surprise
// after the switch.
func (e *Engine) checkAccess(ctx context.Context) error {
	src, err := readAccess(ctx, e.Src)
	if err != nil {
		return fmt.Errorf("read the source's roles: %w", err)
	}
	dst, err := readAccess(ctx, e.Dst)
	if err != nil {
		return err
	}
	e.run.Access = missingAccess(src, dst, e.Dst.Name)
	if err := e.checkSettings(ctx); err != nil {
		return err
	}
	return e.checkExtensionRows(ctx)
}

// checkExtensionRows names the tables of extensions in which users keep rows
// of their own, such as the configuration of pg_partman. pg_dump would take
// them along with the data; this copy leaves them to the user, because the
// extension's version on the target may have another layout.
func (e *Engine) checkExtensionRows(ctx context.Context) error {
	var l []string
	if err := e.Src.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.format('%I.%I', n.nspname, c.relname) ORDER BY 1), '[]') FROM pg_catalog.pg_extension x
JOIN pg_catalog.pg_class c ON c.oid = ANY (x.extconfig) JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE x.extname NOT IN ('timescaledb', 'pg_cron') AND c.relname <> 'spatial_ref_sys' AND c.relkind = 'r' AND pg_catalog.pg_relation_size(c.oid) > 0;`, &l); err != nil {
		return err
	}
	if len(l) > 0 {
		e.run.Access = append(e.run.Access, "rows in tables of extensions are not copied, move them by hand: "+listSome(l, 10))
	}
	return nil
}
