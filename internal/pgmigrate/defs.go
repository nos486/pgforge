package pgmigrate

import (
	"context"
	"fmt"
	"slices"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// notOf leaves out what belongs to an extension.
func notOf(class, oid string) string {
	return `NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend x WHERE x.classid = 'pg_catalog.` + class + `'::pg_catalog.regclass AND x.objid = ` + oid + ` AND x.deptype = 'e')`
}

// definitions hashes everything a copy of the rows does not need, by name:
// functions, views, triggers, defaults, types, policies, owners and grants.
// The tables' columns, indexes and constraints are in shapes.
func definitions(ctx context.Context, d pgcopy.DB) (map[string]string, error) {
	const rel = `pg_catalog.format('%I.%I', n.nspname, c.relname)`
	const owned = `pg_catalog.pg_get_userbyid(%s) || coalesce((SELECT pg_catalog.string_agg(a::text, ',' ORDER BY a::text) FROM pg_catalog.unnest(%s) a), '')`
	const inClass = `JOIN pg_catalog.pg_class c ON c.oid = %s JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE ` + notUser
	out := map[string]string{}
	err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_object_agg(k, h), '{}') FROM (SELECT k, pg_catalog.md5(pg_catalog.string_agg(v, ';' ORDER BY v)) AS h FROM (
 SELECT 'function ' || pg_catalog.format('%I.%I(%s)', n.nspname, p.proname, pg_catalog.pg_get_function_identity_arguments(p.oid)) AS k,
   CASE WHEN p.prokind = 'a' THEN '' ELSE pg_catalog.pg_get_functiondef(p.oid) END || `+fmt.Sprintf(owned, "p.proowner", "p.proacl")+` AS v
  FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace WHERE `+notUser+` AND `+notOf("pg_proc", "p.oid")+`
 UNION ALL SELECT 'view ' || `+rel+`, pg_catalog.pg_get_viewdef(c.oid) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('v', 'm') AND `+notUser+` AND `+notExtension+`
 UNION ALL SELECT 'owner and grants of ' || `+rel+`, `+fmt.Sprintf(owned, "c.relowner", "c.relacl")+` || c.relrowsecurity || c.relforcerowsecurity
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f') AND c.relpersistence <> 't' AND `+notUser+` AND `+notExtension+`
 UNION ALL SELECT 'schema ' || pg_catalog.quote_ident(n.nspname), `+fmt.Sprintf(owned, "n.nspowner", "n.nspacl")+` FROM pg_catalog.pg_namespace n WHERE `+notUser+` AND `+notOf("pg_namespace", "n.oid")+`
 UNION ALL SELECT 'trigger ' || pg_catalog.quote_ident(t.tgname) || ' on ' || `+rel+`, pg_catalog.pg_get_triggerdef(t.oid) || t.tgenabled::text FROM pg_catalog.pg_trigger t `+fmt.Sprintf(inClass, "t.tgrelid")+`
   AND NOT t.tgisinternal AND t.tgname NOT IN ('ts_insert_blocker', 'ts_cagg_invalidation_trigger')
 UNION ALL SELECT 'default of ' || `+rel+` || '.' || pg_catalog.quote_ident(b.attname), pg_catalog.pg_get_expr(a.adbin, a.adrelid) FROM pg_catalog.pg_attrdef a JOIN pg_catalog.pg_attribute b ON b.attrelid = a.adrelid AND b.attnum = a.adnum `+fmt.Sprintf(inClass, "a.adrelid")+`
 UNION ALL SELECT 'policy ' || pg_catalog.quote_ident(p.polname) || ' on ' || `+rel+`, pg_catalog.concat_ws(',', p.polcmd, p.polpermissive, (SELECT pg_catalog.string_agg(CASE o WHEN 0 THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(o)::text END, ' ' ORDER BY 1) FROM pg_catalog.unnest(p.polroles) o),
   pg_catalog.pg_get_expr(p.polqual, p.polrelid), pg_catalog.pg_get_expr(p.polwithcheck, p.polrelid)) FROM pg_catalog.pg_policy p `+fmt.Sprintf(inClass, "p.polrelid")+`
 UNION ALL SELECT 'type ' || pg_catalog.format('%I.%I', n.nspname, t.typname), pg_catalog.concat_ws(',', t.typtype, t.typnotnull, t.typdefault, pg_catalog.format_type(nullif(t.typbasetype, 0), t.typtypmod),
   (SELECT pg_catalog.string_agg(l.enumlabel, ',' ORDER BY l.enumsortorder) FROM pg_catalog.pg_enum l WHERE l.enumtypid = t.oid),
   (SELECT pg_catalog.string_agg(pg_catalog.pg_get_constraintdef(q.oid), ',' ORDER BY q.conname) FROM pg_catalog.pg_constraint q WHERE q.contypid = t.oid))
  FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace WHERE t.typtype IN ('e', 'd') AND `+notUser+` AND `+notOf("pg_type", "t.oid")+`
 UNION ALL SELECT 'extension ' || pg_catalog.quote_ident(extname), '' FROM pg_catalog.pg_extension
) o GROUP BY k) q;`, &out)
	return out, err
}

// changedDefinitions lists what is different on the source since the copy
// began and not the same on the target by now.
func changedDefinitions(old, src, dst map[string]string) []string {
	var out []string
	for k, v := range src {
		if o, ok := old[k]; (!ok || o != v) && dst[k] != v {
			if !ok {
				k += " (new)"
			}
			out = append(out, k)
		}
	}
	for k := range old {
		_, there := src[k]
		if _, here := dst[k]; !there && here {
			out = append(out, k+" (dropped)")
		}
	}
	slices.Sort(out)
	return out
}

// checkDefinitions tells the user about changes that do not stop the copy
// but would be missing after the switch.
func (e *Engine) checkDefinitions(ctx context.Context) error {
	src, err := definitions(ctx, e.Src)
	if err != nil {
		return fmt.Errorf("read the source's functions and views: %w", err)
	}
	if e.run.Defs == nil { // a copy that began before this was noted
		e.run.Defs = src
		return e.saveRun(ctx)
	}
	dst := map[string]string{}
	if len(changedDefinitions(e.run.Defs, src, nil)) > 0 || len(src) < len(e.run.Defs) {
		if dst, err = definitions(ctx, e.Dst); err != nil {
			return err
		}
	}
	e.run.Changed = ""
	if l := changedDefinitions(e.run.Defs, src, dst); len(l) > 0 {
		e.run.Changed = fmt.Sprintf("changed on the source since the copy began, make the same change in database %s before the switch: %s", e.Dst.Name, listSome(l, 30))
	}
	return nil
}
