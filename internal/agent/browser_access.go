package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// Who may do what in the schemas of a database, and the health report.

// browseAccessSQL shows the rights each role really has, its memberships
// included, as counts over the tables of every schema.
func browseAccessSQL(string) string {
	return `WITH rel AS MATERIALIZED (
  SELECT c.oid, c.relnamespace, c.relowner FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition AND ` + browseHidden + ` LIMIT 5000),
 sch AS (SELECT n.oid, n.nspname, n.nspowner FROM pg_namespace n WHERE ` + browseHidden + `),
 rol AS (SELECT r.oid, r.rolname, r.rolcanlogin, r.rolsuper, r.rolconnlimit, r.rolvaliduntil FROM pg_roles r WHERE r.rolname !~ '^pg_')
SELECT json_build_object(
 'schemas', (SELECT coalesce(json_agg(json_build_object('name', s.nspname, 'tables', (SELECT count(*) FROM rel WHERE relnamespace = s.oid)) ORDER BY s.nspname), '[]') FROM sch s),
 'roles', (SELECT coalesce(json_agg(json_build_object('name', r.rolname, 'login', r.rolcanlogin, 'superuser', r.rolsuper, 'connect', has_database_privilege(r.oid, current_database(), 'CONNECT'),
    'member_of', (SELECT coalesce(json_agg(g.rolname ORDER BY g.rolname), '[]') FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid WHERE m.member = r.oid),
    'schemas', (SELECT coalesce(json_object_agg(s.nspname, json_build_object('usage', has_schema_privilege(r.oid, s.oid, 'USAGE'), 'owns', x.owns, 'read', x.rd, 'write', x.wr, 'some', x.some,
         'future', EXISTS (SELECT 1 FROM pg_default_acl d, aclexplode(d.defaclacl) a WHERE d.defaclnamespace = s.oid AND d.defaclobjtype = 'r' AND a.grantee = r.oid AND a.privilege_type = 'SELECT'))), '{}')
       FROM sch s, LATERAL (SELECT count(*) FILTER (WHERE rel.relowner = r.oid) AS owns, count(*) FILTER (WHERE has_table_privilege(r.oid, rel.oid, 'SELECT')) AS rd,
         count(*) FILTER (WHERE has_table_privilege(r.oid, rel.oid, 'INSERT') AND has_table_privilege(r.oid, rel.oid, 'UPDATE') AND has_table_privilege(r.oid, rel.oid, 'DELETE')) AS wr,
         count(*) FILTER (WHERE has_table_privilege(r.oid, rel.oid, 'INSERT, UPDATE, DELETE')) AS some FROM rel WHERE rel.relnamespace = s.oid) x WHERE NOT r.rolsuper)) ORDER BY r.rolcanlogin DESC, r.rolname), '[]') FROM rol r))`
}

func browseReportSQL(ts string) string {
	hyper, raw := "false", "'[]'::json"
	if ts != "" {
		hyper = `EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`
		raw = `(SELECT coalesce(json_agg(json_build_object('table', h.hypertable_schema || '.' || h.hypertable_name, 'bytes', ` + ts + `.hypertable_approximate_size(to_regclass(quote_ident(h.hypertable_schema) || '.' || quote_ident(h.hypertable_name))))), '[]')
    FROM timescaledb_information.hypertables h WHERE NOT h.compression_enabled AND h.num_chunks > 2 AND h.hypertable_schema !~ '^_timescaledb')`
	}
	return `WITH ix AS MATERIALIZED (SELECT n.nspname || '.' || c.relname AS tab, x.relname AS name, i.*, pg_relation_size(i.indexrelid) AS bytes, ` + hyper + ` AS hyper,
    coalesce((SELECT s.idx_scan FROM pg_stat_user_indexes s WHERE s.indexrelid = i.indexrelid), 0) AS scans, EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid) AS needed
  FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_class x ON x.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE ` + browseHidden + `)
SELECT json_build_object(
 'stats_since', (SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()),
 'xid_age', (SELECT age(datfrozenxid) FROM pg_database WHERE datname = current_database()),
 'cache_hit', (SELECT round(100.0 * blks_hit / nullif(blks_hit + blks_read, 0), 1) FROM pg_stat_database WHERE datname = current_database()),
 'unused_indexes', (SELECT coalesce(json_agg(z), '[]') FROM (SELECT tab AS table, name, bytes FROM ix WHERE scans = 0 AND NOT indisunique AND NOT needed AND NOT hyper AND bytes > 1048576 ORDER BY bytes DESC LIMIT 20) z),
 'duplicate_indexes', (SELECT coalesce(json_agg(z), '[]') FROM (SELECT b.tab AS table, b.name, a.name AS same_as, b.bytes FROM ix a JOIN ix b ON a.indrelid = b.indrelid AND a.indexrelid <> b.indexrelid AND NOT b.needed AND (a.needed OR a.indexrelid < b.indexrelid)
      AND a.indkey::text = b.indkey::text AND a.indclass::text = b.indclass::text AND a.indoption::text = b.indoption::text AND a.indcollation::text = b.indcollation::text AND a.indnkeyatts = b.indnkeyatts
      AND pg_get_expr(a.indexprs, a.indrelid) IS NOT DISTINCT FROM pg_get_expr(b.indexprs, b.indrelid) AND pg_get_expr(a.indpred, a.indrelid) IS NOT DISTINCT FROM pg_get_expr(b.indpred, b.indrelid) AND (a.indisunique OR NOT b.indisunique)
      JOIN pg_class ca ON ca.oid = a.indexrelid JOIN pg_class cb ON cb.oid = b.indexrelid AND cb.relam = ca.relam ORDER BY b.bytes DESC LIMIT 20) z),
 'broken_indexes', (SELECT coalesce(json_agg(json_build_object('table', tab, 'name', name)), '[]') FROM ix WHERE NOT indisvalid),
 'no_key', (SELECT coalesce(json_agg(z), '[]') FROM (SELECT n.nspname || '.' || c.relname AS table, greatest(c.reltuples, 0)::bigint AS rows FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE c.relkind = 'r' AND NOT c.relispartition AND NOT ` + hyper + ` AND ` + browseHidden + ` AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary) ORDER BY c.reltuples DESC LIMIT 20) z),
 'dead_rows', (SELECT coalesce(json_agg(z), '[]') FROM (SELECT n.nspname || '.' || c.relname AS table, s.n_dead_tup AS dead, s.n_live_tup AS live, greatest(s.last_vacuum, s.last_autovacuum) AS last_vacuum
      FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE ` + browseHidden + ` AND s.n_dead_tup > 10000 AND s.n_dead_tup > 0.2 * s.n_live_tup ORDER BY s.n_dead_tup DESC LIMIT 20) z),
 'sequences', (SELECT coalesce(json_agg(z), '[]') FROM (SELECT schemaname || '.' || sequencename AS name, round(100.0 * last_value / max_value) AS used FROM pg_sequences WHERE NOT cycle AND increment_by > 0 AND last_value > max_value / 2 ORDER BY 2 DESC LIMIT 20) z),
 'not_compressed', ` + raw + `)`
}

// SchemaAccess sets what a role may do with all tables of a schema, now and
// in the future.
type SchemaAccess struct {
	Database string `json:"database"`
	Schema   string `json:"schema"`
	Role     string `json:"role"`
	Level    string `json:"level"` // none | read | write
}

// SchemaAccessSQL builds the grants. Rights the role had on the schema's
// tables before are replaced.
func SchemaAccessSQL(a SchemaAccess) (string, error) {
	if a.Database == "" || !validName(a.Database) || a.Schema == "" || !validName(a.Schema) || strings.HasPrefix(a.Schema, "pg_") || strings.HasPrefix(a.Schema, "_timescaledb") || strings.HasPrefix(a.Schema, "pgforge") || a.Schema == "information_schema" {
		return "", errors.New("a database and one of its own schemas are required")
	}
	if err := roleOK(a.Role); err != nil {
		return "", err
	}
	tables, seqs := "", ""
	switch a.Level {
	case "none":
	case "read":
		tables, seqs = "SELECT", "SELECT"
	case "write":
		tables, seqs = "SELECT, INSERT, UPDATE, DELETE", "USAGE, SELECT"
	default:
		return "", fmt.Errorf("level %q is not none, read or write", a.Level)
	}
	schema, role := quoteIdent(a.Schema), quoteIdent(a.Role)
	q := "BEGIN;\n" + doBlock(`BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles x WHERE x.rolname = `+quoteLiteral(a.Role)+` AND x.rolsuper) THEN RAISE EXCEPTION '% is a superuser and may do everything', `+quoteLiteral(a.Role)+`; END IF;
  IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = `+quoteLiteral(a.Schema)+` AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S') AND pg_get_userbyid(c.relowner) = `+quoteLiteral(a.Role)+`) THEN
    RAISE EXCEPTION '% owns tables in this schema and would lose its own rights on them; set its permissions table by table', `+quoteLiteral(a.Role)+`; END IF; END`)
	for _, kind := range []string{"TABLES", "SEQUENCES"} {
		q += "REVOKE ALL ON ALL " + kind + " IN SCHEMA " + schema + " FROM " + role + ";\n"
	}
	grant := ""
	if tables != "" {
		q += "GRANT CONNECT ON DATABASE " + quoteIdent(a.Database) + " TO " + role + ";\nGRANT USAGE ON SCHEMA " + schema + " TO " + role + ";\n" +
			"GRANT " + tables + " ON ALL TABLES IN SCHEMA " + schema + " TO " + role + ";\nGRANT " + seqs + " ON ALL SEQUENCES IN SCHEMA " + schema + " TO " + role + ";\n"
		grant = `
    EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT ` + tables + ` ON TABLES TO %I', o, s, r);
    EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT ` + seqs + ` ON SEQUENCES TO %I', o, s, r);`
	} else {
		q += "REVOKE ALL ON SCHEMA " + schema + " FROM " + role + ";\n"
	}
	// Future tables: those made by the owners seen here and by the owner of
	// the database.
	return q + doBlock(`DECLARE o name; s name := `+quoteLiteral(a.Schema)+`; r name := `+quoteLiteral(a.Role)+`; BEGIN
  FOR o IN SELECT DISTINCT pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = s AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
    UNION SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = current_database() LOOP
    CONTINUE WHEN o = r;
    EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON TABLES FROM %I', o, s, r);
    EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON SEQUENCES FROM %I', o, s, r);`+grant+`
  END LOOP; END`) + "COMMIT;\n", nil
}

// StartSchemaAccess applies the grants on the node.
func (o *Ops) StartSchemaAccess(ctx context.Context, a SchemaAccess) (*TableOpRun, error) {
	q, err := SchemaAccessSQL(a)
	if err != nil {
		return nil, err
	}
	return o.startRun(a.Database, "SET client_min_messages = error;\nSET lock_timeout = '5s';\nSET search_path = pg_catalog;\nSET application_name = 'pgforge-browser';\n"+q, nil)
}
