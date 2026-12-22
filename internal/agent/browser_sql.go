package agent

import (
	"strings"

	"github.com/nos486/pgforge/internal/spec"
)

// Catalog queries of the database browser. They run as BrowseReadRole with
// search_path = pg_catalog. {ts} is the quoted schema of the timescaledb
// extension. Sizes in the tree come from the catalog's page counts, so a
// database with thousands of chunks does not cost a file check per chunk.

const browseDatabasesSQL = `SELECT coalesce(json_agg(json_build_object('name', d.datname, 'owner', pg_get_userbyid(d.datdba),
  'size_bytes', pg_database_size(d.oid), 'connections', (SELECT count(*) FROM pg_stat_activity a WHERE a.datid = d.oid AND a.backend_type = 'client backend'))
  ORDER BY d.datname), '[]') FROM pg_database d WHERE d.datallowconn AND NOT d.datistemplate`

const browseHidden = `n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast', 'pgforge_convert') AND n.nspname !~ '^(pg_temp_|pg_toast_temp_|_timescaledb_|timescaledb_)'`

func browseTreeSQL(ts string) string {
	hyper, size, rows := "false", "NULL::bigint", "NULL::bigint"
	if ts != "" {
		hyper = `EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`
		size = `CASE WHEN ` + hyper + ` THEN {ts}.hypertable_approximate_size(c.oid) END`
		rows = `CASE WHEN ` + hyper + ` THEN {ts}.approximate_row_count(c.oid) END`
	}
	return strings.ReplaceAll(`SELECT json_build_object('timescaledb', `+quoteLiteral(ts)+` <> '',
 'schemas', (SELECT coalesce(json_agg(n.nspname ORDER BY n.nspname), '[]') FROM pg_namespace n WHERE `+browseHidden+`),
 'relations', (SELECT coalesce(json_agg(r ORDER BY r.schema, r.name), '[]') FROM (
   SELECT n.nspname AS schema, c.relname AS name, c.relkind AS kind, `+hyper+` AS hypertable,
     coalesce(obj_description(c.oid, 'pg_class') LIKE '`+convertMark+`%', false) AS old_copy,
     EXISTS (SELECT 1 FROM pg_trigger g WHERE g.tgrelid = c.oid AND g.tgname = '`+convertCapture+`') AS converting,
     coalesce(`+rows+`, nullif(c.reltuples, -1)::bigint) AS rows,
     coalesce(`+size+`, (c.relpages + coalesce(t.relpages, 0) + coalesce((SELECT sum(ic.relpages) FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid
       WHERE i.indrelid = c.oid), 0)) * current_setting('block_size')::bigint) AS size_bytes
   FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_class t ON t.oid = c.reltoastrelid
   WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition AND NOT (c.relname ~ '^pgforge_new_[0-9]{1,10}$' AND EXISTS (SELECT 1 FROM pg_class src WHERE src.oid::text = substr(c.relname, 13))) AND `+browseHidden+`
   ORDER BY n.nspname, c.relname LIMIT 5000) r))`, "{ts}", ts)
}

func browseTableSQL(ts string) string {
	hyper := "NULL::json"
	if ts != "" {
		hyper = `(SELECT json_build_object('time_column', d.column_name, 'time_type', d.column_type::text,
     'chunk_interval', coalesce(d.time_interval::text, d.integer_interval::text), 'chunks', h.num_chunks,
     'compression_enabled', h.compression_enabled,
     'compressed_chunks', s.number_compressed_chunks, 'before_bytes', s.before_compression_total_bytes, 'after_bytes', s.after_compression_total_bytes,
     'segment_by', (SELECT string_agg(x.attname::text, ', ' ORDER BY x.segmentby_column_index) FROM timescaledb_information.compression_settings x
        WHERE x.hypertable_schema = n.nspname AND x.hypertable_name = c.relname AND x.segmentby_column_index IS NOT NULL),
     'order_by', (SELECT string_agg(x.attname::text || CASE WHEN x.orderby_asc THEN '' ELSE ' DESC' END, ', ' ORDER BY x.orderby_column_index)
        FROM timescaledb_information.compression_settings x
        WHERE x.hypertable_schema = n.nspname AND x.hypertable_name = c.relname AND x.orderby_column_index IS NOT NULL),
     'policies', (SELECT coalesce(json_agg(json_build_object('id', j.job_id, 'proc', j.proc_name, 'config', j.config, 'scheduled', j.scheduled) ORDER BY j.job_id), '[]')
        FROM timescaledb_information.jobs j WHERE j.hypertable_schema = n.nspname AND j.hypertable_name = c.relname))
   FROM timescaledb_information.hypertables h
   JOIN timescaledb_information.dimensions d ON d.hypertable_schema = h.hypertable_schema AND d.hypertable_name = h.hypertable_name AND d.dimension_number = 1
   LEFT JOIN LATERAL {ts}.hypertable_compression_stats(c.oid) s ON true
   WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`
	}
	size := `pg_total_relation_size(c.oid)`
	rows := `nullif(c.reltuples, -1)::bigint`
	if ts != "" {
		is := `EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`
		size = `CASE WHEN ` + is + ` THEN {ts}.hypertable_approximate_size(c.oid) ELSE ` + size + ` END`
		rows = `CASE WHEN ` + is + ` THEN {ts}.approximate_row_count(c.oid) ELSE ` + rows + ` END`
	}
	return strings.ReplaceAll(`SELECT json_build_object('schema', n.nspname, 'name', c.relname, 'kind', c.relkind, 'owner', pg_get_userbyid(c.relowner),
 'comment', obj_description(c.oid, 'pg_class'), 'options', coalesce(to_json(c.reloptions), '[]'), 'rls', c.relrowsecurity,
 'rows', `+rows+`, 'size_bytes', `+size+`,
 'definition', CASE WHEN c.relkind IN ('v', 'm') THEN pg_get_viewdef(c.oid, true) END,
 'stats', (SELECT json_build_object('live', s.n_live_tup, 'dead', s.n_dead_tup, 'seq_scan', s.seq_scan, 'idx_scan', s.idx_scan,
    'last_vacuum', greatest(s.last_vacuum, s.last_autovacuum), 'last_analyze', greatest(s.last_analyze, s.last_autoanalyze))
    FROM pg_stat_all_tables s WHERE s.relid = c.oid),
 'columns', (SELECT coalesce(json_agg(json_build_object('name', a.attname, 'type', format_type(a.atttypid, a.atttypmod), 'not_null', a.attnotnull,
    'default', pg_get_expr(d.adbin, d.adrelid), 'identity', a.attidentity, 'generated', a.attgenerated, 'comment', col_description(c.oid, a.attnum),
    'primary_key', coalesce((SELECT a.attnum = ANY (i.indkey) FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary), false),
    'indexed', EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisvalid AND i.indkey[0] = a.attnum)) ORDER BY a.attnum), '[]')
    FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
 'indexes', (SELECT coalesce(json_agg(json_build_object('name', ic.relname, 'definition', pg_get_indexdef(i.indexrelid), 'method', am.amname,
    'unique', i.indisunique, 'primary', i.indisprimary, 'valid', i.indisvalid, 'size_bytes', pg_relation_size(i.indexrelid),
    'scans', (SELECT s.idx_scan FROM pg_stat_all_indexes s WHERE s.indexrelid = i.indexrelid),
    'constraint', (SELECT k.conname FROM pg_constraint k WHERE k.conindid = i.indexrelid AND k.contype IN ('p', 'u', 'x') LIMIT 1)) ORDER BY ic.relname), '[]')
    FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_am am ON am.oid = ic.relam WHERE i.indrelid = c.oid),
 'constraints', (SELECT coalesce(json_agg(json_build_object('name', k.conname, 'type', k.contype, 'definition', pg_get_constraintdef(k.oid)) ORDER BY k.contype, k.conname), '[]')
    FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype <> 'n'),
 'referenced_by', (SELECT coalesce(json_agg(DISTINCT k.conrelid::regclass::text), '[]') FROM pg_constraint k WHERE k.confrelid = c.oid AND k.contype = 'f'),
 'triggers', (SELECT coalesce(json_agg(json_build_object('name', t.tgname, 'definition', pg_get_triggerdef(t.oid)) ORDER BY t.tgname), '[]')
    FROM pg_trigger t WHERE t.tgrelid = c.oid AND NOT t.tgisinternal),
 'grants', (SELECT coalesce(json_agg(g ORDER BY g.role), '[]') FROM (
    SELECT CASE WHEN x.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee)::text END AS role, json_agg(x.privilege_type ORDER BY x.privilege_type) AS privileges
    FROM aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) x GROUP BY x.grantee) g),
 'roles', (SELECT coalesce(json_agg(r.rolname ORDER BY r.rolname), '[]') FROM pg_roles r
    WHERE NOT r.rolsuper AND r.rolname !~ '^(pg_|pgforge_entry_)' AND r.rolname NOT IN ('replicator', 'rewind_user', 'pgbouncer_auth', 'pgforge_monitor', '`+spec.MoveRole+`', '`+BrowseReadRole+`', '`+BrowseWriteRole+`')),
 'hypertable', `+hyper+`)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = to_regclass($1::text) AND c.relkind IN ('r', 'p', 'v', 'm', 'f')`, "{ts}", ts)
}

// browseChunksSQL lists the chunks of a hypertable, oldest first.
func browseChunksSQL(ts string) string {
	if ts == "" {
		return ""
	}
	return strings.ReplaceAll(`SELECT coalesce(json_agg(json_build_object('schema', k.chunk_schema, 'name', k.chunk_name,
  'from', coalesce(k.range_start::text, k.range_start_integer::text), 'to', coalesce(k.range_end::text, k.range_end_integer::text),
  'compressed', k.is_compressed, 'open', coalesce(k.range_end > now(), false), 'age_seconds', extract(epoch FROM now() - k.range_end)::bigint,
  'size_bytes', CASE WHEN k.is_compressed THEN s.after_compression_total_bytes ELSE pg_total_relation_size(cc.oid) END,
  'before_bytes', s.before_compression_total_bytes) ORDER BY k.range_start, k.range_start_integer, k.chunk_name), '[]')
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN timescaledb_information.chunks k ON k.hypertable_schema = n.nspname AND k.hypertable_name = c.relname
JOIN pg_namespace cn ON cn.nspname = k.chunk_schema JOIN pg_class cc ON cc.relnamespace = cn.oid AND cc.relname = k.chunk_name
LEFT JOIN {ts}.chunk_compression_stats(to_regclass($1::text)) s ON s.chunk_schema = k.chunk_schema AND s.chunk_name = k.chunk_name
WHERE c.oid = to_regclass($1::text)`, "{ts}", ts)
}
