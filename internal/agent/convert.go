package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Converting a table to a hypertable, and back, while applications use it.
//
// create_hypertable(migrate_data) and its opposite lock the table for the
// whole copy. Here a second table is filled instead, one time range after
// another, and the two change names at the end:
//
//	start   creates the new table, and a trigger that logs every change
//	copy    copies one time range. In the same snapshot it forgets the logged
//	        changes of that range which the copied rows already contain, so
//	        copy and log together are exactly the table
//	index   builds the next index that is not needed for the copy
//	apply   repeats logged changes on the new table
//	swap    locks the table, applies the rest and exchanges the names
//	validate checks the foreign keys of the finished table, without a lock
//	        that stops anyone
//	cancel  removes everything start made
//
// The new table gets its foreign keys only at the end. With them, deleting a
// parent row would act on the copy too, before the log says so.
//
// The state is kept in the database (pgforge_convert.jobs), so a conversion
// continues after a restart or a failover.

// ConvertRequest names a table and what it becomes.
type ConvertRequest struct {
	Database string `json:"database"`
	Schema   string `json:"schema"`
	Table    string `json:"table"`
	// Step: start, copy, index, apply, swap, validate or cancel.
	Step string `json:"step,omitempty"`
	// ToPlain turns a hypertable into a plain table.
	ToPlain    bool   `json:"to_plain,omitempty"`
	TimeColumn string `json:"time_column,omitempty"`
	Interval   string `json:"interval,omitempty"`
	// ExtendKeys adds the time column to unique keys that lack it. TimescaleDB
	// needs it in every one of them.
	ExtendKeys bool `json:"extend_keys,omitempty"`
}

// ConvertFacts is what the database says about the table.
type ConvertFacts struct {
	OID         int64           `json:"oid"`
	Kind        string          `json:"kind"`
	Persistence string          `json:"persistence"`
	Owner       string          `json:"owner"`
	OldName     string          `json:"old_name"` // name the replaced table gets
	Comment     string          `json:"comment"`
	Options     []string        `json:"options"`
	Extension   string          `json:"extension"`
	Bytes       int64           `json:"bytes"`
	Rows        int64           `json:"rows"`
	Columns     []ConvertColumn `json:"columns"`
	Indexes     []ConvertIndex  `json:"indexes"`
	ForeignKeys []ConvertDef    `json:"foreign_keys"`
	ReferedBy   []string        `json:"referenced_by"`
	Exclusions  []string        `json:"exclusions"`
	Triggers    []ConvertDef    `json:"triggers"`
	Views       []ConvertView   `json:"views"`
	Grants      []string        `json:"grants"`
	Sequences   []ConvertSeq    `json:"sequences"`
	Rules       int             `json:"rules"`
	Policies    bool            `json:"policies"`
	Published   []string        `json:"published"`
	Subscribed  []string        `json:"subscribed"`
	Migrating   bool            `json:"migrating"` // a migration writes to this database now
	Tablespace  string          `json:"tablespace"`
	Inherits    bool            `json:"inherits"`
	Functions   []string        `json:"functions"`
	Sync        bool            `json:"sync"`      // commits wait for a synchronous replica
	Structure   string          `json:"structure"` // fingerprint of columns, keys, indexes
	Hyper       *ConvertHyper   `json:"hyper"`
	State       *ConvertState   `json:"state"`
}

// ConvertColumn is a column of the table.
type ConvertColumn struct {
	Name      string `json:"name"`
	Type      string `json:"type"`
	NotNull   bool   `json:"not_null"`
	Generated bool   `json:"generated"`
	Identity  bool   `json:"identity"`
}

// ConvertIndex is an index; Constraint is set for a primary key or unique
// constraint.
type ConvertIndex struct {
	OID        int64    `json:"oid"`
	Name       string   `json:"name"`
	Unique     bool     `json:"unique"`
	Constraint string   `json:"constraint"` // definition
	Tail       string   `json:"tail"`       // definition from USING on
	Columns    []string `json:"columns"`
	Simple     bool     `json:"simple"`
	Valid      bool     `json:"valid"`
}

// ConvertDef is a named definition.
type ConvertDef struct {
	Name    string `json:"name"`
	Def     string `json:"def"`
	Enabled string `json:"enabled,omitempty"`
	Parent  string `json:"parent,omitempty"` // foreign key: the table it points to, quoted
	Valid   bool   `json:"valid,omitempty"`  // foreign key: all rows were checked
}

// ConvertView is a relation that reads the table.
type ConvertView struct {
	Name    string `json:"name"` // quoted
	Kind    string `json:"kind"`
	Def     string `json:"def"`
	Options string `json:"options"`
	Owner   string `json:"owner"`
}

// ConvertSeq is a sequence owned by a column.
type ConvertSeq struct {
	Name     string `json:"name"` // quoted, with schema
	Short    string `json:"short"`
	Column   string `json:"column"`
	Identity bool   `json:"identity"`
}

// ConvertHyper is set when the table is a hypertable.
type ConvertHyper struct {
	TimeColumn string   `json:"time_column"`
	TimeType   string   `json:"time_type"`
	Interval   string   `json:"interval"`
	Dimensions int      `json:"dimensions"`
	Chunks     int      `json:"chunks"`
	RawBytes   int64    `json:"raw_bytes"` // without compression
	Caggs      []string `json:"caggs"`
}

// ConvertState is an unfinished conversion.
type ConvertState struct {
	ToPlain    bool   `json:"to_plain"`
	TimeColumn string `json:"time_column"`
	Interval   string `json:"interval"`
	ExtendKeys bool   `json:"extend_keys"`
	Phase      string `json:"phase"` // copy, index or apply
	CopiedTo   string `json:"copied_to"`
	Rows       int64  `json:"rows"`
	Started    string `json:"started"`
	Structure  string `json:"structure"`
	Grants     string `json:"grants"`
	Src        int64  `json:"src"`
	// Copy is the new table as it is now, quoted. It is empty when someone
	// dropped it.
	Copy string `json:"copy"`
	// Orphan: the table itself was dropped and only the copy is left.
	Orphan bool     `json:"orphan"`
	Built  []string `json:"built"` // indexes of the copy
	// Pace is the size of the next batch. Nil in a list of an older version.
	Pace json.RawMessage `json:"pace"`
}

// ConvertPlan is the preview of a conversion.
type ConvertPlan struct {
	Facts    ConvertFacts      `json:"facts"`
	Findings []LifetimeFinding `json:"findings"`
	Blocked  bool              `json:"blocked"`
	// NeedBytes is the space of the second copy, on every server.
	NeedBytes int64 `json:"need_bytes"`
	// Ranges is false when the copy is one long transaction.
	Ranges   bool     `json:"ranges"`
	First    string   `json:"first"`
	Last     string   `json:"last"`
	Chunks   int      `json:"chunks"`   // the hypertable will have
	Extended []string `json:"extended"` // keys that get the time column
}

var convertTimeTypes = []string{"timestamp with time zone", "timestamp without time zone", "date"}

const (
	convertMark    = "Replaced by a PGForge conversion"
	convertCapture = "zz_pgforge_capture"
	convertGuard   = "zz_pgforge_truncate"
)

func (r ConvertRequest) check() error {
	if _, err := relName(r.Schema, r.Table); err != nil {
		return err
	}
	if r.Database == "" || !validName(r.Database) {
		return errors.New("a database is required")
	}
	return nil
}

func (r ConvertRequest) checkStart() error {
	if r.TimeColumn == "" || !validName(r.TimeColumn) {
		return errors.New("a time column is required")
	}
	_, err := intervalLit(r.Interval, "chunk interval")
	return err
}

// ConvertGrant builds one GRANT of aclexplode for table or column.
const convertGrantSQL = `'GRANT ' || a.privilege_type || %s || ' ON %%s TO ' || CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(a.grantee)) END || CASE WHEN a.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END`

// convertStructure fingerprints what must not change during a conversion.
const convertStructure = `md5(concat_ws('|',
  (SELECT string_agg(concat_ws(',', a.attnum, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, a.attgenerated, a.attidentity, pg_get_expr(d.adbin, d.adrelid)), ';' ORDER BY a.attnum)
     FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
  (SELECT string_agg(pg_get_indexdef(i.indexrelid), ';' ORDER BY i.indexrelid) FROM pg_index i WHERE i.indrelid = c.oid),
  (SELECT string_agg(k.conname || pg_get_constraintdef(k.oid), ';' ORDER BY k.oid) FROM pg_constraint k WHERE k.conrelid = c.oid)))`

func convertFactsSQL(r ConvertRequest, ext string, jobs bool) string {
	rel := quoteLiteral(quoteIdent(r.Schema) + "." + quoteIdent(r.Table))
	hyper := "NULL"
	if ext != "" {
		hyper = `(SELECT json_build_object('time_column', d.column_name, 'time_type', d.column_type::text, 'interval', d.time_interval::text, 'dimensions', h.num_dimensions, 'chunks', h.num_chunks,
    'raw_bytes', (SELECT coalesce(sum(CASE WHEN s.compression_status = 'Compressed' THEN s.before_compression_total_bytes ELSE coalesce(pg_total_relation_size(to_regclass(quote_ident(k.chunk_schema) || '.' || quote_ident(k.chunk_name))), 0) END), 0)
        FROM timescaledb_information.chunks k LEFT JOIN ` + ext + `.chunk_compression_stats(c.oid::regclass) s ON s.chunk_schema = k.chunk_schema AND s.chunk_name = k.chunk_name
        WHERE k.hypertable_schema = n.nspname AND k.hypertable_name = c.relname),
    'caggs', (SELECT coalesce(json_agg(g.view_schema || '.' || g.view_name), '[]') FROM timescaledb_information.continuous_aggregates g WHERE g.hypertable_schema = n.nspname AND g.hypertable_name = c.relname))
  FROM timescaledb_information.hypertables h JOIN timescaledb_information.dimensions d ON d.hypertable_schema = h.hypertable_schema AND d.hypertable_name = h.hypertable_name AND d.dimension_number = 1
  WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`
	}
	state := "NULL"
	if jobs {
		state = `(SELECT to_jsonb(j) || jsonb_build_object('src', j.src::bigint, 'orphan', j.src <> c.oid,
    'copy', coalesce((SELECT '"' || replace(dn.nspname, '"', '""') || '"."' || replace(d.relname, '"', '""') || '"' FROM pg_class d JOIN pg_namespace dn ON dn.oid = d.relnamespace WHERE d.oid = j.dst), ''),
    'built', (SELECT coalesce(json_agg(x.relname), '[]') FROM pg_index i JOIN pg_class x ON x.oid = i.indexrelid WHERE i.indrelid = j.dst))
  FROM pgforge_convert.jobs j WHERE j.src = c.oid OR j.dst = c.oid AND NOT EXISTS (SELECT 1 FROM pg_class s WHERE s.oid = j.src))`
	}
	grant := func(col string) string { return fmt.Sprintf(convertGrantSQL, col) }
	return `SET search_path = pg_catalog;
SELECT json_build_object('oid', c.oid::bigint, 'kind', c.relkind, 'persistence', c.relpersistence, 'owner', pg_get_userbyid(c.relowner), 'extension', ` + quoteLiteral(ext) + `,
 'comment', coalesce(obj_description(c.oid, 'pg_class'), ''), 'options', coalesce(to_json(c.reloptions), '[]'), 'rows', greatest(c.reltuples, 0)::bigint, 'bytes', pg_total_relation_size(c.oid),
 'old_name', (SELECT x.name FROM (VALUES (1, left(c.relname, 55) || '_old'), (2, left(c.relname, 40) || '_old_' || c.oid)) x(n, name) WHERE NOT EXISTS (SELECT 1 FROM pg_class o WHERE o.relnamespace = n.oid AND o.relname = x.name) ORDER BY x.n LIMIT 1),
 'columns', (SELECT json_agg(json_build_object('name', a.attname, 'type', format_type(a.atttypid, a.atttypmod), 'not_null', a.attnotnull, 'generated', a.attgenerated <> '', 'identity', a.attidentity <> '') ORDER BY a.attnum)
    FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
 'indexes', (SELECT coalesce(json_agg(json_build_object('oid', i.indexrelid::bigint, 'name', x.relname, 'unique', i.indisunique, 'valid', i.indisvalid,
      'constraint', coalesce((SELECT pg_get_constraintdef(k.oid) FROM pg_constraint k WHERE k.conindid = i.indexrelid AND k.conrelid = c.oid AND k.contype IN ('p', 'u') LIMIT 1), ''),
      'tail', substr(pg_get_indexdef(i.indexrelid), strpos(pg_get_indexdef(i.indexrelid), ' ON ')),
      'columns', (SELECT coalesce(json_agg(a.attname ORDER BY u.o), '[]') FROM unnest(i.indkey::int2[]) WITH ORDINALITY u(k, o) JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = u.k WHERE u.o <= i.indnkeyatts),
      'simple', i.indexprs IS NULL AND i.indpred IS NULL AND i.indnatts = i.indnkeyatts AND i.indimmediate AND NOT i.indnullsnotdistinct) ORDER BY i.indexrelid), '[]')
    FROM pg_index i JOIN pg_class x ON x.oid = i.indexrelid WHERE i.indrelid = c.oid),
 'foreign_keys', (SELECT coalesce(json_agg(json_build_object('name', k.conname, 'def', pg_get_constraintdef(k.oid), 'valid', k.convalidated,
      'parent', (SELECT quote_ident(pn.nspname) || '.' || quote_ident(pc.relname) FROM pg_class pc JOIN pg_namespace pn ON pn.oid = pc.relnamespace WHERE pc.oid = k.confrelid)) ORDER BY k.oid), '[]') FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype = 'f' AND k.conparentid = 0),
 'referenced_by', (SELECT coalesce(json_agg(DISTINCT k.conrelid::regclass::text), '[]') FROM pg_constraint k WHERE k.confrelid = c.oid AND k.contype = 'f' AND k.conrelid <> c.oid),
 'exclusions', (SELECT coalesce(json_agg(k.conname), '[]') FROM pg_constraint k WHERE k.conrelid = c.oid AND (k.contype IN ('x', 't') OR (k.contype = 'f' AND k.confrelid = c.oid))),
 'triggers', (SELECT coalesce(json_agg(json_build_object('name', t.tgname, 'def', pg_get_triggerdef(t.oid), 'enabled', t.tgenabled) ORDER BY t.oid), '[]') FROM pg_trigger t
    WHERE t.tgrelid = c.oid AND NOT t.tgisinternal AND t.tgname NOT IN ('` + convertCapture + `', '` + convertGuard + `', 'ts_insert_blocker', 'ts_cagg_invalidation_trigger')),
 'views', (SELECT coalesce(json_agg(json_build_object('name', quote_ident(vn.nspname) || '.' || quote_ident(v.relname), 'kind', v.relkind, 'def', pg_get_viewdef(v.oid), 'options', coalesce(array_to_string(v.reloptions, ', '), ''), 'owner', pg_get_userbyid(v.relowner)) ORDER BY v.oid), '[]')
    FROM pg_class v JOIN pg_namespace vn ON vn.oid = v.relnamespace WHERE v.relkind IN ('v', 'm') AND vn.nspname !~ '^_timescaledb_' AND v.oid IN (SELECT w.ev_class FROM pg_depend p JOIN pg_rewrite w ON w.oid = p.objid
      WHERE p.classid = 'pg_rewrite'::regclass AND w.ev_class <> c.oid AND ((p.refclassid = 'pg_class'::regclass AND p.refobjid = c.oid) OR (p.refclassid = 'pg_constraint'::regclass AND p.refobjid IN (SELECT k.oid FROM pg_constraint k WHERE k.conrelid = c.oid))))),
 'grants', (SELECT coalesce(json_agg(g ORDER BY g), '[]') FROM (
    SELECT ` + grant("''") + ` g FROM aclexplode(c.relacl) a WHERE a.grantee <> c.relowner
    UNION ALL SELECT ` + grant("' (' || quote_ident(t.attname) || ')'") + ` FROM pg_attribute t, aclexplode(t.attacl) a WHERE t.attrelid = c.oid AND t.attnum > 0 AND NOT t.attisdropped AND a.grantee <> c.relowner) z),
 'sequences', (SELECT coalesce(json_agg(json_build_object('name', quote_ident(sn.nspname) || '.' || quote_ident(s.relname), 'short', s.relname, 'column', a.attname, 'identity', p.deptype = 'i')), '[]')
    FROM pg_depend p JOIN pg_class s ON s.oid = p.objid AND s.relkind = 'S' JOIN pg_namespace sn ON sn.oid = s.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = p.refobjsubid
    WHERE p.classid = 'pg_class'::regclass AND p.refclassid = 'pg_class'::regclass AND p.refobjid = c.oid AND p.deptype IN ('a', 'i')),
 'rules', (SELECT count(*) FROM pg_rewrite w WHERE w.ev_class = c.oid), 'policies', c.relrowsecurity OR c.relforcerowsecurity OR EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid),
 'published', (SELECT coalesce(json_agg(p.pubname ORDER BY p.pubname), '[]') FROM pg_publication p WHERE p.puballtables
      OR EXISTS (SELECT 1 FROM pg_publication_rel pr WHERE pr.prpubid = p.oid AND pr.prrelid = c.oid) OR EXISTS (SELECT 1 FROM pg_publication_namespace pn WHERE pn.pnpubid = p.oid AND pn.pnnspid = c.relnamespace)),
 'subscribed', (SELECT coalesce(json_agg(u.subname), '[]') FROM pg_subscription_rel sr JOIN pg_subscription u ON u.oid = sr.srsubid WHERE sr.srrelid = c.oid),
 'migrating', EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.datname = current_database() AND a.application_name = 'pgforge-migration'),
 'tablespace', coalesce((SELECT t.spcname FROM pg_tablespace t WHERE t.oid = c.reltablespace), ''),
 'inherits', EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = c.oid) OR (` + hyper + `) IS NULL AND EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhparent = c.oid),
 'functions', (SELECT coalesce(json_agg(DISTINCT p.objid::regprocedure::text), '[]') FROM pg_depend p WHERE p.classid = 'pg_proc'::regclass AND p.refclassid = 'pg_class'::regclass AND p.refobjid = c.oid),
 'sync', current_setting('synchronous_standby_names') <> '',
 'structure', ` + convertStructure + `,
 'hyper', ` + hyper + `,
 'state', ` + state + `)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.oid = to_regclass(` + rel + `) AND n.nspname !~ '^(pg_|_timescaledb_|timescaledb_|information_schema$|pgforge)';`
}

// convertJobsExist tells whether the database has the list of conversions. The
// owner of a database can make a schema of that name first, with a view whose
// functions would then run as the superuser that reads it.
func (o *Ops) convertJobsExist(ctx context.Context, db string) (bool, error) {
	out, err := o.psqlInput(ctx, db, `SET search_path = pg_catalog;
SELECT CASE WHEN n.oid IS NULL THEN 'none' WHEN NOT nr.rolsuper OR c.relkind <> 'r' OR NOT cr.rolsuper OR c.relrowsecurity THEN 'foreign' WHEN c.oid IS NULL THEN 'none' ELSE 'ok' END
FROM (SELECT 1) one LEFT JOIN pg_namespace n ON n.nspname = 'pgforge_convert' LEFT JOIN pg_roles nr ON nr.oid = n.nspowner
LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = 'jobs' LEFT JOIN pg_roles cr ON cr.oid = c.relowner;`)
	if err != nil {
		return false, errors.New(psqlErr(err))
	}
	if v := strings.TrimSpace(out); v == "foreign" {
		return false, fmt.Errorf("the schema pgforge_convert in %s was not made by PGForge: rename or drop it", db)
	} else {
		return v == "ok", nil
	}
}

// notConverting refuses work that would change a hypertable behind the back of
// its conversion: compression and deletion of chunks fire no trigger.
func (o *Ops) notConverting(ctx context.Context, db, where string) error {
	if ok, err := o.convertJobsExist(ctx, db); !ok || err != nil {
		return err
	}
	out, err := o.psqlInput(ctx, db, `SET search_path = pg_catalog;
SELECT count(*) FROM pgforge_convert.jobs j WHERE `+where+`;`)
	if err != nil {
		return errors.New(psqlErr(err))
	}
	if strings.TrimSpace(out) != "0" {
		return errors.New("a conversion of this table is not finished: finish or cancel it in the database browser first")
	}
	return nil
}

func convertingTable(schema, table string) string {
	return "j.src = to_regclass(" + quoteLiteral(quoteIdent(schema)+"."+quoteIdent(table)) + ")"
}

func (o *Ops) convertFacts(ctx context.Context, r ConvertRequest) (*ConvertFacts, error) {
	if err := r.check(); err != nil {
		return nil, err
	}
	ext, err := o.timescaleIn(ctx, r.Database)
	if err != nil {
		return nil, errors.New(psqlErr(err))
	}
	jobs, err := o.convertJobsExist(ctx, r.Database)
	if err != nil {
		return nil, err
	}
	out, err := o.psqlInput(ctx, r.Database, convertFactsSQL(r, ext, jobs))
	if err != nil {
		return nil, errors.New(psqlErr(err))
	}
	if strings.TrimSpace(out) == "" {
		return nil, fmt.Errorf("no table %s.%s in %s", r.Schema, r.Table, r.Database)
	}
	var f ConvertFacts
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &f); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	return &f, nil
}

func (f *ConvertFacts) column(name string) *ConvertColumn {
	for i := range f.Columns {
		if f.Columns[i].Name == name {
			return &f.Columns[i]
		}
	}
	return nil
}

// timeIndexed tells whether a range of the time column is found by an index.
func (f *ConvertFacts) timeIndexed(col string) bool {
	return f.Hyper != nil || slices.ContainsFunc(f.Indexes, func(i ConvertIndex) bool {
		return i.Valid && i.Simple && len(i.Columns) > 0 && i.Columns[0] == col && strings.Contains(i.Tail, " USING btree ")
	})
}

// EvaluateConvert judges a conversion from the facts alone.
func EvaluateConvert(r ConvertRequest, f *ConvertFacts) ConvertPlan {
	p := ConvertPlan{Facts: *f, NeedBytes: f.Bytes}
	add := func(level, m string, a ...any) {
		p.Findings = append(p.Findings, LifetimeFinding{Level: level, Message: fmt.Sprintf(m, a...)})
		p.Blocked = p.Blocked || level == "blocker"
	}
	block := func(m string, a ...any) { add("blocker", m, a...) }
	if f.Extension == "" {
		block("TimescaleDB is not installed in %s. Add the extension to the database first.", r.Database)
	}
	switch {
	case f.Kind != "r":
		block("Only an ordinary table can be converted.")
		return p
	case r.ToPlain && f.Hyper == nil:
		block("%s is not a hypertable.", r.Table)
		return p
	case !r.ToPlain && f.Hyper != nil:
		block("%s is already a hypertable.", r.Table)
		return p
	}
	if f.State != nil && f.State.Orphan {
		block("This is the unfinished copy of a table that was dropped. Cancel the conversion to delete it, or rename it to keep the rows.")
	} else if f.State != nil {
		block("A conversion of this table was started and is not finished. Continue it or cancel it.")
	}
	if strings.HasPrefix(f.Comment, convertMark) {
		block("This is the old copy a conversion left behind.")
	}
	if f.Persistence != "p" {
		block("An unlogged or temporary table is not converted.")
	}
	if len(f.ReferedBy) > 0 {
		block("Foreign keys of %s point to this table. Remove them first.", strings.Join(f.ReferedBy, ", "))
	}
	if len(f.Exclusions) > 0 {
		block("These constraints cannot be carried over: %s.", strings.Join(f.Exclusions, ", "))
	}
	if f.Rules > 0 || f.Policies {
		block("The table has rules or row security, which are not carried over.")
	}
	if len(f.Published) > 0 {
		block("The table is part of a logical replication publication (%s).", strings.Join(f.Published, ", "))
	}
	if len(f.Subscribed) > 0 {
		block("The table receives its rows from the subscription %s, which would lose the table when it is exchanged. End the replication first.", strings.Join(f.Subscribed, ", "))
	}
	if f.Migrating {
		block("A migration writes to this database now. Convert the table after it.")
	}
	if f.Inherits {
		block("The table is part of an inheritance or partition tree.")
	}
	if len(f.Functions) > 0 {
		block("These functions are tied to the table itself: %s.", strings.Join(f.Functions, ", "))
	}
	for _, v := range f.Views {
		if v.Kind == "m" {
			block("The materialized view %s reads this table. Drop it and create it again afterwards.", v.Name)
		}
	}
	for _, i := range f.Indexes {
		if !i.Valid {
			block("The index %s is broken. Drop or rebuild it first.", i.Name)
		}
	}
	col := r.TimeColumn
	if r.ToPlain {
		p.NeedBytes = max(f.Hyper.RawBytes, f.Bytes)
		if len(f.Hyper.Caggs) > 0 {
			block("Continuous aggregates are built on this hypertable: %s. Drop them first.", strings.Join(f.Hyper.Caggs, ", "))
		}
		if !slices.Contains(convertTimeTypes, f.Hyper.TimeType) {
			block("Its time column %s is a %s; only date and timestamp columns are supported.", f.Hyper.TimeColumn, f.Hyper.TimeType)
		}
		col = f.Hyper.TimeColumn
	} else if c := f.column(col); c == nil {
		block("Choose the time column.")
		return p
	} else {
		if !slices.Contains(convertTimeTypes, c.Type) || c.Generated {
			block("%s is a %s; choose a date or timestamp column.", col, c.Type)
		}
		if !c.NotNull {
			add("warning", "%s may be empty in this table. A hypertable needs a time in every row, so the conversion stops without changing anything if it finds an empty one.", col)
		}
		for _, i := range f.Indexes {
			if !i.Unique || slices.Contains(i.Columns, col) {
				continue
			}
			switch {
			case !i.Simple:
				block("The unique index %s does not contain %s and cannot be extended here.", i.Name, col)
			case !r.ExtendKeys:
				block("The unique key %s (%s) does not contain %s. TimescaleDB needs the time column in every unique key.", i.Name, strings.Join(i.Columns, ", "), col)
			default:
				p.Extended = append(p.Extended, i.Name)
				add("warning", "%s becomes unique on (%s, %s). Two rows may then share %s if their times differ, and ON CONFLICT (%s) in the application stops working.",
					i.Name, strings.Join(i.Columns, ", "), col, strings.Join(i.Columns, ", "), strings.Join(i.Columns, ", "))
			}
		}
	}
	if !r.ToPlain {
		add("info", "Afterwards an UPDATE that moves a row to the time range of another chunk is refused. Applications that change %s of old rows must delete and insert instead.", col)
	}
	p.Ranges = f.timeIndexed(col)
	if !p.Ranges && f.Sync && f.Bytes > convertWhole {
		block("%s has no index, so all rows would be copied in one transaction. On this cluster every commit of every application would wait until the synchronous replica has them. Create an index on %s first.", col, col)
	} else if !p.Ranges {
		add("warning", "%s has no index, so the rows are copied in one long transaction that cannot be continued after a failure. For a large table create an index on %s first.", col, col)
	}
	keyed := slices.ContainsFunc(f.Indexes, func(i ConvertIndex) bool { return i.Unique && i.Simple })
	if !keyed {
		add("info", "The table has no unique key. Changed and deleted rows are found by comparing whole rows, which is slow if there are many of them.")
	}
	if len(f.ForeignKeys) > 0 {
		add("info", "The foreign keys are added at the exchange and the rows are checked against them afterwards, while the table is in use. The old copy loses its foreign keys.")
	}
	if len(f.Views) > 0 {
		add("info", "%d views that read the table are pointed at the new one.", len(f.Views))
	}
	return p
}

// ConvertPlan reads the facts and judges the conversion.
func (o *Ops) ConvertPlan(ctx context.Context, r ConvertRequest) (*ConvertPlan, error) {
	f, err := o.convertFacts(ctx, r)
	if err != nil {
		return nil, err
	}
	if st := f.State; st != nil {
		r.ToPlain, r.TimeColumn, r.Interval, r.ExtendKeys = st.ToPlain, st.TimeColumn, st.Interval, st.ExtendKeys
	}
	p := EvaluateConvert(r, f)
	col := r.TimeColumn
	if f.Hyper != nil {
		col = f.Hyper.TimeColumn
	}
	c := f.column(col)
	if c == nil || !p.Ranges || !slices.Contains(convertTimeTypes, c.Type) {
		return &p, nil
	}
	iv := "NULL::interval"
	if r.Interval != "" {
		if iv, err = intervalLit(r.Interval, "chunk interval"); err != nil {
			return nil, err
		}
	}
	rel, _ := relName(r.Schema, r.Table)
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out, err := o.psqlInput(ctx, r.Database, `SET search_path = pg_catalog; SET statement_timeout = '15s';
SELECT json_build_object('first', coalesce(lo::text, ''), 'last', coalesce(hi::text, ''), 'chunks', coalesce(ceil(extract(epoch FROM hi::timestamptz - lo::timestamptz) / nullif(extract(epoch FROM `+iv+`), 0))::bigint + 1, 0))
FROM (SELECT (SELECT min(`+quoteIdent(col)+`) FROM `+rel+`) lo, (SELECT max(`+quoteIdent(col)+`) FROM `+rel+`) hi) x WHERE isfinite(lo) IS NOT FALSE AND isfinite(hi) IS NOT FALSE;`)
	if err != nil {
		return nil, errors.New(psqlErr(err))
	}
	var span struct {
		First, Last string
		Chunks      int
	}
	if strings.TrimSpace(out) == "" {
		p.Findings, p.Blocked = append(p.Findings, LifetimeFinding{"blocker", "Some rows have the time infinity, which a hypertable cannot store."}), true
		return &p, nil
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &span); err != nil {
		return nil, err
	}
	p.First, p.Last, p.Chunks = span.First, span.Last, span.Chunks
	if !r.ToPlain && p.Chunks > 3000 {
		p.Findings = append(p.Findings, LifetimeFinding{"warning", fmt.Sprintf("This makes about %d chunks. Queries slow down with that many; choose a longer chunk interval.", p.Chunks)})
	}
	return &p, nil
}

// convertApp is the application name of the sessions that run a step.
const convertApp = "pgforge-convert"

// OpenConversion is a table whose conversion was started and is neither
// finished nor cancelled: every change to it is logged.
type OpenConversion struct {
	Database string    `json:"database"`
	Schema   string    `json:"schema"`
	Table    string    `json:"table"`
	Started  time.Time `json:"started"`
	LogBytes int64     `json:"log_bytes"`
	// Running: a step of a conversion runs in this database right now.
	Running bool `json:"running"`
}

const openConversionsSQL = `SET statement_timeout = '20s'; SELECT coalesce(json_agg(json_build_object('schema', n.nspname, 'table', c.relname, 'started', j.started,
 'log_bytes', coalesce(pg_total_relation_size(to_regclass('pgforge_convert.log_' || j.src)), 0),
 'running', EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.datname = current_database() AND a.application_name = '` + convertApp + `')) ORDER BY n.nspname, c.relname), '[]')
FROM pgforge_convert.jobs j JOIN pg_class c ON c.oid = CASE WHEN EXISTS (SELECT 1 FROM pg_class s WHERE s.oid = j.src) THEN j.src ELSE j.dst END JOIN pg_namespace n ON n.oid = c.relnamespace`

// openConversions reads one database that has pgforge_convert.jobs.
func (o *Ops) openConversions(ctx context.Context, db string) ([]OpenConversion, error) {
	out, err := o.psql(ctx, db, openConversionsSQL)
	if err != nil {
		return nil, err
	}
	var l []OpenConversion
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &l); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	for i := range l {
		l[i].Database = db
	}
	return l, nil
}

// OpenConversions lists the unfinished conversions of every database.
func (o *Ops) OpenConversions(ctx context.Context) ([]OpenConversion, error) {
	out, err := o.psql(ctx, "postgres", `SELECT coalesce(json_agg(datname ORDER BY datname), '[]') FROM pg_database WHERE datallowconn AND NOT datistemplate`)
	if err != nil {
		return nil, err
	}
	var dbs []string
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &dbs); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	res := []OpenConversion{}
	for _, db := range dbs {
		has, err := o.convertJobsExist(ctx, db)
		if err == nil && has {
			var l []OpenConversion
			l, err = o.openConversions(ctx, db)
			res = append(res, l...)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", db, err)
		}
	}
	return res, nil
}

// StartConvertStep runs one step on the node.
func (o *Ops) StartConvertStep(ctx context.Context, r ConvertRequest) (*TableOpRun, error) {
	f, err := o.convertFacts(ctx, r)
	if err != nil {
		return nil, err
	}
	script, err := ConvertSQL(r, f)
	if err != nil {
		return nil, err
	}
	return o.startRun(r.Database, "SET client_min_messages = warning;\nSET lock_timeout = '5s';\nSET statement_timeout = 0;\nSET search_path = pg_catalog;\nSET timezone = 'UTC';\nSET datestyle = 'ISO';\nSET application_name = '"+convertApp+"';\n"+script, nil)
}

// convertNames are the names of one conversion, quoted.
type convertNames struct {
	src, dst, dstShort, log, capture, guard, owner, id string
	cols, plain                                        []string // quoted columns that are copied
	time, timeType                                     string
	req                                                ConvertRequest
	f                                                  *ConvertFacts
}

func newConvertNames(r ConvertRequest, f *ConvertFacts) convertNames {
	id := strconv.FormatInt(f.OID, 10)
	if f.State != nil && f.State.Src != 0 {
		id = strconv.FormatInt(f.State.Src, 10) // f.OID is the copy when the table is gone
	}
	n := convertNames{id: id, dstShort: "pgforge_new_" + id, log: "pgforge_convert.log_" + id, capture: "pgforge_convert.capture_" + id, guard: "pgforge_convert.guard_" + id,
		owner: quoteIdent(f.Owner), time: quoteIdent(r.TimeColumn), req: r, f: f}
	n.src, _ = relName(r.Schema, r.Table)
	n.dst, _ = relName(r.Schema, n.dstShort)
	if c := f.column(r.TimeColumn); c != nil {
		n.timeType = c.Type
	}
	for _, c := range f.Columns {
		if !c.Generated {
			n.cols = append(n.cols, quoteIdent(c.Name))
			n.plain = append(n.plain, c.Name)
		}
	}
	return n
}

func (n convertNames) list(prefix string) string {
	out := make([]string, len(n.cols))
	for i, c := range n.cols {
		out[i] = prefix + c
	}
	return strings.Join(out, ", ")
}

// asOwner runs a function body with the rights of the table's owner. Check
// constraints and the like are code of the owner; inside a security definer
// function they cannot switch back to the superuser this script runs as. The
// function lives only inside the open transaction, where nobody else sees it.
func (n convertNames) asOwner(args, returns, declare, body, use string) string {
	fn := "pgforge_convert.step_" + n.id
	return "CREATE FUNCTION " + fn + "(" + args + ") RETURNS " + returns + " LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS " +
		quoteLiteral("#variable_conflict use_column\nDECLARE "+declare+" BEGIN\n"+body+"\nEND") + ";\nALTER FUNCTION " + fn + " OWNER TO " + n.owner + ";\n" +
		strings.ReplaceAll(use, "STEP", fn) + "\nDROP FUNCTION " + fn + ";\n"
}

// applyFunc applies up to max logged changes ("" for all) and returns how
// many it applied. Changes of one row are logged in their order.
//
// A name in these functions that is also a column means the column, so their
// variables have names no table uses.
func (n convertNames) applyFunc(limit string) (args, returns, declare, body string) {
	// The key finds the row; without one the whole row does.
	match := "record_image_eq(ROW(" + n.list("d.") + "), ROW(" + n.list("pgforge_r.") + "))"
	for _, i := range n.f.Indexes {
		if i.Unique && i.Simple && !slices.ContainsFunc(i.Columns, func(c string) bool { k := n.f.column(c); return k == nil || !k.NotNull || k.Generated }) {
			var eq []string
			for _, c := range i.Columns {
				eq = append(eq, "d."+quoteIdent(c)+" = pgforge_r."+quoteIdent(c))
			}
			match = strings.Join(eq, " AND ")
			break
		}
	}
	return "", "bigint", "pgforge_r record; pgforge_done bigint := 0; pgforge_ids bigint[] := '{}'; pgforge_hit bigint;", `  FOR pgforge_r IN SELECT * FROM ` + n.log + ` ORDER BY pgforge_id` + limit + ` LOOP
    IF pgforge_r.pgforge_op = 'D' THEN
      DELETE FROM ` + n.dst + ` t USING (SELECT d.tableoid AS o, d.ctid AS c FROM ` + n.dst + ` d WHERE d.` + n.time + ` = pgforge_r.` + n.time + ` AND ` + match + ` LIMIT 1) x
        WHERE t.tableoid = x.o AND t.ctid = x.c AND t.` + n.time + ` = pgforge_r.` + n.time + `;
      GET DIAGNOSTICS pgforge_hit = ROW_COUNT;
      IF pgforge_hit <> 1 THEN RAISE EXCEPTION 'the copy differs from the table: a changed row at % is missing', pgforge_r.` + n.time + `; END IF;
    ELSE
      INSERT INTO ` + n.dst + ` (` + n.list("") + `) OVERRIDING SYSTEM VALUE VALUES (` + n.list("pgforge_r.") + `);
    END IF;
    pgforge_ids := pgforge_ids || pgforge_r.pgforge_id; pgforge_done := pgforge_done + 1;
    IF cardinality(pgforge_ids) >= 1000 THEN DELETE FROM ` + n.log + ` WHERE pgforge_id = ANY (pgforge_ids); pgforge_ids := '{}'; END IF;
  END LOOP;
  DELETE FROM ` + n.log + ` WHERE pgforge_id = ANY (pgforge_ids);
  RETURN pgforge_done;`
}

func doBlock(body string) string { return "DO " + quoteLiteral(body) + ";\n" }

const convertJobs = `CREATE SCHEMA IF NOT EXISTS pgforge_convert;
CREATE TABLE IF NOT EXISTS pgforge_convert.jobs (src oid PRIMARY KEY, dst oid NOT NULL, to_plain boolean NOT NULL, time_column text NOT NULL, "interval" text NOT NULL, extend_keys boolean NOT NULL,
  phase text NOT NULL, copied_to text, rows bigint NOT NULL DEFAULT 0, started timestamptz NOT NULL DEFAULT now(), structure text NOT NULL, grants text NOT NULL, paused int[] NOT NULL DEFAULT '{}');
ALTER TABLE pgforge_convert.jobs ADD COLUMN IF NOT EXISTS pace jsonb NOT NULL DEFAULT '{}';
`

// ConvertSQL builds the script of a step.
func ConvertSQL(r ConvertRequest, f *ConvertFacts) (string, error) {
	switch r.Step {
	case "start":
		return convertStart(r, f)
	case "validate":
		return convertValidate(r, f), nil
	}
	if f.State == nil {
		return "", errors.New("no conversion of this table is under way")
	}
	r.ToPlain, r.TimeColumn, r.Interval, r.ExtendKeys = f.State.ToPlain, f.State.TimeColumn, f.State.Interval, f.State.ExtendKeys
	n := newConvertNames(r, f)
	if r.Step == "cancel" {
		return convertCancel(n), nil
	}
	if f.State.Orphan {
		return "", errors.New("the table was dropped during its conversion: cancel the conversion to delete the copy")
	}
	if f.State.Copy != n.dst {
		return "", errors.New("the table or its copy was moved or dropped since the conversion started: cancel it and start again")
	}
	if f.State.Structure != f.Structure {
		return "", errors.New("the columns, keys or indexes of the table changed since the conversion started: cancel it and start again")
	}
	phase := map[string][]string{"copy": {"copy"}, "index": {"index"}, "apply": {"apply"}, "swap": {"apply"}}[r.Step]
	if !slices.Contains(phase, f.State.Phase) {
		return "", fmt.Errorf("step %q does not fit: the conversion is at %q", r.Step, f.State.Phase)
	}
	where := " WHERE src = " + n.id
	switch r.Step {
	case "copy":
		return convertCopy(n), nil
	case "index":
		var todo []string
		add := func(name, sql string) {
			if !slices.Contains(f.State.Built, name) {
				todo = append(todo, sql)
			}
		}
		for _, i := range f.Indexes {
			if !i.Unique {
				add("pgforge_new_"+strconv.FormatInt(i.OID, 10), n.index(i))
			}
		}
		if n.ownIndex() {
			add("pgforge_new_"+n.id+"_time", n.timeIndex())
		}
		// One index a step: the job looks at the WAL queue between them.
		q, left := "", 0
		if len(todo) > 0 {
			q, left = todo[0], len(todo)-1
		}
		if left == 0 {
			q = "BEGIN;\n" + q + "UPDATE pgforge_convert.jobs SET phase = 'apply'" + where + ";\nCOMMIT;\nANALYZE " + n.dst + ";\n"
		}
		return q + "SELECT " + strconv.Itoa(left) + ";\n", nil
	case "apply":
		most := strconv.Itoa(convertApplyMax)
		a, ret, d, b := n.applyFunc(" LIMIT " + most)
		return "\\set pgf_total 0\n" + convertBatched("BEGIN;\n"+n.asOwner(a, ret, d, b, "SELECT x AS pgf_done, x >= "+most+" AS pgf_more FROM STEP() x \\gset")+"COMMIT;\nSELECT :pgf_total + :pgf_done AS pgf_total \\gset\n") +
			"SELECT :pgf_total;\nSELECT coalesce(max(pgforge_id) - min(pgforge_id) + 1, 0) FROM " + n.log + ";\n", nil
	}
	return n.swap(true), nil
}

// ownIndex tells whether the hypertable gets an index on its time column that
// the plain table did not have.
func (n convertNames) ownIndex() bool { return !n.req.ToPlain && !n.f.timeIndexed(n.req.TimeColumn) }

func (n convertNames) timeIndex() string {
	return "CREATE INDEX pgforge_new_" + n.id + "_time ON " + n.dst + " (" + n.time + " DESC);\n"
}

func (n convertNames) index(i ConvertIndex) string {
	name := quoteIdent("pgforge_new_" + strconv.FormatInt(i.OID, 10))
	extend := i.Unique && !n.req.ToPlain && !slices.Contains(i.Columns, n.req.TimeColumn)
	var cols []string
	for _, c := range i.Columns {
		cols = append(cols, quoteIdent(c))
	}
	keys := strings.Join(append(cols, n.time), ", ")
	if i.Constraint != "" {
		def := i.Constraint
		if extend {
			def = "UNIQUE (" + keys + ")"
			if strings.HasPrefix(i.Constraint, "PRIMARY KEY") {
				def = "PRIMARY KEY (" + keys + ")"
			}
		}
		return "ALTER TABLE " + n.dst + " ADD CONSTRAINT " + name + " " + def + ";\n"
	}
	tail := i.Tail[strings.Index(i.Tail, " USING ")+1:]
	if extend {
		tail = "USING btree (" + keys + ")"
	}
	u := ""
	if i.Unique {
		u = "UNIQUE "
	}
	return "CREATE " + u + "INDEX " + name + " ON " + n.dst + " " + tail + ";\n"
}

func (n convertNames) grants() string {
	out := ""
	for _, g := range n.f.Grants {
		out += strings.Replace(g, " ON %s TO ", " ON "+n.dst+" TO ", 1) + ";\n"
	}
	return out
}

func convertStart(r ConvertRequest, f *ConvertFacts) (string, error) {
	if r.ToPlain && f.Hyper != nil {
		r.TimeColumn, r.Interval = f.Hyper.TimeColumn, "1 day"
	}
	if err := r.checkStart(); err != nil {
		return "", err
	}
	p := EvaluateConvert(r, f)
	for _, x := range p.Findings {
		if x.Level == "blocker" {
			return "", errors.New(x.Message)
		}
	}
	n := newConvertNames(r, f)
	iv, _ := intervalLit(r.Interval, "chunk interval")
	step := quoteLiteral(r.Interval)
	if r.ToPlain {
		step = quoteLiteral(f.Hyper.Interval)
	}
	if !p.Ranges {
		step = "''" // everything at once
	}
	q := convertJobs + "GRANT USAGE ON SCHEMA pgforge_convert TO " + n.owner + ";\nBEGIN;\n"
	with := ""
	if len(f.Options) > 0 {
		with = " WITH (" + strings.Join(f.Options, ", ") + ")"
	}
	if f.Tablespace != "" {
		with += " TABLESPACE " + quoteIdent(f.Tablespace)
	}
	q += "CREATE TABLE " + n.dst + " (LIKE " + n.src + " INCLUDING ALL EXCLUDING INDEXES)" + with + ";\nALTER TABLE " + n.dst + " OWNER TO " + n.owner + ";\n" +
		"ALTER TABLE " + n.dst + " ALTER COLUMN " + n.time + " SET NOT NULL;\n"
	if f.Comment != "" {
		q += "COMMENT ON TABLE " + n.dst + " IS " + quoteLiteral(f.Comment) + ";\n"
	}
	if !r.ToPlain {
		q += "SELECT " + f.Extension + ".create_hypertable(" + quoteLiteral(n.dst) + "::regclass, " + f.Extension + ".by_range(" + quoteLiteral(r.TimeColumn) + ", " + iv + "), create_default_indexes => false) \\g /dev/null\n"
	}
	for _, i := range f.Indexes {
		// Building an index later writes all of it at once, and nothing can slow
		// that down for a synchronous replica. There it grows with the copy.
		if i.Unique || f.Sync {
			q += n.index(i)
		}
	}
	if f.Sync && n.ownIndex() {
		q += n.timeIndex()
	}
	q += n.grants()
	paused := "'{}'::int[]"
	if r.ToPlain {
		// A retention or compression run in the middle would change rows
		// without the trigger seeing it.
		jobs := " FROM timescaledb_information.jobs j WHERE j.hypertable_schema = " + quoteLiteral(r.Schema) + " AND j.hypertable_name = " + quoteLiteral(r.Table) + " AND j.scheduled"
		paused = "(SELECT coalesce(array_agg(j.job_id::int), '{}')" + jobs + ")"
	}
	q += `INSERT INTO pgforge_convert.jobs (src, dst, to_plain, time_column, "interval", extend_keys, phase, structure, grants, paused)
  VALUES (` + n.id + `, ` + quoteLiteral(n.dst) + `::regclass, ` + strconv.FormatBool(r.ToPlain) + `, ` + quoteLiteral(r.TimeColumn) + `, ` + step + `, ` + strconv.FormatBool(r.ExtendKeys) + `, 'copy', ` + quoteLiteral(f.Structure) + `, ` + quoteLiteral(strings.Join(f.Grants, "\n")) + `, ` + paused + `);
`
	if r.ToPlain {
		q += "SELECT " + f.Extension + ".alter_job(x, scheduled => false) FROM pgforge_convert.jobs, unnest(paused) x WHERE src = " + n.id + " \\g /dev/null\n"
	}
	log := func(op, row string) string {
		return "INSERT INTO " + n.log + " (pgforge_op, " + n.list("") + ") VALUES ('" + op + "', " + n.list(row+".") + ");"
	}
	q += "CREATE TABLE " + n.log + " (LIKE " + n.src + ");\nALTER TABLE " + n.log + " ADD COLUMN pgforge_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, ADD COLUMN pgforge_op \"char\" NOT NULL;\n" +
		"CREATE INDEX ON " + n.log + " (" + n.time + ");\nALTER TABLE " + n.log + " OWNER TO " + n.owner + ";\n" +
		"CREATE FUNCTION " + n.capture + "() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS " + quoteLiteral("BEGIN\n  IF TG_OP <> 'INSERT' THEN "+log("D", "OLD")+" END IF;\n  IF TG_OP <> 'DELETE' THEN "+log("I", "NEW")+" END IF;\n  RETURN NULL;\nEND") + ";\n" +
		"CREATE FUNCTION " + n.guard + "() RETURNS trigger LANGUAGE plpgsql AS " + quoteLiteral("BEGIN RAISE EXCEPTION 'this table is being converted by PGForge and cannot be truncated until that is done'; END") + ";\n" +
		"ALTER FUNCTION " + n.capture + "() OWNER TO " + n.owner + ";\nALTER FUNCTION " + n.guard + "() OWNER TO " + n.owner + ";\n" +
		"CREATE TRIGGER " + convertCapture + " AFTER INSERT OR UPDATE OR DELETE ON " + n.src + " FOR EACH ROW EXECUTE FUNCTION " + n.capture + "();\n" +
		"CREATE TRIGGER " + convertGuard + " BEFORE TRUNCATE ON " + n.src + " FOR EACH STATEMENT EXECUTE FUNCTION " + n.guard + "();\n" +
		// Also for sessions in replica mode: table restores and replication.
		"ALTER TABLE " + n.src + " ENABLE ALWAYS TRIGGER " + convertCapture + ";\nALTER TABLE " + n.src + " ENABLE ALWAYS TRIGGER " + convertGuard + ";\n"
	// Rehearse the exchange now: whatever cannot be carried over fails here,
	// not after hours of copying.
	q += "SAVEPOINT rehearsal;\n" + n.swap(false) + "ROLLBACK TO rehearsal;\nCOMMIT;\n"
	return q, nil
}

// A commit of any application waits until the synchronous replica has all WAL
// written before it. So the copy goes in small transactions and lets the
// replica catch up after each one.
const (
	convertBatchWAL = 8 << 20 // the size batches are steered to
	convertSyncLag  = 4 << 20 // of WAL the replica lacks when the next one starts
	convertStepTime = 20      // seconds after which a step starts no new one
	convertApplyMax = 2000    // logged changes in one transaction
)

// convertBatches is how many transactions one step has at most.
var convertBatches = 60

// convertWhole is how large a table may be that is copied in one transaction
// on a cluster with a synchronous replica.
const convertWhole = 256 << 20

// convertPause waits for the synchronous replica, and sets pgf_ok to whether
// it caught up. A step goes on with a later call when it did not.
var convertPauseSQL = strings.TrimSuffix(doBlock(`DECLARE t timestamptz := clock_timestamp(); n int8; BEGIN
  LOOP
    n := `+syncLagSQL+`;
    EXIT WHEN n <= `+strconv.Itoa(convertSyncLag)+` OR clock_timestamp() > t + interval '10 s';
    PERFORM pg_sleep(0.05);
  END LOOP;
  PERFORM set_config('pgforge.caught_up', (n <= `+strconv.Itoa(convertSyncLag)+`)::text, false);
END`), ";\n")

var convertPause = convertPauseSQL + ";\nSELECT current_setting('pgforge.caught_up')::boolean AS pgf_ok \\gset\n"

// convertBatched repeats a transaction in one script. The transaction sets
// pgf_more to whether there is more to do.
func convertBatched(batch string) string {
	q := "SET synchronous_commit = local;\nSELECT extract(epoch FROM clock_timestamp()) AS pgf_start \\gset\n" + convertPause + batch
	again := "SELECT :'pgf_more'::boolean AND :'pgf_ok'::boolean AND extract(epoch FROM clock_timestamp()) < :pgf_start + " + strconv.Itoa(convertStepTime) + " AS pgf_go \\gset\n"
	for i := 1; i < convertBatches; i++ {
		q += "\\if :pgf_more\n" + convertPause + again + "\\else\n\\set pgf_go f\n\\endif\n\\if :pgf_go\n" + batch + "\\else\n\\set pgf_more f\n\\endif\n"
	}
	return q
}

// firstBatch is how many rows the first batch copies: the later ones follow
// the WAL that the one before wrote.
func (n convertNames) firstBatch() int64 {
	size := n.f.Bytes
	if n.f.Hyper != nil {
		size = max(size, n.f.Hyper.RawBytes)
	}
	if n.f.Rows == 0 || size == 0 {
		return 500
	}
	return min(5000, max(50, convertBatchWAL/max(1, size/n.f.Rows)))
}

func convertCopy(n convertNames) string {
	t, typ := n.time, n.timeType
	size := strconv.Itoa(convertBatchWAL)
	// pgforge_lo and pgforge_hi are NULL at the open ends. A batch ends after
	// so many rows, but rows of one time always stay together. The length of
	// time it looks at follows the batch before, so that a compressed chunk is
	// not unpacked as a whole for each of its batches.
	body := `  IF pgforge_step <> '' THEN
    pgforge_rows := coalesce((pgforge_pace->>'rows')::bigint, ` + strconv.FormatInt(n.firstBatch(), 10) + `);
    IF pgforge_lo IS NOT NULL AND pgforge_pace ? 'span' THEN
      SELECT min(` + t + `) INTO pgforge_first FROM ` + n.src + ` WHERE ` + t + ` >= pgforge_lo::` + typ + ` AND ` + t + ` < (pgforge_lo::` + typ + ` + (pgforge_pace->>'span')::interval)::` + typ + `;
    END IF;
    IF pgforge_first IS NULL THEN -- a gap, or the start
      SELECT min(` + t + `) INTO pgforge_first FROM ` + n.src + ` WHERE pgforge_lo IS NULL OR ` + t + ` >= pgforge_lo::` + typ + `;
    END IF;
    pgforge_hi := (pgforge_first + least(pgforge_step::interval, coalesce((pgforge_pace->>'span')::interval, pgforge_step::interval)))::` + typ + `;
    IF pgforge_hi <= pgforge_first THEN pgforge_hi := (pgforge_first + interval '1 day')::` + typ + `; END IF;
    SELECT ` + t + ` INTO pgforge_cut FROM ` + n.src + ` WHERE ` + t + ` >= pgforge_first AND ` + t + ` < pgforge_hi ORDER BY ` + t + ` OFFSET pgforge_rows LIMIT 1;
    IF pgforge_cut = pgforge_first THEN
      SELECT min(` + t + `) INTO pgforge_cut FROM ` + n.src + ` WHERE ` + t + ` > pgforge_first AND ` + t + ` < pgforge_hi;
    END IF;
    pgforge_hi := coalesce(pgforge_cut, pgforge_hi);
  ELSIF EXISTS (SELECT 1 FROM ` + n.src + ` WHERE ` + t + ` IS NULL) THEN
    RAISE EXCEPTION 'some rows have no time in ` + strings.ReplaceAll(strings.ReplaceAll(n.req.TimeColumn, "'", "''"), "%", "%%") + `';
  END IF;
  DELETE FROM ` + n.log + ` WHERE (pgforge_lo IS NULL OR ` + t + ` >= pgforge_lo::` + typ + `) AND (pgforge_hi IS NULL OR ` + t + ` < pgforge_hi);
`
	ins := func(cond string) string {
		return "INSERT INTO " + n.dst + " (" + n.list("") + ") OVERRIDING SYSTEM VALUE SELECT " + n.list("s.") + " FROM " + n.src + " s" + cond + ";"
	}
	// Separate statements, so each range is found through the index.
	body += `  IF pgforge_lo IS NULL AND pgforge_hi IS NULL THEN ` + ins("") + `
  ELSIF pgforge_lo IS NULL THEN ` + ins(" WHERE s."+t+" < pgforge_hi") + `
  ELSIF pgforge_hi IS NULL THEN ` + ins(" WHERE s."+t+" >= pgforge_lo::"+typ) + `
  ELSE ` + ins(" WHERE s."+t+" >= pgforge_lo::"+typ+" AND s."+t+" < pgforge_hi") + ` END IF;
  GET DIAGNOSTICS pgforge_n = ROW_COUNT;
  pgforge_upto := pgforge_hi::text;
  pgforge_next := coalesce(pgforge_pace, '{}');
  IF pgforge_step <> '' AND pgforge_n > 0 AND pgforge_hi IS NOT NULL THEN
    pgforge_rows := least(200000, greatest(50, least(pgforge_rows * 4, greatest(pgforge_rows / 4, (` + size + ` * pgforge_n::numeric / greatest(pg_wal_lsn_diff(pg_current_wal_insert_lsn(), pgforge_wal), 1))::bigint))));
    pgforge_next := jsonb_build_object('rows', pgforge_rows, 'span', least(pgforge_step::interval, greatest(interval '1 ms',
      (pgforge_hi::timestamp - pgforge_first::timestamp) * least(8, greatest(0.25, 1.5 * pgforge_rows / pgforge_n))::float8)));
  END IF;`
	pre, post := "", ""
	if n.f.Sync && n.f.Hyper != nil { // the new table is one large one
		post = gentleVacuum + markRows(n.dst) + ";\n"
	}
	if n.f.State.Pace == nil { // started before batches had a size
		pre = "ALTER TABLE pgforge_convert.jobs ADD COLUMN IF NOT EXISTS pace jsonb NOT NULL DEFAULT '{}';\n"
	}
	if c := n.f.column(n.req.TimeColumn); c != nil && !c.NotNull && n.f.State.CopiedTo == "" {
		pre += doBlock("BEGIN IF EXISTS (SELECT 1 FROM " + n.src + " WHERE " + t + " IS NULL) THEN RAISE EXCEPTION 'some rows have no time in the time column'; END IF; END")
	}
	return pre + convertBatched("BEGIN ISOLATION LEVEL REPEATABLE READ;\n"+n.asOwner("pgforge_lo text, pgforge_step text, pgforge_pace jsonb, OUT pgforge_upto text, OUT pgforge_n bigint, OUT pgforge_next jsonb", "record",
		"pgforge_first "+typ+"; pgforge_hi "+typ+"; pgforge_cut "+typ+"; pgforge_rows bigint; pgforge_wal pg_lsn := pg_current_wal_insert_lsn();", body,
		`WITH s AS MATERIALIZED (SELECT x.* FROM pgforge_convert.jobs j, LATERAL STEP(j.copied_to, j."interval", j.pace) x WHERE j.src = `+n.id+`)
UPDATE pgforge_convert.jobs j SET copied_to = s.pgforge_upto, rows = j.rows + s.pgforge_n, pace = s.pgforge_next, phase = CASE WHEN s.pgforge_upto IS NULL THEN 'index' ELSE 'copy' END FROM s WHERE j.src = `+n.id+`
RETURNING json_build_object('copied_to', coalesce(j.copied_to, ''), 'rows', j.rows, 'phase', j.phase) AS pgf_out, j.phase = 'copy' AS pgf_more \gset`)+"COMMIT;\n") + post + "\\echo :pgf_out\n"
}

func (n convertNames) dropCapture() string {
	return "DROP TRIGGER IF EXISTS " + convertCapture + " ON " + n.src + ";\nDROP TRIGGER IF EXISTS " + convertGuard + " ON " + n.src + ";\n" +
		"DROP FUNCTION IF EXISTS " + n.capture + "();\nDROP FUNCTION IF EXISTS " + n.guard + "();\nDROP TABLE IF EXISTS " + n.log + ";\n"
}

// swapLocks takes every lock of the exchange at once, before the last changes
// are applied. Queries lock a view before its tables, so the views come first.
// Whoever holds one of the others and wants the table makes a deadlock; the
// short deadlock_timeout makes this side notice it first and try again later.
func (n convertNames) swapLocks() string {
	q := "SET LOCAL lock_timeout = '5s';\nSET LOCAL deadlock_timeout = '100ms';\n"
	for _, v := range n.f.Views {
		// LOCK TABLE would lock all other tables of the view too.
		q += "ALTER VIEW " + v.Name + " OWNER TO " + quoteIdent(v.Owner) + ";\nSET LOCAL lock_timeout = '2s';\n"
	}
	q += "LOCK TABLE " + n.src + " IN ACCESS EXCLUSIVE MODE;\nSET LOCAL lock_timeout = '2s';\n"
	var parents []string
	for _, k := range n.f.ForeignKeys {
		if !slices.Contains(parents, k.Parent) {
			parents = append(parents, k.Parent)
			q += "LOCK TABLE " + k.Parent + " IN ACCESS EXCLUSIVE MODE;\n"
		}
	}
	for k, s := range n.f.Sequences {
		if !s.Identity {
			q += "ALTER SEQUENCE " + s.Name + " OWNED BY " + n.dst + "." + quoteIdent(s.Column) + ";\n"
			continue
		}
		// An identity column has its own sequence in each table.
		q += "SELECT setval(pg_get_serial_sequence(" + quoteLiteral(n.dst) + ", " + quoteLiteral(s.Column) + "), last_value, is_called) FROM " + s.Name + " \\g /dev/null\n" +
			"ALTER SEQUENCE " + s.Name + " RENAME TO pgforge_old_" + n.id + "_" + strconv.Itoa(k) + ";\n" +
			doBlock("BEGIN EXECUTE format('ALTER SEQUENCE %s RENAME TO %I', pg_get_serial_sequence("+quoteLiteral(n.dst)+", "+quoteLiteral(s.Column)+"), "+quoteLiteral(s.Short)+"); END")
	}
	return q
}

// convertValidate checks the rows of a converted table against the foreign
// keys the exchange added. It blocks no reads or writes.
func convertValidate(r ConvertRequest, f *ConvertFacts) string {
	rel, _ := relName(r.Schema, r.Table)
	// The first read of new rows marks their pages, which can write the whole
	// table to the WAL once more. This VACUUM does it at a gentle pace.
	q := gentleVacuum + "VACUUM " + rel + ";\nSET ROLE " + quoteIdent(f.Owner) + ";\n"
	for _, k := range f.ForeignKeys {
		if !k.Valid {
			q += "ALTER TABLE " + rel + " VALIDATE CONSTRAINT " + quoteIdent(k.Name) + ";\n"
		}
	}
	return q
}

// swap exchanges the tables. The rehearsal runs the same without the rows.
func (n convertNames) swap(real bool) string {
	f, q := n.f, ""
	old := quoteIdent(f.OldName)
	oldRel := quoteIdent(n.req.Schema) + "." + old
	if real {
		q += "BEGIN;\n"
	}
	q += n.swapLocks()
	if real {
		q += doBlock("BEGIN IF (SELECT count(*) FROM (SELECT 1 FROM " + n.log + " LIMIT 20001) x) > 20000 THEN RAISE EXCEPTION 'too many changes a moment ago, try again'; END IF; END")
		a, ret, d, b := n.applyFunc("")
		q += "SET LOCAL statement_timeout = '60s';\n" + n.asOwner(a, ret, d, b, "SELECT STEP();")
		q += doBlock("BEGIN IF (SELECT " + convertStructure + " FROM pg_class c WHERE c.oid = " + n.id + ") <> " + quoteLiteral(f.Structure) + " THEN RAISE EXCEPTION 'the table changed a moment ago, try again'; END IF; END")
		if strings.Join(f.Grants, "\n") != f.State.Grants {
			q += doBlock("DECLARE r record; BEGIN FOR r IN SELECT DISTINCT a.grantee FROM pg_class c, aclexplode(c.relacl) a WHERE c.oid = "+quoteLiteral(n.dst)+"::regclass AND a.grantee <> c.relowner LOOP\n"+
				"  EXECUTE format('REVOKE ALL ON %s FROM %s', "+quoteLiteral(n.dst)+", CASE WHEN r.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(r.grantee)) END); END LOOP; END") + n.grants()
		}
	}
	q += n.dropCapture()
	if real {
		q += "DELETE FROM pgforge_convert.jobs WHERE src = " + n.id + ";\n"
	}
	rename := func(i ConvertIndex, table, from, to string) string {
		if i.Constraint != "" {
			return "ALTER TABLE " + table + " RENAME CONSTRAINT " + quoteIdent(from) + " TO " + quoteIdent(to) + ";\n"
		}
		return "ALTER INDEX " + quoteIdent(n.req.Schema) + "." + quoteIdent(from) + " RENAME TO " + quoteIdent(to) + ";\n"
	}
	for _, i := range f.Indexes {
		id := strconv.FormatInt(i.OID, 10)
		q += rename(i, n.src, i.Name, "pgforge_old_"+id)
		if real || i.Unique || f.Sync { // the others are built after the copy
			q += rename(i, n.dst, "pgforge_new_"+id, i.Name)
		}
	}
	if real && n.ownIndex() {
		schema, name := quoteLiteral(n.req.Schema), quoteLiteral(n.req.Table+"_"+n.req.TimeColumn+"_idx")
		q += doBlock("BEGIN IF to_regclass(format('%I.%I', " + schema + ", left(" + name + ", 63))) IS NULL THEN EXECUTE format('ALTER INDEX %I.pgforge_new_" + n.id + "_time RENAME TO %I', " + schema + ", left(" + name + ", 63)); END IF; END")
	}
	q += "ALTER TABLE " + n.src + " RENAME TO " + old + ";\nALTER TABLE " + n.dst + " RENAME TO " + quoteIdent(n.req.Table) + ";\n" +
		"COMMENT ON TABLE " + oldRel + " IS " + quoteLiteral(convertMark+". Nothing uses this copy.") + ";\n"
	// Nothing may act on the old copy: a deleted parent row would fail there or
	// delete rows of it.
	for _, k := range f.ForeignKeys {
		q += "ALTER TABLE " + oldRel + " DROP CONSTRAINT " + quoteIdent(k.Name) + ";\n"
		def := k.Def
		if !strings.HasSuffix(def, " NOT VALID") {
			def += " NOT VALID" // checking the rows now would keep the lock; see validate
		}
		q += "ALTER TABLE " + n.src + " DROP CONSTRAINT IF EXISTS " + quoteIdent(k.Name) + ";\nALTER TABLE " + n.src + " ADD CONSTRAINT " + quoteIdent(k.Name) + " " + def + ";\n"
	}
	for _, t := range f.Triggers {
		q += "DROP TRIGGER " + quoteIdent(t.Name) + " ON " + oldRel + ";\n" + t.Def + ";\n"
		if how := map[string]string{"D": "DISABLE", "R": "ENABLE REPLICA", "A": "ENABLE ALWAYS"}[t.Enabled]; how != "" {
			q += "ALTER TABLE " + n.src + " " + how + " TRIGGER " + quoteIdent(t.Name) + ";\n"
		}
	}
	for _, v := range f.Views {
		with := ""
		if v.Options != "" {
			with = " WITH (" + v.Options + ")"
		}
		q += "CREATE OR REPLACE VIEW " + v.Name + with + " AS " + v.Def + "\n"
	}
	if real {
		q += "COMMIT;\nSELECT " + quoteLiteral(f.OldName) + ";\n"
	}
	return q
}

func convertCancel(n convertNames) string {
	q := "BEGIN;\n" + n.dropCapture()
	if n.f.State.Copy != "" {
		q += "DROP TABLE " + n.f.State.Copy + ";\n"
	}
	if n.req.ToPlain && n.f.Extension != "" {
		q += "SELECT " + n.f.Extension + ".alter_job(x, scheduled => true) FROM pgforge_convert.jobs, unnest(paused) x WHERE src = " + n.id + " AND x IN (SELECT job_id FROM timescaledb_information.jobs) \\g /dev/null\n"
	}
	return q + "DELETE FROM pgforge_convert.jobs WHERE src = " + n.id + ";\nCOMMIT;\n"
}
