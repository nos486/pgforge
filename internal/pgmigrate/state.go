package pgmigrate

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// runState is the migration's own record in the target database.
type runState struct {
	Source   string    `json:"source"`
	Phase    string    `json:"phase"`
	Run      string    `json:"run,omitempty"`
	Prepared bool      `json:"prepared"`
	Started  time.Time `json:"started"`
	// Shapes is the source schema the copy was made with, a hash per table.
	Shapes map[string]string `json:"shapes"`
	// Missing are the values of columns that were added before the copy.
	Missing map[string]string `json:"missing"`
	// Archive is the pg_dump archive of the source's schema.
	Archive []byte `json:"archive"`
	// Failed are archive entries that could not be created yet.
	Failed map[string]string `json:"failed,omitempty"`
	// Indexes are the archive entries to restore after a table's first copy.
	Indexes map[string][]string `json:"indexes"`
	// Keys are those of them that are constraints or make up a replica identity.
	Keys    map[string][]string `json:"keys"`
	Late    []string            `json:"late"`  // after the first copy
	Final   []string            `json:"final"` // at the switch
	Foreign []foreignKey        `json:"foreign"`
	Caggs   []cagg              `json:"caggs"`
	Indexed map[string]bool     `json:"indexed"`
	// Policies, those of the hypertables, and Jobs are read before the switch
	// completes, so that its last part does not need the source.
	Policies []tablePolicies `json:"policies,omitempty"`
	Jobs     []string        `json:"jobs,omitempty"`
	// Refresh is how many seconds each materialized view took to fill, Later
	// those that are refreshed after the switch.
	Refresh map[string]float64 `json:"refresh,omitempty"`
	Later   []string           `json:"later,omitempty"`
	// Settled is set when also the work after the switch is done.
	Settled bool `json:"settled,omitempty"`
	// Logical are the tables in the subscription, Slot its slot on the source
	// and Timeline the target's timeline when they were synced.
	Logical  []string `json:"logical,omitempty"`
	Slot     string   `json:"slot,omitempty"`
	Timeline string   `json:"timeline,omitempty"`
	// Applied is set when replication may have written to tables that already
	// had a schema change which was not accepted yet.
	Applied bool `json:"applied,omitempty"`
	// Notes are things the user must do by hand.
	Notes []string `json:"notes,omitempty"`
	// Access are the logins, memberships and grants the target lacks.
	Access     []string   `json:"access,omitempty"`
	SwitchedAt *time.Time `json:"switched_at,omitempty"`
	// Settings are those the new database gets at the switch.
	Settings []setting `json:"settings,omitempty"`
	// Defs are hashes of the source's functions, views and the like when the
	// copy began, Changed says what is different since.
	Defs    map[string]string `json:"defs,omitempty"`
	Changed string            `json:"changed,omitempty"`
	// Seal is the state of the source at the last copy of a switch, and
	// Closed whether its database was read-only by default then. NotesKept
	// is how many notes are older than the switch.
	Seal      string `json:"seal,omitempty"`
	Closed    bool   `json:"closed,omitempty"`
	NotesKept int    `json:"notes_kept,omitempty"`
}

// record is a copied piece.
type record struct {
	Rel         string        `json:"rel"`
	From        string        `json:"lo"`
	To          string        `json:"hi"`
	Fingerprint fingerprint   `json:"fp"`
	Digest      pgcopy.Digest `json:"digest"`
	Bytes       int64         `json:"bytes"`
	Verified    bool          `json:"verified"`
	Seconds     float64       `json:"seconds"`
	CopiedAt    time.Time     `json:"copied_at"`
}

type pieceKey struct{ rel, from, to string }

func (r *record) key() pieceKey { return pieceKey{r.Rel, r.From, r.To} }

const stateDDL = `CREATE SCHEMA IF NOT EXISTS ` + StateSchema + `;
REVOKE ALL ON SCHEMA ` + StateSchema + ` FROM PUBLIC;
CREATE TABLE IF NOT EXISTS ` + StateSchema + `.run (id int PRIMARY KEY DEFAULT 1 CHECK (id = 1), data jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS ` + StateSchema + `.piece (rel text, lo text, hi text, data jsonb NOT NULL, PRIMARY KEY (rel, lo, hi));
CREATE TABLE IF NOT EXISTS ` + StateSchema + `.part (rel text, name text, copy text NOT NULL, digest jsonb, PRIMARY KEY (rel, name));
`

func (e *Engine) saveRun(ctx context.Context) error {
	q, err := e.run.saveSQL()
	if err != nil {
		return err
	}
	_, err = e.Dst.Query(ctx, q)
	return err
}

func (r *runState) saveSQL() (string, error) {
	b, err := json.Marshal(r)
	return `INSERT INTO ` + StateSchema + `.run (data) VALUES (` + pgcopy.Literal(string(b)) + `) ON CONFLICT (id) DO UPDATE SET data = excluded.data;`, err
}

// loadRun returns nil when the target has no migration yet.
func (e *Engine) loadRun(ctx context.Context) (*runState, error) {
	out, err := e.Dst.Query(ctx, `SELECT pg_catalog.to_regclass('`+StateSchema+`.run') IS NOT NULL;`)
	if err != nil || out != "t" {
		return nil, err
	}
	if out, err = e.Dst.Query(ctx, `SELECT data FROM `+StateSchema+`.run;`); err != nil || out == "" {
		return nil, err
	}
	r := &runState{}
	if err := json.Unmarshal([]byte(out), r); err != nil {
		return nil, err
	}
	if r.Failed == nil {
		r.Failed = map[string]string{}
	}
	if r.Indexed == nil {
		r.Indexed = map[string]bool{}
	}
	return r, nil
}

func (e *Engine) loadRecords(ctx context.Context) (map[pieceKey]*record, error) {
	var l []*record
	if err := e.Dst.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(data), '[]') FROM `+StateSchema+`.piece;`, &l); err != nil {
		return nil, err
	}
	m := make(map[pieceKey]*record, len(l))
	for _, r := range l {
		m[r.key()] = r
	}
	return m, nil
}

func (r *record) saveSQL() string {
	b, _ := json.Marshal(r)
	return `INSERT INTO ` + StateSchema + `.piece VALUES (` + pgcopy.Literal(r.Rel) + `, ` + pgcopy.Literal(r.From) + `, ` + pgcopy.Literal(r.To) + `, ` +
		pgcopy.Literal(string(b)) + `) ON CONFLICT (rel, lo, hi) DO UPDATE SET data = excluded.data`
}

func (k pieceKey) deleteSQL() string {
	return `DELETE FROM ` + StateSchema + `.piece WHERE rel = ` + pgcopy.Literal(k.rel) + ` AND lo = ` + pgcopy.Literal(k.from) + ` AND hi = ` + pgcopy.Literal(k.to)
}

// ReadState reads what a stopped or finished migration left in the target
// database, for a node whose agent did not run it. It returns nil without one.
func ReadState(ctx context.Context, dst pgcopy.DB) (*Status, error) {
	out, err := dst.Query(ctx, `SELECT pg_catalog.to_regclass('`+StateSchema+`.piece') IS NOT NULL;`)
	if err != nil || out != "t" {
		return nil, err
	}
	out, err = dst.Query(ctx, `SELECT pg_catalog.jsonb_build_object('source', data->'source', 'run', coalesce(data->>'run', ''), 'phase', data->'phase', 'started', data->'started', 'last_pass', data->'switched_at', 'problems', coalesce(data->'notes', '[]') || coalesce(data->'access', '[]') || coalesce(data->'changed', '[]'), 'settled', coalesce((data->>'settled')::bool, false),
 'pieces_done', p.n, 'pieces', p.n, 'pieces_verified', p.v, 'bytes_done', p.b, 'bytes', p.b, 'rows', p.r) FROM `+StateSchema+`.run,
 (SELECT pg_catalog.count(*) AS n, pg_catalog.count(*) FILTER (WHERE (data->>'verified')::bool) AS v, coalesce(pg_catalog.sum((data->>'bytes')::int8), 0) AS b,
   coalesce(pg_catalog.sum((data->'digest'->>'rows')::int8), 0) AS r FROM `+StateSchema+`.piece) p;`)
	if err != nil || out == "" {
		return nil, err
	}
	s := &Status{Database: dst.Name}
	return s, json.Unmarshal([]byte(out), s)
}

// Forget removes the migration's records from the target database. The
// copied tables stay. An error for which SlotLeft is true comes after everything here is removed.
func Forget(ctx context.Context, dst pgcopy.DB) error {
	err := dropSubscription(ctx, dst)
	if err != nil && !SlotLeft(err) {
		return err
	}
	if _, serr := dst.Query(ctx, `DROP SCHEMA IF EXISTS `+StateSchema+` CASCADE;`); serr != nil {
		return serr
	}
	return err
}

// StopSQL is what the user runs on the source to stop its writers. PGForge
// does not run it. timescale is the extension's version, "" without it.
func StopSQL(database, timescale string) string {
	db := pgcopy.Ident(database)
	q := "ALTER DATABASE " + db + " SET default_transaction_read_only = on;\n"
	if timescale != "" {
		q += "SELECT " + functions(timescale) + ".stop_background_workers();\n"
	}
	return q + "SELECT pg_terminate_backend(pid) FROM pg_stat_activity\n WHERE datname = " + pgcopy.Literal(database) + " AND pid <> pg_backend_pid() AND application_name <> 'pgforge-migration';"
}

// ResumeSQL gives the source back to its application.
func ResumeSQL(database, timescale string) string {
	// A session of the closed database is read-only itself.
	q := "SET default_transaction_read_only = off;\nALTER DATABASE " + pgcopy.Ident(database) + " RESET default_transaction_read_only;"
	if timescale != "" {
		q += "\nSELECT " + functions(timescale) + ".start_background_workers();"
	}
	return q
}

// functions is the schema of TimescaleDB's internal functions, which moved in
// 2.12.
func functions(version string) string {
	var minor int
	if n, _ := fmt.Sscanf(version, "2.%d", &minor); n == 1 && minor < 12 {
		return "_timescaledb_internal"
	}
	return "_timescaledb_functions"
}

func plural(n int, one string) string {
	if n == 1 {
		return "1 " + one
	}
	return strconv.Itoa(n) + " " + one + "s"
}

func listSome(l []string, n int) string {
	if len(l) > n {
		return strings.Join(l[:n], ", ") + fmt.Sprintf(" and %d more", len(l)-n)
	}
	return strings.Join(l, ", ")
}
