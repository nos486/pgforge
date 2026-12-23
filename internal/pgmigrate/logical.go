package pgmigrate

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// Plain tables that change can stay in sync through PostgreSQL's logical
// replication instead of being copied again during the switch. The user
// chooses them by creating the publication on the source. The subscription
// copies each table once and then applies its changes.
//
// PostgreSQL confirms changes to the source when they are safe on this
// server, not on its replicas. A failover to a replica that was behind would
// lose them without any error, so every change of the target's timeline
// makes the tables start again.

// Publication is the name the user gives the publication on the source.
const Publication = "pgforge_migration"

// PublicationSQL is what the user runs on the source to keep tables in sync.
func PublicationSQL(tables []pgcopy.Rel) string {
	l := make([]string, len(tables))
	for i, t := range tables {
		l[i] = t.SQL()
	}
	return "CREATE PUBLICATION " + Publication + " FOR TABLE\n  " + strings.Join(l, ",\n  ") + ";"
}

// logicalState is what the source and the subscription say.
type logicalState struct {
	exists, enabled bool
	ready           map[string]bool
	behind          int64
	lost            bool // the source dropped WAL the slot needs
	progress        syncProgress
	stuck           string // why it does not get on, "" while it does
	// kept is the WAL the source keeps for the slot, limit the most it may
	// ("-1" is no limit, "" unknown).
	kept  int64
	limit string
}

// syncProgress tells whether replication gets on between two passes.
type syncProgress struct {
	Errors int64
	LSN    string
	Ready  int
}

// subscriptionOptions let a subscription try again by itself. A cut link is
// an error of the apply worker too, so disable_on_error would end it there.
const subscriptionOptions = "disable_on_error = false"

// stuckAfter is how many passes in a row with new errors and no progress
// are reported.
const stuckAfter = 3

func (e *Engine) timeline(ctx context.Context) (string, error) {
	out, err := e.Dst.Query(ctx, `SELECT pg_catalog.left(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 8);`)
	return out, err
}

// startLogical brings the subscription in line with the options.
func (e *Engine) startLogical(ctx context.Context) error {
	if !e.Opt.Logical {
		if len(e.run.Logical) == 0 {
			return nil
		}
		// These tables go back to being copied. They have no records.
		if err := dropSubscription(ctx, e.Dst); err != nil {
			return err
		}
		e.run.Logical, e.run.Slot = nil, ""
		e.copyAgain()
		return e.saveRun(ctx)
	}
	var src struct {
		WALLevel string       `json:"wal_level"`
		Exists   bool         `json:"exists"`
		Tables   []pgcopy.Rel `json:"tables"`
		Bad      []string     `json:"bad"`
	}
	if err := e.Src.QueryJSON(ctx, `SELECT pg_catalog.jsonb_build_object('wal_level', pg_catalog.current_setting('wal_level'),
 'exists', EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = '`+Publication+`' AND pubinsert AND pubupdate AND pubdelete AND pubtruncate),
 'tables', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', schemaname, 'name', tablename) ORDER BY schemaname, tablename), '[]') FROM pg_catalog.pg_publication_tables WHERE pubname = '`+Publication+`'),
 'bad', (SELECT coalesce(pg_catalog.jsonb_agg(p.schemaname || '.' || p.tablename), '[]') FROM pg_catalog.pg_publication_tables p JOIN pg_catalog.pg_namespace n ON n.nspname = p.schemaname JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
   WHERE p.pubname = '`+Publication+`' AND (c.relispartition OR NOT (c.relreplident = 'f' OR EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid AND ((c.relreplident = 'd' AND i.indisprimary) OR (c.relreplident = 'i' AND i.indisreplident)))))));`, &src); err != nil {
		return err
	}
	switch {
	case src.WALLevel != "logical":
		return fmt.Errorf("logical replication needs wal_level = logical on the source (now %s), which takes a restart of the source", src.WALLevel)
	case !src.Exists:
		return fmt.Errorf("the source has no publication %s for inserts, updates, deletes and truncates; create it with the SQL on the page", Publication)
	case len(src.Bad) > 0:
		return fmt.Errorf("these published tables cannot be kept in sync, they are partitions or have no primary key or replica identity: %s", listSome(src.Bad, 5))
	case len(src.Tables) == 0:
		return fmt.Errorf("publication %s has no tables", Publication)
	}
	tables, err := e.Src.List(ctx, nil, []pgcopy.Selector{{Schema: "*", Name: "*"}}, pgcopy.ListOptions{PieceSize: e.PieceSize})
	if err != nil {
		return err
	}
	var want []string
	for _, r := range src.Tables {
		i := slices.IndexFunc(tables, func(t *pgcopy.Table) bool { return t.Rel == r })
		if i < 0 || tables[i].Hyper != nil || tables[i].Partitioned {
			return fmt.Errorf("%s is not a plain table; take it out of publication %s", r, Publication)
		}
		want = append(want, r.SQL())
	}
	tl, err := e.timeline(ctx)
	if err != nil {
		return err
	}
	st, err := e.logicalState(ctx)
	if err != nil {
		return err
	}
	if st.exists && !st.lost && e.run.Timeline == tl && slices.Equal(want, e.run.Logical) {
		// The password may be a new one.
		_, err := e.Dst.Query(ctx, quietSession+"ALTER SUBSCRIPTION "+Publication+" CONNECTION "+pgcopy.Literal(e.SubConn)+";\nALTER SUBSCRIPTION "+Publication+" SET ("+subscriptionOptions+");\nALTER SUBSCRIPTION "+Publication+" ENABLE;")
		return secret(err, e.SubConn)
	}
	return e.syncLogical(ctx, want, tl)
}

// syncLogical starts the tables from nothing.
func (e *Engine) syncLogical(ctx context.Context, want []string, tl string) error {
	if err := dropSubscription(ctx, e.Dst); err != nil {
		return err
	}
	id := make([]byte, 4)
	_, _ = rand.Read(id)
	old := e.run.Logical
	e.run.Logical, e.run.Timeline, e.run.Slot = want, tl, Publication+"_"+hex.EncodeToString(id)
	e.copyAgain()
	if err := e.saveRun(ctx); err != nil {
		return err
	}
	q := "BEGIN;\n"
	for _, t := range append(slices.Clone(old), want...) {
		q += pieceKey{t, "", ""}.deleteSQL() + ";\n" + deleteParts(t) + ";\nTRUNCATE " + t + ";\n"
	}
	if _, err := e.Dst.Query(ctx, q+"COMMIT;"); err != nil {
		return err
	}
	// The key finds the row an update or delete belongs to. The other indexes
	// are built after the rows.
	var keys []string
	for _, t := range want {
		keys = append(keys, e.run.Keys[t]...)
	}
	failed, err := e.restore(ctx, keys)
	if err != nil {
		return err
	}
	for _, m := range failed {
		return errors.New(m)
	}
	_, err = e.Dst.Query(ctx, quietSession+"CREATE SUBSCRIPTION "+Publication+" CONNECTION "+pgcopy.Literal(e.SubConn)+" PUBLICATION "+Publication+
		" WITH (slot_name = "+pgcopy.Literal(e.run.Slot)+", "+subscriptionOptions+");")
	if err != nil {
		return fmt.Errorf("start logical replication (the source's user needs the REPLICATION attribute): %w", secret(err, e.SubConn))
	}
	return nil
}

// holdLogical stops the subscription until a schema change is made here too
// and accepted. Otherwise it would write into a new column that the user may
// have to drop again. The slot keeps the changes.
func (e *Engine) holdLogical(ctx context.Context, changed []string) error {
	if len(e.run.Logical) == 0 {
		return nil
	}
	st, err := e.logicalState(ctx)
	if err != nil || !st.exists || !st.enabled {
		return err
	}
	src, err := shapes(ctx, e.Src, true)
	if err != nil {
		return err
	}
	dst, err := shapes(ctx, e.Dst, true)
	if err != nil {
		return err
	}
	if _, err := e.Dst.Query(ctx, "ALTER SUBSCRIPTION "+Publication+" DISABLE;"); err != nil {
		return err
	}
	for _, t := range e.run.Logical {
		e.run.Applied = e.run.Applied || slices.Contains(changed, t) && src[t] == dst[t]
	}
	return e.saveRun(ctx)
}

// copyAgain goes back to the first copy, because tables are missing rows now.
func (e *Engine) copyAgain() {
	if e.run.Phase == PhaseFollowing {
		e.run.Phase = PhaseCopying
		e.set(func(s *Status) { s.Phase = PhaseCopying })
	}
}

// quietSession keeps the source's password, which is part of the statement,
// out of the log and out of pg_stat_statements.
const quietSession = `SET log_statement = 'none';
SET log_min_duration_statement = -1;
SET log_min_error_statement = 'panic';
SET pg_stat_statements.track_utility = off;
SET pgaudit.log = 'none';
`

// secret hides the connection string in an error.
func secret(err error, conn string) error {
	if err == nil {
		return nil
	}
	s := err.Error()
	if strings.Contains(s, "password=") {
		s = "PostgreSQL refused the connection string"
	}
	return errors.New(strings.ReplaceAll(s, conn, "..."))
}

// dropSubscription removes the subscription and its slot on the source. When
// the source does not answer the slot stays there, and the error names it.
func dropSubscription(ctx context.Context, d pgcopy.DB) error {
	const mine = ` FROM pg_catalog.pg_subscription s JOIN pg_catalog.pg_database d ON d.oid = s.subdbid WHERE d.datname = pg_catalog.current_database() AND s.subname = '` + Publication + `';`
	slot, err := d.Query(ctx, `SELECT coalesce(s.subslotname, '-')`+mine)
	if err != nil || slot == "" {
		return err
	}
	if _, err = d.Query(ctx, "DROP SUBSCRIPTION "+Publication+";"); err == nil {
		return nil
	}
	first := err
	if _, err := d.Query(ctx, "ALTER SUBSCRIPTION "+Publication+" DISABLE;\nALTER SUBSCRIPTION "+Publication+" SET (slot_name = NONE);\nDROP SUBSCRIPTION "+Publication+";"); err != nil {
		return err
	}
	return slotLeft{slot, first}
}

// slotLeft means that the subscription is gone but its slot is not.
type slotLeft struct {
	slot string
	err  error
}

// SlotLeft reports whether err only says that a slot is left on the source.
func SlotLeft(err error) bool {
	var l slotLeft
	return errors.As(err, &l)
}

func (s slotLeft) Error() string {
	return fmt.Sprintf("the replication slot %s could not be removed from the source and makes it keep WAL; run there: SELECT pg_drop_replication_slot(%s); (%s)", s.slot, pgcopy.Literal(s.slot), plainErr(s.err))
}

func (e *Engine) logicalState(ctx context.Context) (*logicalState, error) {
	var sub struct {
		Exists  bool         `json:"exists"`
		Enabled bool         `json:"enabled"`
		Ready   []pgcopy.Rel `json:"ready"`
		Errors  int64        `json:"errors"`
	}
	if err := e.Dst.QueryJSON(ctx, `SELECT pg_catalog.jsonb_build_object('exists', pg_catalog.count(s.oid) > 0, 'enabled', coalesce(pg_catalog.bool_and(s.subenabled), false),
 'errors', coalesce((SELECT pg_catalog.sum(x.apply_error_count + x.sync_error_count) FROM pg_catalog.pg_stat_subscription_stats x WHERE x.subid = pg_catalog.min(s.oid)), 0),
 'ready', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', n.nspname, 'name', c.relname)), '[]') FROM pg_catalog.pg_subscription_rel r JOIN pg_catalog.pg_class c ON c.oid = r.srrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE r.srsubstate = 'r'))
FROM pg_catalog.pg_subscription s JOIN pg_catalog.pg_database d ON d.oid = s.subdbid WHERE d.datname = pg_catalog.current_database() AND s.subname = '`+Publication+`';`, &sub); err != nil {
		return nil, err
	}
	st := &logicalState{exists: sub.Exists, enabled: sub.Enabled, ready: map[string]bool{}}
	for _, r := range sub.Ready {
		st.ready[r.SQL()] = true
	}
	if !st.exists || e.run.Slot == "" {
		return st, nil
	}
	out, err := e.Src.Query(ctx, `SELECT coalesce(wal_status, '') || ' ' || coalesce(pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), confirmed_flush_lsn), 0)::pg_catalog.int8 || ' ' || coalesce(confirmed_flush_lsn::text, '-')
 || ' ' || coalesce(pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), restart_lsn), 0)::pg_catalog.int8 || ' ' || coalesce(pg_catalog.current_setting('max_slot_wal_keep_size', true), '') FROM pg_catalog.pg_replication_slots WHERE slot_name = `+pgcopy.Literal(e.run.Slot)+`;`)
	if err != nil {
		return nil, err
	}
	f := strings.Split(out, " ")
	st.lost = len(f) < 5 || f[0] == "lost"
	if len(f) == 5 {
		st.kept, _ = strconv.ParseInt(f[3], 10, 64)
		st.limit = f[4]
		st.behind, _ = strconv.ParseInt(f[1], 10, 64)
		st.progress = syncProgress{sub.Errors, f[2], len(sub.Ready)}
	}
	return st, nil
}

// keepMuch is how much WAL the source may keep before the page says so.
const keepMuch = 5 << 30

// keeping warns about the source's disk.
func (s *logicalState) keeping() string {
	if s.kept < keepMuch {
		return ""
	}
	limit := "It has no limit there (max_slot_wal_keep_size), so it can fill the disk"
	if s.limit != "-1" && s.limit != "" {
		limit = "Beyond max_slot_wal_keep_size (" + s.limit + ") it is dropped, and the replicated tables start again"
	}
	return fmt.Sprintf("the source keeps %d GB of WAL for logical replication. %s", s.kept>>30, limit)
}

// checkLogical is the part of a pass for the replicated tables. It returns
// their state, or an error when they must start again.
func (e *Engine) checkLogical(ctx context.Context) (*logicalState, error) {
	tl, err := e.timeline(ctx)
	if err != nil {
		return nil, err
	}
	if tl != e.run.Timeline {
		e.Log.Warn("the target failed over; the replicated tables start again", "database", e.Dst.Name)
		if err := e.syncLogical(ctx, e.run.Logical, tl); err != nil {
			return nil, err
		}
	}
	st, err := e.logicalState(ctx)
	switch {
	case err != nil:
		return nil, err
	case !st.exists:
		return nil, fatal{errors.New("the subscription " + Publication + " is gone. Continue to sync its tables from the start, or continue without logical replication")}
	case st.lost:
		return nil, fatal{errors.New("the source no longer has the WAL that logical replication needs. Continue to sync its tables from the start, or continue without logical replication")}
	}
	if !st.enabled {
		// The slot kept everything since, so nothing is lost.
		if _, err := e.Dst.Query(ctx, "ALTER SUBSCRIPTION "+Publication+" SET ("+subscriptionOptions+");\nALTER SUBSCRIPTION "+Publication+" ENABLE;"); err != nil {
			return nil, err
		}
	}
	e.stuck = stillStuck(e.stuck, e.lastSync, st.progress)
	e.lastSync = st.progress
	if e.stuck >= stuckAfter {
		st.stuck = "logical replication keeps failing and the source keeps WAL for it; the error is in the PostgreSQL log of the primary. It goes on by itself when the cause is gone"
	}
	return st, nil
}

// stillStuck counts the looks in a row that saw new errors and no progress.
func stillStuck(n int, last, now syncProgress) int {
	switch {
	case last.LSN == "" || now.LSN != last.LSN || now.Ready != last.Ready:
		return 0
	case now.Errors > last.Errors:
		return n + 1
	}
	return n
}

// countBudget is what counting the replicated tables may add to the switch,
// countSpeed what a server reads of them in a second, in bytes.
const (
	countBudget = time.Minute
	countSpeed  = 300 << 20
)

// catchUp waits until every change of the source is applied here, and
// compares the number of rows. Nobody writes to the source any more.
func (e *Engine) catchUp(ctx context.Context) error {
	if len(e.run.Logical) == 0 {
		return nil
	}
	e.step("waiting for logical replication")
	lsn, err := e.Src.Query(ctx, `SELECT pg_catalog.pg_current_wal_lsn();`)
	if err != nil {
		return err
	}
	for {
		if _, err := e.checkLogical(ctx); err != nil {
			return err
		}
		out, err := e.Src.Query(ctx, `SELECT confirmed_flush_lsn >= `+pgcopy.Literal(lsn)+`::pg_catalog.pg_lsn FROM pg_catalog.pg_replication_slots WHERE slot_name = `+pgcopy.Literal(e.run.Slot)+`;`)
		if err != nil {
			return err
		}
		if out == "t" {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	e.step("counting the replicated rows")
	var jobs []job
	size := map[string]int64{}
	for _, u := range e.last.units {
		size[u.key] = u.Size
	}
	end := time.Now().Add(countBudget)
	var mu sync.Mutex
	var skipped []string
	for _, t := range e.run.Logical {
		jobs = append(jobs, job{name: "count " + t, size: size[t], run: func(ctx context.Context) error {
			count := func(d pgcopy.DB) (string, error) {
				left := time.Until(end).Milliseconds()
				if left <= 0 {
					return "", nil
				}
				n, err := d.Query(ctx, fmt.Sprintf("SET max_parallel_workers_per_gather = 4;\nSET statement_timeout = %d;\nSELECT pg_catalog.count(*) FROM %s;", left, t))
				if err != nil && ctx.Err() == nil && strings.Contains(err.Error(), "statement timeout") {
					return "", nil
				}
				return n, err
			}
			a, err := count(e.Src)
			if err != nil {
				return err
			}
			b := ""
			if a != "" {
				if b, err = count(e.Dst); err != nil {
					return err
				}
			}
			if b == "" {
				mu.Lock()
				defer mu.Unlock()
				skipped = append(skipped, t)
				return nil
			}
			if a != b {
				return fmt.Errorf("the source has %s rows, the target %s", a, b)
			}
			return nil
		}})
	}
	// The small ones first, so that as many as possible are counted.
	slices.SortStableFunc(jobs, func(a, b job) int { return cmp.Compare(a.size, b.size) })
	if err := e.runJobs(ctx, jobs, true); err != nil {
		return err
	}
	if len(skipped) > 0 {
		slices.Sort(skipped)
		e.note("logical replication", fmt.Errorf("all changes arrived, but counting these large tables would have made the write stop longer than a minute more, so their rows were not counted: %s", listSome(skipped, 10)))
	}
	return nil
}
