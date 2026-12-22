package pgmigrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

func (e *Engine) step(s string) { e.set(func(st *Status) { st.Switch.Step = s }) }

// switchOver copies the last changes while nobody writes to the source and
// makes the target complete. An attempt that fails before that point changes
// nothing: the migration goes on following and the source can be reopened.
func (e *Engine) switchOver(ctx context.Context, o SwitchOptions) (done bool, err error) {
	start := e.Status().Switch.Started
	e.set(func(s *Status) { s.Phase = PhaseSwitching })
	err = e.lastCopy(ctx, o)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			err = fmt.Errorf("the last copy was not complete after %s", o.MaxPause)
		}
		now := time.Now().UTC()
		e.set(func(s *Status) {
			s.Phase = PhaseFollowing
			s.Switch.Finished, s.Switch.Error, s.Switch.Step, s.Switch.Seconds = &now, err.Error(), "", now.Sub(start).Seconds()
		})
		var stop fatal
		if ctx.Err() != nil || errors.As(err, &stop) {
			return false, err
		}
		return false, nil
	}
	e.set(func(s *Status) { s.Switch.Copied = true })
	e.run.Phase = PhaseSwitching
	if err := e.patiently(ctx, e.saveRun); err != nil {
		return false, err
	}
	if err := e.patiently(ctx, e.complete); err != nil {
		return false, err
	}
	now := time.Now().UTC()
	e.set(func(s *Status) {
		s.Phase = PhaseSwitched
		s.Switch.Finished, s.Switch.OK, s.Switch.Step, s.Switch.Seconds, s.Switch.Notes = &now, true, "", now.Sub(start).Seconds(), e.problems()
	})
	return true, nil
}

func (e *Engine) lastCopy(ctx context.Context, o SwitchOptions) error {
	if len(e.run.Failed) > 0 && !e.Opt.AcceptProblems {
		return fmt.Errorf("%s of the source could not be created on the target; solve that first", plural(len(e.run.Failed), "object"))
	}
	ctx, cancel := context.WithTimeout(ctx, o.MaxPause)
	defer cancel()
	e.step("checking that nobody uses the source")
	if err := e.quiet(ctx, 20*time.Second); err != nil {
		return err
	}
	// The counters of a session that just ended take a moment to show.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
	}
	e.step("copying the last changes")
	for i := 0; ; i++ {
		n, err := e.passN(ctx, true, i == 0)
		if err != nil {
			return err
		}
		if n == 0 {
			break
		}
		if i == 5 {
			return errors.New("the source keeps changing: something still writes to it")
		}
	}
	if err := e.catchUp(ctx); err != nil {
		return err
	}
	e.step("setting the sequences")
	if err := e.sequences(ctx); err != nil {
		return err
	}
	e.step("last check of the source")
	for i := 0; ; i++ {
		if n, err := e.passN(ctx, true, false); err != nil {
			return err
		} else if n > 0 {
			return errors.New("the source changed during the switch: something still writes to it")
		}
		// Monitoring may just look at the source. When such a session has
		// gone, its counters are checked like everybody's.
		err := e.quiet(ctx, 0)
		if err == nil {
			break
		}
		if i == 2 || e.quiet(ctx, 5*time.Second) != nil {
			return err
		}
	}
	// The last look at the source: from here on the switch goes through
	// without it.
	if err := e.readPolicies(ctx); err != nil {
		return err
	}
	return e.checkAccess(ctx)
}

type session struct {
	PID  int    `json:"pid"`
	User string `json:"user"`
	App  string `json:"app"`
	Type string `json:"type"`
}

// quiet makes sure that no other session uses the source database. Counters
// alone are not enough: an idle session can still hold back the counts of its
// last transaction. Without pg_read_all_stats the type of a session is hidden,
// but an autovacuum worker has no user and a walsender is in
// pg_stat_replication for everybody.
func (e *Engine) quiet(ctx context.Context, patience time.Duration) error {
	deadline := time.Now().Add(patience)
	for {
		var l []session
		var prepared int
		if err := e.Src.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('pid', pid, 'user', coalesce(usename, ''), 'app', coalesce(application_name, ''), 'type', coalesce(backend_type, '')) ORDER BY pid), '[]')
FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() AND pid <> pg_catalog.pg_backend_pid() AND coalesce(application_name, '') <> 'pgforge-migration'
 AND coalesce(backend_type, '') NOT IN ('walsender', 'autovacuum worker', 'parallel worker') AND usesysid IS NOT NULL AND pid NOT IN (SELECT pid FROM pg_catalog.pg_stat_replication);`, &l); err != nil {
			return err
		}
		if err := e.Src.QueryJSON(ctx, `SELECT pg_catalog.count(*) FROM pg_catalog.pg_prepared_xacts WHERE database = pg_catalog.current_database();`, &prepared); err != nil {
			return err
		}
		if prepared > 0 {
			return fmt.Errorf("the source has %s; commit or roll them back first", plural(prepared, "prepared transaction"))
		}
		if len(l) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			var who []string
			for _, s := range l {
				name := s.App
				if name == "" {
					name = s.Type
				}
				who = append(who, strings.TrimSpace(fmt.Sprintf("%d %s %s", s.PID, s.User, name)))
			}
			return fmt.Errorf("%s still connected to the source: %s. Stop the application and end them first", map[bool]string{true: "a session is", false: plural(len(l), "session") + " are"}[len(l) == 1], listSome(who, 5))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func (e *Engine) sequences(ctx context.Context) error {
	var names []string
	if err := e.Src.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.format('%I.%I', n.nspname, c.relname) ORDER BY 1), '[]') FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'S' AND `+notUser+` AND `+notExtension+`;`, &names); err != nil {
		return err
	}
	var q strings.Builder
	for chunk := range slices.Chunk(names, 200) {
		var parts []string
		for _, n := range chunk {
			parts = append(parts, `SELECT `+pgcopy.Literal(n)+` AS n, last_value AS v, is_called AS c FROM `+n)
		}
		var l []struct {
			N string `json:"n"`
			V int64  `json:"v"`
			C bool   `json:"c"`
		}
		if err := e.Src.QueryJSON(ctx, `SELECT pg_catalog.jsonb_agg(s) FROM (`+strings.Join(parts, " UNION ALL ")+`) s;`, &l); err != nil {
			return fmt.Errorf("read the sequences: %w", err)
		}
		for _, s := range l {
			fmt.Fprintf(&q, "SELECT pg_catalog.setval(%s, %d, %t);\n", pgcopy.Literal(s.N), s.V, s.C)
		}
	}
	if q.Len() == 0 {
		return nil
	}
	_, err := e.Dst.Query(ctx, q.String())
	return err
}

// complete adds what would have been in the way of the copy: foreign keys,
// triggers, policies. The rows are all there, so a part that fails becomes a
// note for the user and does not stop the switch. It can run again after a
// crash. It does not use the source, which may be gone by now, and leaves
// what takes long for afterSwitch, because the application is waiting.
func (e *Engine) complete(ctx context.Context) error {
	if err := dropSubscription(ctx, e.Dst); err != nil {
		if !SlotLeft(err) {
			return err
		}
		e.note("logical replication", err)
	}
	e.step("foreign keys and triggers")
	for i := range e.run.Foreign {
		if err := e.addForeignKey(ctx, &e.run.Foreign[i]); err != nil {
			return err
		}
	}
	failed, err := e.restore(ctx, e.run.Final)
	if err != nil {
		return err
	}
	maps.Copy(e.run.Failed, failed)
	e.step("materialized views")
	if err := e.quickRefresh(ctx); err != nil {
		return err
	}
	e.step("continuous aggregates and policies")
	if err := e.policies(ctx); err != nil {
		return err
	}
	now := time.Now().UTC()
	e.run.Phase, e.run.SwitchedAt = PhaseSwitched, &now
	if _, err := e.Admin.Query(ctx, `ALTER DATABASE `+pgcopy.Ident(e.Dst.Name)+` RESET default_transaction_read_only;`); err != nil {
		return err
	}
	return e.saveRun(ctx)
}

// note keeps an error for the user.
func (e *Engine) note(what string, err error) {
	if n := what + ": " + plainErr(err); !slices.Contains(e.run.Notes, n) {
		e.run.Notes = append(e.run.Notes, n)
	}
}

// try runs a statement on the target. When it is refused the error becomes a
// note; only an error that may pass by itself is returned.
func (e *Engine) try(ctx context.Context, what, sql string) error {
	_, err := e.Dst.Query(ctx, sql+";")
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil || unreachable(err):
		return err
	}
	e.note(what, err)
	return nil
}

// addForeignKey adds a key without checking the rows, which came from a
// table that fulfils it. On a large table the check takes long.
func (e *Engine) addForeignKey(ctx context.Context, f *foreignKey) error {
	what := "foreign key " + f.Name + " of " + f.Table
	add := func(table string) error {
		_, err := e.Dst.Query(ctx, "ALTER TABLE "+table+" ADD CONSTRAINT "+pgcopy.Ident(f.Name)+" "+strings.TrimSuffix(f.Def, " NOT VALID")+" NOT VALID;")
		if err != nil && strings.Contains(err.Error(), "already exists") {
			return nil
		}
		return err
	}
	err := add(f.Table)
	if err != nil && strings.Contains(err.Error(), "cannot add NOT VALID foreign key on partitioned table") {
		// Before PostgreSQL 18. Every partition can have it, and the table
		// itself takes over those keys after the switch.
		if err := e.Dst.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(`+relName+`), '[]') FROM pg_catalog.pg_partition_tree(`+pgcopy.Literal(f.Table)+`::pg_catalog.regclass) p
JOIN pg_catalog.pg_class c ON c.oid = p.relid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE p.isleaf AND c.relkind = 'r';`, &f.Leaves); err != nil {
			return err
		}
		err = nil
		for _, l := range f.Leaves {
			err = errors.Join(err, add(l))
		}
	}
	if err != nil {
		if ctx.Err() != nil || unreachable(err) {
			return err
		}
		e.note(what, err)
	}
	return nil
}

// tablePolicies are the policies of one hypertable.
type tablePolicies struct {
	pgcopy.Rel
	Policies []pgcopy.Policy `json:"policies"`
}

// readPolicies notes the source's policies and jobs as they are now.
func (e *Engine) readPolicies(ctx context.Context) error {
	e.run.Policies, e.run.Jobs = nil, nil
	ts, err := e.Src.TimescaleSchema(ctx)
	if err != nil || ts == "" {
		return err
	}
	tables, err := e.Src.List(ctx, nil, []pgcopy.Selector{{Schema: "*", Name: "*"}}, pgcopy.ListOptions{})
	if err != nil {
		return err
	}
	for _, t := range tables {
		if t.Hyper != nil && len(t.Hyper.Policies) > 0 {
			e.run.Policies = append(e.run.Policies, tablePolicies{t.Rel, t.Hyper.Policies})
		}
	}
	if len(e.run.Caggs) > 0 {
		now, err := readCaggs(ctx, e.Src)
		if err != nil {
			return err
		}
		for i := range e.run.Caggs {
			if j := slices.IndexFunc(now, func(a cagg) bool { return a.Rel == e.run.Caggs[i].Rel }); j >= 0 {
				e.run.Caggs[i].Policies = now[j].Policies
			}
		}
	}
	return e.Src.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.format('%I.%I', proc_schema, proc_name)), '[]') FROM timescaledb_information.jobs WHERE proc_schema !~ '^_timescaledb_';`, &e.run.Jobs)
}

func (e *Engine) policies(ctx context.Context) error {
	ts, err := e.Dst.TimescaleSchema(ctx)
	if err != nil || ts == "" {
		return err
	}
	for _, a := range e.run.Caggs {
		if err := e.watermark(ctx, a); err != nil {
			if unreachable(err) {
				return err
			}
			e.note("continuous aggregate "+a.Rel.String(), err)
		}
		for _, p := range a.Policies {
			q, why := a.policySQL(ts, p)
			if why != "" {
				e.note("continuous aggregate "+a.Rel.String(), errors.New(why))
			} else if err := e.try(ctx, "policy of "+a.Rel.String(), q); err != nil {
				return err
			}
		}
	}
	for _, t := range e.run.Policies {
		sql, skipped := (&pgcopy.Hypertable{Policies: t.Policies}).PolicySQL(ts, t.Rel)
		for _, q := range sql {
			if err := e.try(ctx, "policy of "+t.Rel.String(), q); err != nil {
				return err
			}
		}
		for _, s := range skipped {
			e.note("policy of "+t.Rel.String(), fmt.Errorf("%s is not copied, add it by hand", s))
		}
	}
	for _, j := range e.run.Jobs {
		e.note("job "+j, errors.New("jobs of your own are not copied, add it with add_job"))
	}
	return nil
}

// policySQL adds a policy of a continuous aggregate again, or says why not.
func (a cagg) policySQL(ts string, p pgcopy.Policy) (sql, why string) {
	var cfg map[string]any
	dec := json.NewDecoder(strings.NewReader(string(p.Config)))
	dec.UseNumber()
	_ = dec.Decode(&cfg)
	val := func(key string) string {
		switch v := cfg[key].(type) {
		case string:
			return pgcopy.Literal(v) + "::pg_catalog.interval"
		case json.Number:
			return v.String() + "::" + rangeTypes[a.Type]
		}
		return ""
	}
	fn, rel := pgcopy.Ident(ts)+".", pgcopy.Literal(a.SQL())
	switch p.Proc {
	case "policy_refresh_continuous_aggregate":
		end := val("end_offset")
		if end == "" {
			end = "NULL"
		}
		if val("start_offset") == "" {
			return "", "its refresh policy has no start offset, so its first run would rebuild the whole history and lose the part whose raw rows are gone. Add it by hand with a start offset"
		}
		return "SELECT " + fn + "add_continuous_aggregate_policy(" + rel + ", start_offset => " + val("start_offset") + ", end_offset => " + end +
			", schedule_interval => " + pgcopy.Literal(p.Schedule) + "::pg_catalog.interval, if_not_exists => true)", ""
	case "policy_retention":
		if v := val("drop_after"); v != "" {
			return "SELECT " + fn + "add_retention_policy(" + rel + ", drop_after => " + v + ", if_not_exists => true)", ""
		}
	case "policy_compression":
		if v := val("compress_after"); v != "" {
			return "SELECT " + fn + "add_compression_policy(" + rel + ", compress_after => " + v + ", if_not_exists => true)", ""
		}
	}
	return "", p.Proc + " is not copied, add it by hand"
}

// foreignKeyNote explains the one failure that needs no action: TimescaleDB
// has no VALIDATE CONSTRAINT for hypertables with columnstore.
func foreignKeyNote(err error) error {
	if strings.Contains(err.Error(), "columnstore enabled") || strings.Contains(err.Error(), "compression enabled") {
		return errors.New("stays marked NOT VALID, because TimescaleDB cannot check existing rows of a hypertable with columnstore. New rows are checked, and the copied rows equal those of the source, where the key is valid. Nothing to do")
	}
	return err
}

// afterSwitch does what takes long while the application already works: it
// checks the foreign keys and refreshes the large materialized views.
func (e *Engine) afterSwitch(ctx context.Context) error {
	if e.run.Settled {
		e.set(func(s *Status) { s.Settled = true })
		return nil
	}
	for _, f := range e.run.Foreign {
		if f.NotValid {
			continue
		}
		what, name := "foreign key "+f.Name+" of "+f.Table, pgcopy.Ident(f.Name)
		for _, l := range f.Leaves {
			if err := e.try(ctx, what, "ALTER TABLE "+l+" VALIDATE CONSTRAINT "+name); err != nil {
				return err
			}
		}
		q := "ALTER TABLE " + f.Table + " VALIDATE CONSTRAINT " + name
		if len(f.Leaves) > 0 {
			q = "ALTER TABLE " + f.Table + " ADD CONSTRAINT " + name + " " + f.Def
			if n, err := e.Dst.Query(ctx, `SELECT pg_catalog.count(*) FROM pg_catalog.pg_constraint WHERE conrelid = `+pgcopy.Literal(f.Table)+`::pg_catalog.regclass AND conname = `+pgcopy.Literal(f.Name)+`;`); err != nil {
				return err
			} else if n != "0" {
				continue
			}
		}
		if _, err := e.Dst.Query(ctx, q+";"); err != nil {
			if ctx.Err() != nil || unreachable(err) {
				return err
			}
			e.note(what, foreignKeyNote(err))
		}
	}
	for _, v := range e.run.Later {
		// Readers go on with the old rows where the view allows it.
		if _, err := e.Dst.Query(ctx, "REFRESH MATERIALIZED VIEW CONCURRENTLY "+v+";"); err != nil {
			if ctx.Err() != nil || unreachable(err) {
				return err
			}
			if err := e.try(ctx, "materialized view "+v, "REFRESH MATERIALIZED VIEW "+v); err != nil {
				return err
			}
		}
	}
	e.run.Settled = true
	e.set(func(s *Status) { s.Problems, s.Settled = e.problems(), true })
	return e.saveRun(ctx)
}

// watermark tells a real-time aggregate up to where its stored rows reach.
// Without it the view would answer from the raw rows only, and history whose
// raw rows were dropped would be missing. Refreshing the aggregate would set
// it too, but reads the raw rows and deletes buckets that have none any more.
func (e *Engine) watermark(ctx context.Context, a cagg) error {
	out, err := e.Dst.Query(ctx, `UPDATE _timescaledb_catalog.continuous_aggs_watermark w SET watermark = _timescaledb_functions.cagg_watermark_materialized(w.mat_hypertable_id)
FROM _timescaledb_catalog.hypertable h WHERE h.id = w.mat_hypertable_id AND h.schema_name = `+pgcopy.Literal(a.Target.Schema)+` AND h.table_name = `+pgcopy.Literal(a.Target.Name)+` RETURNING 1;`)
	if err == nil && out == "" {
		err = errors.New("its watermark is unknown; refresh it once")
	}
	return err
}

// plainErr is the server's own message, without psql's.
func plainErr(err error) string {
	s := err.Error()
	if _, m, ok := strings.Cut(s, "ERROR:"); ok {
		s = strings.TrimSpace(m)
	}
	s, _, _ = strings.Cut(s, "\nCONTEXT:")
	return strings.Join(strings.Fields(s), " ")
}
