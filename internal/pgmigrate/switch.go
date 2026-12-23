package pgmigrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	e.run.NotesKept = len(e.run.Notes)
	err = e.lastCopy(ctx, o)
	if err != nil {
		e.run.Notes = e.run.Notes[:e.run.NotesKept]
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
	return e.finish(ctx, start, true)
}

// finish is the part of the switch after the last copy. Only its first
// attempt right after that copy may trust it. Any later one asks the source
// first: while the switch hung, the application may have been given the
// source back, and opening the target would then lose what it wrote. In that
// case the switch is undone, done is false and the copy follows again.
func (e *Engine) finish(ctx context.Context, start time.Time, fresh bool) (done bool, err error) {
	undone := ""
	err = e.patiently(ctx, func(ctx context.Context) error {
		if !fresh {
			var err error
			if undone, err = e.sourceMoved(ctx); err != nil {
				return err
			}
			if undone != "" {
				return e.undo(ctx)
			}
		}
		fresh = false
		return e.complete(ctx)
	})
	if err != nil {
		return false, err
	}
	now := time.Now().UTC()
	if undone != "" {
		e.set(func(s *Status) {
			s.Phase = PhaseFollowing
			s.Switch.Finished, s.Switch.Copied, s.Switch.Step, s.Switch.Error = &now, false, "", undone+", so the switch was undone and the copy goes on"
			s.Problems = e.problems()
		})
		return false, nil
	}
	e.set(func(s *Status) {
		s.Phase = PhaseSwitched
		s.Switch.Finished, s.Switch.OK, s.Switch.Step, s.Switch.Seconds, s.Switch.Notes = &now, true, "", now.Sub(start).Seconds(), e.problems()
	})
	return true, nil
}

// seal is a hash of all change counters of the source.
func (c *catalog) seal() string {
	var l []string
	for _, u := range c.units {
		for k, v := range u.fp {
			l = append(l, u.key+"\t"+k[0]+"\t"+k[1]+"\t"+v)
		}
	}
	slices.Sort(l)
	h := sha256.Sum256([]byte(c.epoch + "\n" + strings.Join(l, "\n")))
	return hex.EncodeToString(h[:])
}

const closedSQL = `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_db_role_setting s JOIN pg_catalog.pg_database d ON d.oid = s.setdatabase
WHERE d.datname = pg_catalog.current_database() AND s.setrole = 0 AND 'default_transaction_read_only=on' = ANY (s.setconfig));`

// sourceMoved says why the last copy may not be complete any more, "" when
// it is. An opened target is always complete.
func (e *Engine) sourceMoved(ctx context.Context) (string, error) {
	if r, err := e.loadRun(ctx); err != nil {
		return "", err
	} else if r != nil && r.Phase == PhaseSwitched {
		return "", nil // its commit went through, only the answer was lost
	}
	e.step("checking that the source took no writes since the last copy")
	why, err := e.compareSeal(ctx)
	if err != nil && ctx.Err() == nil && e.Opt.SourceGone {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("the last copy is complete, but the source cannot be asked whether it took writes since: %w", err)
	}
	return why, nil
}

func (e *Engine) compareSeal(ctx context.Context) (string, error) {
	closed, err := e.Src.Query(ctx, closedSQL)
	if err != nil {
		return "", err
	}
	if e.run.Closed && closed != "t" {
		return "the source was opened for writes again", nil
	}
	// A session can still hold back its counts, and may write right after.
	for i := 0; ; i++ {
		who, err := e.sessions(ctx)
		if err != nil {
			return "", err
		}
		if len(who) == 0 {
			break
		}
		if i == 10 { // longer than monitoring, which comes and goes
			return "the source is in use again (" + listSome(who, 5) + ")", nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if n, err := e.prepared(ctx); err != nil {
		return "", err
	} else if n > 0 {
		return "the source has " + plural(n, "prepared transaction"), nil
	}
	now, err := e.readSource(ctx)
	if err != nil {
		return "", err
	}
	if now.seal() != e.run.Seal {
		return "the source changed after the last copy", nil
	}
	return "", nil
}

// undo takes back what complete did, so that tables can be copied again. The
// target is still read-only for everybody else. Triggers may stay, because
// the copy's sessions do not fire them.
func (e *Engine) undo(ctx context.Context) error {
	e.step("undoing the switch")
	for i := range e.run.Foreign {
		f := &e.run.Foreign[i]
		for _, t := range append([]string{f.Table}, f.Leaves...) {
			if _, err := e.Dst.Query(ctx, "ALTER TABLE "+t+" DROP CONSTRAINT IF EXISTS "+pgcopy.Ident(f.Name)+";"); err != nil {
				return err
			}
		}
		f.Leaves = nil
	}
	if ts, err := e.Dst.TimescaleSchema(ctx); err != nil {
		return err
	} else if ts != "" {
		if _, err := e.Dst.Query(ctx, `SELECT `+pgcopy.Ident(ts)+`.delete_job(job_id) FROM timescaledb_information.jobs WHERE proc_name LIKE 'policy\_%' AND hypertable_name IS NOT NULL;`); err != nil {
			return err
		}
	}
	e.run.Notes = e.run.Notes[:min(e.run.NotesKept, len(e.run.Notes))]
	e.run.Phase, e.run.Seal, e.run.Later = PhaseFollowing, "", nil
	e.undone = true
	return e.saveRun(ctx)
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
	// The replicated tables have no records to compare with, so the counters
	// of all tables must stay as they are now.
	before := e.last.seal()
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
		} else if n > 0 || e.last.seal() != before {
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
	closed, err := e.Src.Query(ctx, closedSQL)
	if err != nil {
		return err
	}
	e.run.Seal, e.run.Closed = before, closed == "t"
	// The last look at the source: from here on the switch goes through
	// without it.
	if err := e.readPolicies(ctx); err != nil {
		return err
	}
	if err := e.checkDefinitions(ctx); err != nil {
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

// sessions lists who else uses the source database. Without pg_read_all_stats
// the type of a session is hidden, but an autovacuum worker has no user and a
// walsender is in pg_stat_replication for everybody. The scheduler of pg_cron
// does not write; each of its jobs has a session of its own.
func (e *Engine) sessions(ctx context.Context) ([]string, error) {
	var l []session
	if err := e.Src.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('pid', pid, 'user', coalesce(usename, ''), 'app', coalesce(application_name, ''), 'type', coalesce(backend_type, '')) ORDER BY pid), '[]')
FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() AND pid <> pg_catalog.pg_backend_pid() AND coalesce(application_name, '') NOT IN ('pgforge-migration', 'pg_cron scheduler')
 AND coalesce(backend_type, '') NOT IN ('walsender', 'autovacuum worker', 'parallel worker', 'pg_cron launcher') AND usesysid IS NOT NULL AND pid NOT IN (SELECT pid FROM pg_catalog.pg_stat_replication);`, &l); err != nil {
		return nil, err
	}
	var who []string
	for _, s := range l {
		name := s.App
		if name == "" {
			name = s.Type
		}
		who = append(who, strings.TrimSpace(fmt.Sprintf("%d %s %s", s.PID, s.User, name)))
	}
	return who, nil
}

// prepared counts the prepared transactions of the source database.
func (e *Engine) prepared(ctx context.Context) (n int, err error) {
	err = e.Src.QueryJSON(ctx, `SELECT pg_catalog.count(*) FROM pg_catalog.pg_prepared_xacts WHERE database = pg_catalog.current_database();`, &n)
	return n, err
}

// quiet makes sure that no other session uses the source database. Counters
// alone are not enough: an idle session can still hold back the counts of its
// last transaction.
func (e *Engine) quiet(ctx context.Context, patience time.Duration) error {
	deadline := time.Now().Add(patience)
	for {
		who, err := e.sessions(ctx)
		if err != nil {
			return err
		}
		if n, err := e.prepared(ctx); err != nil {
			return err
		} else if n > 0 {
			return fmt.Errorf("the source has %s; commit or roll them back first", plural(n, "prepared transaction"))
		}
		if len(who) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s still connected to the source: %s. Stop the application and end them first", map[bool]string{true: "a session is", false: plural(len(who), "session") + " are"}[len(who) == 1], listSome(who, 5))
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
	if err := e.applySettings(ctx); err != nil {
		return err
	}
	// Opening the database and the record of it are one transaction, so that
	// nobody can write to a target the migration still takes for closed.
	now, r := time.Now().UTC(), *e.run
	r.Phase, r.SwitchedAt = PhaseSwitched, &now
	save, err := r.saveSQL()
	if err != nil {
		return err
	}
	if _, err := e.Dst.Query(ctx, "SET synchronous_commit = on;\nBEGIN;\nALTER DATABASE "+pgcopy.Ident(e.Dst.Name)+" RESET default_transaction_read_only;\n"+save+"\nCOMMIT;"); err != nil {
		return err
	}
	e.run.Phase, e.run.SwitchedAt = PhaseSwitched, &now
	// Sessions from before stay read-only, and a pooler keeps them for up to
	// an hour. It opens new ones by itself.
	_, err = e.Dst.Query(ctx, `SELECT pg_catalog.count(pg_catalog.pg_terminate_backend(pid)) FROM pg_catalog.pg_stat_activity
WHERE datname = pg_catalog.current_database() AND pid <> pg_catalog.pg_backend_pid() AND backend_type = 'client backend' AND application_name <> 'pgforge-migration';`)
	return err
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

const pausedNote = "%s is paused on the source, so it is paused here too"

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
				continue
			}
			if p.Paused {
				e.note("policy of "+a.Rel.String(), fmt.Errorf(pausedNote, p.Proc))
			}
			if err := e.try(ctx, "policy of "+a.Rel.String(), q); err != nil {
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
		for _, p := range t.Policies {
			if p.Paused {
				e.note("policy of "+t.Rel.String(), fmt.Errorf(pausedNote, p.Proc))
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
		return pgcopy.Paused(ts, fn+"add_continuous_aggregate_policy("+rel+", start_offset => "+val("start_offset")+", end_offset => "+end+
			", schedule_interval => "+pgcopy.Literal(p.Schedule)+"::pg_catalog.interval, if_not_exists => true)", p.Paused), ""
	case "policy_retention":
		if v := val("drop_after"); v != "" {
			return pgcopy.Paused(ts, fn+"add_retention_policy("+rel+", drop_after => "+v+", if_not_exists => true)", p.Paused), ""
		}
	case "policy_compression":
		if v := val("compress_after"); v != "" {
			return pgcopy.Paused(ts, fn+"add_compression_policy("+rel+", compress_after => "+v+", if_not_exists => true)", p.Paused), ""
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
