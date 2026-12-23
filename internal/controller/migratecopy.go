package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/migrate"
	"github.com/nos486/pgforge/internal/pgmigrate"
)

// The full copy of a migration. The agent of the primary runs it for hours or
// days, so it is not a job: a job would keep every other operation of the
// cluster waiting. The controller remembers that the copy should run and
// starts it again after a restart of the agent or a failover.

type migrationCopyNode interface {
	MigrationCopyStart(ctx context.Context, r agent.MigrationCopyRequest) error
	MigrationCopyStatus(ctx context.Context, database string) (*pgmigrate.Status, error)
	MigrationCopyAction(ctx context.Context, a agent.MigrationAction) error
}

// migrationRun is the wanted state of a source's copy.
type migrationRun struct {
	Database string    `json:"database"`
	Workers  int       `json:"workers"`
	Want     string    `json:"want"` // run, stop or done
	By       string    `json:"by"`
	Since    time.Time `json:"since"`
	// Accepted problems stay accepted when the copy is started again.
	AcceptProblems bool `json:"accept_problems,omitempty"`
	Logical        bool `json:"logical,omitempty"`
	// Error is why the copy stopped by itself.
	Error string `json:"error,omitempty"`
}

func migrationRunKey(cluster, source string) string {
	return "migration-run/" + cluster + "/" + source
}

// migrationRunOf returns nil when no copy was started.
func (s *Server) migrationRunOf(ctx context.Context, cluster, source string) (*migrationRun, error) {
	v, err := s.Store.Setting(ctx, migrationRunKey(cluster, source))
	if err != nil || v == "" {
		return nil, err
	}
	run := &migrationRun{}
	return run, json.Unmarshal([]byte(v), run)
}

func (s *Server) putMigrationRun(ctx context.Context, cluster, source, who string, run *migrationRun) error {
	v := ""
	if run != nil {
		b, err := json.Marshal(run)
		if err != nil {
			return err
		}
		v = string(b)
	}
	return s.Store.PutSetting(ctx, migrationRunKey(cluster, source), v, who)
}

// migrationSource finds the cluster's source named in the path.
func (s *Server) migrationSource(w http.ResponseWriter, r *http.Request, cluster string) (agent.MigrationSource, bool) {
	all, err := s.migrationSources(r.Context(), cluster)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return agent.MigrationSource{}, false
	}
	src, ok := all[r.PathValue("source")]
	if !ok {
		writeErr(w, http.StatusNotFound, errors.New("no such migration source"))
	}
	return src, ok
}

func decodeStrict(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, err)
		return false
	}
	return true
}

// getMigrationCopy shows the copy, live from the primary.
func (s *Server) getMigrationCopy(w http.ResponseWriter, r *http.Request) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	src, ok := s.migrationSource(w, r, c.Name)
	if !ok {
		return
	}
	run, err := s.migrationRunOf(r.Context(), c.Name, r.PathValue("source"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	rep, err := s.migrationReport(r.Context(), c.Name, r.PathValue("source"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	ts := ""
	if rep.Source != nil {
		ts = rep.Source.Timescale
	}
	out := map[string]any{"run": run, "stop_sql": pgmigrate.StopSQL(src.Database, ts), "resume_sql": pgmigrate.ResumeSQL(src.Database, ts)}
	if run != nil {
		primary, node, _, err := s.primaryNode(r.Context(), c)
		if err == nil {
			out["primary"] = primary
			n, ok := node.(migrationCopyNode)
			if !ok {
				err = fmt.Errorf("the agent of the primary %s cannot copy a migration", primary)
			} else {
				out["status"], err = n.MigrationCopyStatus(r.Context(), run.Database)
			}
		}
		if err != nil {
			out["error"] = err.Error()
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// startMigrationCopy starts the copy or continues it.
func (s *Server) startMigrationCopy(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	var req struct {
		Database       string `json:"database"`
		Workers        int    `json:"workers"`
		AcceptProblems bool   `json:"accept_problems"`
		AcceptSchema   bool   `json:"accept_schema"`
		SourceGone     bool   `json:"source_gone"`
		// Logical is kept when it is left out.
		Logical *bool `json:"logical"`
	}
	if !decodeStrict(w, r, &req) {
		return
	}
	src, ok := s.migrationSource(w, r, c.Name)
	if !ok {
		return
	}
	name := r.PathValue("source")
	migrationMu.Lock()
	defer migrationMu.Unlock()
	run, err := s.migrationRunOf(r.Context(), c.Name, name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if run != nil {
		// The copy goes on in the database it began with.
		if req.Database != "" && req.Database != run.Database {
			writeErr(w, http.StatusConflict, fmt.Errorf("this source is being copied into database %s; forget that copy first", run.Database))
			return
		}
		req.Database = run.Database
		if req.Workers == 0 {
			req.Workers = run.Workers
		}
		if req.Logical == nil {
			req.Logical = &run.Logical
		}
	} else {
		rep, err := s.migrationReport(r.Context(), c.Name, name)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if rep.CheckedAt == nil {
			writeErr(w, http.StatusConflict, errors.New("run the check first"))
			return
		}
		for _, f := range rep.Findings {
			if f.Severity == migrate.Blocker {
				writeErr(w, http.StatusConflict, fmt.Errorf("the check found a blocker: %s", f.Message))
				return
			}
		}
	}
	logical := req.Logical != nil && *req.Logical
	start := agent.MigrationCopyRequest{Source: src, Database: req.Database,
		Options: pgmigrate.Options{Workers: req.Workers, AcceptProblems: req.AcceptProblems, AcceptSchema: req.AcceptSchema, SourceGone: req.SourceGone, Logical: logical}}
	if err := start.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// Two sources must not share a target database.
	all, err := s.migrationSources(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for other := range all {
		o, err := s.migrationRunOf(r.Context(), c.Name, other)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if other != name && o != nil && o.Database == start.Database {
			writeErr(w, http.StatusConflict, fmt.Errorf("source %s is being copied into database %s", other, start.Database))
			return
		}
	}
	primary, node, _, err := s.primaryNode(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	n, ok := node.(migrationCopyNode)
	if !ok {
		writeErr(w, http.StatusConflict, fmt.Errorf("the agent of the primary %s cannot copy a migration", primary))
		return
	}
	if err := n.MigrationCopyStart(r.Context(), start); err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	run = &migrationRun{Database: start.Database, Workers: start.Options.Workers, Want: "run", By: actor(r), Since: time.Now().UTC(), AcceptProblems: req.AcceptProblems, Logical: logical}
	if err := s.putMigrationRun(r.Context(), c.Name, name, actor(r), run); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "migration.copy", c.Name, fmt.Sprintf("%s (%s:%d/%s) into %s: %s", name, src.Host, src.Port, src.Database, run.Database, reason))
	writeJSON(w, http.StatusAccepted, map[string]any{"started": name, "database": run.Database, "primary": primary})
}

// migrationCopyAction stops, switches or forgets the copy.
func (s *Server) migrationCopyAction(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	var a agent.MigrationAction
	if !decodeStrict(w, r, &a) {
		return
	}
	if a.Database != "" {
		writeErr(w, http.StatusBadRequest, errors.New("the database is the one the copy was started with"))
		return
	}
	name := r.PathValue("source")
	if _, ok := s.migrationSource(w, r, c.Name); !ok {
		return
	}
	migrationMu.Lock()
	defer migrationMu.Unlock()
	run, err := s.migrationRunOf(r.Context(), c.Name, name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if run == nil {
		writeErr(w, http.StatusConflict, errors.New("no copy of this source was started"))
		return
	}
	a.Database = run.Database
	if err := a.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// A stop counts even when the primary cannot be reached: nothing starts
	// the copy again.
	if a.Action == "stop" && run.Want == "run" {
		run.Want = "stop"
		if err := s.putMigrationRun(r.Context(), c.Name, name, actor(r), run); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	primary, node, _, err := s.primaryNode(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	n, ok := node.(migrationCopyNode)
	if !ok {
		writeErr(w, http.StatusConflict, fmt.Errorf("the agent of the primary %s cannot copy a migration", primary))
		return
	}
	if a.Action == "forget" {
		// The database may be dropped already; then there is nothing to remove.
		st, err := n.MigrationCopyStatus(r.Context(), a.Database)
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		if st != nil && st.Running {
			writeErr(w, http.StatusConflict, errors.New("stop the copy first"))
			return
		}
		if st == nil {
			a.Action = ""
		}
	}
	if a.Action != "" {
		if err := n.MigrationCopyAction(r.Context(), a); err != nil && !(a.Action == "forget" && strings.Contains(err.Error(), "does not exist")) {
			writeErr(w, http.StatusConflict, err)
			return
		}
	}
	if a.Action == "forget" || a.Action == "" {
		if err := s.putMigrationRun(r.Context(), c.Name, name, actor(r), nil); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		a.Action = "forget"
	}
	_ = s.Store.Audit(r.Context(), actor(r), "migration."+a.Action, c.Name, fmt.Sprintf("%s, database %s: %s", name, run.Database, reason))
	writeJSON(w, http.StatusAccepted, map[string]any{"action": a.Action, "database": run.Database, "primary": primary})
}

// MigrationLoop keeps the wanted copies running until ctx ends.
func (s *Server) MigrationLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.resumeMigrations(ctx)
		}
	}
}

func (s *Server) resumeMigrations(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("migrations", "err", err)
		return
	}
	for _, row := range rows {
		src, err := s.migrationSources(ctx, row.Name)
		if err != nil {
			s.Log.Warn("migrations", "cluster", row.Name, "err", err)
			continue
		}
		for name, m := range src {
			err := s.resumeMigration(ctx, row.Name, name, m)
			if err != nil {
				s.migrationTrouble.Store(row.Name+"/"+name, err.Error())
				s.Log.Warn("migration not continued", "cluster", row.Name, "source", name, "err", err)
			}
		}
	}
}

// resumeMigration starts a copy again when the primary's agent does not run
// it. A copy that stopped with an error waits for the user.
func (s *Server) resumeMigration(ctx context.Context, cluster, name string, src agent.MigrationSource) error {
	migrationMu.Lock()
	defer migrationMu.Unlock()
	trouble := ""
	defer func() { s.migrationTrouble.Store(cluster+"/"+name, trouble) }()
	run, err := s.migrationRunOf(ctx, cluster, name)
	if err != nil || run == nil || run.Want != "run" {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	row, err := s.Store.GetCluster(ctx, cluster)
	if err != nil {
		return err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return err
	}
	_, node, _, err := s.primaryNode(ctx, c)
	if err != nil {
		return err
	}
	n, ok := node.(migrationCopyNode)
	if !ok {
		return errors.New("the agent of the primary cannot copy a migration")
	}
	st, err := n.MigrationCopyStatus(ctx, run.Database)
	switch {
	case err != nil:
		return err
	case st != nil && st.Running:
		trouble = cmp.Or(st.Waiting, st.Error)
		return nil
	case st != nil && st.Phase == pgmigrate.PhaseSwitched && (st.Settled || st.Error != ""):
		run.Want, run.Error = "done", ""
		return s.putMigrationRun(ctx, cluster, name, "migration", run)
	case st != nil && st.Error != "":
		run.Want, run.Error = "stop", st.Error
		_ = s.Store.Audit(ctx, "migration", "migration.stopped", cluster, name+": "+st.Error)
		return s.putMigrationRun(ctx, cluster, name, "migration", run)
	}
	s.Log.Info("continuing a migration", "cluster", cluster, "source", name)
	return n.MigrationCopyStart(ctx, agent.MigrationCopyRequest{Source: src, Database: run.Database,
		Options: pgmigrate.Options{Workers: run.Workers, AcceptProblems: run.AcceptProblems, Logical: run.Logical}})
}

// migrationMetrics is for the alert on a copy that stands still.
func (s *Server) migrationMetrics(ctx context.Context, w io.Writer) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_migration_stalled 1 while a migration's copy waits, fails or was stopped by an error.\n# TYPE pgforge_migration_stalled gauge\n")
	for _, row := range rows {
		src, err := s.migrationSources(ctx, row.Name)
		if err != nil {
			continue
		}
		for _, name := range slices.Sorted(maps.Keys(src)) {
			run, err := s.migrationRunOf(ctx, row.Name, name)
			if err != nil || run == nil || run.Want == "done" {
				continue
			}
			stalled := 0
			if v, _ := s.migrationTrouble.Load(row.Name + "/" + name); run.Error != "" || run.Want == "run" && v != nil && v != "" {
				stalled = 1
			}
			fmt.Fprintf(w, "pgforge_migration_stalled{cluster=%q,source=%q} %d\n", row.Name, name, stalled)
		}
	}
}
