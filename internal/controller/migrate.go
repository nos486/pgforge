package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/migrate"
	"github.com/nos486/pgforge/internal/orchestrator"
)

// Migration from other PostgreSQL servers into a cluster: named sources, the
// check, and the trial that measures the copy with a sample. The full copy is
// in migratecopy.go. Nothing writes to a source.

type migrationNode interface {
	MigrationTargetFacts(ctx context.Context) (*agent.MigrationTarget, error)
	MigrationInspect(ctx context.Context, m agent.MigrationSource) (*agent.MigrationFacts, error)
	MigrationTrial(ctx context.Context, r agent.MigrationTrialRequest) (*agent.MigrationTrial, error)
}

var migrationNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,39}$`)

// MigrationReport is the last check and trial of a source.
type MigrationReport struct {
	CheckedAt *time.Time             `json:"checked_at,omitempty"`
	Primary   string                 `json:"primary,omitempty"`
	Source    *agent.MigrationFacts  `json:"source,omitempty"`
	Target    *agent.MigrationTarget `json:"target,omitempty"`
	Findings  []migrate.Finding      `json:"findings,omitempty"`
	TrialAt   *time.Time             `json:"trial_at,omitempty"`
	Trial     *agent.MigrationTrial  `json:"trial,omitempty"`
}

// migrationMu guards the read-change-write of a cluster's sources and reports.
var migrationMu sync.Mutex

// migrationSources are sealed as a whole: they hold passwords.
func (s *Server) migrationSources(ctx context.Context, cluster string) (map[string]agent.MigrationSource, error) {
	out := map[string]agent.MigrationSource{}
	v, err := s.Store.SealedSetting(ctx, "migration/"+cluster)
	if err != nil || v == "" {
		return out, err
	}
	return out, json.Unmarshal([]byte(v), &out)
}

func (s *Server) putMigrationSources(ctx context.Context, cluster, who string, m map[string]agent.MigrationSource) error {
	if len(m) == 0 {
		return s.Store.PutSealedSetting(ctx, "migration/"+cluster, "", who)
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return s.Store.PutSealedSetting(ctx, "migration/"+cluster, string(b), who)
}

func (s *Server) migrationReport(ctx context.Context, cluster, source string) (*MigrationReport, error) {
	rep := &MigrationReport{}
	v, err := s.Store.Setting(ctx, "migration-report/"+cluster+"/"+source)
	if err != nil || v == "" {
		return rep, err
	}
	return rep, json.Unmarshal([]byte(v), rep)
}

func (s *Server) putMigrationReport(ctx context.Context, cluster, source, who string, rep *MigrationReport) error {
	b, err := json.Marshal(rep)
	if err != nil {
		return err
	}
	return s.Store.PutSetting(ctx, "migration-report/"+cluster+"/"+source, string(b), who)
}

func (s *Server) getMigration(w http.ResponseWriter, r *http.Request) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	src, err := s.migrationSources(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	type item struct {
		Name string `json:"name"`
		agent.MigrationSource
		Report   *MigrationReport  `json:"report"`
		Run      *migrationRun     `json:"run,omitempty"`
		Estimate *migrate.Estimate `json:"estimate,omitempty"`
		// PublicationSQL prepares the source for logical replication.
		PublicationSQL string `json:"publication_sql,omitempty"`
	}
	out := []item{}
	for _, name := range slices.Sorted(maps.Keys(src)) {
		m := src[name]
		m.Password = ""
		rep, err := s.migrationReport(r.Context(), c.Name, name)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		run, err := s.migrationRunOf(r.Context(), c.Name, name)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		out = append(out, item{name, m, rep, run, migrate.Estimates(rep.Source, rep.Trial), migrate.PublicationSQL(rep.Source)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": out})
}

// putMigrationSource adds or changes a source. An empty password keeps the
// stored one, but only for the same server and user: otherwise a changed
// host would receive it.
func (s *Server) putMigrationSource(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	name := r.PathValue("source")
	if !migrationNameRE.MatchString(name) {
		writeErr(w, http.StatusBadRequest, errors.New("a source name has 1 to 40 lowercase letters, digits, '-' or '_'"))
		return
	}
	var m agent.MigrationSource
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := m.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	migrationMu.Lock()
	defer migrationMu.Unlock()
	all, err := s.migrationSources(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	old, had := all[name]
	if m.Password == "" {
		if !had || old.Host != m.Host || old.Port != m.Port || old.User != m.User || old.SSLMode != m.SSLMode {
			writeErr(w, http.StatusBadRequest, errors.New("enter the password: it is only kept while host, port, user and sslmode stay the same"))
			return
		}
		m.Password = old.Password
	}
	all[name] = m
	if err := s.putMigrationSources(r.Context(), c.Name, actor(r), all); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// A report describes one database of one server.
	if had && (old.Host != m.Host || old.Port != m.Port || old.Database != m.Database) {
		if err := s.putMigrationReport(r.Context(), c.Name, name, actor(r), &MigrationReport{}); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	_ = s.Store.Audit(r.Context(), actor(r), "migration.source", c.Name, fmt.Sprintf("%s = %s@%s:%d/%s: %s", name, m.User, m.Host, m.Port, m.Database, reason))
	writeJSON(w, http.StatusOK, map[string]any{"saved": name})
}

func (s *Server) deleteMigrationSource(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	name := r.PathValue("source")
	migrationMu.Lock()
	defer migrationMu.Unlock()
	all, err := s.migrationSources(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if _, ok := all[name]; !ok {
		writeErr(w, http.StatusNotFound, errors.New("no such migration source"))
		return
	}
	if run, err := s.migrationRunOf(r.Context(), c.Name, name); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	} else if run != nil {
		writeErr(w, http.StatusConflict, errors.New("this source has a copy; stop and forget it first"))
		return
	}
	delete(all, name)
	if err := s.putMigrationSources(r.Context(), c.Name, actor(r), all); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if err := s.putMigrationReport(r.Context(), c.Name, name, actor(r), &MigrationReport{}); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "migration.source-delete", c.Name, name+": "+reason)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": name})
}

// migrationJob runs step on the primary and stores the report it changes,
// unless the source was changed or removed in the meantime.
func (s *Server) migrationJob(w http.ResponseWriter, r *http.Request, kind string,
	step func(ctx context.Context, n migrationNode, src agent.MigrationSource, rep *MigrationReport) (string, error)) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	name, who := r.PathValue("source"), actor(r)
	all, err := s.migrationSources(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	src, ok := all[name]
	if !ok {
		writeErr(w, http.StatusNotFound, errors.New("no such migration source"))
		return
	}
	s.startJob(w, r, "migration."+kind, c.Name, version, name+": "+reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		primary, node, _, err := s.primaryNode(ctx, c)
		if err != nil {
			return "", err
		}
		n, ok := node.(migrationNode)
		if !ok {
			return primary, fmt.Errorf("the agent of the primary %s cannot run a migration", primary)
		}
		emit(orchestrator.Event{Stage: kind, Node: primary, Status: orchestrator.Started, Detail: name + " (" + src.Host + "/" + src.Database + ")"})
		rep := &MigrationReport{}
		detail, err := step(ctx, n, src, rep)
		if err == nil {
			rep.Primary = primary
			err = s.mergeMigrationReport(ctx, c.Name, name, who, src, rep)
		}
		if err != nil {
			emit(orchestrator.Event{Stage: kind, Node: primary, Status: orchestrator.Failed, Detail: err.Error()})
			return primary, err
		}
		emit(orchestrator.Event{Stage: kind, Node: primary, Status: orchestrator.OK, Detail: detail})
		return primary, nil
	})
}

func (s *Server) mergeMigrationReport(ctx context.Context, cluster, name, who string, src agent.MigrationSource, part *MigrationReport) error {
	migrationMu.Lock()
	defer migrationMu.Unlock()
	all, err := s.migrationSources(ctx, cluster)
	if err != nil {
		return err
	}
	if now, ok := all[name]; !ok || now != src {
		return errors.New("the source was changed while this ran; run it again")
	}
	rep, err := s.migrationReport(ctx, cluster, name)
	if err != nil {
		return err
	}
	rep.Primary = part.Primary
	if part.CheckedAt != nil {
		rep.CheckedAt, rep.Source, rep.Target, rep.Findings = part.CheckedAt, part.Source, part.Target, part.Findings
	}
	if part.TrialAt != nil {
		rep.TrialAt, rep.Trial = part.TrialAt, part.Trial
	}
	return s.putMigrationReport(ctx, cluster, name, who, rep)
}

func (s *Server) migrationCheck(w http.ResponseWriter, r *http.Request) {
	s.migrationJob(w, r, "check", func(ctx context.Context, n migrationNode, src agent.MigrationSource, rep *MigrationReport) (string, error) {
		var err error
		if rep.Target, err = n.MigrationTargetFacts(ctx); err != nil {
			return "", err
		}
		if rep.Source, err = n.MigrationInspect(ctx, src); err != nil {
			return "", err
		}
		rep.Findings = migrate.Check(rep.Source, rep.Target, src.Database)
		now := time.Now().UTC()
		rep.CheckedAt = &now
		blockers := 0
		for _, f := range rep.Findings {
			if f.Severity == migrate.Blocker {
				blockers++
			}
		}
		return fmt.Sprintf("PostgreSQL %s, %d hypertables, %d tables, %d blockers", rep.Source.Version, len(rep.Source.Hypertables), len(rep.Source.Tables), blockers), nil
	})
}

func (s *Server) migrationTrial(w http.ResponseWriter, r *http.Request) {
	var req agent.MigrationTrialRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.Source != (agent.MigrationSource{}) {
		writeErr(w, http.StatusBadRequest, errors.New("the source is taken from the path, not from the body"))
		return
	}
	// The stored source is already valid; check the rest before the job starts.
	probe := req
	probe.Source = agent.MigrationSource{Host: "h", Database: "d", User: "u"}
	if err := probe.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.migrationJob(w, r, "trial", func(ctx context.Context, n migrationNode, src agent.MigrationSource, rep *MigrationReport) (string, error) {
		req := req
		req.Source = src
		tr, err := n.MigrationTrial(ctx, req)
		if err != nil {
			return "", err
		}
		now := time.Now().UTC()
		rep.TrialAt, rep.Trial = &now, tr
		return fmt.Sprintf("%s.%s: %d rows at %.1f MB/s with %d workers", tr.Schema, tr.Table, tr.Rows, tr.BytesPerSecond/(1<<20), tr.Workers), nil
	})
}
