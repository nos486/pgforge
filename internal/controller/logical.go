package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Backups of single tables and databases. The agent of the server that keeps
// the files does the work: it reads the primary, stores the backup, restores
// it into a throwaway PostgreSQL and compares it. The controller starts and
// follows operations; schedules (backup.logical) run without it.

// logicalAgent is what these backups need from an agent; *agent.Client
// implements it.
type logicalAgent interface {
	LogicalList(ctx context.Context) ([]agent.LogicalBackupInfo, error)
	LogicalStatus(ctx context.Context) (*agent.LogicalStatus, error)
	LogicalCatalog(ctx context.Context, db string) (*agent.LogicalCatalog, error)
	LogicalBackup(ctx context.Context, req agent.LogicalBackupRequest) (*agent.LogicalRun, error)
	LogicalTest(ctx context.Context, id string, req agent.LogicalTestRequest) (*agent.LogicalRun, error)
	LogicalRestore(ctx context.Context, req agent.LogicalRestoreRequest) (*agent.LogicalRun, error)
	LogicalDelete(ctx context.Context, id string) error
	LogicalCancel(ctx context.Context) error
}

var logicalIDRE = regexp.MustCompile(`^[0-9]{8}-[0-9]{6}-[0-9a-f]{6}$`)

const (
	// logicalReadTimeout bounds what the page waits for a server.
	logicalReadTimeout = 20 * time.Second
	// logicalLostAfter gives up on a server that stopped answering.
	logicalLostAfter = 30 * time.Minute
)

type logicalCtx struct {
	c       *spec.Cluster
	version int
	conn    *orchestrator.Conn
	secrets map[string]string
}

func (s *Server) logicalContext(r *http.Request) (*logicalCtx, int, error) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		return nil, http.StatusNotFound, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	if s.Connect == nil {
		return nil, http.StatusServiceUnavailable, errors.New("agent connections are not configured")
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	return &logicalCtx{c: c, version: row.Version, conn: conn, secrets: secrets}, 0, nil
}

// stores are the servers that can keep table and database backups.
func (lc *logicalCtx) stores() []spec.Server {
	var out []spec.Server
	for _, sv := range lc.c.Servers {
		if sv.Has(spec.RoleRepo) || sv.Has(spec.RoleDB) {
			out = append(out, sv)
		}
	}
	return out
}

func (lc *logicalCtx) store(name string) (*spec.Server, logicalAgent, int, error) {
	for _, sv := range lc.stores() {
		if sv.Name != name {
			continue
		}
		ag, ok := lc.conn.Nodes[name].(logicalAgent)
		if !ok {
			return nil, nil, http.StatusNotImplemented, fmt.Errorf("the agent of %s does not support table and database backups; upgrade it", name)
		}
		return &sv, ag, 0, nil
	}
	return nil, nil, http.StatusNotFound, fmt.Errorf("%q is not a backup or database server of this cluster", name)
}

// defaultStore is the repository host, or the database server that is not
// the primary: the backup then survives the loss of the primary and does not
// use its disk.
func (s *Server) defaultStore(ctx context.Context, lc *logicalCtx) string {
	st := lc.stores()
	for _, sv := range st {
		if sv.Has(spec.RoleRepo) && !sv.Has(spec.RoleDB) {
			return sv.Name
		}
	}
	leader := ""
	if cl, err := s.executor(lc.c, lc.c, pgconfig.Plan{}, lc.conn, lc.secrets, nil).State(ctx); err == nil {
		if m, ok := cl.Leader(); ok {
			leader = m.Name
		}
	}
	for _, sv := range st {
		if sv.Name != leader {
			return sv.Name
		}
	}
	return leader
}

// logicalConn is how the storing agent reaches the cluster.
func (s *Server) logicalConn(ctx context.Context, lc *logicalCtx, backup bool) (agent.LogicalConn, error) {
	c := agent.LogicalConn{Port: lc.c.Network.Ports.Postgres, Password: lc.secrets["pg_superuser"], Image: lc.c.Images.Registry + "/" + lc.c.Images.Postgres}
	for _, d := range lc.c.With(spec.RoleDB) {
		c.Hosts = append(c.Hosts, d.IP)
	}
	if !backup {
		c.Cipher = lc.secrets[render.SecretLogicalCipher] // used for encrypted backups only
		return c, nil
	}
	if !lc.c.Backup.CipherRequired {
		return c, nil
	}
	if lc.secrets[render.SecretLogicalCipher] == "" {
		if err := s.Store.EnsureSecrets(ctx, lc.c.Name, []string{render.SecretLogicalCipher}); err != nil {
			return c, err
		}
		have, err := s.Store.Secrets(ctx, lc.c.Name)
		if err != nil {
			return c, err
		}
		lc.secrets = have
	}
	c.Cipher = lc.secrets[render.SecretLogicalCipher]
	return c, nil
}

// LogicalServer is one server that can keep table and database backups.
type LogicalServer struct {
	Server string `json:"server"`
	// OnDatabaseServer means the backups are lost together with that server.
	OnDatabaseServer bool                      `json:"on_database_server"`
	Backups          []agent.LogicalBackupInfo `json:"backups"`
	Status           *agent.LogicalStatus      `json:"status,omitempty"`
	Error            string                    `json:"error,omitempty"`
}

// logicalList reads every storing server; one that does not answer is listed
// with its error.
func (s *Server) logicalList(w http.ResponseWriter, r *http.Request) {
	lc, code, err := s.logicalContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), logicalReadTimeout)
	defer cancel()
	st := lc.stores()
	out := make([]LogicalServer, len(st))
	def := ""
	var wg sync.WaitGroup
	wg.Go(func() { def = s.defaultStore(ctx, lc) })
	for i, sv := range st {
		out[i] = LogicalServer{Server: sv.Name, OnDatabaseServer: sv.Has(spec.RoleDB), Backups: []agent.LogicalBackupInfo{}}
		wg.Go(func() {
			_, ag, _, err := lc.store(sv.Name)
			if err == nil {
				out[i].Status, err = ag.LogicalStatus(ctx)
			}
			if err == nil {
				var l []agent.LogicalBackupInfo
				if l, err = ag.LogicalList(ctx); l != nil {
					out[i].Backups = l
				}
			}
			if err != nil {
				out[i].Error = err.Error()
			}
		})
	}
	wg.Wait()
	jobs := lc.c.Backup.Logical
	if jobs == nil {
		jobs = []spec.LogicalBackup{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"servers": out, "schedules": jobs, "default_store": def, "encrypted": lc.c.Backup.CipherRequired,
		"timezone": lc.c.Timezone})
}

// logicalCatalog lists databases and tables from the first database server
// that answers.
func (s *Server) logicalCatalog(w http.ResponseWriter, r *http.Request) {
	lc, code, err := s.logicalContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	err = errors.New("this cluster has no database server")
	for _, sv := range lc.c.With(spec.RoleDB) {
		_, ag, _, e := lc.store(sv.Name)
		if e == nil {
			var out *agent.LogicalCatalog
			ctx, cancel := context.WithTimeout(r.Context(), logicalReadTimeout)
			out, e = ag.LogicalCatalog(ctx, r.URL.Query().Get("database"))
			cancel()
			if e == nil {
				writeJSON(w, http.StatusOK, out)
				return
			}
		}
		err = fmt.Errorf("%s: %w", sv.Name, e)
	}
	writeErr(w, http.StatusBadGateway, err)
}

type logicalBackupBody struct {
	Level    string `json:"level"`
	Database string `json:"database"`
	// Tables are schema.table names; schema.* takes a whole schema.
	Tables []string `json:"tables,omitempty"`
	// Store is the server that keeps the backup; empty picks one.
	Store string `json:"store,omitempty"`
	// Side reads the point-in-time side instance instead of the cluster.
	Side        bool `json:"side,omitempty"`
	Workers     int  `json:"workers,omitempty"`
	TestLimitGB int  `json:"test_limit_gb,omitempty"`
}

type logicalTestBody struct {
	Workers     int `json:"workers,omitempty"`
	TestLimitGB int `json:"test_limit_gb,omitempty"`
}

type logicalRestoreBody struct {
	Mode      string   `json:"mode"`
	Database  string   `json:"database,omitempty"`
	Tables    []string `json:"tables,omitempty"`
	Overwrite bool     `json:"overwrite,omitempty"`
	// SlowOK goes on although commits wait long for a slow synchronous replica.
	SlowOK  bool `json:"slow_ok,omitempty"`
	Workers int  `json:"workers,omitempty"`
	// Confirm must repeat the cluster's name when mode is replace.
	Confirm string `json:"confirm,omitempty"`
}

func decodeLogical(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return false
	}
	return true
}

func parseTables(names []string) ([]pgcopy.Rel, error) {
	var out []pgcopy.Rel
	for _, n := range names {
		schema, table, ok := strings.Cut(n, ".")
		if !ok || schema == "" || table == "" {
			return nil, fmt.Errorf("table %q must be written as schema.table or schema.*", n)
		}
		out = append(out, pgcopy.Rel{Schema: schema, Name: table})
	}
	return out, nil
}

// errStandbySite: a standby cluster has no primary these programs could use.
var errStandbySite = errors.New("this cluster is a read-only standby site; use the primary site's cluster")

// logicalIdle answers 409 when the server already runs an operation.
func logicalIdle(w http.ResponseWriter, r *http.Request, server string, ag logicalAgent) bool {
	st, err := ag.LogicalStatus(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return false
	}
	if st.Run != nil && st.Run.Status == agent.PITRRunning {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s already runs a %s of a %s backup; wait for it or cancel it", server, st.Run.Kind, st.Run.Level))
		return false
	}
	return true
}

func (s *Server) logicalBackup(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b logicalBackupBody
	if !decodeLogical(w, r, &b) {
		return
	}
	tables, err := parseTables(b.Tables)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	lc, code, err := s.logicalContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if lc.c.IsStandbyCluster() {
		writeErr(w, http.StatusUnprocessableEntity, errStandbySite)
		return
	}
	if b.Store == "" {
		if b.Store = s.defaultStore(r.Context(), lc); b.Side {
			b.Store = ""
			for _, sv := range lc.c.With(spec.RoleRepo) {
				b.Store = sv.Name // the side instance runs there
			}
		}
	}
	sv, ag, code, err := lc.store(b.Store)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if b.Side && !sv.Has(spec.RoleRepo) {
		writeErr(w, http.StatusBadRequest, errors.New("the side instance runs on the repository host; a backup of it is stored there"))
		return
	}
	conn, err := s.logicalConn(r.Context(), lc, true)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	conn.Side = b.Side
	req := agent.LogicalBackupRequest{Conn: conn, Level: b.Level, Database: b.Database, Tables: tables, Workers: b.Workers, TestLimitGB: b.TestLimitGB}
	if err := req.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !logicalIdle(w, r, sv.Name, ag) {
		return
	}
	what := "database " + b.Database
	if b.Level == agent.LevelTable {
		what = strings.Join(b.Tables, ", ") + " of " + what
	}
	s.startJobIn(w, r, logicalSlot(lc.c.Name, sv.Name), "logical-backup", lc.c.Name, lc.version, reason+" ("+what+" on "+sv.Name+")",
		s.logicalJob(sv.Name, ag, func(ctx context.Context, emit func(orchestrator.Event)) (*agent.LogicalRun, error) {
			if sv.Has(spec.RoleDB) {
				emit(orchestrator.Event{Stage: "store", Node: sv.Name, Status: orchestrator.Skipped,
					Detail: "warning: the backup stays on a database server and is lost if that server's disk is lost"})
			}
			return ag.LogicalBackup(ctx, req)
		}))
}

func logicalSlot(cluster, server string) string { return cluster + "/logical/" + server }

// logicalTarget resolves {server} and {id}.
func (s *Server) logicalTarget(w http.ResponseWriter, r *http.Request) (*logicalCtx, *spec.Server, logicalAgent, bool) {
	if !logicalIDRE.MatchString(r.PathValue("id")) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid backup id %q", r.PathValue("id")))
		return nil, nil, nil, false
	}
	lc, code, err := s.logicalContext(r)
	if err != nil {
		writeErr(w, code, err)
		return nil, nil, nil, false
	}
	sv, ag, code, err := lc.store(r.PathValue("server"))
	if err != nil {
		writeErr(w, code, err)
		return nil, nil, nil, false
	}
	return lc, sv, ag, true
}

func (s *Server) logicalTest(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b logicalTestBody
	if !decodeLogical(w, r, &b) {
		return
	}
	lc, sv, ag, ok := s.logicalTarget(w, r)
	if !ok || !logicalIdle(w, r, sv.Name, ag) {
		return
	}
	conn, err := s.logicalConn(r.Context(), lc, false)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	id := r.PathValue("id")
	s.startJobIn(w, r, logicalSlot(lc.c.Name, sv.Name), "logical-test", lc.c.Name, lc.version, reason+" (backup "+id+" on "+sv.Name+")",
		s.logicalJob(sv.Name, ag, func(ctx context.Context, _ func(orchestrator.Event)) (*agent.LogicalRun, error) {
			return ag.LogicalTest(ctx, id, agent.LogicalTestRequest{Conn: conn, Workers: b.Workers, TestLimitGB: b.TestLimitGB})
		}))
}

func (s *Server) logicalRestore(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b logicalRestoreBody
	if !decodeLogical(w, r, &b) {
		return
	}
	tables, err := parseTables(b.Tables)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	lc, sv, ag, ok := s.logicalTarget(w, r)
	if !ok {
		return
	}
	if lc.c.IsStandbyCluster() {
		writeErr(w, http.StatusUnprocessableEntity, errStandbySite)
		return
	}
	conn, err := s.logicalConn(r.Context(), lc, false)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	req := agent.LogicalRestoreRequest{Conn: conn, ID: r.PathValue("id"), Mode: b.Mode, Database: b.Database, Tables: tables, Overwrite: b.Overwrite, SlowOK: b.SlowOK, Workers: b.Workers, Brake: restoreBrake(lc.c)}
	if err := req.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// A copy runs next to other jobs. Replacing live data takes the cluster's
	// own slot, so no switchover or Apply starts in the middle of it.
	slot := logicalSlot(lc.c.Name, sv.Name)
	if b.Mode == agent.RestoreReplace {
		if b.Confirm != lc.c.Name {
			writeErr(w, http.StatusBadRequest, errors.New("type the cluster name to confirm replacing live data"))
			return
		}
		slot = lc.c.Name
	}
	if !logicalIdle(w, r, sv.Name, ag) {
		return
	}
	if err := lc.restoreFits(r.Context(), ag, req); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	job := s.logicalJob(sv.Name, ag, func(ctx context.Context, _ func(orchestrator.Event)) (*agent.LogicalRun, error) {
		return ag.LogicalRestore(ctx, req)
	})
	s.startJobIn(w, r, slot, "logical-restore", lc.c.Name, lc.version, reason+" (backup "+req.ID+" on "+sv.Name+", "+b.Mode+")",
		func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
			watch, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				lc.watchSpace(watch, ag, restoreSpaceEvery, emit)
			}()
			defer func() { stop(); <-done }()
			return job(ctx, emit)
		})
}

func (s *Server) logicalDelete(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	lc, sv, ag, ok := s.logicalTarget(w, r)
	if !ok || !logicalIdle(w, r, sv.Name, ag) {
		return
	}
	id := r.PathValue("id")
	if err := ag.LogicalDelete(r.Context(), id); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "logical-backup.delete", lc.c.Name, id+" on "+sv.Name+": "+reason)
	writeJSON(w, http.StatusOK, map[string]bool{"deleted": true})
}

func (s *Server) logicalCancel(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	lc, code, err := s.logicalContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	sv, ag, code, err := lc.store(r.PathValue("server"))
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if err := ag.LogicalCancel(r.Context()); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "logical-backup.cancel", lc.c.Name, sv.Name+": "+reason)
	writeJSON(w, http.StatusOK, map[string]bool{"cancelled": true})
}

// logicalJob starts an operation and turns its progress into job events.
func (s *Server) logicalJob(server string, ag logicalAgent, start func(context.Context, func(orchestrator.Event)) (*agent.LogicalRun, error)) jobFunc {
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := func(st orchestrator.Status, stage, detail string) {
			emit(orchestrator.Event{Stage: stage, Node: server, Status: st, Detail: detail})
		}
		run, err := start(ctx, emit)
		if err != nil {
			ev(orchestrator.Failed, "start", err.Error())
			return "", err
		}
		kind, id, started := run.Kind, run.ID, run.Started
		ev(orchestrator.Started, kind, "backup "+id)
		step, waiting, logged, warned, heard := "", false, 0, 0, time.Now()
		for {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(s.pitrPoll()):
			}
			st, err := ag.LogicalStatus(ctx)
			if err != nil {
				if time.Since(heard) > logicalLostAfter {
					err = fmt.Errorf("no answer from %s for %s; the operation may still run there: %w", server, logicalLostAfter, err)
					ev(orchestrator.Failed, kind, err.Error())
					return "", err
				}
				continue // the server may be busy; keep waiting
			}
			heard = time.Now()
			i := slices.IndexFunc([]*agent.LogicalRun{st.Run, st.Previous}, func(x *agent.LogicalRun) bool {
				return x != nil && x.ID == id && x.Kind == kind && x.Started.Equal(started)
			})
			if i < 0 {
				err := fmt.Errorf("%s no longer knows the outcome; look at the list of backups", server)
				ev(orchestrator.Failed, kind, err.Error())
				return "", err
			}
			run = []*agent.LogicalRun{st.Run, st.Previous}[i]
			for ; logged < len(run.Log); logged++ {
				ev(orchestrator.OK, kind, run.Log[logged])
			}
			for ; warned < len(run.Warnings); warned++ {
				ev(orchestrator.Skipped, kind, "warning: "+run.Warnings[warned])
			}
			switch run.Status {
			case agent.PITRRunning:
				if run.Step != "" && run.Step != step {
					step = run.Step
					ev(orchestrator.Started, step, "")
				}
				if run.Waiting != "" && !waiting {
					ev(orchestrator.Started, kind, "waiting: "+run.Waiting)
				}
				waiting = run.Waiting != ""
				continue
			case agent.PITRFailed:
				ev(orchestrator.Failed, kind, run.Error)
				return "", errors.New(run.Error)
			}
			ev(orchestrator.OK, kind, cmp.Or(run.Result, "backup "+id+" is complete and passed its restore test"))
			return "", nil
		}
	}
}
