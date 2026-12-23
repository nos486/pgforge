package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/sizing"
	"github.com/nos486/pgforge/internal/spec"
)

// ChangeSet is a parameter edit (plan §8b.4 step 1). A null value removes
// the setting. RollbackTo copies the parameters and overrides of an earlier
// version instead (§8b.6: a rollback is a new change set).
type ChangeSet struct {
	Parameters map[string]*string            `json:"parameters,omitempty"`
	Overrides  map[string]map[string]*string `json:"overrides,omitempty"`
	DBRole     []DBRoleEdit                  `json:"db_role,omitempty"`
	RollbackTo int                           `json:"rollback_to,omitempty"`
	// Template merges a stored parameter template into Parameters; values
	// given in Parameters win.
	Template string `json:"template,omitempty"`
	// Connection limits, failover priority and hardware of the servers.
	sizing.SizingEdits
}

// DBRoleEdit changes the settings of one database, role, or role in a
// database; a null value resets the parameter.
type DBRoleEdit struct {
	Database   string             `json:"database,omitempty"`
	Role       string             `json:"role,omitempty"`
	Parameters map[string]*string `json:"parameters"`
}

// applyDBRoleEdits merges edits into the desired settings.
func applyDBRoleEdits(l []spec.DBRoleSetting, edits []DBRoleEdit) []spec.DBRoleSetting {
	out := append([]spec.DBRoleSetting(nil), l...)
	for _, e := range edits {
		i := -1
		for j := range out {
			if out[j].Database == e.Database && out[j].Role == e.Role {
				i = j
			}
		}
		if i < 0 {
			out = append(out, spec.DBRoleSetting{Database: e.Database, Role: e.Role})
			i = len(out) - 1
		}
		params := map[string]string{}
		for k, v := range out[i].Parameters {
			params[k] = v
		}
		for k, v := range e.Parameters {
			if v == nil {
				delete(params, k)
			} else {
				params[k] = *v
			}
		}
		out[i].Parameters = params
	}
	kept := out[:0]
	for _, d := range out {
		if len(d.Parameters) > 0 {
			kept = append(kept, d)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return kept
}

// configTarget loads the current version and builds the desired state.
func (s *Server) configTarget(ctx context.Context, name string, cs ChangeSet) (old, cur *spec.Cluster, version int, err error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, nil, 0, err
	}
	old, _, err = parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, nil, 0, err
	}
	cur, _, err = parseSpec(strings.NewReader(row.Spec)) // deep copy
	if err != nil {
		return nil, nil, 0, err
	}
	if cs.RollbackTo > 0 {
		v, err := s.Store.GetVersion(ctx, name, cs.RollbackTo)
		if err != nil {
			return nil, nil, 0, err
		}
		prev, _, err := parseSpec(strings.NewReader(v.Spec))
		if err != nil {
			return nil, nil, 0, err
		}
		cur.Parameters = prev.Parameters
		cur.DBRoleSettings = prev.DBRoleSettings
		byName := map[string]spec.Server{}
		for _, sv := range prev.Servers {
			byName[sv.Name] = sv
		}
		for _, n := range spec.PoolSettings {
			*cur.PgBouncer.Field(n) = *prev.PgBouncer.Field(n)
		}
		for i := range cur.Servers {
			was, ok := byName[cur.Servers[i].Name]
			cur.Servers[i].Overrides, cur.Servers[i].PgBouncer = was.Overrides, was.PgBouncer
			if ok {
				cur.Servers[i].FailoverPriority = was.FailoverPriority
			}
		}
		return old, cur, row.Version, nil
	}
	if cur.Parameters == nil {
		cur.Parameters = map[string]string{}
	}
	if cs.Template != "" {
		t, err := s.Store.GetTemplate(ctx, cs.Template)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("template %s: %w", cs.Template, err)
		}
		if t.PGMajor != cur.PGMajor {
			return nil, nil, 0, fmt.Errorf("template %s is for PostgreSQL %d, the cluster runs %d", t.Name, t.PGMajor, cur.PGMajor)
		}
		for k, v := range t.Parameters {
			if _, set := cs.Parameters[k]; !set {
				cur.Parameters[k] = v
			}
		}
	}
	for k, v := range cs.Parameters {
		if v == nil {
			delete(cur.Parameters, k)
		} else {
			cur.Parameters[k] = *v
		}
	}
	cur.DBRoleSettings = applyDBRoleEdits(cur.DBRoleSettings, cs.DBRole)
	for node, kv := range cs.Overrides {
		found := false
		for i := range cur.Servers {
			if cur.Servers[i].Name != node {
				continue
			}
			found = true
			if cur.Servers[i].Overrides == nil {
				cur.Servers[i].Overrides = map[string]string{}
			}
			for k, v := range kv {
				if v == nil {
					delete(cur.Servers[i].Overrides, k)
				} else {
					cur.Servers[i].Overrides[k] = *v
				}
			}
			if len(cur.Servers[i].Overrides) == 0 {
				cur.Servers[i].Overrides = nil
			}
		}
		if !found {
			return nil, nil, 0, fmt.Errorf("no server %q", node)
		}
	}
	if err := cs.SizingEdits.Apply(cur); err != nil {
		return nil, nil, 0, err
	}
	return old, cur, row.Version, nil
}

func decodeChangeSet(r *http.Request) (ChangeSet, error) {
	var cs ChangeSet
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cs); err != nil {
		return cs, fmt.Errorf("change set: %w", err)
	}
	return cs, nil
}

// configPlan shows what a change set would do, without changing anything.
func (s *Server) configPlan(w http.ResponseWriter, r *http.Request) {
	cs, err := decodeChangeSet(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	old, cur, version, err := s.configTarget(r.Context(), r.PathValue("name"), cs)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	plan := pgconfig.Diff(old, cur, s.Catalogs[cur.PGMajor])
	out := map[string]any{"base_version": version, "plan": plan, "report": s.report(r.Context(), cur)}
	if r.URL.Query().Get("sandbox") == "1" && plan.PostgresChanges() > 0 && !plan.Blocked() {
		if s.Connect == nil {
			out["sandbox_error"] = "agent connections are not configured"
		} else if conn, secrets, err := s.connect(r.Context(), cur); err != nil {
			out["sandbox_error"] = err.Error()
		} else {
			runs, err := s.executor(old, cur, plan, conn, secrets, nil).Sandbox(r.Context(), true)
			out["sandbox"] = runs
			if err != nil {
				out["sandbox_error"] = err.Error()
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// configApply stores the change set as a new version and applies it:
// If-Match base version and a reason are required; restart=now also runs
// the rolling restart when a parameter needs one.
func (s *Server) configApply(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	base, err := strconv.Atoi(strings.Trim(r.Header.Get("If-Match"), `"`))
	if err != nil {
		writeErr(w, http.StatusPreconditionRequired, errors.New("If-Match with the base version is required"))
		return
	}
	restart := r.URL.Query().Get("restart")
	if restart != "" && restart != "now" && restart != "window" {
		writeErr(w, http.StatusBadRequest, errors.New("restart must be now or window"))
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	cs, err := decodeChangeSet(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.runChangeSet(w, r, "config", name, base, reason, cs, restart, nil)
}

// runChangeSet stores a change set as a new version and applies it as a job;
// after, if set, runs once the new values are active.
// restart is "" (leave it pending), "now" or "window" (schedule it in the
// next maintenance window).
func (s *Server) runChangeSet(w http.ResponseWriter, r *http.Request, kind, name string, base int, reason string, cs ChangeSet, restart string,
	after func(ctx context.Context, ex *pgconfig.Executor) error) {
	old, cur, version, err := s.configTarget(r.Context(), name, cs)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if version != base {
		writeErr(w, http.StatusConflict, fmt.Errorf("base version %d is stale; the current version is %d", base, version))
		return
	}
	cat := s.Catalogs[cur.PGMajor]
	plan := pgconfig.Diff(old, cur, cat)
	if len(plan.Changes) == 0 && !plan.Blocked() {
		writeErr(w, http.StatusBadRequest, errors.New("the change set changes nothing"))
		return
	}
	rep := s.report(r.Context(), cur)
	if plan.Blocked() || rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"plan": plan, "report": rep})
		return
	}
	if plan.PoolsNeedRestart() && restart != "now" {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("the higher PgBouncer limits count on the new max_connections, which is active only after a restart: apply with a rolling restart now, or raise max_connections first and the limits after the restart"))
		return
	}
	conn, secrets, err := s.connect(r.Context(), cur)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// Plan §8b.8: with Patroni/DCS unreachable nothing is stored or changed.
	pctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	_, err = s.executor(old, cur, plan, conn, secrets, nil).State(pctx)
	cancel()
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("nothing was changed: %w", err))
		return
	}
	// Plan §8b.3: PostgreSQL itself checks the new configuration in a
	// throwaway container before anything is stored. sandbox=off skips it
	// (recorded in the version's reason).
	if r.URL.Query().Get("sandbox") == "off" {
		reason += " (sandbox skipped)"
	} else if plan.PostgresChanges() > 0 { // database/role settings are checked by their own transaction
		sctx, cancel := context.WithTimeout(r.Context(), 4*time.Minute)
		runs, err := s.executor(old, cur, plan, conn, secrets, nil).Sandbox(sctx, true)
		cancel()
		if err != nil {
			writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("nothing was changed: %w; retry, or pass sandbox=off to skip the check", err))
			return
		}
		if !pgconfig.SandboxOK(runs) {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "PostgreSQL rejected the configuration in the sandbox; nothing was changed", "plan": plan, "sandbox": runs})
			return
		}
	}
	text, err := yaml.Marshal(cur)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	who, newVersion := actor(r), 0
	s.startJobStoring(w, r, kind, name, reason, func(ctx context.Context) (int, error) {
		var err error
		newVersion, err = s.Store.PutCluster(ctx, name, string(text), base, who, reason)
		return newVersion, err
	}, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return s.changeJob(old, cur, plan, conn, secrets, newVersion, who, reason, restart, after)(ctx, emit)
	})
}

// changeJob applies a stored parameter change (see runChangeSet).
func (s *Server) changeJob(old, cur *spec.Cluster, plan pgconfig.Plan, conn *orchestrator.Conn, secrets map[string]string, newVersion int, who, reason, restart string,
	after func(ctx context.Context, ex *pgconfig.Executor) error) jobFunc {
	name := cur.Name
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ex := s.executor(old, cur, plan, conn, secrets, emit)
		err := ex.Apply(ctx)
		if err == nil && after != nil {
			err = after(ctx, ex)
		}
		if err == nil && plan.Restart && restart == "now" {
			err = ex.RollingRestart(ctx, pgconfig.RestartRequest{Order: plan.Order, OnCanaryFail: ex.Revert})
			if err == nil {
				err = ex.FinishPools(ctx)
			}
		} else if err == nil && plan.Restart && restart == "window" {
			op, next, serr := s.scheduleRestart(ctx, cur, who, reason, restartParams{Order: plan.Order})
			if serr != nil {
				emit(orchestrator.Event{Stage: "restart", Status: orchestrator.Failed, Detail: "could not schedule the restart: " + serr.Error()})
			} else {
				emit(orchestrator.Event{Stage: "restart", Status: orchestrator.Skipped, Detail: fmt.Sprintf("rolling restart %s scheduled for the maintenance window starting %s", op.ID, next.Format(time.RFC3339))})
			}
		} else if err == nil && plan.Restart {
			emit(orchestrator.Event{Stage: "restart", Status: orchestrator.Skipped, Detail: "a restart is pending; run a rolling restart to finish this change"})
		}
		if ex.InForce && !errors.Is(err, pgconfig.ErrReverted) {
			err = errors.Join(err, s.keepLateSettings(ctx, cur, newVersion, newVersion-1, ex.Left, emit))
		}
		noteStored(ctx, name, newVersion-1, newVersion) // counts only when the job succeeds
		if errors.Is(err, pgconfig.ErrReverted) {
			// The DCS holds the old values again; record that as a version too.
			prevText, _ := yaml.Marshal(old)
			if v, perr := s.Store.PutCluster(context.Background(), name, string(prevText), newVersion, who, "automatic revert of version "+strconv.Itoa(newVersion)+": "+err.Error()); perr == nil {
				_ = s.Store.LinkApplied(context.Background(), name, newVersion-1, v) // the same text the servers already ran
				emit(orchestrator.Event{Stage: "revert", Status: orchestrator.OK, Detail: fmt.Sprintf("stored as version %d", v)})
			}
		}
		return "", err
	}
}

// rollingRestart restarts members with a pending restart (all=1: every member).
func (s *Server) rollingRestart(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	order := r.URL.Query().Get("order")
	if order != "" && order != pgconfig.ReplicasFirst && order != pgconfig.PrimaryFirst {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("order must be %s or %s", pgconfig.ReplicasFirst, pgconfig.PrimaryFirst))
		return
	}
	all := r.URL.Query().Get("all") == "1"
	if r.URL.Query().Get("when") == "window" {
		op, next, err := s.scheduleRestart(r.Context(), c, actor(r), reason, restartParams{Order: order, All: all})
		if err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"scheduled": op.ID, "next_window": next})
		return
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.startJob(w, r, "restart", name, row.Version, reason, s.restartJob(c, conn, secrets, restartParams{Order: order, All: all}))
}

// restartJob is a rolling restart of the members with a pending restart.
func (s *Server) restartJob(c *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string, p restartParams) jobFunc {
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ex := s.executor(c, c, pgconfig.Plan{}, conn, secrets, emit)
		return "", ex.RollingRestart(ctx, pgconfig.RestartRequest{Order: p.Order, All: p.All})
	}
}

// clusterStatus is the live Patroni view of the cluster.
func (s *Server) clusterStatus(w http.ResponseWriter, r *http.Request) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	ex := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil)
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	st, err := ex.State(ctx)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	sort.Slice(st.Members, func(i, j int) bool { return st.Members[i].Name < st.Members[j].Name })
	late, err := s.late(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"cluster": c.Name, "version": row.Version, "patroni": st, "copies": copies(ctx, st, conn.Nodes), "late": late.view(), "newer": s.newerVersion(c.Name), "rotation": s.rotationView(r.Context(), c.Name), "servers": s.serversView(r.Context(), c.Name)})
}

// copies asks the members whose database is being copied how far that is.
func copies(ctx context.Context, st *patroni.Cluster, nodes map[string]orchestrator.Node) map[string]*agent.CloneProgress {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	out := map[string]*agent.CloneProgress{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, m := range st.Members {
		n, ok := nodes[m.Name].(interface {
			Clone(ctx context.Context) (*agent.CloneProgress, error)
		})
		if m.State != patroni.CreatingReplica || !ok {
			continue
		}
		wg.Go(func() {
			if p, err := n.Clone(ctx); err == nil && p.Method != "" {
				mu.Lock()
				out[m.Name] = p
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out
}

func (s *Server) connect(ctx context.Context, c *spec.Cluster) (*orchestrator.Conn, map[string]string, error) {
	secrets, err := s.Store.Secrets(ctx, c.Name)
	if err != nil {
		return nil, nil, err
	}
	conn, err := s.Connect(c)
	if err != nil {
		return nil, nil, err
	}
	return conn, secrets, nil
}

func (s *Server) executor(old, cur *spec.Cluster, plan pgconfig.Plan, conn *orchestrator.Conn, secrets map[string]string, emit func(orchestrator.Event)) *pgconfig.Executor {
	var api pgconfig.PatroniAPI = conn.Patroni
	if api == nil {
		api = &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: secrets["patroni_rest"]}
	}
	kept, err := s.keptServer(context.Background(), cur.Name)
	if err != nil {
		s.Log.Warn("major upgrade", "cluster", cur.Name, "err", err)
	}
	return &pgconfig.Executor{
		Previous: old, Cluster: cur, Plan: plan, Kept: kept, Catalog: s.Catalogs[cur.PGMajor],
		Nodes: conn.Nodes, Patroni: api, Secrets: secrets, Options: s.ConfigOptions,
		Emit: func(stage, node string, st orchestrator.Status, detail string) {
			if emit != nil {
				emit(orchestrator.Event{Stage: stage, Node: node, Status: st, Detail: detail})
			}
		},
	}
}

// memberJob runs a Patroni operation on the current version as a job.
func (s *Server) memberJob(w http.ResponseWriter, r *http.Request, kind string, run func(ctx context.Context, ex *pgconfig.Executor) (string, error)) {
	name := r.PathValue("name")
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if m := r.PathValue("member"); m != "" {
		found := false
		for _, sv := range c.With(spec.RoleDB) {
			found = found || sv.Name == m
		}
		if !found {
			writeErr(w, http.StatusNotFound, fmt.Errorf("no database server %q", m))
			return
		}
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.startJob(w, r, kind, name, row.Version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return run(ctx, s.executor(c, c, pgconfig.Plan{}, conn, secrets, emit))
	})
}

func (s *Server) switchover(w http.ResponseWriter, r *http.Request) {
	cand := r.URL.Query().Get("candidate")
	s.memberJob(w, r, "switchover", func(ctx context.Context, ex *pgconfig.Executor) (string, error) {
		return ex.Switchover(ctx, cand)
	})
}

func (s *Server) restartMember(w http.ResponseWriter, r *http.Request) {
	m := r.PathValue("member")
	s.memberJob(w, r, "restart", func(ctx context.Context, ex *pgconfig.Executor) (string, error) {
		return "", ex.RestartMember(ctx, m)
	})
}

func (s *Server) reinitMember(w http.ResponseWriter, r *http.Request) {
	m := r.PathValue("member")
	s.memberJob(w, r, "reinit", func(ctx context.Context, ex *pgconfig.Executor) (string, error) {
		return "", ex.Reinit(ctx, m, 12*time.Hour, func() { onlyWaits(ctx) })
	})
}
