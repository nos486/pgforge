package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
)

// driftCache keeps the last detection per cluster for the panel and /metrics.
type driftCache struct {
	mu sync.Mutex
	m  map[string]*pgconfig.DriftReport
}

func (d *driftCache) get(name string) *pgconfig.DriftReport {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.m[name]
}

func (d *driftCache) put(r *pgconfig.DriftReport) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.m == nil {
		d.m = map[string]*pgconfig.DriftReport{}
	}
	d.m[r.Cluster] = r
}

func (d *driftCache) all() []*pgconfig.DriftReport {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]*pgconfig.DriftReport, 0, len(d.m))
	for _, r := range d.m {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Cluster < out[j].Cluster })
	return out
}

// detectDrift runs one detection on the current version and caches it.
func (s *Server) detectDrift(ctx context.Context, name string) (*pgconfig.DriftReport, *spec.Cluster, error) {
	if s.Connect == nil {
		return nil, nil, errors.New("agent connections are not configured")
	}
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, nil, err
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	r := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).Drift(ctx)
	r.Version = row.Version
	s.drift.put(&r)
	return &r, c, nil
}

// DriftLoop checks every cluster for drift (plan §8b.1) until ctx ends.
func (s *Server) DriftLoop(ctx context.Context, every time.Duration) {
	if every <= 0 || s.Connect == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		l, err := s.Store.ListClusters(ctx)
		if err != nil {
			s.Log.Warn("drift check", "err", err)
			continue
		}
		for _, row := range l {
			if s.jobs.busy(row.Name) {
				continue // a rollout changes things on purpose
			}
			r, _, err := s.detectDrift(ctx, row.Name)
			if err != nil {
				s.Log.Warn("drift check", "cluster", row.Name, "err", err)
				continue
			}
			if len(r.Items) > 0 {
				s.Log.Warn("configuration drift", "cluster", row.Name, "items", len(r.Items))
			}
		}
	}
}

// getDrift returns the last report; refresh=1 runs a check first.
func (s *Server) getDrift(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if r.URL.Query().Get("refresh") != "1" {
		if _, err := s.Store.GetCluster(r.Context(), name); err != nil {
			writeStoreErr(w, err)
			return
		}
		rep := s.drift.get(name)
		if rep == nil {
			rep = &pgconfig.DriftReport{Cluster: name, Items: []pgconfig.DriftItem{}, Errors: []string{}}
		}
		writeJSON(w, http.StatusOK, rep)
		return
	}
	rep, _, err := s.detectDrift(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// DriftResolve asks to revert items to the desired state, or to adopt their
// live values into it (plan §8b.1: two buttons, never silent).
type DriftResolve struct {
	Action string   `json:"action"` // revert | adopt
	IDs    []string `json:"ids"`
}

func (s *Server) resolveDrift(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var req DriftResolve
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || (req.Action != "revert" && req.Action != "adopt") || len(req.IDs) == 0 {
		writeErr(w, http.StatusBadRequest, errors.New(`body: {"action": "revert"|"adopt", "ids": [...]}`))
		return
	}
	// Resolve against a fresh detection, so a stale page cannot act on
	// something that has changed since.
	rep, c, err := s.detectDrift(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	byID := map[string]pgconfig.DriftItem{}
	for _, it := range rep.Items {
		byID[it.ID()] = it
	}
	var items []pgconfig.DriftItem
	for _, id := range req.IDs {
		it, ok := byID[id]
		if !ok {
			writeErr(w, http.StatusConflict, fmt.Errorf("%s is no longer drifted; refresh the report", id))
			return
		}
		items = append(items, it)
	}

	if req.Action == "revert" {
		conn, secrets, err := s.connect(r.Context(), c)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		s.startJob(w, r, "drift-revert", name, rep.Version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
			err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, emit).RevertDrift(ctx, items)
			if err == nil {
				go s.detectDrift(context.Background(), name)
			}
			return "", err
		})
		return
	}

	base, err := strconv.Atoi(strings.Trim(r.Header.Get("If-Match"), `"`))
	if err != nil {
		writeErr(w, http.StatusPreconditionRequired, errors.New("If-Match with the base version is required to adopt"))
		return
	}
	cs := ChangeSet{Parameters: map[string]*string{}, Overrides: map[string]map[string]*string{}}
	resetNodes := map[string]bool{}
	for _, it := range items {
		if !it.Adoptable {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("%s cannot be adopted; revert it", it.ID()))
			return
		}
		v := it.Actual
		switch it.Kind {
		case pgconfig.DriftDCS:
			cs.Parameters[it.Key] = &v
		case pgconfig.DriftAutoConf:
			// ALTER SYSTEM is not allowed: the value becomes a node override
			// and postgresql.auto.conf is emptied afterwards.
			if cs.Overrides[it.Node] == nil {
				cs.Overrides[it.Node] = map[string]*string{}
			}
			cs.Overrides[it.Node][it.Key] = &v
			resetNodes[it.Node] = true
		case pgconfig.DriftDBRole:
			var p *string
			if v != "" {
				p = &v
			}
			cs.DBRole = append(cs.DBRole, DBRoleEdit{Database: it.Database, Role: it.Role, Parameters: map[string]*string{it.Key: p}})
		}
	}
	s.runChangeSet(w, r, "drift-adopt", name, base, "adopt drift: "+reason, cs, "", func(ctx context.Context, ex *pgconfig.Executor) error {
		var reset []pgconfig.DriftItem
		for n := range resetNodes {
			reset = append(reset, pgconfig.DriftItem{Kind: pgconfig.DriftAutoConf, Node: n})
		}
		err := ex.RevertDrift(ctx, reset)
		if err == nil {
			go s.detectDrift(context.Background(), name)
		}
		return err
	})
}

// metrics is the controller's Prometheus endpoint: drift counts per cluster
// for the ConfigDrift alert. It carries no names or values.
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# HELP pgforge_controller_info Controller build information.\n# TYPE pgforge_controller_info gauge\npgforge_controller_info{version=%q} 1\n", s.Version)
	reps := s.drift.all()
	fmt.Fprint(w, "# HELP pgforge_config_drift_items Drifted items found by the last check, per kind.\n# TYPE pgforge_config_drift_items gauge\n")
	for _, rep := range reps {
		counts := rep.Counts()
		for _, k := range sortedKinds(counts) {
			fmt.Fprintf(w, "pgforge_config_drift_items{cluster=%q,kind=%q} %d\n", rep.Cluster, k, counts[k])
		}
	}
	fmt.Fprint(w, "# HELP pgforge_config_drift_check_errors Parts the last drift check could not read.\n# TYPE pgforge_config_drift_check_errors gauge\n")
	for _, rep := range reps {
		fmt.Fprintf(w, "pgforge_config_drift_check_errors{cluster=%q} %d\n", rep.Cluster, len(rep.Errors))
	}
	fmt.Fprint(w, "# HELP pgforge_config_drift_checked_timestamp_seconds Time of the last drift check.\n# TYPE pgforge_config_drift_checked_timestamp_seconds gauge\n")
	for _, rep := range reps {
		fmt.Fprintf(w, "pgforge_config_drift_checked_timestamp_seconds{cluster=%q} %d\n", rep.Cluster, rep.CheckedAt.Unix())
	}
	s.jobMetrics(r.Context(), w)
	s.probeMetrics(w)
	s.writeCorrelationMetrics(r.Context(), w)
	s.auditExportMetrics(w, r)
	s.registryMetrics(w, r)
	s.haMetrics(w)
	s.controllerBackupMetrics(w)
	s.gitopsMetrics(w)
	s.migrationMetrics(r.Context(), w)
	s.supersededMetrics(r.Context(), w)
	s.siteChangeMetrics(r.Context(), w)
}

// jobMetrics tells the alert rules which clusters have a job running (its
// restarts are expected) and whether the last rollout worked.
func (s *Server) jobMetrics(ctx context.Context, w io.Writer) {
	names, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_job_running 1 while a job runs on the cluster.\n# TYPE pgforge_job_running gauge\n")
	for _, c := range names {
		s.jobs.mu.Lock()
		_, running := s.jobs.active[c.Name]
		s.jobs.mu.Unlock()
		fmt.Fprintf(w, "pgforge_job_running{cluster=%q} %d\n", c.Name, b2i(running))
	}
	fmt.Fprint(w, "# HELP pgforge_config_left_behind_since_timestamp_seconds Since when a server has not had the applied version, 0 when all have it.\n# TYPE pgforge_config_left_behind_since_timestamp_seconds gauge\n")
	for _, c := range names {
		var since int64
		if l, err := s.late(ctx, c.Name); err != nil {
			continue
		} else if l != nil {
			since = l.Since.Unix()
		}
		fmt.Fprintf(w, "pgforge_config_left_behind_since_timestamp_seconds{cluster=%q} %d\n", c.Name, since)
	}
	ok, err := s.Store.LastApplyOK(ctx)
	if err != nil {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_config_last_apply_ok 1 if the newest finished configuration rollout succeeded.\n# TYPE pgforge_config_last_apply_ok gauge\n")
	for _, c := range names {
		if v, found := ok[c.Name]; found {
			fmt.Fprintf(w, "pgforge_config_last_apply_ok{cluster=%q} %d\n", c.Name, b2i(v))
		}
	}
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func sortedKinds(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
