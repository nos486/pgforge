package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/chaos"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Failover drills (plan §17 item 1): the panel's "game day". A drill runs
// as a job (one operation per cluster at a time), keeps a live report the
// panel polls, stores the final report and exports it as Markdown or JSON.
// Clusters not marked chaos.non_production need four-eyes approval.

// drillRuns are the running drills, one per cluster.
type drillRuns struct {
	mu   sync.Mutex
	runs map[string]*drillRun // cluster -> run
}

type drillRun struct {
	id     string
	job    string
	cancel context.CancelFunc
	report chaos.Report
}

func (d *drillRuns) get(cluster string) (*drillRun, chaos.Report, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	r, ok := d.runs[cluster]
	if !ok {
		return nil, chaos.Report{}, false
	}
	return r, r.report, true
}

// drillRequest reads the drill request from a (possibly replayed) body.
func drillRequest(body io.Reader) (chaos.Request, error) {
	var req chaos.Request
	dec := json.NewDecoder(io.LimitReader(body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return req, err
	}
	return req, req.Normalize()
}

// drillFourEyes holds a drill on a cluster that is not marked non-production.
func drillFourEyes(s *Server, r *http.Request, body []byte) (bool, string) {
	name := r.PathValue("name")
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		return false, ""
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil || c.Chaos.NonProduction {
		return false, ""
	}
	req, _ := drillRequest(strings.NewReader(string(body)))
	return true, "failover drill " + req.Scenario + " on " + name + " (not marked non-production)"
}

// drillTarget loads the cluster and its drill environment.
func (s *Server) drillTarget(r *http.Request) (*spec.Cluster, chaos.Env, int, error) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil, http.StatusNotFound, err
	}
	if err != nil {
		return nil, nil, http.StatusInternalServerError, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, nil, http.StatusInternalServerError, err
	}
	if s.ChaosEnv != nil {
		env, err := s.ChaosEnv(c)
		if err != nil {
			return nil, nil, http.StatusInternalServerError, err
		}
		return c, env, 0, nil
	}
	if s.Connect == nil {
		return nil, nil, http.StatusServiceUnavailable, errors.New("agent connections are not configured")
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		return nil, nil, http.StatusInternalServerError, err
	}
	return c, newLiveDrillEnv(c, conn, secrets), 0, nil
}

// listDrills is the drill page: scenarios, the cluster's SLA, the running
// drill and the stored reports.
func (s *Server) listDrills(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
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
	// The running one first: a drill that ends in between is stored by then, and
	// would otherwise look interrupted.
	run, live, running := s.drills.get(name)
	rows, err := s.Store.Drills(r.Context(), name, 50)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	type summary struct {
		ID         string    `json:"id"`
		Scenario   string    `json:"scenario"`
		Status     string    `json:"status"`
		Actor      string    `json:"actor"`
		Started    time.Time `json:"started"`
		Target     string    `json:"target,omitempty"`
		NewLeader  string    `json:"new_leader,omitempty"`
		RTOSeconds *float64  `json:"rto_seconds,omitempty"`
		RPOBytes   *int64    `json:"rpo_bytes,omitempty"`
		RTOOK      *bool     `json:"rto_ok,omitempty"`
		RPOOK      *bool     `json:"rpo_ok,omitempty"`
	}
	list := []summary{}
	for _, d := range rows {
		var rep chaos.Report
		_ = json.Unmarshal(d.Report, &rep)
		st := d.Status
		if st == chaos.StatusRunning && (!running || run.id != d.ID) {
			st = "interrupted" // the controller stopped during the drill; the agent undid the fault
		}
		list = append(list, summary{ID: d.ID, Scenario: d.Scenario, Status: st, Actor: d.Actor, Started: d.Started, Target: rep.Target,
			NewLeader: rep.NewLeader, RTOSeconds: rep.RTOSeconds, RPOBytes: rep.RPOBytes, RTOOK: rep.RTOOK, RPOOK: rep.RPOOK})
	}
	out := map[string]any{"scenarios": chaos.Scenarios, "non_production": c.Chaos.NonProduction, "sla": c.Chaos.SLA,
		"disk_paths": agent.DefaultGuardPaths, "reports": list}
	if running {
		out["running"] = live
		out["job"] = run.job
	}
	writeJSON(w, http.StatusOK, out)
}

// startDrill checks and starts a drill; dry_run=1 only runs the preflight.
func (s *Server) startDrill(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	req, err := drillRequest(r.Body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	dry := r.URL.Query().Get("dry_run") == "1"
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" && !dry {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	c, env, code, err := s.drillTarget(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	pf, err := chaos.Check(ctx, env, c, req)
	cancel()
	if err != nil {
		writeErr(w, http.StatusBadGateway, fmt.Errorf("preflight: %w", err))
		return
	}
	if dry {
		writeJSON(w, http.StatusOK, map[string]any{"preflight": pf, "request": req, "four_eyes_required": !c.Chaos.NonProduction})
		return
	}
	if pf.Blocked() {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "preflight blocked: " + strings.Join(pf.Blockers, "; "), "preflight": pf})
		return
	}
	approval, _ := r.Context().Value(approvedKey{}).(string)
	if !c.Chaos.NonProduction && approval == "" {
		// holdForApproval sends the request for approval when two approvers
		// exist; with fewer, a drill on such a cluster cannot run at all.
		writeErr(w, http.StatusForbidden, errors.New("the cluster is not marked chaos.non_production: a failover drill needs four-eyes approval, and fewer than two users can approve"))
		return
	}

	id := newID()
	rep := &chaos.Report{ID: id, Cluster: name, Actor: actor(r), Reason: reason, Approval: approval, Started: time.Now().UTC(), Status: chaos.StatusRunning,
		Scenario: req.Scenario, Request: req, Preflight: pf, Target: pf.Target}
	dctx, dcancel := context.WithCancel(context.Background())
	run := &drillRun{id: id, cancel: dcancel, report: *rep}
	s.drills.mu.Lock()
	if s.drills.runs == nil {
		s.drills.runs = map[string]*drillRun{}
	}
	if _, busy := s.drills.runs[name]; busy {
		s.drills.mu.Unlock()
		dcancel()
		writeErr(w, http.StatusConflict, errors.New("a drill is already running on this cluster"))
		return
	}
	s.drills.runs[name] = run
	s.drills.mu.Unlock()
	save := func(rp chaos.Report) {
		b, _ := json.Marshal(rp)
		if err := s.Store.PutDrill(context.Background(), store.DrillRow{ID: rp.ID, Cluster: name, Scenario: rp.Scenario, Status: rp.Status,
			Actor: rp.Actor, Started: rp.Started, Report: b}); err != nil && s.Log != nil {
			s.Log.Error("drill report not stored", "drill", rp.ID, "err", err)
		}
	}
	save(*rep)
	release := func() {
		dcancel()
		s.drills.mu.Lock()
		if s.drills.runs[name] == run {
			delete(s.drills.runs, name)
		}
		s.drills.mu.Unlock()
	}

	jobReason := reason + " (failover drill " + req.Scenario + ", " + id + ")"
	job, err := s.launchJob(r.Context(), actor(r), "drill", name, 0, jobReason, func(_ context.Context, emit func(orchestrator.Event)) (string, error) {
		defer release()
		d := &chaos.Drill{Env: env, Cluster: c, Request: req, Report: rep,
			OnEvent: func(e chaos.Event) {
				st := orchestrator.OK
				if e.Stage == "error" || strings.HasPrefix(e.Detail, "FAILED") || e.Stage == "safety-stop" {
					st = orchestrator.Failed
				}
				emit(orchestrator.Event{Time: e.Time, Stage: "drill " + e.Stage, Node: e.Node, Status: st, Detail: e.Detail})
			},
			OnUpdate: func(rp chaos.Report) {
				if rp.Status != chaos.StatusRunning {
					return // shown once it is stored, as a list and a new drill see it
				}
				s.drills.mu.Lock()
				run.report = rp
				s.drills.mu.Unlock()
			},
		}
		final := d.Run(dctx)
		save(*final)
		_ = s.Store.Audit(context.Background(), rep.Actor, "drill.report", name, drillSummary(final))
		if final.Status != chaos.StatusPassed {
			return final.NewLeader, errors.New(drillSummary(final))
		}
		return final.NewLeader, nil
	})
	var busy errBusy
	if errors.As(err, &busy) {
		release()
		rep.Status, rep.Error, rep.Finished = chaos.StatusError, err.Error(), time.Now().UTC()
		save(*rep)
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "job": busy.job})
		return
	}
	s.drills.mu.Lock()
	run.job = job
	s.drills.mu.Unlock()
	w.Header().Set("Location", "/api/v1/jobs/"+job)
	writeJSON(w, http.StatusAccepted, map[string]any{"job": job, "drill": id, "preflight": pf})
}

func drillSummary(r *chaos.Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "drill %s %s on %s: %s", r.ID, r.Scenario, r.Target, r.Status)
	if r.RTOSeconds != nil {
		fmt.Fprintf(&b, ", RTO %.1f s", *r.RTOSeconds)
		if r.SLA.RTOSeconds > 0 {
			fmt.Fprintf(&b, " (SLA %d s)", r.SLA.RTOSeconds)
		}
	}
	if r.RPOBytes != nil {
		fmt.Fprintf(&b, ", RPO %d bytes", *r.RPOBytes)
		if r.SLA.RPOBytes != nil {
			fmt.Fprintf(&b, " (SLA %d)", *r.SLA.RPOBytes)
		}
	}
	if r.Error != "" {
		b.WriteString(": " + r.Error)
	} else if len(r.Findings) > 0 && r.Status != chaos.StatusPassed {
		b.WriteString(": " + r.Findings[0])
	}
	return b.String()
}

// stopDrill is the safety stop: the fault is taken back at once.
func (s *Server) stopDrill(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	run, _, ok := s.drills.get(name)
	if !ok {
		writeErr(w, http.StatusConflict, errors.New("no drill is running on this cluster"))
		return
	}
	run.cancel()
	_ = s.Store.Audit(r.Context(), actor(r), "drill.stop", name, "safety stop of drill "+run.id)
	writeJSON(w, http.StatusAccepted, map[string]string{"stopping": run.id, "job": run.job})
}

// drillReport returns the live report of the running drill or a stored one.
func (s *Server) drillReport(r *http.Request) (chaos.Report, int, error) {
	name, id := r.PathValue("name"), r.PathValue("id")
	if run, live, ok := s.drills.get(name); ok && run.id == id {
		return live, 0, nil
	}
	row, err := s.Store.GetDrill(r.Context(), name, id)
	if errors.Is(err, store.ErrNotFound) {
		return chaos.Report{}, http.StatusNotFound, errors.New("no such drill")
	}
	if err != nil {
		return chaos.Report{}, http.StatusInternalServerError, err
	}
	var rep chaos.Report
	if err := json.Unmarshal(row.Report, &rep); err != nil {
		return rep, http.StatusInternalServerError, err
	}
	if rep.Status == chaos.StatusRunning {
		rep.Status = "interrupted"
	}
	return rep, 0, nil
}

func (s *Server) getDrill(w http.ResponseWriter, r *http.Request) {
	rep, code, err := s.drillReport(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// exportDrill downloads the report (format=md, default, or json).
func (s *Server) exportDrill(w http.ResponseWriter, r *http.Request) {
	rep, code, err := s.drillReport(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	file := "drill-" + rep.Cluster + "-" + rep.Started.Format("20060102-150405") + "-" + rep.ID
	switch r.URL.Query().Get("format") {
	case "", "md", "markdown":
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="`+file+`.md"`)
		_, _ = io.WriteString(w, rep.Markdown())
	case "json":
		w.Header().Set("Content-Disposition", `attachment; filename="`+file+`.json"`)
		writeJSON(w, http.StatusOK, rep)
	default:
		writeErr(w, http.StatusBadRequest, errors.New("format must be md or json"))
	}
}

// ---- live environment ---------------------------------------------------------

// liveDrillEnv implements chaos.Env with the Patroni REST API, HAProxy's
// stats page and the agents.
type liveDrillEnv struct {
	c       *spec.Cluster
	conn    *orchestrator.Conn
	api     orchestrator.PatroniAPI
	secrets map[string]string
}

func newLiveDrillEnv(c *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string) *liveDrillEnv {
	var api orchestrator.PatroniAPI = conn.Patroni
	if api == nil {
		api = &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: secrets["patroni_rest"]}
	}
	return &liveDrillEnv{c: c, conn: conn, api: api, secrets: secrets}
}

func (e *liveDrillEnv) server(name string) (spec.Server, error) {
	for _, s := range e.c.Servers {
		if s.Name == name {
			return s, nil
		}
	}
	return spec.Server{}, fmt.Errorf("no server %q", name)
}

func (e *liveDrillEnv) base(s spec.Server) string {
	return fmt.Sprintf("https://%s:%d", s.IP, e.c.Network.Ports.PatroniAPI)
}

// Members asks the database servers in order, avoid last: during a network
// cut the isolated primary's view is stale.
func (e *liveDrillEnv) Members(ctx context.Context, avoid string) (*patroni.Cluster, error) {
	dbs := e.c.With(spec.RoleDB)
	slices.SortStableFunc(dbs, func(a, b spec.Server) int {
		switch {
		case a.Name == avoid && b.Name != avoid:
			return 1
		case b.Name == avoid && a.Name != avoid:
			return -1
		}
		return 0
	})
	var last error = errors.New("no database server")
	for _, s := range dbs {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		cl, err := e.api.Cluster(cctx, e.base(s))
		cancel()
		if err == nil {
			return cl, nil
		}
		last = err
	}
	return nil, last
}

func (e *liveDrillEnv) get(ctx context.Context, node, path string) ([]byte, error) {
	s, err := e.server(node)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	code, body, err := e.conn.Probe.Get(cctx, e.base(s)+path)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK && code != http.StatusServiceUnavailable { // /patroni answers 503 when PostgreSQL is down
		return nil, fmt.Errorf("patroni %s on %s: HTTP %d", path, node, code)
	}
	return body, nil
}

// WAL reads GET /patroni.
func (e *liveDrillEnv) WAL(ctx context.Context, node string) (chaos.WALStatus, error) {
	body, err := e.get(ctx, node, "/patroni")
	if err != nil {
		return chaos.WALStatus{}, err
	}
	return parsePatroniStatus(body)
}

func parsePatroniStatus(body []byte) (chaos.WALStatus, error) {
	var raw struct {
		chaos.WALStatus
		XLog struct {
			Location         uint64 `json:"location"`
			ReceivedLocation uint64 `json:"received_location"`
			ReplayedLocation uint64 `json:"replayed_location"`
		} `json:"xlog"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return chaos.WALStatus{}, fmt.Errorf("patroni status: %w", err)
	}
	w := raw.WALStatus
	w.Location, w.ReplayedLocation = raw.XLog.Location, raw.XLog.ReplayedLocation
	if !w.Primary() {
		w.Location = raw.XLog.ReceivedLocation
	}
	w.Read = time.Now().UTC()
	return w, nil
}

// History reads GET /history: [[timeline, lsn, reason, time, new leader], ...].
func (e *liveDrillEnv) History(ctx context.Context, node string) ([]chaos.HistoryEntry, error) {
	body, err := e.get(ctx, node, "/history")
	if err != nil {
		return nil, err
	}
	return parsePatroniHistory(body)
}

func parsePatroniHistory(body []byte) ([]chaos.HistoryEntry, error) {
	var raw [][]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("patroni history: %w", err)
	}
	var out []chaos.HistoryEntry
	for _, row := range raw {
		if len(row) < 2 {
			continue
		}
		tl, ok1 := row[0].(float64)
		lsn, ok2 := row[1].(float64)
		if !ok1 || !ok2 {
			continue
		}
		h := chaos.HistoryEntry{Timeline: int(tl), LSN: uint64(lsn)}
		if len(row) > 2 {
			h.Reason, _ = row[2].(string)
		}
		if len(row) > 3 {
			h.Time, _ = row[3].(string)
		}
		if len(row) > 4 {
			h.Leader, _ = row[4].(string)
		}
		out = append(out, h)
	}
	return out, nil
}

// RW reads pg_rw from HAProxy's stats page on every load balancer.
func (e *liveDrillEnv) RW(ctx context.Context, skip string) ([]chaos.RWView, error) {
	if e.conn.HTTP == nil {
		return nil, errors.New("no HTTP client for the HAProxy stats page")
	}
	var out []chaos.RWView
	for _, s := range e.c.With(spec.RoleLB) {
		if s.Name == skip {
			continue
		}
		v := chaos.RWView{LB: s.Name}
		url := "https://" + s.IP + ":" + strconv.Itoa(e.c.Network.Ports.HAStats) + "/stats;csv"
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		req, err := http.NewRequestWithContext(cctx, http.MethodGet, url, nil)
		if err == nil {
			req.SetBasicAuth("admin", e.secrets["haproxy_stats"])
			var resp *http.Response
			if resp, err = e.conn.HTTP.Do(req); err == nil {
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					err = fmt.Errorf("HTTP %d", resp.StatusCode)
				} else {
					v.Up = chaos.PgRWUp(body)
				}
			}
		}
		cancel()
		if err != nil {
			v.Err = err.Error()
		}
		out = append(out, v)
	}
	return out, nil
}

// chaosNode is implemented by *agent.Client.
type chaosNode interface {
	ChaosInject(ctx context.Context, req agent.ChaosRequest) (*agent.ChaosState, error)
	ChaosUndo(ctx context.Context) (*agent.ChaosState, error)
}

func (e *liveDrillEnv) node(name string) (chaosNode, error) {
	n, ok := e.conn.Nodes[name].(chaosNode)
	if !ok {
		return nil, fmt.Errorf("the agent of %s cannot inject drill faults", name)
	}
	return n, nil
}

func (e *liveDrillEnv) Inject(ctx context.Context, node string, req agent.ChaosRequest) error {
	n, err := e.node(node)
	if err != nil {
		return err
	}
	_, err = n.ChaosInject(ctx, req)
	return err
}

func (e *liveDrillEnv) Undo(ctx context.Context, node string) error {
	n, err := e.node(node)
	if err != nil {
		return err
	}
	_, err = n.ChaosUndo(ctx)
	return err
}
