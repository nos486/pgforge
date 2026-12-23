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
	"time"

	"github.com/nos486/pgforge/internal/correlate"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Config-change correlation (plan §8b.6, §8b.8 "a change made performance
// worse"): every finished rollout is stored as an annotation for the panel
// charts and the controller's /metrics; 30 minutes after it finished, a
// before/after report compares latency, TPS, lag, temp files and
// checkpoints. Metrics are read from VictoriaMetrics on the controller host
// through its agent, by catalog series name (internal/correlate).

// correlatedKinds are the job kinds that change PostgreSQL's configuration:
// a rollout of a version, a parameter change set (rollbacks included) and a
// rolling restart that activates pending values.
var correlatedKinds = map[string]bool{"apply": true, "config": true, "restart": true}

// reportGiveUp is how long after an apply the report is retried while the
// metrics cannot be read; after that it is marked failed.
const reportGiveUp = 3 * time.Hour

// seriesNode is what the controller host's agent offers; the
// orchestrator.Node fakes need not implement it.
type seriesNode interface {
	Series(ctx context.Context, req correlate.Request) (*correlate.Result, error)
}

// recordApply stores a finished job as an annotation (and a pending report
// when it succeeded).
func (s *Server) recordApply(j Job, finished time.Time, err error) {
	if !correlatedKinds[j.Kind] && j.Kind != "setup" {
		return
	}
	a := store.Apply{Job: j.ID, Cluster: j.Cluster, Version: j.Version, Kind: j.Kind, Actor: j.Actor, Reason: j.Reason,
		Started: j.Started, Finished: finished, OK: err == nil}
	if err != nil {
		a.Error = err.Error()
	}
	if j.Kind == "setup" { // the version is applied, but there is no "before" to compare
		a.Status = store.ReportSkipped
	}
	if e := s.Store.AddApply(context.Background(), a); e != nil && s.Log != nil {
		s.Log.Warn("could not record the apply for metric correlation", "cluster", j.Cluster, "job", j.ID, "err", e)
	}
}

// storedVersions are the versions a job wrote itself, see noteStored.
type storedVersions []struct {
	cluster  string
	from, to int
}

type storedKey struct{}

// noteStored tells the running job that it stored version to on top of from.
// When the job succeeds the nodes run the new version if they ran from.
func noteStored(ctx context.Context, cluster string, from, to int) {
	if l, ok := ctx.Value(storedKey{}).(*storedVersions); ok {
		*l = append(*l, struct {
			cluster  string
			from, to int
		}{cluster, from, to})
	}
}

// runsNow is appliedVersion with the versions that the running job has brought
// the servers to; they count as applied only when it succeeds.
func (s *Server) runsNow(ctx context.Context, cluster string) (int, error) {
	v, err := s.appliedVersion(ctx, cluster)
	if l, ok := ctx.Value(storedKey{}).(*storedVersions); ok && err == nil {
		for _, n := range *l {
			if n.cluster == cluster && n.from == v {
				v = n.to
			}
		}
	}
	return v, err
}

// roleStored records the version of a DR role change as applied when the one
// before it was, without waiting for the end of the job. The servers have the
// new role already, and a job that fails after this point, or a restart, must
// not leave the old role as what they run.
func (s *Server) roleStored(ctx context.Context, cluster string, from, to int) {
	if err := s.Store.LinkApplied(context.WithoutCancel(ctx), cluster, from, to); err != nil && s.Log != nil {
		s.Log.Warn("could not record the applied version", "cluster", cluster, "version", to, "err", err)
	}
}

func (s *Server) linkApplied(l storedVersions) {
	for _, v := range l {
		if err := s.Store.LinkApplied(context.Background(), v.cluster, v.from, v.to); err != nil && s.Log != nil {
			s.Log.Warn("could not record the applied version", "cluster", v.cluster, "version", v.to, "err", err)
		}
	}
}

// metricsSource returns a fetcher that runs catalog series through the
// agent on the cluster's controller server.
func (s *Server) metricsSource(ctx context.Context, c *spec.Cluster) (correlate.Fetcher, error) {
	if s.Connect == nil {
		return nil, errors.New("agent connections are not configured")
	}
	ctrl := c.With(spec.RoleController)
	if len(ctrl) == 0 {
		return nil, errors.New("the cluster has no controller server (it hosts VictoriaMetrics)")
	}
	conn, _, err := s.connect(ctx, c)
	if err != nil {
		return nil, err
	}
	n, ok := conn.Nodes[ctrl[0].Name].(seriesNode)
	if !ok {
		return nil, fmt.Errorf("the agent on %s cannot query VictoriaMetrics", ctrl[0].Name)
	}
	return n.Series, nil
}

func (s *Server) loadSpec(ctx context.Context, name string) (*spec.Cluster, error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	return c, err
}

// correlationReport builds the before/after report of one apply.
func (s *Server) correlationReport(ctx context.Context, a store.Apply) (correlate.Report, error) {
	c, err := s.loadSpec(ctx, a.Cluster)
	if err != nil {
		return correlate.Report{}, err
	}
	fetch, err := s.metricsSource(ctx, c)
	if err != nil {
		return correlate.Report{}, err
	}
	rep := correlate.Build(ctx, fetch, a.Cluster, a.Started, a.Finished)
	if rep.Failed() {
		msg := "no series could be read"
		if len(rep.Lines) > 0 {
			msg = rep.Lines[0].Error
		}
		return rep, errors.New(msg)
	}
	others, err := s.Store.Applies(ctx, a.Cluster, rep.Before.From, rep.After.To, 50)
	if err == nil {
		for _, o := range others {
			if o.Job != a.Job {
				rep.Overlaps = append(rep.Overlaps, o.Version)
			}
		}
		sort.Ints(rep.Overlaps)
		if len(rep.Overlaps) > 0 {
			rep.Note = "other rollouts ran inside the compared windows; the difference mixes their effects"
		}
	}
	return rep, nil
}

// RunCorrelation writes the reports that are due.
func (s *Server) RunCorrelation(ctx context.Context) {
	now := s.now()
	due, err := s.Store.DueApplies(ctx, now.Add(-correlate.AfterSpan))
	if err != nil {
		s.Log.Warn("correlation", "err", err)
		return
	}
	for _, a := range due {
		rctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		rep, err := s.correlationReport(rctx, a)
		cancel()
		switch {
		case err == nil:
			b, _ := json.Marshal(rep)
			err = s.Store.SetApplyReport(ctx, a.Job, store.ReportDone, b, "")
			if err == nil && len(rep.Regressions) > 0 {
				_ = s.Store.Audit(ctx, "correlation", "config.regression", a.Cluster,
					fmt.Sprintf("version %d (job %s): worse after the change: %s", a.Version, a.Job, strings.Join(rep.Regressions, ", ")))
			}
		case errors.Is(err, store.ErrNotFound) || now.Sub(a.Finished) > reportGiveUp:
			err = s.Store.SetApplyReport(ctx, a.Job, store.ReportFailed, nil, err.Error())
		default:
			err = s.Store.SetApplyReport(ctx, a.Job, "", nil, "retrying: "+err.Error())
		}
		if err != nil {
			s.Log.Warn("correlation", "cluster", a.Cluster, "job", a.Job, "err", err)
		}
	}
}

// CorrelateLoop writes due reports until ctx ends.
func (s *Server) CorrelateLoop(ctx context.Context, every time.Duration) {
	if every <= 0 {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.RunCorrelation(ctx)
		}
	}
}

// getCorrelation lists a cluster's rollouts with their reports, newest first.
func (s *Server) getCorrelation(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if _, err := s.Store.GetCluster(r.Context(), name); err != nil {
		writeStoreErr(w, err)
		return
	}
	limit := 50
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 && v <= 500 {
		limit = v
	}
	l, err := s.Store.Applies(r.Context(), name, time.Time{}, time.Time{}, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"applies": l, "catalog": correlate.Catalog,
		"before_minutes": int(correlate.BeforeSpan.Minutes()), "after_minutes": int(correlate.AfterSpan.Minutes()),
		"settle_minutes": int(correlate.Settle.Minutes()), "threshold_pct": correlate.Threshold,
	})
}

func (s *Server) getCorrelationOne(w http.ResponseWriter, r *http.Request) {
	a, err := s.Store.GetApply(r.Context(), r.PathValue("name"), r.PathValue("job"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

// parseTime accepts unix seconds or RFC 3339.
func parseTime(v string, def time.Time) (time.Time, error) {
	if v == "" {
		return def, nil
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		return time.Unix(n, 0).UTC(), nil
	}
	return time.Parse(time.RFC3339, v)
}

// SeriesData is one chart of the metrics endpoint.
type SeriesData struct {
	correlate.Series
	Points []correlate.Point `json:"points"`
	Error  string            `json:"error,omitempty"`
}

// getMetrics returns catalog series for the panel charts with the
// rollouts in range as annotations. Query: series=a,b (default all),
// from/to (unix seconds or RFC 3339, default the last 6 hours), step
// (seconds, default about 300 points).
func (s *Server) getMetrics(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	q := r.URL.Query()
	now := s.now().UTC()
	to, err := parseTime(q.Get("to"), now)
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("to: %w", err))
		return
	}
	from, err := parseTime(q.Get("from"), to.Add(-6*time.Hour))
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("from: %w", err))
		return
	}
	step := int(to.Sub(from).Seconds()) / 300
	if v := q.Get("step"); v != "" {
		if step, err = strconv.Atoi(v); err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("step: %w", err))
			return
		}
	}
	step = max(step-step%correlate.MinStep, correlate.MinStep)
	var names []string
	if v := q.Get("series"); v != "" {
		names = strings.Split(v, ",")
	} else {
		for _, sr := range correlate.Catalog {
			names = append(names, sr.Name)
		}
	}
	var reqs []correlate.Request
	for _, n := range names {
		req := correlate.Request{Series: strings.TrimSpace(n), Cluster: name, Start: from.Unix(), End: to.Unix(), Step: step}
		if err := req.Check(); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		reqs = append(reqs, req)
	}
	c, err := s.loadSpec(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	ann, err := s.Store.Applies(r.Context(), name, from, to, 500)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for i := range ann {
		ann[i].Report = nil // the list is for chart markers; the report has its own endpoint
	}
	out := map[string]any{"from": from, "to": to, "step": step, "annotations": ann}
	fetch, err := s.metricsSource(r.Context(), c)
	if err != nil {
		out["error"] = err.Error()
		out["series"] = []SeriesData{}
		writeJSON(w, http.StatusOK, out)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	series := make([]SeriesData, len(reqs))
	done := make(chan struct{}, len(reqs))
	for i, req := range reqs {
		go func() {
			defer func() { done <- struct{}{} }()
			sr, _ := correlate.Find(req.Series)
			series[i] = SeriesData{Series: sr, Points: []correlate.Point{}}
			res, err := fetch(ctx, req)
			if err != nil {
				series[i].Error = err.Error()
				return
			}
			series[i].Points = res.Points
		}()
	}
	for range reqs {
		<-done
	}
	out["series"] = series
	writeJSON(w, http.StatusOK, out)
}

// writeCorrelationMetrics adds the annotation series to /metrics: the last
// applied version and when it finished (for Grafana or vmalert
// annotations), and how many series got worse in the newest report.
func (s *Server) writeCorrelationMetrics(ctx context.Context, w http.ResponseWriter) {
	applied, reported, err := s.Store.LatestApplies(ctx)
	if err != nil {
		return
	}
	names := func(m map[string]store.Apply) []string {
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		sort.Strings(out)
		return out
	}
	fmt.Fprint(w, "# HELP pgforge_config_applied_version Version of the newest successful configuration rollout.\n# TYPE pgforge_config_applied_version gauge\n")
	for _, c := range names(applied) {
		fmt.Fprintf(w, "pgforge_config_applied_version{cluster=%q} %d\n", c, applied[c].Version)
	}
	fmt.Fprint(w, "# HELP pgforge_config_applied_timestamp_seconds When the newest successful configuration rollout finished.\n# TYPE pgforge_config_applied_timestamp_seconds gauge\n")
	for _, c := range names(applied) {
		fmt.Fprintf(w, "pgforge_config_applied_timestamp_seconds{cluster=%q} %d\n", c, applied[c].Finished.Unix())
	}
	fmt.Fprint(w, "# HELP pgforge_config_change_regressions Series that got worse in the newest before/after report.\n# TYPE pgforge_config_change_regressions gauge\n")
	for _, c := range names(reported) {
		var rep correlate.Report
		_ = json.Unmarshal(reported[c].Report, &rep)
		fmt.Fprintf(w, "pgforge_config_change_regressions{cluster=%q,version=\"%d\"} %d\n", c, reported[c].Version, len(rep.Regressions))
	}
}
