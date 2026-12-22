package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/readiness"
)

// MonitoringURLs are the services next to the controller. Empty fields mean
// the addresses of deploy/controller/docker-compose.yml.
type MonitoringURLs struct {
	Metrics string // VictoriaMetrics
	Rules   string // vmalert
	Alerts  string // Alertmanager
	Logs    string // Loki; empty: the cluster's controller server, over TLS
}

func (m MonitoringURLs) metrics() string {
	if m.Metrics != "" {
		return m.Metrics
	}
	return "http://127.0.0.1:8428"
}

func (m MonitoringURLs) rules() string {
	if m.Rules != "" {
		return m.Rules
	}
	return "http://127.0.0.1:8880"
}

// defaultAlertsURL is a variable so that tests cannot reach an Alertmanager
// that happens to run on the same machine.
var defaultAlertsURL = "http://127.0.0.1:9093"

func (m MonitoringURLs) alerts() string {
	if m.Alerts != "" {
		return m.Alerts
	}
	return defaultAlertsURL
}

// promPaths are the read-only parts of the Prometheus API that a cluster
// offers: enough for Grafana's Prometheus data source and for the
// federation of another Prometheus.
var promPaths = regexp.MustCompile(`^(federate|api/v1/(query|query_range|series|labels|label/[a-zA-Z_][a-zA-Z0-9_]*/values|metadata|status/buildinfo))$`)

// getPrometheus passes a query on to VictoriaMetrics, limited to the series
// of one cluster: extra_label makes the database add the cluster to every
// selector, whatever the query says.
func (s *Server) getPrometheus(w http.ResponseWriter, r *http.Request) {
	name, path := r.PathValue("name"), r.PathValue("path")
	if !promPaths.MatchString(path) {
		writeErr(w, http.StatusNotFound, errors.New("not a readable part of the Prometheus API"))
		return
	}
	if _, err := s.Store.GetCluster(r.Context(), name); err != nil {
		writeStoreErr(w, err)
		return
	}
	q := r.URL.Query()
	for k := range q {
		if strings.HasPrefix(k, "extra_") {
			q.Del(k) // extra_label, extra_filters and extra_filters[] would widen the scope
		}
	}
	q.Set("extra_label", "cluster="+name)
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.MonitoringURLs.metrics()+"/"+path+"?"+q.Encode(), nil)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		writeErr(w, http.StatusBadGateway, errors.New("VictoriaMetrics does not answer"))
		return
	}
	defer res.Body.Close()
	w.Header().Set("Content-Type", res.Header.Get("Content-Type"))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(res.StatusCode)
	_, _ = io.Copy(w, res.Body)
}

// instant runs one query for a cluster and returns a value per value of the
// label by ("" for a query with a single result).
func (s *Server) instant(ctx context.Context, cluster, query, by string) (map[string]float64, error) {
	q := url.Values{"query": {query}, "extra_label": {"cluster=" + cluster}}
	var res struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := getJSON(ctx, s.MonitoringURLs.metrics()+"/api/v1/query?"+q.Encode(), &res); err != nil {
		return nil, err
	}
	out := map[string]float64{}
	for _, r := range res.Data.Result {
		str, _ := r.Value[1].(string)
		v, err := strconv.ParseFloat(str, 64)
		if err != nil {
			return nil, err
		}
		out[r.Metric[by]] = v
	}
	return out, nil
}

func getJSON(ctx context.Context, u string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("the monitoring service answers %s", res.Status)
	}
	return json.NewDecoder(io.LimitReader(res.Body, 32<<20)).Decode(v)
}

// ClusterSessions are the live users of a cluster on the first page.
type ClusterSessions struct {
	Clients  int `json:"clients"`  // connections of applications to PgBouncer
	Sessions int `json:"sessions"` // sessions on PostgreSQL without PGForge's own
	Users    int `json:"users"`    // different database users among both
}

// ownRoles are PGForge's roles, as a regular expression for queries.
const ownRoles = "postgres|replicator|rewind_user|pgbouncer_auth|pgforge_monitor|pgforge_move|pgforge_entry_.*"

func (s *Server) clusterSessions(ctx context.Context, cluster string) *ClusterSessions {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	one := func(q string) (int, bool) {
		m, err := s.instant(ctx, cluster, q, "")
		v, ok := m[""]
		return int(v), err == nil && ok
	}
	n, ok := one(`sum(pgforge_pg_sessions{usename!~"` + ownRoles + `"}) or (0 * count(pgforge_pg_answers))`)
	if !ok {
		return nil // not collected yet, or no metrics at all
	}
	out := &ClusterSessions{Sessions: n}
	out.Clients, _ = one(`sum(pgbouncer_pools_client_active_connections{database!="pgbouncer"}) + sum(pgbouncer_pools_client_waiting_connections{database!="pgbouncer"})`)
	out.Users, _ = one(`count(count by (usename) ({__name__=~"pgforge_pg_sessions|pgforge_client_sessions",usename!~"` + ownRoles + `|\\(other\\)"}))`)
	return out
}

// openConversions counts the unfinished table conversions of a cluster. After
// a failover two servers report the same table for some minutes.
func (s *Server) openConversions(ctx context.Context, cluster string) int {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	m, err := s.instant(ctx, cluster, `count(count by (datname, table) (pgforge_convert_running))`, "")
	if err != nil {
		return 0
	}
	return int(m[""])
}

// Alert is one alert that is firing or waiting for its delay.
type Alert struct {
	Name     string            `json:"name"`
	State    string            `json:"state"` // firing | pending
	Severity string            `json:"severity"`
	Cluster  string            `json:"cluster,omitempty"` // empty: about the controller
	Node     string            `json:"node,omitempty"`
	Summary  string            `json:"summary"`
	Since    time.Time         `json:"since"`
	Value    string            `json:"value,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
}

var severityRank = map[string]int{"critical": 0, "warning": 1, "info": 2}

// alerts reads vmalert, worst first. An empty cluster means all.
func (s *Server) alerts(ctx context.Context, cluster string) ([]Alert, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var res struct {
		Data struct {
			Alerts []struct {
				Name        string            `json:"name"`
				State       string            `json:"state"`
				Value       string            `json:"value"`
				Labels      map[string]string `json:"labels"`
				Annotations map[string]string `json:"annotations"`
				ActiveAt    time.Time         `json:"activeAt"`
			} `json:"alerts"`
		} `json:"data"`
	}
	if err := getJSON(ctx, s.MonitoringURLs.rules()+"/api/v1/alerts", &res); err != nil {
		return nil, err
	}
	out := []Alert{}
	for _, a := range res.Data.Alerts {
		if (a.State != "firing" && a.State != "pending") || (cluster != "" && a.Labels["cluster"] != cluster) {
			continue
		}
		x := Alert{Name: a.Name, State: a.State, Severity: a.Labels["severity"], Cluster: a.Labels["cluster"], Node: a.Labels["node"],
			Summary: a.Annotations["summary"], Since: a.ActiveAt, Value: a.Value, Labels: map[string]string{}}
		for k, v := range a.Labels {
			switch k {
			case "alertname", "alertgroup", "severity", "cluster", "node":
			default:
				x.Labels[k] = v
			}
		}
		out = append(out, x)
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.State != b.State {
			return a.State == "firing"
		}
		if severityRank[a.Severity] != severityRank[b.Severity] {
			return severityRank[a.Severity] < severityRank[b.Severity]
		}
		return a.Since.After(b.Since)
	})
	return out, nil
}

// countAlerts asks vmalert, not the ALERTS series: that series is also empty
// when vmalert is down or has no rules, which looks like "no alert".
func (s *Server) countAlerts(ctx context.Context, cluster string) (readiness.Alerts, error) {
	rules, broken, err := s.alertRules(ctx, cluster)
	if err != nil {
		return readiness.Alerts{}, err
	}
	if rules == 0 {
		return readiness.Alerts{}, errors.New("vmalert has no alert rules for this cluster")
	}
	l, err := s.alerts(ctx, cluster)
	if err != nil {
		return readiness.Alerts{}, err
	}
	a := readiness.Alerts{Broken: broken}
	for _, x := range l {
		if x.State != "firing" {
			continue
		}
		a.Firing++
		if x.Severity == "critical" {
			a.Critical++
		}
	}
	return a, nil
}

// getAlerts lists the alerts of every cluster and of the controller that the
// caller may see: those of the controller need a role on all clusters.
func (s *Server) getAlerts(w http.ResponseWriter, r *http.Request) { s.writeAlerts(w, r, "") }

func (s *Server) getClusterAlerts(w http.ResponseWriter, r *http.Request) {
	if _, err := s.Store.GetCluster(r.Context(), r.PathValue("name")); err != nil {
		writeStoreErr(w, err)
		return
	}
	s.writeAlerts(w, r, r.PathValue("name"))
}

func (s *Server) writeAlerts(w http.ResponseWriter, r *http.Request, cluster string) {
	l, err := s.alerts(r.Context(), cluster)
	if err != nil {
		if s.Log != nil {
			s.Log.Warn("read alerts", "err", err)
		}
		writeErr(w, http.StatusBadGateway, errors.New("vmalert does not answer"))
		return
	}
	l = slices.DeleteFunc(l, func(a Alert) bool { return !sees(r, a.Cluster) })
	writeJSON(w, http.StatusOK, map[string]any{"alerts": l})
}

// alertRules counts the alert rules that vmalert has loaded for a cluster,
// and how many of them are broken: never evaluated, or failing.
func (s *Server) alertRules(ctx context.Context, cluster string) (total, broken int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var res struct {
		Data struct {
			Groups []struct {
				Rules []struct {
					Type           string            `json:"type"`
					Labels         map[string]string `json:"labels"`
					LastError      string            `json:"lastError"`
					LastEvaluation time.Time         `json:"lastEvaluation"`
				} `json:"rules"`
			} `json:"groups"`
		} `json:"data"`
	}
	if err := getJSON(ctx, s.MonitoringURLs.rules()+"/api/v1/rules", &res); err != nil {
		return 0, 0, err
	}
	for _, g := range res.Data.Groups {
		for _, r := range g.Rules {
			if r.Type != "alerting" || r.Labels["cluster"] != cluster {
				continue
			}
			total++
			if r.LastError != "" || r.LastEvaluation.IsZero() {
				broken++
			}
		}
	}
	return total, broken, nil
}
