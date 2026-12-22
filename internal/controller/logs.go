package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
)

// LogLine is one line of the central logs.
type LogLine struct {
	Time    time.Time `json:"time"`
	Node    string    `json:"node"`
	Service string    `json:"service"`
	Line    string    `json:"line"`
	ns      int64
}

type logQuery struct {
	Service, Node, Text string
	Problems            bool
	Start, End          time.Time
	Limit               int
}

const maxLogMinutes = 31 * 24 * 60

// problemRE finds lines that report trouble, in the words of PostgreSQL,
// Patroni, etcd, HAProxy and the others.
const problemRE = `(?i)\b(error|fatal|panic|critical|warn|warning|failed|failure|is down)\b`

// selectors are the LogQL queries of a search. A service writes into files
// under /app/<service>/logs, to its container's output, or both, and one
// selector cannot match either of two labels. The cluster label is always
// set here: a caller cannot pass LogQL.
func (q logQuery) selectors(cluster string, ids []string) []string {
	match := []string{"cluster=" + strconv.Quote(cluster)}
	if q.Node != "" {
		match = append(match, "host="+strconv.Quote(q.Node))
	}
	filter := ""
	if q.Text != "" {
		filter += " |~ " + strconv.Quote("(?i)"+regexp.QuoteMeta(q.Text))
	}
	if q.Problems {
		filter += " |~ " + strconv.Quote(problemRE)
	}
	sel := func(m ...string) string {
		return "{" + strings.Join(append(slices.Clone(match), m...), ",") + "}" + filter
	}
	if q.Service == "" {
		return []string{sel()}
	}
	out := []string{sel("component=" + strconv.Quote(q.Service))}
	if len(ids) > 0 {
		out = append(out, sel("container_id=~"+strconv.Quote(strings.Join(ids, "|"))))
	}
	return out
}

// containerNames maps the container ids of a cluster in a time range to names.
func (s *Server) containerNames(ctx context.Context, cluster string, start, end time.Time) map[string]string {
	secs := int(end.Sub(start).Seconds()) + 300
	q := url.Values{"query": {fmt.Sprintf("last_over_time(pgforge_container_info[%ds])", secs)}, "time": {strconv.FormatInt(end.Unix(), 10)}, "extra_label": {"cluster=" + cluster}}
	var res struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	out := map[string]string{}
	if err := getJSON(ctx, s.MonitoringURLs.metrics()+"/api/v1/query?"+q.Encode(), &res); err != nil {
		return out // the lines are still shown, with "docker" as their service
	}
	for _, r := range res.Data.Result {
		out[r.Metric["id"]] = r.Metric["container"]
	}
	return out
}

// loki returns the address of a cluster's Loki and a client for it.
func (s *Server) loki(ctx context.Context, c *spec.Cluster) (string, *http.Client, error) {
	if s.MonitoringURLs.Logs != "" {
		return s.MonitoringURLs.Logs, http.DefaultClient, nil
	}
	ctrl := c.With(spec.RoleController)
	if len(ctrl) == 0 || s.Connect == nil {
		return "", nil, errors.New("the cluster has no controller server")
	}
	conn, _, err := s.connect(ctx, c)
	if err != nil {
		return "", nil, err
	}
	if conn.HTTP == nil {
		return "", nil, errors.New("no client certificate for Loki")
	}
	return fmt.Sprintf("https://%s:%d", ctrl[0].IP, spec.LokiPort), conn.HTTP, nil
}

func (s *Server) searchLogs(ctx context.Context, c *spec.Cluster, q logQuery) (lines []LogLine, more bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	base, hc, err := s.loki(ctx, c)
	if err != nil {
		return nil, false, err
	}
	names := s.containerNames(ctx, c.Name, q.Start, q.End)
	var ids []string
	for _, id := range slices.Sorted(maps.Keys(names)) {
		if names[id] == q.Service {
			ids = append(ids, id)
		}
	}
	lines = []LogLine{}
	for _, sel := range q.selectors(c.Name, ids) {
		v := url.Values{"query": {sel}, "direction": {"backward"}, "limit": {strconv.Itoa(q.Limit)},
			"start": {strconv.FormatInt(q.Start.UnixNano(), 10)}, "end": {strconv.FormatInt(q.End.UnixNano(), 10)}}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/loki/api/v1/query_range?"+v.Encode(), nil)
		if err != nil {
			return nil, false, err
		}
		res, err := hc.Do(req)
		if err != nil {
			return nil, false, errors.New("Loki does not answer. If the logs were just turned on, apply the cluster first")
		}
		var body struct {
			Data struct {
				Result []struct {
					Stream map[string]string `json:"stream"`
					Values [][]string        `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if res.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(io.LimitReader(res.Body, 500))
			res.Body.Close()
			return nil, false, fmt.Errorf("Loki answers %s: %s", res.Status, strings.TrimSpace(string(b)))
		}
		err = json.NewDecoder(io.LimitReader(res.Body, 64<<20)).Decode(&body)
		res.Body.Close()
		if err != nil {
			return nil, false, err
		}
		n := 0
		for _, st := range body.Data.Result {
			if st.Stream["cluster"] != c.Name {
				continue
			}
			service := st.Stream["component"]
			if name := names[st.Stream["container_id"]]; name != "" {
				service = name
			}
			for _, x := range st.Values {
				if len(x) < 2 {
					continue
				}
				ns, err := strconv.ParseInt(x[0], 10, 64)
				if err != nil {
					continue
				}
				n++
				lines = append(lines, LogLine{Time: time.Unix(0, ns).UTC(), Node: st.Stream["host"], Service: service, Line: strings.TrimRight(x[1], "\r\n"), ns: ns})
			}
		}
		more = more || n >= q.Limit
	}
	slices.SortStableFunc(lines, func(a, b LogLine) int { return int(min(1, max(-1, b.ns-a.ns))) })
	if len(lines) > q.Limit {
		lines, more = lines[:q.Limit], true
	}
	return lines, more, nil
}

var serviceName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

func (s *Server) getLogs(w http.ResponseWriter, r *http.Request) {
	c, err := s.loadSpec(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	bad := func(format string, a ...any) { writeErr(w, http.StatusBadRequest, fmt.Errorf(format, a...)) }
	v := r.URL.Query()
	q := logQuery{Service: v.Get("service"), Node: v.Get("node"), Text: v.Get("text"), Problems: v.Get("problems") == "1", Limit: 300, End: time.Now()}
	if q.Service != "" && !serviceName.MatchString(q.Service) {
		bad("service is not a valid name")
		return
	}
	if q.Node != "" && !slices.ContainsFunc(c.Servers, func(x spec.Server) bool { return x.Name == q.Node }) {
		bad("the cluster has no server %q", q.Node)
		return
	}
	if len(q.Text) > 500 {
		bad("text has at most 500 characters")
		return
	}
	minutes := 60
	for name, to := range map[string]struct {
		v   *int
		max int
	}{"minutes": {&minutes, maxLogMinutes}, "limit": {&q.Limit, 2000}} {
		if t := v.Get(name); t != "" {
			n, err := strconv.Atoi(t)
			if err != nil || n < 1 || n > to.max {
				bad("%s must be between 1 and %d", name, to.max)
				return
			}
			*to.v = n
		}
	}
	if t := v.Get("end"); t != "" {
		if q.End, err = time.Parse(time.RFC3339Nano, t); err != nil {
			bad("end must be an RFC 3339 time")
			return
		}
	}
	q.Start = q.End.Add(-time.Duration(minutes) * time.Minute)
	set, nodes := c.Monitoring.Loki, []string{}
	for _, x := range c.Servers {
		nodes = append(nodes, x.Name)
	}
	if !set.Enabled {
		writeJSON(w, http.StatusOK, map[string]any{"settings": set, "nodes": nodes, "lines": []LogLine{}, "more": false})
		return
	}
	lines, more, err := s.searchLogs(r.Context(), c, q)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"settings": set, "nodes": nodes, "lines": lines, "more": more})
}

// putLogSettings stores the settings of the central logs. Starting Loki and
// the log shippers needs certificates and containers, so an Apply does that.
func (s *Server) putLogSettings(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var in struct {
		Enabled         bool `json:"enabled"`
		RetentionDays   int  `json:"retention_days"`
		IngestionRateMB int  `json:"ingestion_rate_mb"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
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
	c.Monitoring.Loki = spec.LokiSettings{Enabled: in.Enabled, RetentionDays: in.RetentionDays, IngestionRateMB: in.IngestionRateMB}
	text, err := yaml.Marshal(c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// Read again, so that the defaults of a newly enabled part are filled in.
	if c, _, err = parseSpec(strings.NewReader(string(text))); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if rep := s.report(r.Context(), c); rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	version, err := s.Store.PutCluster(r.Context(), name, string(text), row.Version, actor(r), reason)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if err := s.storeSecretsFor(r.Context(), name, c); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "settings": c.Monitoring.Loki, "next": "apply the cluster to start or change the central logs"})
}
