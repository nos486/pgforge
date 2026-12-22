// Package correlate ties configuration changes to the cluster's metrics
// (plan §8b.6, §8b.8): a fixed catalog of PromQL series per cluster, a
// VictoriaMetrics query_range client, and the before/after comparison that
// the controller writes 30 minutes after every apply.
//
// The catalog is shared by the controller (which decides what to compare)
// and the agent on the controller host (which runs the queries against the
// local VictoriaMetrics), so a request names a series, never a raw query.
package correlate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Better says which direction of change is an improvement.
const (
	Lower  = "lower"  // latency, lag, temp files, requested checkpoints
	Higher = "higher" // not used by the defaults; kept for completeness
	Info   = ""       // workload, not judged (TPS, timed checkpoints)
)

// Verdicts of one series in a report.
const (
	Better        = "better"
	Worse         = "worse"
	Unchanged     = "unchanged"
	Informational = "info"
	NoData        = "no_data"
)

// Series is one fixed chart/comparison. Query holds $C where the cluster
// label matcher goes ({cluster="name"}).
type Series struct {
	Name   string  `json:"name"`
	Title  string  `json:"title"`
	Unit   string  `json:"unit"`
	Better string  `json:"better,omitempty"`
	Floor  float64 `json:"floor,omitempty"` // smallest absolute change that counts
	Query  string  `json:"-"`
}

// Catalog lists the series in display order. The metric names are those of
// postgres_exporter (with --collector.stat_checkpointer for PostgreSQL 17+)
// and pgbouncer_exporter as deployed by PGForge.
var Catalog = []Series{
	{Name: "latency", Title: "Mean query time (PgBouncer)", Unit: "ms", Better: Lower, Floor: 0.5,
		Query: `1000 * sum(rate(pgbouncer_stats_queries_duration_seconds_total$C[5m])) / sum(rate(pgbouncer_stats_queries_pooled_total$C[5m]))`},
	{Name: "tps", Title: "Transactions per second", Unit: "tx/s", Better: Info,
		Query: `sum(rate(pg_stat_database_xact_commit$C[5m])) + sum(rate(pg_stat_database_xact_rollback$C[5m]))`},
	{Name: "lag", Title: "Replication lag (worst replica)", Unit: "s", Better: Lower, Floor: 1,
		Query: `max(pg_replication_lag_seconds$C)`},
	{Name: "temp_files", Title: "Temporary files", Unit: "files/min", Better: Lower, Floor: 0.5,
		Query: `60 * sum(rate(pg_stat_database_temp_files$C[5m]))`},
	{Name: "temp_bytes", Title: "Temporary file bytes", Unit: "bytes/s", Better: Lower, Floor: 1 << 20,
		Query: `sum(rate(pg_stat_database_temp_bytes$C[5m]))`},
	{Name: "checkpoints_req", Title: "Requested checkpoints", Unit: "per hour", Better: Lower, Floor: 1,
		Query: `3600 * (sum(rate(pg_stat_checkpointer_num_requested_total$C[5m])) or sum(rate(pg_stat_bgwriter_checkpoints_req_total$C[5m])))`},
	{Name: "checkpoints_timed", Title: "Timed checkpoints", Unit: "per hour", Better: Info,
		Query: `3600 * (sum(rate(pg_stat_checkpointer_num_timed_total$C[5m])) or sum(rate(pg_stat_bgwriter_checkpoints_timed_total$C[5m])))`},
}

// Status lists series that the panel overview and the storage page read but that are not
// charted or compared after a change: the alerts vmalert writes back to
// VictoriaMetrics as ALERTS. $L stands for the bare cluster matcher
// (cluster="name") inside a selector that has other matchers.
var Status = []Series{
	{Name: "alerts_firing", Title: "Firing alerts", Unit: "alerts",
		Query: `count(ALERTS{alertstate="firing",$L})`},
	{Name: "alerts_critical", Title: "Firing critical alerts", Unit: "alerts",
		Query: `count(ALERTS{alertstate="firing",severity="critical",$L})`},
	{Name: "disk_data", Title: "Used space of the data disk", Unit: "ratio",
		Query: `max(pgforge_diskguard_used_ratio{path="/app/postgres/data/pgdata",$L})`},
}

// Find returns a catalog or status series by name.
func Find(name string) (Series, bool) {
	for _, l := range [][]Series{Catalog, Status} {
		for _, s := range l {
			if s.Name == name {
				return s, true
			}
		}
	}
	return Series{}, false
}

var clusterName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$`)

// Query builds the PromQL of a series for one cluster.
func Query(series, cluster string) (string, error) { return nodeQuery(series, cluster, "") }

// nodeQuery is Query for one server of the cluster; node "" means all.
func nodeQuery(series, cluster, node string) (string, error) {
	s, ok := Find(series)
	if !ok {
		return "", fmt.Errorf("unknown series %q", series)
	}
	if !clusterName.MatchString(cluster) {
		return "", fmt.Errorf("invalid cluster name %q", cluster)
	}
	match := `cluster="` + cluster + `"`
	if node != "" {
		if !clusterName.MatchString(node) {
			return "", fmt.Errorf("invalid node name %q", node)
		}
		match += `,node="` + node + `"`
	}
	q := strings.ReplaceAll(s.Query, "$C", `{`+match+`}`)
	return strings.ReplaceAll(q, "$L", match), nil
}

// Request asks for one series of one cluster over a time range.
type Request struct {
	Series  string `json:"series"`
	Cluster string `json:"cluster"`
	Node    string `json:"node,omitempty"` // one server; empty for the whole cluster
	Start   int64  `json:"start"`          // unix seconds
	End     int64  `json:"end"`
	Step    int    `json:"step"` // seconds
}

// Limits of a Request.
const (
	MinStep   = 15
	MaxPoints = 11000
	MaxRange  = 31 * 24 * time.Hour
)

// Check validates a request.
func (r Request) Check() error {
	if _, err := nodeQuery(r.Series, r.Cluster, r.Node); err != nil {
		return err
	}
	if r.End <= r.Start {
		return errors.New("end must be after start")
	}
	if time.Duration(r.End-r.Start)*time.Second > MaxRange {
		return fmt.Errorf("the range is longer than %s", MaxRange)
	}
	if r.Step < MinStep {
		return fmt.Errorf("step must be at least %ds", MinStep)
	}
	if (r.End-r.Start)/int64(r.Step) > MaxPoints {
		return fmt.Errorf("more than %d points; use a larger step", MaxPoints)
	}
	return nil
}

// Point is one sample: unix seconds and value.
type Point struct {
	T int64   `json:"t"`
	V float64 `json:"v"`
}

// Result is the answer to a Request.
type Result struct {
	Series string  `json:"series"`
	Points []Point `json:"points"`
}

// Client queries VictoriaMetrics (or any Prometheus query API).
type Client struct {
	URL  string // e.g. http://127.0.0.1:8428
	HTTP *http.Client
}

// Fetch runs a catalog series over a range.
func (c *Client) Fetch(ctx context.Context, req Request) (*Result, error) {
	if err := req.Check(); err != nil {
		return nil, err
	}
	if c == nil || c.URL == "" {
		return nil, errors.New("no VictoriaMetrics URL is configured")
	}
	q, _ := nodeQuery(req.Series, req.Cluster, req.Node)
	v := url.Values{}
	v.Set("query", q)
	v.Set("start", strconv.FormatInt(req.Start, 10))
	v.Set("end", strconv.FormatInt(req.End, 10))
	v.Set("step", strconv.Itoa(req.Step)+"s")
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(c.URL, "/")+"/api/v1/query_range?"+v.Encode(), nil)
	if err != nil {
		return nil, err
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(hr)
	if err != nil {
		return nil, fmt.Errorf("victoriametrics: %w", err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	pts, err := parseRange(b)
	if err != nil {
		return nil, fmt.Errorf("victoriametrics: %s: %w", resp.Status, err)
	}
	return &Result{Series: req.Series, Points: pts}, nil
}

// parseRange reads a Prometheus query_range answer. The catalog queries
// aggregate to one series; if several come back their samples are merged
// by time (first value wins). NaN and Inf samples are dropped.
func parseRange(b []byte) ([]Point, error) {
	var out struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Values [][2]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("bad answer: %w", err)
	}
	if out.Status != "success" {
		if out.Error == "" {
			out.Error = "status " + out.Status
		}
		return nil, errors.New(out.Error)
	}
	seen := map[int64]bool{}
	pts := []Point{}
	for _, r := range out.Data.Result {
		for _, v := range r.Values {
			var ts float64
			var vs string
			if json.Unmarshal(v[0], &ts) != nil || json.Unmarshal(v[1], &vs) != nil {
				continue
			}
			f, err := strconv.ParseFloat(vs, 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				continue
			}
			t := int64(ts)
			if !seen[t] {
				seen[t] = true
				pts = append(pts, Point{T: t, V: f})
			}
		}
	}
	sort.Slice(pts, func(i, j int) bool { return pts[i].T < pts[j].T })
	return pts, nil
}

// Window is a closed time range.
type Window struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// Stat summarizes the samples of one window.
type Stat struct {
	Mean    float64 `json:"mean"`
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`
	Samples int     `json:"samples"`
}

// Summarize returns nil without samples.
func Summarize(pts []Point) *Stat {
	if len(pts) == 0 {
		return nil
	}
	s := Stat{Min: pts[0].V, Max: pts[0].V, Samples: len(pts)}
	sum := 0.0
	for _, p := range pts {
		sum += p.V
		s.Min = math.Min(s.Min, p.V)
		s.Max = math.Max(s.Max, p.V)
	}
	s.Mean = sum / float64(len(pts))
	return &s
}

// Line is the comparison of one series.
type Line struct {
	Series  string   `json:"series"`
	Title   string   `json:"title"`
	Unit    string   `json:"unit"`
	Better  string   `json:"better,omitempty"`
	Before  *Stat    `json:"before,omitempty"`
	After   *Stat    `json:"after,omitempty"`
	Change  *float64 `json:"change_pct,omitempty"` // relative change of the mean, percent
	Verdict string   `json:"verdict"`
	Error   string   `json:"error,omitempty"`
}

// Threshold is the relative change of a mean (percent) that a judged series
// must exceed, besides its absolute Floor, to count as better or worse.
const Threshold = 20.0

// Judge compares the samples before and after a change.
func Judge(s Series, before, after []Point) Line {
	l := Line{Series: s.Name, Title: s.Title, Unit: s.Unit, Better: s.Better, Before: Summarize(before), After: Summarize(after)}
	if l.Before == nil || l.After == nil {
		l.Verdict = NoData
		return l
	}
	delta := l.After.Mean - l.Before.Mean
	rel := math.Inf(1)
	if l.Before.Mean != 0 {
		rel = 100 * delta / math.Abs(l.Before.Mean)
		r := math.Round(rel*10) / 10
		l.Change = &r
	} else if delta == 0 {
		rel = 0
		r := 0.0
		l.Change = &r
	}
	switch {
	case s.Better == Info:
		l.Verdict = Informational
	case math.Abs(delta) < s.Floor || math.Abs(rel) < Threshold:
		l.Verdict = Unchanged
	case (delta < 0) == (s.Better == Lower):
		l.Verdict = Better
	default:
		l.Verdict = Worse
	}
	return l
}

// Report is the before/after comparison of one apply.
type Report struct {
	Before      Window    `json:"before"`
	After       Window    `json:"after"`
	Lines       []Line    `json:"lines"`
	Regressions []string  `json:"regressions"`        // series that got worse
	Improved    []string  `json:"improved"`           // series that got better
	Overlaps    []int     `json:"overlaps,omitempty"` // other versions applied inside the windows
	Note        string    `json:"note,omitempty"`
	GeneratedAt time.Time `json:"generated_at"`
}

// Timing of a report: the mean of the 30 minutes before the change starts
// is compared with the 30 minutes after it finished, minus a settle time
// that keeps the 5-minute rate windows from reaching back before the change.
const (
	BeforeSpan = 30 * time.Minute
	AfterSpan  = 30 * time.Minute
	Settle     = 5 * time.Minute
	Step       = 60 // seconds
)

// Windows returns the before and after windows of a change.
func Windows(started, finished time.Time) (before, after Window) {
	before = Window{From: started.Add(-BeforeSpan), To: started}
	after = Window{From: finished.Add(Settle), To: finished.Add(AfterSpan)}
	return before, after
}

// Fetcher returns the samples of a series for a cluster.
type Fetcher func(ctx context.Context, req Request) (*Result, error)

// Build queries every catalog series for both windows and compares them.
func Build(ctx context.Context, fetch Fetcher, cluster string, started, finished time.Time) Report {
	before, after := Windows(started, finished)
	rep := Report{Before: before, After: after, Lines: []Line{}, Regressions: []string{}, Improved: []string{}}
	for _, s := range Catalog {
		get := func(w Window) ([]Point, error) {
			res, err := fetch(ctx, Request{Series: s.Name, Cluster: cluster, Start: w.From.Unix(), End: w.To.Unix(), Step: Step})
			if err != nil {
				return nil, err
			}
			return res.Points, nil
		}
		b, berr := get(before)
		a, aerr := get(after)
		l := Judge(s, b, a)
		switch {
		case berr != nil && aerr != nil && berr.Error() == aerr.Error():
			l.Error = berr.Error()
		case berr != nil || aerr != nil:
			l.Error = errors.Join(berr, aerr).Error()
		}
		switch l.Verdict {
		case Worse:
			rep.Regressions = append(rep.Regressions, s.Name)
		case Better:
			rep.Improved = append(rep.Improved, s.Name)
		}
		rep.Lines = append(rep.Lines, l)
	}
	rep.GeneratedAt = time.Now().UTC()
	return rep
}

// Failed reports whether no series could be read at all (the source was
// unreachable), as opposed to series without data.
func (r Report) Failed() bool {
	if len(r.Lines) == 0 {
		return true
	}
	for _, l := range r.Lines {
		if l.Error == "" {
			return false
		}
	}
	return true
}
