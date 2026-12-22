package correlate

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestQueryAndCheck(t *testing.T) {
	q, err := Query("latency", "main")
	if err != nil || strings.Contains(q, "$C") || strings.Count(q, `{cluster="main"}`) != 2 {
		t.Fatalf("%q %v", q, err)
	}
	if _, err := Query("nope", "main"); err == nil {
		t.Fatal("unknown series accepted")
	}
	if _, err := Query("tps", `main"} or up{x="`); err == nil {
		t.Fatal("label injection accepted")
	}
	for _, s := range append(append([]Series{}, Catalog...), Status...) {
		if q, err := Query(s.Name, "c1"); err != nil || strings.Contains(q, "$C") || strings.Contains(q, "$L") || !strings.Contains(q, `cluster="c1"`) {
			t.Fatalf("%s: %q %v", s.Name, q, err)
		}
	}
	if q, _ := Query("disk_data", "c1"); q != `max(pgforge_diskguard_used_ratio{path="/app/postgres/data/pgdata",cluster="c1"})` {
		t.Fatalf("%q", q)
	}
	ok := Request{Series: "tps", Cluster: "main", Start: 1000, End: 4600, Step: 60}
	if err := ok.Check(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Request{
		{Series: "tps", Cluster: "main", Start: 10, End: 10, Step: 60},
		{Series: "tps", Cluster: "main", Start: 0, End: 3600, Step: 5},
		{Series: "tps", Cluster: "main", Start: 0, End: 40 * 86400, Step: 3600},
		{Series: "tps", Cluster: "main", Start: 0, End: 20 * 86400, Step: 15},
	} {
		if bad.Check() == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestFetch(t *testing.T) {
	var got string
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Path + " " + r.URL.Query().Get("query") + " " + r.URL.Query().Get("step")
		if strings.Contains(r.URL.Query().Get("query"), "replication_lag") {
			w.WriteHeader(422)
			w.Write([]byte(`{"status":"error","errorType":"422","error":"cannot parse"}`))
			return
		}
		w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[
			{"metric":{},"values":[[1060,"2"],[1000,"1.5"],[1120,"NaN"]]},
			{"metric":{"x":"y"},"values":[[1000,"9"],[1180,"+Inf"],[1240,"3"]]}]}}`))
	}))
	defer vm.Close()
	c := &Client{URL: vm.URL + "/"}
	res, err := c.Fetch(context.Background(), Request{Series: "tps", Cluster: "main", Start: 1000, End: 1300, Step: 60})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, "/api/v1/query_range sum(rate(pg_stat_database_xact_commit{cluster=\"main\"}") || !strings.HasSuffix(got, " 60s") {
		t.Fatalf("query %q", got)
	}
	want := []Point{{1000, 1.5}, {1060, 2}, {1240, 3}}
	if len(res.Points) != len(want) {
		t.Fatalf("%v", res.Points)
	}
	for i := range want {
		if res.Points[i] != want[i] {
			t.Fatalf("%v", res.Points)
		}
	}
	if _, err := c.Fetch(context.Background(), Request{Series: "lag", Cluster: "main", Start: 1000, End: 1300, Step: 60}); err == nil || !strings.Contains(err.Error(), "cannot parse") {
		t.Fatalf("error answer: %v", err)
	}
	if _, err := (&Client{}).Fetch(context.Background(), Request{Series: "lag", Cluster: "main", Start: 1000, End: 1300, Step: 60}); err == nil {
		t.Fatal("no URL accepted")
	}
}

func pts(vs ...float64) []Point {
	out := make([]Point, len(vs))
	for i, v := range vs {
		out[i] = Point{T: int64(i * 60), V: v}
	}
	return out
}

func TestJudge(t *testing.T) {
	lat, _ := Find("latency")
	tps, _ := Find("tps")
	cases := []struct {
		s             Series
		before, after []Point
		want          string
	}{
		{lat, pts(10, 10), pts(20, 20), Worse},
		{lat, pts(10, 10), pts(5, 5), Better},
		{lat, pts(10, 10), pts(11, 11), Unchanged},     // under 20%
		{lat, pts(0.1, 0.1), pts(0.3, 0.3), Unchanged}, // under the 0.5 ms floor
		{lat, pts(0, 0), pts(2, 2), Worse},             // from zero
		{lat, nil, pts(2), NoData},
		{tps, pts(100), pts(300), Informational},
	}
	for i, c := range cases {
		if l := Judge(c.s, c.before, c.after); l.Verdict != c.want {
			t.Fatalf("case %d: %+v", i, l)
		}
	}
	l := Judge(lat, pts(10, 20), pts(30))
	if l.Before.Mean != 15 || l.Before.Min != 10 || l.Before.Max != 20 || *l.Change != 100 {
		t.Fatalf("%+v %+v", l, *l.Before)
	}
}

func TestBuild(t *testing.T) {
	started := time.Unix(1_700_000_000, 0)
	finished := started.Add(2 * time.Minute)
	var reqs []Request
	fetch := func(_ context.Context, r Request) (*Result, error) {
		reqs = append(reqs, r)
		if r.Series == "lag" {
			return nil, errors.New("down")
		}
		v := 10.0
		if r.Start >= finished.Unix() && r.Series == "temp_files" {
			v = 50
		}
		return &Result{Points: pts(v, v)}, nil
	}
	rep := Build(context.Background(), fetch, "main", started, finished)
	if len(rep.Lines) != len(Catalog) || len(reqs) != 2*len(Catalog) || rep.Failed() {
		t.Fatalf("%+v", rep)
	}
	if reqs[0].Start != started.Add(-30*time.Minute).Unix() || reqs[0].End != started.Unix() ||
		reqs[1].Start != finished.Add(5*time.Minute).Unix() || reqs[1].End != finished.Add(30*time.Minute).Unix() {
		t.Fatalf("windows %+v %+v", reqs[0], reqs[1])
	}
	if strings.Join(rep.Regressions, ",") != "temp_files" || len(rep.Improved) != 0 {
		t.Fatalf("%+v", rep)
	}
	for _, l := range rep.Lines {
		if l.Series == "lag" && (l.Error == "" || l.Verdict != NoData) {
			t.Fatalf("%+v", l)
		}
	}
	down := Build(context.Background(), func(context.Context, Request) (*Result, error) { return nil, errors.New("x") }, "main", started, finished)
	if !down.Failed() {
		t.Fatal("all series failed but the report did not")
	}
}
