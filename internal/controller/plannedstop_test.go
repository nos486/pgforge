package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// stopLab is a cluster whose servers can be turned off, with an Alertmanager.
type stopLab struct {
	*livePG
	mu       sync.Mutex
	leader   string
	down     map[string]bool
	boot     map[string]string
	behind   map[string]int64
	rate     float64
	peak     float64
	avail    uint64
	failing  bool
	silences map[string]amSilence
	now      time.Time
}

func (l *stopLab) do(f func()) { l.mu.Lock(); defer l.mu.Unlock(); f() }

func (l *stopLab) Cluster(context.Context, string) (*patroni.Cluster, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := &patroni.Cluster{}
	for _, n := range []string{"pg-node1", "pg-node2", "pg-node3"} {
		m := patroni.Member{Name: n, Role: "replica", State: "streaming", Lag: json.RawMessage("0")}
		if n == l.leader {
			m.Role, m.State = "leader", "running"
		}
		if l.down[n] {
			m.State = "stopped"
		}
		out.Members = append(out.Members, m)
	}
	return out, nil
}

func (l *stopLab) Switchover(_ context.Context, _, _, candidate string) error {
	l.do(func() { l.leader = candidate })
	return nil
}

type stopNode struct {
	okNode
	name string
	l    *stopLab
}

func (n stopNode) Facts(context.Context) (agent.Facts, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	if n.l.down[n.name] {
		return agent.Facts{}, errors.New("connection timed out")
	}
	return agent.Facts{BootID: n.l.boot[n.name]}, nil
}

func (n stopNode) WAL(context.Context) (*agent.WALReport, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	if n.l.down[n.name] {
		return nil, errors.New("connection timed out")
	}
	r := &agent.WALReport{InRecovery: n.name != n.l.leader, Disk: &agent.FSUsage{SizeBytes: 200 << 30, AvailBytes: n.l.avail}}
	if n.name == n.l.leader {
		rep := &agent.ReplicaWALReport{Primary: true, Limit: 50 << 30, RateBytes: n.l.rate, PeakRate: n.l.peak}
		for _, x := range []string{"pg-node1", "pg-node2", "pg-node3"} {
			if x != n.name {
				rep.Replicas = append(rep.Replicas, agent.ReplicaWAL{Slot: slotName(x), Streaming: !n.l.down[x], Streamable: true, BehindBytes: n.l.behind[x]})
			}
		}
		r.Replicas = rep
		if n.l.failing {
			at := n.l.now
			r.Archiver = agent.WALArchiver{FailedCount: 1, LastFailedTime: &at}
		}
	}
	return r, nil
}

func (l *stopLab) Get(_ context.Context, url string) (int, []byte, error) {
	return 200, []byte(`{"health":"true"}`), nil
}

// quiet are the silences that hold at the lab's time, as alert/node/slot/replica.
func (l *stopLab) quiet() (out []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, a := range l.silences {
		if a.EndsAt.Before(l.now) {
			continue
		}
		v := map[string]string{}
		for _, m := range a.Matchers {
			v[m.Name] = m.Value
		}
		if v["severity"] == "" { // those of a running job
			out = append(out, v["alertname"]+"/"+v["node"]+v["slot"]+v["replica"])
		}
	}
	slices.Sort(out)
	return out
}

func newStopLab(t *testing.T, edit func(string) string) (*stopLab, *Server, string) {
	t.Helper()
	l := &stopLab{livePG: &livePG{dcs: map[string]string{}}, leader: "pg-node1", down: map[string]bool{}, boot: map[string]string{}, behind: map[string]int64{},
		rate: 1 << 20, peak: 1 << 20, avail: 150 << 30, silences: map[string]amSilence{}, now: time.Now()}
	am := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		defer l.mu.Unlock()
		switch r.Method {
		case "POST":
			var a amSilence
			_ = json.NewDecoder(r.Body).Decode(&a)
			if a.ID == "" {
				a.ID = newID()
			} else if _, ok := l.silences[a.ID]; !ok {
				w.WriteHeader(404)
				return
			}
			l.silences[a.ID] = a
			writeJSON(w, 200, map[string]string{"silenceID": a.ID})
		case "DELETE":
			delete(l.silences, r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:])
		}
	}))
	t.Cleanup(am.Close)
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	gate := make(chan struct{})
	close(gate)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		MonitoringURLs: MonitoringURLs{Alerts: am.URL}, ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Clock: func() time.Time { l.mu.Lock(); defer l.mu.Unlock(); return l.now },
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = stopNode{okNode{gate}, sv.Name, l}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: l, Patroni: l}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	text := string(body)
	if edit != nil {
		text = edit(text)
	}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	return l, s, ts.URL
}

var stopWhy = map[string]string{"X-PGForge-Reason": "new disk"}

func startStop(t *testing.T, url, body string) Job {
	t.Helper()
	resp, out := req(t, "POST", url+"/api/v1/clusters/main/planned-stop", []byte(body), stopWhy)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	for range 1000 {
		_, j := req(t, "GET", url+"/api/v1/jobs/"+out["job"].(string), nil, nil)
		if j["running"] == false {
			b, _ := json.Marshal(j)
			var job Job
			_ = json.Unmarshal(b, &job)
			return job
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the job does not end")
	return Job{}
}

func TestPlannedStopOfThePrimary(t *testing.T) {
	l, s, url := newStopLab(t, nil)
	l.boot["pg-node1"] = "a"
	look := func() *plannedStop {
		t.Helper()
		if err := s.watchStop(t.Context(), "main"); err != nil {
			t.Fatal(err)
		}
		st, err := s.plannedStop(t.Context(), "main")
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	if resp, _ := req(t, "POST", url+"/api/v1/clusters/main/planned-stop", []byte(`{"servers":["pg-node1"],"minutes":360}`), nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if j := startStop(t, url, `{"servers":["pg-node1"],"minutes":360}`); j.Error != "" || j.Primary == "pg-node1" || j.Primary == "" {
		t.Fatalf("%+v", j)
	}
	if l.leader == "pg-node1" {
		t.Fatal("the primary role did not move")
	}
	want := []string{"/pg-node1", "DriftCheckFailing/", "HaproxyRoPoolDegraded/", "PgReplicaCountLow/", "PgReplicationLagBytes/pg-node1", "PgReplicationLagBytesCritical/pg-node1", "PgSlotInactive/pg_node1"}
	if got := l.quiet(); !slices.Equal(got, want) {
		t.Fatalf("quiet: %v", got)
	}
	if st := look(); st.Phase != stopReady || len(st.Notes) != 0 {
		t.Fatalf("%+v", st)
	}
	// Another server cannot be planned meanwhile.
	if resp, _ := req(t, "POST", url+"/api/v1/clusters/main/planned-stop/check", []byte(`{"servers":["pg-node2"],"minutes":60}`), nil); resp.StatusCode != 409 {
		t.Fatalf("%d", resp.StatusCode)
	}

	// The role comes back before the server is turned off.
	other := l.leader
	l.do(func() { l.leader = "pg-node1" })
	if st := look(); len(st.Notes) != 1 || !strings.Contains(st.Notes[0], "is the primary again") {
		t.Fatalf("%+v", st)
	}
	l.do(func() { l.leader = other })

	// A short cut of the link is not the stop.
	l.do(func() { l.down["pg-node1"] = true })
	if st := look(); st.Phase != stopOff {
		t.Fatalf("%+v", st)
	}
	l.do(func() { l.down["pg-node1"] = false; l.now = l.now.Add(5 * time.Minute) })
	if st := look(); st.Phase != stopReady || st.OffAt != nil {
		t.Fatalf("%+v", st)
	}

	l.do(func() { l.down["pg-node1"] = true })
	look()
	l.do(func() { l.now = l.now.Add(7 * time.Hour) })
	if st := look(); st.Phase != stopOff || len(st.Notes) != 1 || !strings.Contains(st.Notes[0], "should have been back") {
		t.Fatalf("%+v", st)
	}
	if got := l.quiet(); len(got) != 0 {
		t.Fatalf("still quiet after the planned end: %v", got)
	}

	// Back, restarted, and behind: quiet again until it caught up.
	l.do(func() { l.down["pg-node1"] = false; l.boot["pg-node1"] = "b"; l.behind["pg-node1"] = 5 << 30 })
	if st := look(); st.Phase != stopCatching || len(st.Lacking) != 1 || !strings.Contains(st.Lacking[0], "5.0GB behind") {
		t.Fatalf("%+v", st)
	}
	if got := l.quiet(); !slices.Equal(got, want) {
		t.Fatalf("quiet: %v", got)
	}
	l.do(func() { l.behind["pg-node1"] = 0 })
	if st := look(); st.Phase != stopDone || !st.OK || !strings.Contains(st.Result, "was off for 7 hours") {
		t.Fatalf("%+v", st)
	}
	l.do(func() { l.now = l.now.Add(10 * time.Minute) })
	if got := l.quiet(); len(got) != 0 {
		t.Fatalf("still quiet after the end: %v", got)
	}
}

func TestPlannedStopEndAndNewEnd(t *testing.T) {
	l, s, url := newStopLab(t, nil)
	startStop(t, url, `{"servers":["pg-node3"],"minutes":60}`)
	first, _ := s.plannedStop(t.Context(), "main")
	n := len(l.quiet())
	l.do(func() { l.down["pg-node3"] = true })
	if err := s.watchStop(t.Context(), "main"); err != nil {
		t.Fatal(err)
	}
	startStop(t, url, `{"servers":["pg-node3"],"minutes":600}`)
	st, _ := s.plannedStop(t.Context(), "main")
	if st.ID != first.ID || st.Phase != stopOff || !st.Until.After(first.Until.Add(8*time.Hour)) || len(l.quiet()) != n {
		t.Fatalf("%+v %v", st, l.quiet())
	}
	if resp, _ := req(t, "DELETE", url+"/api/v1/clusters/main/planned-stop", nil, stopWhy); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	if got := l.quiet(); len(got) != 0 {
		t.Fatalf("%v", got)
	}
	if resp, _ := req(t, "DELETE", url+"/api/v1/clusters/main/planned-stop", nil, stopWhy); resp.StatusCode != 404 {
		t.Fatal(resp.StatusCode)
	}
}

func TestPlannedStopCheck(t *testing.T) {
	noRepo := func(x string) string {
		x = strings.Replace(x, "  - {name: repo, ip: 10.10.0.6, roles: [repo], ram_mb: 8192, cpus: 4}\n", "", 1)
		return strings.Replace(x, "backup:\n", "backup:\n  without_repository: true\n", 1)
	}
	for _, tc := range []struct {
		name          string
		servers       []string
		minutes       int
		lab           func(*stopLab)
		level, text   string
		blocked, risk bool
		edit          func(string) string
	}{
		{"fine", []string{"pg-node3"}, 360, nil, stopOK, "can keep all changes for 6 hours", false, false, nil},
		{"majority lost", []string{"pg-node2", "pg-node3"}, 60, nil, stopBlocker, "etcd needs 2 of its 3 members", true, true, nil},
		{"another replica is off already", []string{"pg-node3"}, 60, func(l *stopLab) { l.down["pg-node2"] = true }, stopRisk, "No other server can take over", false, true, nil},
		{"nobody can take the role", []string{"pg-node1"}, 60, func(l *stopLab) { l.down["pg-node2"], l.behind["pg-node3"] = true, 20<<30 }, stopBlocker, "no other server that stays on can take over", true, false, nil},
		{"limit too small, with an archive", []string{"pg-node3"}, 600, func(l *stopLab) { l.rate, l.peak = 5<<20, 5<<20 }, stopNote, "lasts for about 2 hours", false, false, nil},
		{"only the busiest hour is too much", []string{"pg-node3"}, 360, func(l *stopLab) { l.peak = 5 << 20 }, stopNote, "but not at the busiest hour", false, false, nil},
		{"longer than the slot is kept", []string{"pg-node3"}, 1500, func(l *stopLab) { l.rate, l.peak = 1000, 1000 }, stopNote, "for 24 hours only", false, false, nil},
		{"not measured", []string{"pg-node3"}, 60, func(l *stopLab) { l.rate, l.peak = 0, 0 }, stopNote, "has not been measured", false, false, nil},
		{"the disk fills", []string{"pg-node3"}, 600, func(l *stopLab) { l.avail = 40 << 30 }, stopBlocker, "It would fill up", true, false, nil},
		{"limit too small, without an archive", []string{"pg-node3"}, 600, func(l *stopLab) { l.rate, l.peak = 5<<20, 5<<20 }, stopRisk, "a full new copy of the database. To avoid that, set the WAL limit to 211GB", false, true, noRepo},
		{"one load balancer", []string{"lb-a"}, 60, nil, stopOK, "Another load balancer stays on", false, false, nil},
		{"every load balancer", []string{"lb-a", "lb-b"}, 60, nil, stopBlocker, "No load balancer stays on", true, false, nil},
		{"the other load balancer is off", []string{"lb-a"}, 60, func(l *stopLab) { l.down["lb-b"] = true }, stopBlocker, "No load balancer stays on", true, false, nil},
		{"the backup server", []string{"repo"}, 60, nil, stopNote, "no backups in that time", false, false, nil},
		{"the backup server for long", []string{"repo"}, 600, nil, stopRisk, "is skipped", false, true, nil},
		{"the controller", []string{"controller"}, 60, nil, stopNote, "This panel runs on controller", false, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, _, url := newStopLab(t, tc.edit)
			if tc.lab != nil {
				tc.lab(l)
			}
			b, _ := json.Marshal(stopRequest{Servers: tc.servers, Minutes: tc.minutes})
			resp, out := req(t, "POST", url+"/api/v1/clusters/main/planned-stop/check", b, nil)
			if resp.StatusCode != 200 {
				t.Fatalf("%d %v", resp.StatusCode, out)
			}
			found := false
			for _, i := range out["items"].([]any) {
				i := i.(map[string]any)
				found = found || i["level"] == tc.level && strings.Contains(i["text"].(string), tc.text)
			}
			if !found || out["blocked"] != tc.blocked || out["risk"] != tc.risk {
				t.Fatalf("%v", out)
			}
			resp, out = req(t, "POST", url+"/api/v1/clusters/main/planned-stop", b, stopWhy)
			if want := map[bool]int{true: 422, false: 202}[tc.blocked || tc.risk]; resp.StatusCode != want {
				t.Fatalf("start: %d %v", resp.StatusCode, out)
			}
		})
	}
	for _, bad := range []string{`{"minutes":60}`, `{"servers":["nobody"],"minutes":60}`, `{"servers":["pg-node3"],"minutes":1}`, `{"servers":["pg-node3"],"minutes":99999}`} {
		_, _, url := newStopLab(t, nil)
		if resp, _ := req(t, "POST", url+"/api/v1/clusters/main/planned-stop/check", []byte(bad), nil); resp.StatusCode != 400 {
			t.Fatalf("%s: %d", bad, resp.StatusCode)
		}
	}
}

func TestPlannedStopWithoutAnswers(t *testing.T) {
	l, s, url := newStopLab(t, nil)
	startStop(t, url, `{"servers":["pg-node3"],"minutes":60}`)
	c, _ := s.loadSpec(t.Context(), "main")
	l.do(func() {
		for _, sv := range c.Servers {
			l.down[sv.Name] = true
		}
	})
	if err := s.watchStop(t.Context(), "main"); err == nil {
		t.Fatal("a controller that is cut off takes the server for turned off")
	}
	if st, _ := s.plannedStop(t.Context(), "main"); st.Phase != stopReady {
		t.Fatalf("%+v", st)
	}
	// Never turned off.
	l.do(func() { l.down = map[string]bool{}; l.now = l.now.Add(2 * time.Hour) })
	if err := s.watchStop(t.Context(), "main"); err != nil {
		t.Fatal(err)
	}
	if st, _ := s.plannedStop(t.Context(), "main"); st.Phase != stopDone || !strings.Contains(st.Result, "was not turned off") {
		t.Fatalf("%+v", st)
	}
}

func TestPlannedStopOfTheBackupServer(t *testing.T) {
	l, s, url := newStopLab(t, nil)
	startStop(t, url, `{"servers":["repo"],"minutes":60}`)
	if got := l.quiet(); !slices.Contains(got, "PgArchiveFailing/") || slices.Contains(got, "PgReplicaCountLow/") {
		t.Fatalf("%v", got)
	}
	step := func(f func()) *plannedStop {
		t.Helper()
		l.do(f)
		if err := s.watchStop(t.Context(), "main"); err != nil {
			t.Fatal(err)
		}
		st, _ := s.plannedStop(t.Context(), "main")
		return st
	}
	step(func() { l.down["repo"] = true })
	if st := step(func() { l.down["repo"], l.failing, l.now = false, true, l.now.Add(40*time.Minute) }); st.Phase != stopCatching || len(st.Lacking) != 1 {
		t.Fatalf("%+v", st)
	}
	if st := step(func() { l.failing = false }); st.Phase != stopDone || !st.OK {
		t.Fatalf("%+v", st)
	}
}

func TestPlannedStopOfADRSite(t *testing.T) {
	s, _, ts := drServer(t)
	var asked []string
	var mu sync.Mutex
	am := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		if !strings.Contains(string(b), "severity") {
			asked = append(asked, string(b))
		}
		writeJSON(rw, 200, map[string]string{"silenceID": "x"})
	}))
	defer am.Close()
	s.MonitoringURLs = MonitoringURLs{Alerts: am.URL}
	u := ts.URL + "/api/v1/clusters/dr/planned-stop"
	all := `{"servers":["dr-node1","dr-node2","dr-node3","dr-lb-a","dr-lb-b","dr-repo"],"minutes":300,"accept":true}`
	resp, out := req(t, "POST", u+"/check", []byte(all), nil)
	if resp.StatusCode != 200 || out["site"] != true || out["blocked"] != false || out["risk"] != true {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if resp, out = req(t, "POST", u, []byte(all), stopWhy); resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	var st *plannedStop
	for i := 0; st == nil && i < 1000; i++ {
		time.Sleep(5 * time.Millisecond)
		st, _ = s.plannedStop(t.Context(), "dr")
	}
	if st == nil || !st.Site || len(st.Quiet) != 2 || st.Quiet[0].Cluster != "dr" || st.Quiet[1].Cluster != "main" || st.Quiet[1].Slot != "dr_site" || len(asked) != 2 {
		t.Fatalf("%+v %v", st, asked)
	}
	at := time.Now().Add(-time.Hour)
	st.Phase, st.OffAt = stopOff, &at
	if err := s.setPlannedStop(t.Context(), "dr", st); err != nil {
		t.Fatal(err)
	}
	if err := s.watchStop(t.Context(), "dr"); err != nil {
		t.Fatal(err)
	}
	if st, _ = s.plannedStop(t.Context(), "dr"); st.Phase != stopDone || !st.OK {
		t.Fatalf("%+v", st)
	}
	// Some servers of the site.
	resp, out = req(t, "POST", u+"/check", []byte(`{"servers":["dr-node1"],"minutes":300}`), nil)
	if resp.StatusCode != 200 || out["site"] != nil || out["blocked"] != false || out["move_to"] == nil {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
}

func TestHumanTime(t *testing.T) {
	for d, want := range map[time.Duration]string{
		20 * time.Second: "less than a minute", time.Minute: "1 minute", 90 * time.Minute: "1 hour 30 minutes", 6 * time.Hour: "6 hours",
		24 * time.Hour: "24 hours", 72 * time.Hour: "3 days",
	} {
		if got := humanTime(d); got != want {
			t.Errorf("%s: %q, want %q", d, got, want)
		}
	}
}
