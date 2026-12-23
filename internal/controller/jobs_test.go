package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ctlha"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/store"
)

func jobServer(t *testing.T, st *store.Store) (*Server, string) {
	t.Helper()
	s := &Server{Store: st, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return s, ts.URL
}

func TestJobsSurviveARestart(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	storeNames(t, st, "main", "other")
	s, url := jobServer(t, st)
	hold := make(chan struct{})
	defer close(hold)
	run := func(primary string, wait <-chan struct{}) jobFunc {
		return func(_ context.Context, emit func(orchestrator.Event)) (string, error) {
			emit(orchestrator.Event{Stage: "files", Node: "pg-node1", Status: orchestrator.OK})
			if wait != nil {
				<-wait
			}
			return primary, nil
		}
	}
	done, err := s.launchJob(ctx, "ops", "restart", "main", 3, "why", run("pg-node1", nil))
	if err != nil {
		t.Fatal(err)
	}
	waitJob(t, url, done)
	if _, err := s.launchJobIn(ctx, "other", "ops", "restart", "other", 1, "another cluster", run("", nil)); err != nil {
		t.Fatal(err)
	}
	cut, err := s.launchJob(ctx, "ops", "apply", "main", 4, "new version", run("", hold))
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, ev, err := st.GetJob(ctx, cut); err == nil && len(ev) == 1 {
			break
		} else if time.Now().After(deadline) {
			t.Fatal("the steps of a running job are not stored", err)
		}
	}
	// It is not cut off by its own controller.
	if err := s.CloseInterruptedJobs(ctx, false); err != nil {
		t.Fatal(err)
	}
	if j, _ := s.job(ctx, cut); !j.Running {
		t.Fatalf("%+v", j)
	}

	next, url := jobServer(t, st)
	if err := next.CloseInterruptedJobs(ctx, false); err != nil {
		t.Fatal(err)
	}
	if _, j := req(t, "GET", url+"/api/v1/jobs/"+cut, nil, nil); j["running"] != false || !strings.Contains(j["error"].(string), "Press Apply") || len(j["events"].([]any)) != 1 {
		t.Fatal(j)
	}
	if _, j := req(t, "GET", url+"/api/v1/jobs/"+done, nil, nil); j["running"] != false || j["error"] != nil || j["primary"] != "pg-node1" || j["reason"] != "why" {
		t.Fatal(j)
	}
	if resp, _ := req(t, "GET", url+"/api/v1/jobs/none", nil, nil); resp.StatusCode != 404 {
		t.Fatal(resp.StatusCode)
	}
	l, err := st.Jobs(ctx, "main", 10)
	if err != nil || len(l) != 2 || l[0].ID != cut || l[1].ID != done {
		t.Fatalf("%+v %v", l, err)
	}
	if running, last := next.jobsOf(ctx, "main"); running != nil || last == nil || last.ID != cut || last.Error == "" {
		t.Fatalf("%+v %+v", running, last)
	}
	// The interrupted Apply counts as a failed one.
	if a, err := st.GetApply(ctx, "main", cut); err != nil || a.Version != 4 || a.Error == "" {
		t.Fatalf("%+v %v", a, err)
	}
}

// A controller that holds everything does not say that it goes on by itself.
func TestAfterInterruption(t *testing.T) {
	if x := afterInterruption("finish-servers", true); !strings.Contains(x, "press Apply") {
		t.Error(x)
	}
	if x := afterInterruption("finish-servers", false); strings.Contains(x, "Apply") {
		t.Error(x)
	}
}

func TestStopAJob(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	storeNames(t, st, "main", "other")
	s, url := jobServer(t, st)
	why := map[string]string{"X-PGForge-Reason": "wrong version"}
	wait := func(ctx context.Context, _ func(orchestrator.Event)) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	hold := make(chan struct{})
	stopped := func(ctx context.Context, _ func(orchestrator.Event)) (string, error) {
		<-hold
		return "", orchestrator.ErrStopped
	}
	apply, err := s.launchJob(ctx, "ops", "apply", "main", 1, "x", stopped)
	if err != nil {
		t.Fatal(err)
	}
	if resp, _ := req(t, "POST", url+"/api/v1/clusters/other/jobs/"+apply+"/stop", nil, why); resp.StatusCode != 404 {
		t.Fatal("stopped through another cluster", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", url+"/api/v1/clusters/main/jobs/"+apply+"/stop", nil, nil); resp.StatusCode != 400 {
		t.Fatal("stopped without a reason", resp.StatusCode)
	}
	for range 2 { // a second press does no harm
		if resp, out := req(t, "POST", url+"/api/v1/clusters/main/jobs/"+apply+"/stop", nil, why); resp.StatusCode != 200 {
			t.Fatal(out)
		}
	}
	if _, j := req(t, "GET", url+"/api/v1/jobs/"+apply, nil, nil); j["stopping"] != true || j["running"] != true {
		t.Fatal(j)
	}
	close(hold)
	if j := waitJob(t, url, apply); j["error"] != orchestrator.ErrStopped.Error() {
		t.Fatal(j)
	}
	if resp, _ := req(t, "POST", url+"/api/v1/clusters/main/jobs/"+apply+"/stop", nil, why); resp.StatusCode != 409 {
		t.Fatal("stopped a finished job", resp.StatusCode)
	}

	// A panic ends its job only.
	bad, err := s.launchJob(ctx, "ops", "restart", "main", 1, "x", func(context.Context, func(orchestrator.Event)) (string, error) { panic("boom") })
	if err != nil {
		t.Fatal(err)
	}
	if j := waitJob(t, url, bad); !strings.Contains(j["error"].(string), "boom") {
		t.Fatal(j)
	}

	// The controller ends: nothing goes on, and nothing starts.
	last, err := s.launchJob(ctx, "ops", "restart", "main", 1, "x", wait)
	if err != nil {
		t.Fatal(err)
	}
	if resp, _ := req(t, "POST", url+"/api/v1/clusters/main/jobs/"+last+"/stop", nil, why); resp.StatusCode != 409 {
		t.Fatal("stopped a job that cannot stop", resp.StatusCode)
	}
	if l := s.runningJobs(); len(l) != 1 || !strings.HasPrefix(l[0], "restart on main") {
		t.Fatal(l)
	}
	s.EndJobs(errors.New("the controller is stopping"), 0)
	if j, _, err := st.GetJob(ctx, last); err != nil || !strings.HasPrefix(j.Error, "the controller is stopping") {
		t.Fatalf("%+v %v", j, err)
	}
	if _, err := s.launchJob(ctx, "ops", "restart", "main", 1, "x", wait); err == nil {
		t.Fatal("a job started at the end")
	}
}

func TestOldJobsAreForgotten(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	at := time.Now()
	for i, id := range []string{"a", "b", "c", "d"} {
		if err := st.AddJob(ctx, store.Job{ID: id, Kind: "apply", Cluster: "main", Started: at.Add(time.Duration(i) * time.Minute)}); err != nil {
			t.Fatal(err)
		}
		if err := st.AddJobEvents(ctx, id, 0, []json.RawMessage{json.RawMessage(`{"stage":"x"}`)}); err != nil {
			t.Fatal(err)
		}
		if id != "a" { // still runs
			if err := st.FinishJob(ctx, id, at, "", ""); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := st.PruneJobs(ctx, 1); err != nil {
		t.Fatal(err)
	}
	l, err := st.Jobs(ctx, "main", 10)
	if err != nil || len(l) != 2 || l[0].ID != "d" || l[1].ID != "a" {
		t.Fatalf("%+v %v", l, err)
	}
	if _, ev, err := st.GetJob(ctx, "a"); err != nil || len(ev) != 1 {
		t.Fatal(ev, err)
	}
}

// A planned takeover does not cut off an operation without being told to.
func TestTakeoverWaitsForARunningJob(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	storeNames(t, st, "main")
	ha, err := NewControllerHA(t.TempDir(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: st, Token: "t0ken", Version: "test", HA: ha, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ha.OnFence = func() { s.EndJobs(errors.New("another controller has taken over"), 0) }
	ts := httptest.NewTLSServer(s.Handler())
	t.Cleanup(ts.Close)

	dir := t.TempDir()
	if _, err := ctlha.Init(ctlha.InitOptions{DataDir: dir, Name: "ctl2", Primary: ts.URL, CACert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw})}); err != nil {
		t.Fatal(err)
	}
	reg, _ := os.ReadFile(filepath.Join(dir, ctlha.RegistrationFile))
	r, _ := http.NewRequest("POST", ts.URL+"/api/v1/controller/standbys", bytes.NewReader(reg))
	r.Header.Set("Authorization", "Bearer t0ken")
	r.Header.Set("X-PGForge-Reason", "x")
	if resp, err := ts.Client().Do(r); err != nil || resp.StatusCode != 200 {
		t.Fatal(resp, err)
	}
	sb, err := ctlha.Open(dir, "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	job, err := s.launchJob(ctx, "ops", "restart", "main", 1, "x", func(ctx context.Context, _ func(orchestrator.Event)) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sb.Demote(ctx, 2, "planned", false); !errors.Is(err, ctlha.ErrWorking) || !strings.Contains(err.Error(), "restart on main") || !ha.Writable() {
		t.Fatal(err, ha.Writable())
	}
	if err := sb.Demote(ctx, 2, "planned", true); err != nil || ha.Writable() {
		t.Fatal(err, ha.Writable())
	}
	if j, err := s.job(ctx, job); err != nil || j.Running || !strings.HasPrefix(j.Error, "another controller has taken over") {
		t.Fatalf("%+v %v", j, err)
	}
}
