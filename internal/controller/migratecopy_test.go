package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/pgmigrate"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type copyState struct {
	starts  []agent.MigrationCopyRequest
	actions []agent.MigrationAction
	status  *pgmigrate.Status
}

type copyNode struct {
	migNode
	st *copyState
}

func (n copyNode) MigrationCopyStart(_ context.Context, r agent.MigrationCopyRequest) error {
	if n.st.status != nil && n.st.status.Running {
		return errors.New("already running")
	}
	n.st.starts = append(n.st.starts, r)
	n.st.status = &pgmigrate.Status{Database: r.Database, Phase: pgmigrate.PhaseCopying, Running: true}
	return nil
}

func (n copyNode) MigrationCopyStatus(context.Context, string) (*pgmigrate.Status, error) {
	return n.st.status, nil
}

func (n copyNode) MigrationCopyAction(_ context.Context, a agent.MigrationAction) error {
	n.st.actions = append(n.st.actions, a)
	if a.Action == "stop" {
		n.st.status = &pgmigrate.Status{Phase: pgmigrate.PhaseCopying, Error: "stopped"}
	}
	return nil
}

func TestMigrationCopy(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	pg := &livePG{dcs: map[string]string{}}
	open := make(chan struct{})
	close(open)
	var got []agent.MigrationSource
	cs := &copyState{}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = copyNode{migNode{liveNode{okNode{open}, pg}, &got}, cs}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	why := map[string]string{"X-PGForge-Reason": "move"}
	base, _ := os.ReadFile("../../examples/standard.yaml")
	call := func(want int, method, path, body string, h map[string]string) string {
		t.Helper()
		resp, out := req(t, method, ts.URL+"/api/v1/clusters/main"+path, []byte(body), h)
		if resp.StatusCode != want {
			t.Fatalf("%s %s: %d %v", method, path, resp.StatusCode, out)
		}
		return stringify(out)
	}
	call(200, "PUT", "", string(base), map[string]string{"If-Match": "0", "X-PGForge-Reason": "x"})
	call(200, "PUT", "/migration/history", `{"host":"10.0.0.5","database":"h","user":"ro","password":"s3cret"}`, why)
	call(200, "PUT", "/migration/other", `{"host":"10.0.0.6","database":"h","user":"ro","password":"s3cret"}`, why)

	call(400, "POST", "/migration/history/copy", `{}`, nil) // no reason
	if out := call(409, "POST", "/migration/history/copy", `{}`, why); !strings.Contains(out, "check first") {
		t.Fatal(out)
	}
	now := time.Now()
	for _, n := range []string{"history", "other"} {
		if err := s.putMigrationReport(context.Background(), "main", n, "t", &MigrationReport{CheckedAt: &now}); err != nil {
			t.Fatal(err)
		}
	}
	call(400, "POST", "/migration/history/copy", `{"database":"postgres"}`, why)
	call(202, "POST", "/migration/history/copy", `{"workers":6}`, why)
	if len(cs.starts) != 1 || cs.starts[0].Database != "h" || cs.starts[0].Options.Workers != 6 || cs.starts[0].Source.Password != "s3cret" {
		t.Fatalf("%+v", cs.starts)
	}
	if out := call(409, "POST", "/migration/other/copy", `{}`, why); !strings.Contains(out, "being copied into database h") {
		t.Fatal(out)
	}
	out := call(200, "GET", "/migration/history/copy", "", nil)
	if strings.Contains(out, "s3cret") || !strings.Contains(out, "copying") || !strings.Contains(out, "default_transaction_read_only") {
		t.Fatal(out)
	}
	call(409, "DELETE", "/migration/history", "", why)

	// The agent restarted, or another node became the primary.
	ctx := context.Background()
	s.resumeMigrations(ctx)
	if len(cs.starts) != 1 {
		t.Fatal("a running copy was started again")
	}
	stalled := func() string {
		var b strings.Builder
		s.migrationMetrics(ctx, &b)
		return b.String()[strings.LastIndex(b.String(), "pgforge_migration_stalled"):]
	}
	const series = `pgforge_migration_stalled{cluster="main",source="history"} `
	if got := stalled(); got != series+"0\n" {
		t.Fatal(got)
	}
	cs.status = &pgmigrate.Status{Phase: pgmigrate.PhaseCopying, Running: true, Waiting: "WAL waits"}
	s.resumeMigrations(ctx)
	if got := stalled(); got != series+"1\n" {
		t.Fatal(got)
	}
	cs.status = &pgmigrate.Status{Phase: pgmigrate.PhaseCopying}
	s.resumeMigrations(ctx)
	if len(cs.starts) != 2 || cs.starts[1].Options.Workers != 6 {
		t.Fatalf("not continued: %+v", cs.starts)
	}
	// An error waits for the user.
	cs.status = &pgmigrate.Status{Phase: pgmigrate.PhaseCopying, Error: "the source's tables changed"}
	s.resumeMigrations(ctx)
	cs.status = &pgmigrate.Status{Phase: pgmigrate.PhaseCopying}
	s.resumeMigrations(ctx)
	if run, _ := s.migrationRunOf(ctx, "main", "history"); len(cs.starts) != 2 || run.Want != "stop" || run.Error == "" || stalled() != series+"1\n" {
		t.Fatalf("%+v %+v", cs.starts, run)
	}
	call(202, "POST", "/migration/history/copy", `{"accept_schema":true,"logical":true}`, why)
	if run, _ := s.migrationRunOf(ctx, "main", "history"); !run.Logical {
		t.Fatal("logical replication is forgotten when the copy continues by itself")
	}
	if !cs.starts[2].Options.Logical || !cs.starts[2].Options.AcceptSchema || cs.starts[2].Options.Workers != 6 {
		t.Fatalf("%+v", cs.starts[2])
	}
	call(400, "POST", "/migration/history/copy/action", `{"action":"explode"}`, why)
	call(202, "POST", "/migration/history/copy/action", `{"action":"switch","max_pause_seconds":60}`, why)
	if a := cs.actions[0]; a.Database != "h" || a.MaxPauseSeconds != 60 {
		t.Fatalf("%+v", a)
	}
	call(409, "POST", "/migration/history/copy/action", `{"action":"forget"}`, why)
	call(202, "POST", "/migration/history/copy/action", `{"action":"stop"}`, why)
	s.resumeMigrations(ctx)
	if len(cs.starts) != 3 {
		t.Fatal("a stopped copy was started again")
	}
	call(202, "POST", "/migration/history/copy/action", `{"action":"forget"}`, why)
	call(200, "DELETE", "/migration/history", "", why)
	// After the switch the foreign keys are still checked. A restart of the
	// agent must not leave that undone.
	call(200, "PUT", "/migration/history", `{"host":"10.0.0.5","database":"h","user":"ro","password":"s3cret"}`, why)
	run := &migrationRun{Database: "h", Workers: 6, Want: "run"}
	if err := s.putMigrationRun(ctx, "main", "history", "t", run); err != nil {
		t.Fatal(err)
	}
	n := len(cs.starts)
	cs.status = &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched}
	s.resumeMigrations(ctx)
	if len(cs.starts) != n+1 {
		t.Fatal("the work after the switch is not continued")
	}
	cs.status = &pgmigrate.Status{Phase: pgmigrate.PhaseSwitched, Settled: true}
	s.resumeMigrations(ctx)
	if run, _ := s.migrationRunOf(ctx, "main", "history"); len(cs.starts) != n+1 || run.Want != "done" {
		t.Fatalf("%+v", run)
	}
}
