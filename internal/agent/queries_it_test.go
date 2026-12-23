package agent

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Opt-in: PGFORGE_IT_DOCKER=1 go test ./internal/agent -run TestQueriesIT
// Runs the query insights SQL against a real TimescaleDB container with
// pg_stat_statements preloaded. PGFORGE_IT_IMAGE picks another image (the
// PGForge postgres image also has pg_wait_sampling).

const qiContainer = "pgforge-it-queries"

// qiExec points the agent's "docker exec ... postgres" at the test container.
type qiExec struct{ OSExec }

func (x qiExec) rewrite(args []string) []string {
	out := append([]string(nil), args...)
	if len(out) > 0 && out[0] == "exec" {
		for i := 1; i < len(out); i++ {
			if out[i] == "postgres" && out[i-1] != "-u" {
				out[i] = qiContainer
				break
			}
		}
	}
	return out
}

func (x qiExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return x.OSExec.Exec(ctx, name, x.rewrite(args)...)
}

func (x qiExec) ExecInput(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	return x.OSExec.ExecInput(ctx, in, name, x.rewrite(args)...)
}

func TestQueriesIT(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	image := os.Getenv("PGFORGE_IT_IMAGE")
	preload := "pg_stat_statements"
	if image == "" {
		image = "timescale/timescaledb:latest-pg17"
	} else {
		preload += ",pg_wait_sampling"
	}
	_ = exec.Command("docker", "rm", "-f", qiContainer).Run()
	out, err := exec.Command("docker", "run", "-d", "--name", qiContainer, "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
		image, "-c", "shared_preload_libraries="+preload, "-c", "track_io_timing=on").CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", qiContainer).Run() })
	ctx := context.Background()
	o := &Ops{X: qiExec{}}
	for i := 0; ; i++ {
		if out, err := o.psql(ctx, "postgres", "SELECT 1"); err == nil && strings.TrimSpace(out) == "1" {
			time.Sleep(3 * time.Second) // the entrypoint restarts the server once after initdb
			if _, err := o.psql(ctx, "postgres", "SELECT 1"); err == nil {
				break
			}
		}
		if i > 60 {
			t.Fatal("postgres did not start")
		}
		time.Sleep(time.Second)
	}

	// Not created yet: a hint, not an error.
	rep, err := o.Queries(ctx, QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Available || rep.Hint == "" {
		t.Fatalf("without the extension: %+v", rep)
	}

	// The extension lives in another database than the workload.
	setup := []string{
		"CREATE DATABASE app", "CREATE ROLE app LOGIN", "CREATE ROLE other LOGIN",
	}
	for _, q := range setup {
		if _, err := o.psql(ctx, "postgres", q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := o.psql(ctx, "app", inPublic+"CREATE EXTENSION pg_stat_statements; GRANT ALL ON SCHEMA public TO app, other"); err != nil {
		t.Fatal(err)
	}
	waits := false
	if _, err := o.psql(ctx, "app", inPublic+"CREATE EXTENSION pg_wait_sampling"); err == nil {
		waits = true
	}
	run := func(user, q string) {
		t.Helper()
		if out, err := exec.Command("docker", "exec", "-u", "postgres", qiContainer, "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
			"-h", "/var/run/postgresql", "-U", user, "-d", "app", "-c", q).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v %s", q, err, out)
		}
	}
	run("app", "CREATE TABLE app_t AS SELECT g AS id FROM generate_series(1, 20000) g")
	for i := 0; i < 5; i++ {
		run("app", "SELECT count(*) FROM app_t WHERE id > 10")
	}
	// A sort bigger than work_mem spills to temp files.
	run("other", "SET work_mem = '64kB'; SELECT id FROM generate_series(1, 200000) id ORDER BY id DESC LIMIT 1")
	run("other", "SELECT pg_sleep(0.3)")

	rep, err = o.Queries(ctx, QueryFilter{Order: OrderTotal})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Available || rep.ExtDB != "app" || len(rep.Statements) == 0 || rep.Totals.Calls == 0 {
		t.Fatalf("report: %+v", rep)
	}
	if !rep.IOTiming || rep.Track == "" || rep.StatsReset == nil {
		t.Fatalf("settings: io=%v track=%q reset=%v", rep.IOTiming, rep.Track, rep.StatsReset)
	}
	for i := 1; i < len(rep.Statements); i++ {
		if rep.Statements[i].TotalMS > rep.Statements[i-1].TotalMS {
			t.Fatal("not ordered by total time")
		}
	}
	if !strings.Contains(rep.Statements[0].Query, "pg_sleep") {
		t.Errorf("top by total time: %q", rep.Statements[0].Query)
	}
	if !contains(rep.Roles, "app") || !contains(rep.Roles, "other") || !contains(rep.Databases, "app") {
		t.Errorf("roles %v databases %v", rep.Roles, rep.Databases)
	}

	rep, err = o.Queries(ctx, QueryFilter{Order: OrderTemp, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Statements) != 1 || rep.Statements[0].TempWritten == 0 || rep.Statements[0].Role != "other" {
		t.Fatalf("top by temp: %+v", rep.Statements)
	}

	rep, err = o.Queries(ctx, QueryFilter{Role: "app", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	var countID int64
	for _, s := range rep.Statements {
		if s.Role != "app" || s.Database != "app" {
			t.Fatalf("filter leaked %+v", s)
		}
		if strings.Contains(s.Query, "count(*) FROM app_t") {
			countID = s.QueryID
			if s.Calls != 5 {
				t.Errorf("calls %d", s.Calls)
			}
		}
	}
	if countID == 0 {
		t.Fatal("the count query is missing")
	}

	if waits {
		time.Sleep(time.Second)
		rep, err = o.Queries(ctx, QueryFilter{})
		if err != nil {
			t.Fatal(err)
		}
		if !rep.Wait.Available || rep.Wait.Total == 0 || len(rep.Wait.Events) == 0 {
			t.Fatalf("wait profile: %+v", rep.Wait)
		}
	} else {
		t.Log("pg_wait_sampling is not in this image; the wait profile part is skipped")
		if rep.Wait.Available || rep.Wait.Hint == "" {
			t.Fatalf("wait profile without the extension: %+v", rep.Wait)
		}
	}

	// Unknown names never turn into a reset of everything.
	if _, err := o.ResetQueries(ctx, QueryResetRequest{Role: "nobody"}); err == nil || !strings.Contains(err.Error(), "no such role") {
		t.Fatalf("unknown role: %v", err)
	}
	if _, err := o.ResetQueries(ctx, QueryResetRequest{Database: "nodb"}); err == nil || !strings.Contains(err.Error(), "no such database") {
		t.Fatalf("unknown database: %v", err)
	}
	// One statement only.
	if _, err := o.ResetQueries(ctx, QueryResetRequest{Role: "app", Database: "app", QueryID: countID}); err != nil {
		t.Fatal(err)
	}
	rep, err = o.Queries(ctx, QueryFilter{Role: "app", Database: "app", Limit: MaxQueryLimit})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range rep.Statements {
		if s.QueryID == countID {
			t.Fatal("the statement survived its reset")
		}
	}
	if len(rep.Statements) == 0 {
		t.Fatal("other statements of the role were reset too")
	}
	// A role.
	if _, err := o.ResetQueries(ctx, QueryResetRequest{Role: "other"}); err != nil {
		t.Fatal(err)
	}
	rep, _ = o.Queries(ctx, QueryFilter{Role: "other"})
	if len(rep.Statements) != 0 {
		t.Fatalf("role reset left %d statements", len(rep.Statements))
	}
	// Everything.
	res, err := o.ResetQueries(ctx, QueryResetRequest{WaitSampling: waits})
	if err != nil || !res.Statements || res.WaitSampling != waits {
		t.Fatalf("reset all: %+v %v", res, err)
	}
	rep, _ = o.Queries(ctx, QueryFilter{Database: "app", Role: "app"})
	if len(rep.Statements) != 0 {
		t.Fatalf("full reset left %d statements", len(rep.Statements))
	}
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}
