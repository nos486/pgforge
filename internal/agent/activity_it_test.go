package agent

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Opt-in: PGFORGE_IT_DOCKER=1 go test ./internal/agent -run IT
// Runs the Activity, signal, WAL and disk guard SQL against a real
// TimescaleDB container.

const itContainer = "pgforge-it-activity"

// itExec runs the agent's docker commands against the test container.
type itExec struct{ OSExec }

func (x itExec) rewrite(args []string) []string {
	out := append([]string(nil), args...)
	if len(out) > 0 && out[0] == "exec" {
		for i := 1; i < len(out); i++ {
			if out[i] == "postgres" && out[i-1] != "-u" {
				out[i] = itContainer
				break
			}
		}
	}
	return out
}

func (x itExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return x.OSExec.Exec(ctx, name, x.rewrite(args)...)
}

func (x itExec) ExecInput(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	return x.OSExec.ExecInput(ctx, in, name, x.rewrite(args)...)
}

func startIT(t *testing.T) itExec {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	_ = exec.Command("docker", "rm", "-f", itContainer).Run()
	out, err := exec.Command("docker", "run", "-d", "--name", itContainer, "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
		"timescale/timescaledb:latest-pg17", "-c", "archive_mode=on", "-c", "archive_command=false",
		"-c", "shared_preload_libraries=timescaledb").CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", itContainer).Run() })
	x := itExec{}
	o := &Ops{X: x}
	for i := 0; ; i++ {
		if out, err := o.psql(context.Background(), "postgres", "SELECT 1"); err == nil && strings.TrimSpace(out) == "1" {
			// The entrypoint restarts the server once after initdb.
			time.Sleep(3 * time.Second)
			if _, err := o.psql(context.Background(), "postgres", "SELECT 1"); err == nil {
				break
			}
		}
		if i > 60 {
			t.Fatal("postgres did not start")
		}
		time.Sleep(time.Second)
	}
	return x
}

func TestActivityIT(t *testing.T) {
	x := startIT(t)
	ctx := context.Background()
	o := &Ops{X: x}
	if _, err := o.psql(ctx, "postgres", inPublic+"CREATE TABLE t (id int); SELECT pg_switch_wal(); CHECKPOINT; INSERT INTO t VALUES (1); SELECT pg_switch_wal()"); err != nil {
		t.Fatal(err)
	}
	bg := func(q string) {
		cmd := exec.Command("docker", "exec", "-u", "postgres", itContainer, "psql", "-X", "-q", "-h", "/var/run/postgresql", "-c", q)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	}
	bg("BEGIN; LOCK TABLE t IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(60)")
	time.Sleep(time.Second)
	bg("SELECT * FROM t")
	bg("SELECT count(*) FROM t")

	var r *ActivityReport
	var err error
	for i := 0; i < 20; i++ {
		r, err = o.Activity(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if r.Summary.Blocked == 2 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if len(r.LockTree) != 1 || len(r.LockTree[0].Blocks) != 2 || r.Summary.Blocked != 2 || r.MaxConnections == 0 {
		t.Fatalf("lock tree %+v summary %+v", r.LockTree, r.Summary)
	}
	root := r.LockTree[0].PID

	var walsender int
	for _, s := range r.Sessions {
		if s.BackendType == "checkpointer" {
			walsender = s.PID
		}
	}
	if _, err := o.SignalBackend(ctx, SignalRequest{PID: walsender, Action: SignalTerminate}); err == nil {
		t.Fatal("checkpointer signalled")
	}
	res, err := o.SignalBackend(ctx, SignalRequest{PID: root, Action: SignalTerminate})
	if err != nil || !res.Signaled || res.User != "postgres" {
		t.Fatalf("%v %+v", err, res)
	}
	for i := 0; i < 20; i++ {
		if r, _ = o.Activity(ctx); r != nil && r.Summary.Blocked == 0 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if r.Summary.Blocked != 0 {
		t.Fatalf("still blocked after terminating the root: %+v", r.LockTree)
	}

	w, err := o.WAL(ctx, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if w.WALFiles == 0 || w.Settings.MaxWALSize == 0 || w.ArchiveMode != "on" || w.Settings.MaxSlotWALKeepSize != -1 {
		t.Fatalf("wal %+v", w)
	}
	if _, err := o.psql(ctx, "postgres", "SELECT pg_create_physical_replication_slot('orphan', true)"); err != nil {
		t.Fatal(err)
	}
	if w, err = o.WAL(ctx, t.TempDir(), nil); err != nil || len(w.Slots) != 1 || w.Slots[0].Name != "orphan" || w.Slots[0].RetainedBytes == nil {
		t.Fatalf("%v %+v", err, w)
	}
	t.Logf("WAL: %d bytes, %d ready, archiver %+v, findings %+v", w.WALBytes, w.ReadyFiles, w.Archiver, w.Findings)
}

func TestDiskGuardIT(t *testing.T) {
	x := startIT(t)
	ctx := context.Background()
	o := &Ops{X: x}
	if _, err := o.psql(ctx, "postgres", "CREATE DATABASE metrics"); err != nil {
		t.Fatal(err)
	}
	if _, err := o.psqlInput(ctx, "metrics", inPublic+`CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE TABLE cpu (time timestamptz NOT NULL, v float);
SELECT create_hypertable('cpu', 'time');
ALTER TABLE cpu SET (timescaledb.compress);
SELECT add_compression_policy('cpu', INTERVAL '7 days');`); err != nil {
		t.Fatal(err)
	}
	scheduled := func() string {
		out, err := o.psql(ctx, "metrics", "SELECT scheduled FROM timescaledb_information.jobs WHERE proc_name IN ('policy_compression', 'policy_columnstore')")
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(out)
	}
	if scheduled() != "t" {
		t.Fatal("policy not scheduled")
	}
	root := t.TempDir()
	os.MkdirAll(root+"/app/postgres/data/wal", 0o755)
	used := 0.95
	g := &DiskGuard{X: x, Root: root, Statfs: func(string) (FSUsage, error) { return FSUsage{UsedRatio: used}, nil }}
	st := g.Check(ctx, time.Now())
	if !st.Engaged || st.Role != "primary" || len(st.Paused) != 1 || st.Paused[0].Database != "metrics" || len(st.Errors) != 0 {
		t.Fatalf("%+v", st)
	}
	if scheduled() != "f" {
		t.Fatal("compression policy still scheduled")
	}
	used = 0.5
	if st = g.Check(ctx, time.Now()); st.Engaged || len(st.Paused) != 0 || len(st.Errors) != 0 {
		t.Fatalf("%+v", st)
	}
	if scheduled() != "t" {
		t.Fatal("compression policy not resumed")
	}
}
