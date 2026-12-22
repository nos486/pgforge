package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestUpgradeLive runs pg_upgrade for real with a bridge image that has
// /usr/lib/postgresql/<old>/bin and <new>/bin, TimescaleDB in both, and
// uid 999:
//
//	PGFORGE_IT_UPGRADE_IMAGE=pgforge-it/bridge:17-to-18 go test ./internal/agent -run TestUpgradeLive
//
// It creates a PostgreSQL 17 cluster with a hypertable, upgrades it, reverts,
// upgrades again, starts PostgreSQL 18 on it and finalizes.
func TestUpgradeLive(t *testing.T) {
	image := os.Getenv("PGFORGE_IT_UPGRADE_IMAGE")
	if image == "" {
		t.Skip("set PGFORGE_IT_UPGRADE_IMAGE to run pg_upgrade in Docker")
	}
	ctx := context.Background()
	x := OSExec{}
	root := t.TempDir()
	data, wal := filepath.Join(root, pgDataParentHost), filepath.Join(root, pgWALHost)
	for _, d := range []string{filepath.Join(root, pgDataHost), wal} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		_ = os.Chown(d, 999, 999)
	}
	_ = os.Chown(data, 999, 999)
	run := func(args ...string) string {
		t.Helper()
		out, err := x.Exec(ctx, "docker", args...)
		if err != nil {
			t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return out
	}
	mounts := []string{"--user", "999:999", "-v", data + ":/var/lib/postgresql/data", "-v", wal + ":/var/lib/postgresql/wal"}
	const name = "pgforge-it-upgrade"
	start := func(major string) {
		_, _ = x.Exec(ctx, "docker", "rm", "-f", name)
		args := append([]string{"run", "-d", "--name", name, "--network", "none"}, mounts...)
		run(append(args, image, "/usr/lib/postgresql/"+major+"/bin/postgres", "-D", "/var/lib/postgresql/data/pgdata",
			"-c", "listen_addresses=", "-c", "unix_socket_directories=/tmp", "-c", "shared_preload_libraries=timescaledb")...)
		for i := 0; i < 60; i++ {
			if _, err := x.Exec(ctx, "docker", "exec", name, "/usr/lib/postgresql/"+major+"/bin/pg_isready", "-h", "/tmp"); err == nil {
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatal(run("logs", name))
	}
	psql := func(major, db, q string) string {
		return strings.TrimSpace(run("exec", name, "/usr/lib/postgresql/"+major+"/bin/psql", "-h", "/tmp", "-U", "postgres", "-d", db, "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c", q))
	}
	stop := func() { run("stop", "-t", "60", name); run("rm", name) }
	t.Cleanup(func() {
		_, _ = x.Exec(context.Background(), "docker", "rm", "-f", name)
		_, _ = x.Exec(context.Background(), "docker", "run", "--rm", "-v", root+":/r", image, "rm", "-rf", "/r/app")
	})

	initdb := []string{"--data-checksums", "--encoding=UTF8", "--locale=C.UTF-8"}
	args := append([]string{"run", "--rm", "--network", "none"}, mounts...)
	run(append(args, image, "/usr/lib/postgresql/17/bin/initdb", "-D", "/var/lib/postgresql/data/pgdata", "--waldir=/var/lib/postgresql/wal", "-U", "postgres", "--data-checksums", "--encoding=UTF8", "--locale=C.UTF-8")...)
	start("17")
	psql("17", "postgres", "CREATE DATABASE app")
	psql("17", "app", "CREATE EXTENSION timescaledb")
	psql("17", "app", "CREATE TABLE m(t timestamptz NOT NULL, v int)")
	psql("17", "app", "SELECT create_hypertable('m', by_range('t', interval '1 day'))")
	psql("17", "app", "INSERT INTO m SELECT now() - g * interval '1 hour', g FROM generate_series(1, 500) g")
	stop()

	_ = os.Chown(data, 0, 0) // as Standards creates it on a node
	u := &Upgrade{B: &Backup{X: x, Root: root}}
	stopped := func(context.Context) error { return nil }
	req := UpgradeRequest{Image: image, OldMajor: 17, NewMajor: 18, Preload: "timescaledb", InitDB: initdb}
	wait := func() *UpgradeRun {
		t.Helper()
		for i := 0; i < 600; i++ {
			if r := u.Status(); r != nil && r.Status != PITRRunning {
				return r
			}
			time.Sleep(500 * time.Millisecond)
		}
		t.Fatal("pg_upgrade did not finish")
		return nil
	}
	if _, err := u.StartData(ctx, UpgradeRequest{Image: image, OldMajor: 17, NewMajor: 18, InitDB: []string{"--pwfile=/etc/passwd"}}, stopped); err == nil {
		t.Fatal("an unknown initdb option was accepted")
	}
	if _, err := u.StartData(ctx, req, stopped); err != nil {
		t.Fatal(err)
	}
	r := wait()
	if r.Status != PITRDone || r.Phase != PhaseUpgraded {
		t.Fatalf("upgrade: %s %s\n%s", r.Status, r.Error, r.Log)
	}
	t.Logf("pg_upgrade took %s", r.Timings["pg_upgrade"])

	// Revert before the new major started: PostgreSQL 17 works again.
	if msg, err := u.Revert(ctx, stopped); err != nil {
		t.Fatal(err)
	} else {
		t.Log(msg)
	}
	start("17")
	if n := psql("17", "app", "SELECT count(*) FROM m"); n != "500" {
		t.Fatalf("after revert: %s", n)
	}
	stop()

	// Upgrade again, start 18 and commit.
	if _, err := u.StartData(ctx, req, stopped); err != nil {
		t.Fatal(err)
	}
	if r := wait(); r.Status != PITRDone {
		t.Fatalf("second upgrade: %s\n%s", r.Error, r.Log)
	}
	start("18")
	u.Commit()
	if v := psql("18", "postgres", "SHOW server_version_num"); !strings.HasPrefix(v, "18") {
		t.Fatal(v)
	}
	if n := psql("18", "app", "SELECT count(*) FROM m"); n != "500" {
		t.Fatalf("rows after upgrade: %s", n)
	}
	if n := psql("18", "app", "SELECT count(*) FROM timescaledb_information.hypertables"); n != "1" {
		t.Fatalf("hypertables after upgrade: %s", n)
	}
	if _, err := u.Revert(ctx, stopped); err == nil {
		t.Fatal("revert after the new major started")
	}
	stop()
	msg, err := u.Finalize(ctx, 17, 18)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(msg)
	if _, err := os.Stat(filepath.Join(data, "pgdata.pg17")); err == nil {
		t.Fatal("the old data directory is still there")
	}
	start("18")
	if n := psql("18", "app", "SELECT count(*) FROM m"); n != "500" {
		t.Fatalf("rows after finalize: %s", n)
	}
}
