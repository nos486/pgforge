package agent

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

func monitorText(m *Monitor, f func(context.Context, *promText)) string {
	m.collect(context.Background(), "fast", time.Minute, f)
	var sb strings.Builder
	m.WriteMetrics(&sb, "pgbackrest")
	return sb.String()
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestMonitorFast(t *testing.T) {
	const id = "aaaa"
	x := &fakeExec{out: map[string]string{
		"docker ps -aq": id + "\nbbbb\n",
		"docker inspect": `[{"Id":"aaaa","Name":"/haproxy","RestartCount":4,"State":{"Running":true,"StartedAt":"2026-12-22T10:00:00Z","Health":{"Status":"unhealthy"}},
		   "NetworkSettings":{"Ports":{"80/tcp":null}}},
		  {"Id":"bbbb","Name":"/other","State":{"Running":true},"NetworkSettings":{"Ports":{"80/tcp":[{"HostIp":"0.0.0.0","HostPort":"8080"}],"81/tcp":[{"HostIp":"127.0.0.1","HostPort":"81"}]}}}]`,
		"nft list chain inet pgfort input": "chain input { type filter hook input priority -5; policy drop; }",
	}}
	dir := t.TempDir()
	SetHostRoot(dir)
	defer SetHostRoot("/")
	writeFile(t, filepath.Join(dir, "sys/fs/cgroup/system.slice/docker-aaaa.scope/cpu.stat"), "usage_usec 2500000\nuser_usec 1\n")
	writeFile(t, filepath.Join(dir, "sys/fs/cgroup/system.slice/docker-aaaa.scope/memory.current"), "1000\n")
	writeFile(t, filepath.Join(dir, "sys/fs/cgroup/system.slice/docker-aaaa.scope/memory.stat"), "inactive_file 400\n")
	writeFile(t, filepath.Join(dir, "app/haproxy/docker-compose.yml"), "services:\n  haproxy:\n    container_name: haproxy\n")
	writeFile(t, filepath.Join(dir, "app/keepalived/docker-compose.yml"), "services:\n  keepalived:\n    container_name: keepalived\n")
	m := &Monitor{O: newOps(t, x), Root: dir, Addrs: func() ([]net.Addr, error) {
		return []net.Addr{&net.IPNet{IP: net.ParseIP("10.0.0.100"), Mask: net.CIDRMask(24, 32)}}, nil
	}}
	if out := monitorText(m, m.fast); out != "" {
		t.Fatalf("metrics without a job file:\n%s", out)
	}
	b, _ := json.Marshal(render.MonitorJob{Projects: []string{"haproxy", "keepalived"}, Firewall: "nftables", VIP: "10.0.0.100"})
	writeFile(t, filepath.Join(dir, render.MonitorJobPath), string(b))
	out := monitorText(m, m.fast)
	for _, want := range []string{
		"pgfort_docker_up 1\n",
		`pgfort_container_running{container="haproxy",project="haproxy"} 1`,
		`pgfort_container_running{container="keepalived",project="keepalived"} 0`,
		`pgfort_container_restarts_total{container="haproxy",project="haproxy"} 4`,
		`pgfort_container_healthy{container="haproxy",project="haproxy"} 0`,
		`pgfort_container_cpu_seconds_total{container="haproxy",project="haproxy"} 2.5`,
		`pgfort_container_memory_bytes{container="haproxy",project="haproxy"} 600`,
		`pgfort_container_published_port{container="other",port="80/tcp",host_ip="0.0.0.0",host_port="8080"} 1`,
		`pgfort_firewall_loaded{backend="nftables"} 1`,
		`pgfort_vip_held{vip="10.0.0.100"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %s in\n%s", want, out)
		}
	}
	if strings.Contains(out, "81/tcp") || strings.Contains(out, "pgfort_pg_") {
		t.Errorf("unexpected metrics:\n%s", out)
	}

	x.fail = map[string]error{"docker ps": os.ErrDeadlineExceeded, "nft list": os.ErrNotExist}
	out = monitorText(m, m.fast)
	if !strings.Contains(out, "pgfort_docker_up 0\n") || strings.Contains(out, "container_running") || !strings.Contains(out, `firewall_loaded{backend="nftables"} 0`) {
		t.Errorf("Docker down:\n%s", out)
	}
}

func TestMonitorPostgresDown(t *testing.T) {
	x := &fakeExec{fail: map[string]error{"docker exec": os.ErrNotExist}}
	m := &Monitor{O: newOps(t, x), Root: t.TempDir()}
	if out := monitorText(m, m.postgres); !strings.Contains(out, "pgfort_pg_answers 0") || strings.Contains(out, "wal_dir") {
		t.Fatal(out)
	}
}

// Opt-in like the other IT tests: PGFORT_IT_DOCKER=1. PGFORT_IT_IMAGE picks
// another image; the TimescaleDB part needs one that has the extension.
func TestMonitorIT(t *testing.T) {
	if os.Getenv("PGFORT_IT_DOCKER") != "1" {
		t.Skip("set PGFORT_IT_DOCKER=1")
	}
	image := os.Getenv("PGFORT_IT_IMAGE")
	if image == "" {
		image = "timescale/timescaledb:latest-pg17"
	}
	ts := strings.Contains(image, "timescale")
	args := []string{"run", "-d", "--name", itContainer, "-e", "POSTGRES_HOST_AUTH_METHOD=trust", image, "-c", "archive_mode=on", "-c", "archive_command=false"}
	if ts {
		args = append(args, "-c", "shared_preload_libraries=timescaledb")
	}
	_ = exec.Command("docker", "rm", "-f", itContainer).Run()
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	defer exec.Command("docker", "rm", "-f", itContainer).Run()
	ctx := context.Background()
	o := &Ops{X: itExec{}}
	m := &Monitor{O: o, Root: t.TempDir()}
	ready := 0
	for i := 0; i < 60 && ready < 3; i++ { // the image restarts PostgreSQL once
		if _, err := o.psql(ctx, "postgres", "select 1"); err == nil {
			ready++
		} else {
			ready = 0
		}
		time.Sleep(time.Second)
	}
	for _, q := range []string{
		"CREATE TABLE public.t AS SELECT g FROM generate_series(1, 20000) g",
		"ALTER TABLE public.t SET (autovacuum_enabled = off)", "DELETE FROM public.t",
		"SELECT pg_create_physical_replication_slot('dr_site', true)", "SELECT pg_switch_wal()",
	} {
		if _, err := o.psql(ctx, "postgres", q); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(2 * time.Second)
	out := monitorText(m, m.postgres)
	for _, want := range []string{"pgfort_pg_answers 1", "pgfort_pg_archive_ready_files ", "pgfort_pg_checksum_failures_total 0", "pgfort_pg_config_file_errors 0",
		`pgfort_pg_replication_slot_active{slot="dr_site"} 0`, `pgfort_pg_replication_slot_lost{slot="dr_site"} 0`, "pgfort_pg_streaming_replicas 0"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %s in\n%s", want, out)
		}
	}
	// Two sessions of one user, one of them in an open transaction.
	for _, q := range []string{"SELECT pg_sleep(20)", "BEGIN; SELECT 1; \\! sleep 20"} {
		c := exec.Command("docker", "exec", "-i", itContainer, "psql", "-U", "postgres", "-X")
		c.Stdin = strings.NewReader(q + ";\n")
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
	}
	// A table backup of PgFort itself.
	own := exec.Command("docker", "exec", "-i", "-e", "PGAPPNAME=pgfort-backup", itContainer, "psql", "-U", "postgres", "-X")
	own.Stdin = strings.NewReader("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; \\! sleep 12\n")
	if err := own.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(6 * time.Second)
	if x := monitorText(m, m.postgres); !regexp.MustCompile(`idle_in_transaction_seconds [5-9]`).MatchString(x) || !regexp.MustCompile(`longest_transaction_seconds [5-9]`).MatchString(x) {
		t.Errorf("a client's open transaction:\n%s", x)
	}
	sess := monitorText(m, m.sessions)
	for _, want := range []string{
		`pgfort_pg_sessions{datname="postgres",usename="postgres",state="active"} 1`,
		`pgfort_pg_sessions{datname="postgres",usename="postgres",state="idle in transaction"} 2`,
		`pgfort_pg_session_age_max_seconds{datname="postgres",usename="postgres"} `,
		`pgfort_pg_connected_users{datname="postgres"} 1`, `pgfort_pg_database_sessions_total{datname="postgres"} `,
		`pgfort_pg_database_sessions_lost_total{datname="postgres",reason="killed"} 0`,
	} {
		if !strings.Contains(sess, want) {
			t.Errorf("missing %s in\n%s", want, sess)
		}
	}
	if strings.Contains(out, "archive_ready_files 0") {
		t.Error("no WAL file waits for the failing archive command")
	}
	if ts {
		for _, q := range []string{
			"CREATE EXTENSION IF NOT EXISTS timescaledb SCHEMA public",
			"CREATE TABLE public.h (at timestamptz NOT NULL, v int)", "SELECT public.create_hypertable('public.h', 'at')",
			"INSERT INTO public.h SELECT now() - g * interval '1 day', g FROM generate_series(0, 60) g",
			"ALTER TABLE public.h SET (timescaledb.compress)", "SELECT public.add_compression_policy('public.h', interval '7 days')",
			"CREATE TABLE public.h2 (at timestamptz NOT NULL, v int)", "SELECT public.create_hypertable('public.h2', 'at')",
			"SELECT public.alter_job(public.add_retention_policy('public.h2', interval '7 days'), scheduled => false)",
		} {
			if _, err := o.psql(ctx, "postgres", q); err != nil {
				t.Fatal(err)
			}
		}
	}
	out = monitorText(m, m.databases)
	if !strings.Contains(out, `pgfort_pg_table_dead_rows{datname="postgres",table="public.t"} 20000`) {
		t.Errorf("dead rows:\n%s", out)
	}
	if ts && !regexp.MustCompile(`pgfort_tsdb_job_paused\{datname="postgres",job_id="\d+",proc="policy_retention",hypertable="public.h2"\} 1`).MatchString(out) {
		t.Errorf("a paused policy is not reported:\n%s", out)
	}
	if ts && (!strings.Contains(out, "pgfort_tsdb_job_late_seconds") || !strings.Contains(out, `pgfort_tsdb_uncompressed_chunks{datname="postgres",hypertable="public.h"}`)) {
		t.Errorf("TimescaleDB:\n%s", out)
	}
}

// The one-time containers of the Docker kit end with 0; only a failed one is
// a container that does not run.
func TestMonitorOneTimeContainers(t *testing.T) {
	kit, err := os.ReadFile("../../deploy/docker/docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "app/pgfort/docker-compose.yml"), string(kit))
	b, _ := json.Marshal(render.MonitorJob{Projects: []string{"pgfort"}})
	writeFile(t, filepath.Join(dir, render.MonitorJobPath), string(b))
	setup, images := `pgfort_container_running{container="pgfort-setup",project="pgfort"}`, `pgfort_container_running{container="pgfort-images",project="pgfort"}`
	for name, c := range map[string]struct {
		list string
		want []string // of the two series; the others must be missing
	}{
		"done":    {`[{"Id":"a","Name":"/pgfort-setup","State":{"Status":"exited"}},{"Id":"b","Name":"/pgfort-images","State":{"Status":"exited"}}]`, nil},
		"removed": {`[]`, nil},
		"failed":  {`[{"Id":"a","Name":"/pgfort-setup","State":{"Status":"exited","ExitCode":1}},{"Id":"b","Name":"/pgfort-images","State":{"Status":"created"}}]`, []string{setup + " 0", images + " 0"}},
		"at work": {`[{"Id":"a","Name":"/pgfort-setup","State":{"Status":"exited"}},{"Id":"b","Name":"/pgfort-images","State":{"Status":"running","Running":true}}]`, []string{images + " 1"}},
	} {
		m := &Monitor{O: newOps(t, &fakeExec{out: map[string]string{"docker ps -aq": "a\nb\n", "docker inspect": c.list}}), Root: dir}
		out := monitorText(m, m.fast)
		if n := strings.Count(out, setup) + strings.Count(out, images); n != len(c.want) {
			t.Errorf("%s: %d series\n%s", name, n, out)
		}
		for _, w := range append(c.want, `pgfort_container_running{container="pgfort",project="pgfort"} 0`) {
			if !strings.Contains(out, w+"\n") {
				t.Errorf("%s: missing %s", name, w)
			}
		}
	}
}
