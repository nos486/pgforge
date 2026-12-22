package controller

import (
	"bytes"
	"context"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/spec"
)

func TestProbeTargets(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if got := probeTargets(c); !maps.Equal(got, map[string]int{"rw": 5432, "ro": 5433}) {
		t.Errorf("standard cluster: %v", got)
	}
	c.DR.StandbyOf = &spec.StandbyOf{}
	if got := probeTargets(c); !maps.Equal(got, map[string]int{"ro": 5433}) {
		t.Errorf("a DR site has no writable primary: %v", got)
	}
	c.Network.VIP = ""
	if got := probeTargets(c); len(got) != 0 {
		t.Errorf("without a virtual IP: %v", got)
	}
}

func TestProbeMetrics(t *testing.T) {
	s := &Server{}
	s.probes.m = map[[2]string]probeResult{
		{"main", "ro"}: {Cluster: "main", Service: "ro", At: time.Unix(100, 0)},
		{"main", "rw"}: {Cluster: "main", Service: "rw", Up: true, Took: 20 * time.Millisecond, At: time.Unix(100, 0)},
	}
	var b bytes.Buffer
	s.probeMetrics(&b)
	for _, want := range []string{
		`pgforge_probe_up{cluster="main",service="rw"} 1`, `pgforge_probe_up{cluster="main",service="ro"} 0`,
		`pgforge_probe_duration_seconds{cluster="main",service="rw"} 0.02`,
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("no %s in\n%s", want, b.String())
		}
	}
}

// TestProbeIT writes and reads through a real PgBouncer with TLS.
// Opt-in: PGFORGE_IT_DOCKER=1 (needs Docker).
func TestProbeIT(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 to run against Docker")
	}
	image := func(env, def string) string {
		if v := os.Getenv(env); v != "" {
			return v
		}
		return def
	}
	docker := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v: %s", args[0], err, out)
		}
		return strings.TrimSpace(string(out))
	}
	root, err := ca.New("test")
	if err != nil {
		t.Fatal(err)
	}
	other, err := ca.New("other")
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := root.Issue(ca.Request{CommonName: "pg-node1", DNSNames: []string{"pg-node1"}})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"c.crt": string(leaf.CertPEM), "c.key": string(leaf.KeyPEM),
		"userlist.txt": `"pgforge_monitor" "s3cret"` + "\n",
		"pgbouncer.ini": `[databases]
* = host=pg port=5432
[pgbouncer]
listen_addr = *
listen_port = 6432
auth_type = scram-sha-256
auth_file = /etc/pgbouncer/userlist.txt
pool_mode = transaction
client_tls_sslmode = require
client_tls_cert_file = /etc/pgbouncer/c.crt
client_tls_key_file = /etc/pgbouncer/c.key
`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	netName := "pgforge-probe-it"
	docker("network", "create", netName)
	t.Cleanup(func() { _ = exec.Command("docker", "network", "rm", netName).Run() })
	pg := docker("run", "-d", "--network", netName, "--network-alias", "pg", "-e", "POSTGRES_PASSWORD=x", image("PGFORGE_IT_IMAGE", "postgres:18"))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-fv", pg).Run() })
	pb := docker("run", "-d", "--network", netName, "-p", "127.0.0.1::6432", "-v", dir+":/etc/pgbouncer:ro", "--entrypoint", "pgbouncer",
		image("PGFORGE_IT_PGBOUNCER_IMAGE", "mirror.gcr.io/edoburu/pgbouncer:latest"), "/etc/pgbouncer/pgbouncer.ini")
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-fv", pb).Run() })
	addr, _, _ := strings.Cut(docker("port", pb, "6432/tcp"), "\n")
	psql := func(sql string) (string, error) {
		out, err := exec.Command("docker", "exec", pg, "psql", "-h", "127.0.0.1", "-U", "postgres", "-Atc", sql).CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	deadline := time.Now().Add(time.Minute)
	for {
		if _, err := psql("CREATE ROLE pgforge_monitor LOGIN PASSWORD 's3cret' IN ROLE pg_monitor"); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
	}

	ctx := context.Background()
	before, _ := psql("SELECT pg_current_wal_flush_lsn()")
	if err := probe(ctx, addr, "s3cret", root.Pool(), true); err != nil {
		t.Fatalf("write: %v", err)
	}
	if out, err := psql("SELECT pg_current_wal_flush_lsn() > '" + before + "'"); err != nil || out != "t" {
		t.Errorf("the write did not reach the WAL: %s %v", out, err)
	}
	if err := probe(ctx, addr, "s3cret", root.Pool(), false); err != nil {
		t.Errorf("read: %v", err)
	}
	if err := probe(ctx, addr, "wrong", root.Pool(), true); err == nil {
		t.Error("a wrong password passes")
	}
	if err := probe(ctx, addr, "s3cret", other.Pool(), true); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("a certificate of another CA passes: %v", err)
	}
	// A commit that waits for a missing synchronous standby must fail the write and not the read.
	if out, err := psql("ALTER SYSTEM SET synchronous_standby_names = 'gone'"); err != nil {
		t.Fatal(out, err)
	}
	if out, err := psql("SELECT pg_reload_conf()"); err != nil {
		t.Fatal(out, err)
	}
	time.Sleep(time.Second)
	if err := probe(ctx, addr, "s3cret", root.Pool(), true); err == nil {
		t.Error("a write that no synchronous standby confirms passes")
	}
	if err := probe(ctx, addr, "s3cret", root.Pool(), false); err != nil {
		t.Errorf("read without a synchronous standby: %v", err)
	}
	// Nothing listens there.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := l.Addr().String()
	l.Close()
	if err := probe(ctx, dead, "s3cret", root.Pool(), true); err == nil {
		t.Error("a dead address passes")
	}
}
