package render

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
)

func example(t *testing.T) *spec.Cluster {
	t.Helper()
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func find(files []File, path string) *File {
	for i := range files {
		if files[i].Path == path {
			return &files[i]
		}
	}
	return nil
}

func TestRenderStandard(t *testing.T) {
	c := example(t)
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	db := all["pg-node1"]
	for _, p := range []string{
		"/app/postgres/config/patroni.yml", "/app/postgres/docker-compose.yml",
		"/app/pgbouncer/config/pgbouncer.ini", "/app/etcd/config/etcd.yml",
		"/app/pgbackrest/config/pgbackrest.conf", "/app/pgforge-agent/config/nftables.nft",
	} {
		if find(db, p) == nil {
			t.Errorf("pg-node1 missing %s", p)
		}
	}
	if find(db, "/app/haproxy/config/haproxy.cfg") != nil {
		t.Error("db node must not get haproxy in the standard profile")
	}
	lb := all["lb-a"]
	if find(lb, "/app/haproxy/config/haproxy.cfg") == nil || find(lb, "/app/keepalived/config/keepalived.conf") == nil {
		t.Fatal("lb-a missing haproxy/keepalived")
	}
	ka := string(find(lb, "/app/keepalived/config/keepalived.conf").Content)
	if !strings.Contains(ka, "priority 110") || !strings.Contains(ka, "10.10.0.22") {
		t.Errorf("keepalived on lb-a: wrong priority/peer:\n%s", ka)
	}
	kb := string(find(all["lb-b"], "/app/keepalived/config/keepalived.conf").Content)
	if !strings.Contains(kb, "priority 100") {
		t.Error("lb-b must have priority 100")
	}
	repo := string(find(all["repo"], "/app/pgbackrest/config/pgbackrest.conf").Content)
	if !strings.Contains(repo, "pg3-host=10.10.0.13") || !strings.Contains(repo, "repo1-cipher-type=aes-256-cbc") {
		t.Errorf("repo config:\n%s", repo)
	}
}

func TestPatroniYAML(t *testing.T) {
	c := example(t)
	s, _ := c.Server("pg-node2")
	b, err := Patroni(c, s)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(b, &doc); err != nil {
		t.Fatalf("invalid yaml: %v\n%s", err, b)
	}
	if doc["name"] != "pg-node2" || doc["scope"] != "pgf-main" {
		t.Fatalf("name/scope: %v %v", doc["name"], doc["scope"])
	}
	params := doc["bootstrap"].(map[string]any)["dcs"].(map[string]any)["postgresql"].(map[string]any)["parameters"].(map[string]any)
	want := map[string]string{
		"shared_buffers":           "16GB",
		"max_worker_processes":     "43",
		"shared_preload_libraries": SharedPreloadLibraries,
		"archive_command":          "pgbackrest --stanza=pgf-main archive-push %p",
		"cron.timezone":            "Asia/Tehran",
		"allow_alter_system":       "off",
	}
	for k, v := range want {
		if params[k] != v {
			t.Errorf("%s = %v, want %v", k, params[k], v)
		}
	}
	hosts := doc["etcd3"].(map[string]any)["hosts"].([]any)
	if len(hosts) != 3 {
		t.Errorf("etcd hosts: %v", hosts)
	}
	if !strings.Contains(string(b), "{{ secret:pg_superuser }}") {
		t.Error("secret placeholder missing")
	}
}

func TestManagedParameterRejected(t *testing.T) {
	c := example(t)
	c.Parameters["archive_command"] = "/bin/true"
	if _, err := ClusterParameters(c); err == nil {
		t.Fatal("archive_command must be rejected")
	}
}

func TestGlobalOnlyOverrideRejected(t *testing.T) {
	c := example(t)
	c.Servers[0].Overrides = map[string]string{"max_connections": "1000"}
	if _, err := Server(c, c.Servers[0]); err == nil {
		t.Fatal("per-node max_connections must be rejected")
	}
	c.Servers[0].Overrides = map[string]string{"work_mem": "128MB"}
	b, err := Patroni(c, c.Servers[0])
	if err != nil || !strings.Contains(string(b), "work_mem: 128MB") {
		t.Fatalf("override not rendered: %v", err)
	}
}

func TestHAProxyFallback(t *testing.T) {
	c := example(t)
	c.Replication.ROFallbackToPrimary = true
	c.Network.EnableRWDirect = true
	s, _ := c.Server("lb-a")
	files, err := Server(c, s)
	if err != nil {
		t.Fatal(err)
	}
	cfg := string(find(files, "/app/haproxy/config/haproxy.cfg").Content)
	for _, want := range []string{"use_backend pg_ro_primary if { nbsrv(pg_ro_replicas) eq 0 }", "listen pg_rw_direct", "bind 10.50.0.100:5434", "server pg-node3 10.10.0.13:6432"} {
		if !strings.Contains(cfg, want) {
			t.Errorf("haproxy.cfg missing %q", want)
		}
	}
}

func TestSecrets(t *testing.T) {
	in := []byte("a={{ secret:x_1 }} b={{ secret:y }}")
	if got := SecretNames(in); len(got) != 2 || got[0] != "x_1" {
		t.Fatalf("names: %v", got)
	}
	if _, err := ResolveSecrets(in, map[string]string{"x_1": "1"}); err == nil {
		t.Fatal("expected missing secret error")
	}
	out, err := ResolveSecrets(in, map[string]string{"x_1": "1", "y": "2"})
	if err != nil || string(out) != "a=1 b=2" {
		t.Fatalf("got %q %v", out, err)
	}
}

func TestNftablesPerRole(t *testing.T) {
	c := example(t)
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	lb := string(find(all["lb-a"], "/app/pgforge-agent/config/nftables.nft").Content)
	if !strings.Contains(lb, "ip daddr 10.50.0.100 tcp dport { 5432, 5433 } ip saddr @client_nets accept") {
		t.Errorf("lb nft:\n%s", lb)
	}
	if strings.Contains(lb, "@client_nets accept") && strings.Contains(lb, "database node") {
		t.Error("lb must not open db ports")
	}
	db := string(find(all["pg-node1"], "/app/pgforge-agent/config/nftables.nft").Content)
	if strings.Contains(db, "ip daddr 10.50.0.100") {
		t.Error("db node must not accept VIP traffic")
	}
	if strings.Contains(db, "0.0.0.0/0") {
		t.Error("no open CIDR")
	}
}
