package render

import (
	"regexp"
	"strconv"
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
		"archive_command":          archiveCommand(example(t)),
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
	// The VIP leaves a load balancer that has no way to the primary while the other has one.
	for _, want := range []string{"    server lb-b 10.10.0.22:7000\n", "if { nbsrv(pg_rw) eq 0 } { nbsrv(primary_gone) eq 0 } { nbsrv(other_lb) gt 0 }", "if { path /primary-seen } { nbsrv(pg_rw) gt 0 }"} {
		if !strings.Contains(cfg, want) {
			t.Errorf("haproxy.cfg has no %q", want)
		}
	}
	for _, want := range []string{"use_backend pg_ro_primary if { nbsrv(pg_ro_replicas) eq 0 }", "listen pg_rw_direct", "bind 10.50.0.100:5434", "server pg-node3 10.10.0.13:6432"} {
		if !strings.Contains(cfg, want) {
			t.Errorf("haproxy.cfg missing %q", want)
		}
	}
}

// When the primary changes, both load balancers lose it, and each one learns
// some seconds later that the other lost it too. Until then neither may give
// the VIP up: keepalived would release it after three failed checks.
func TestVIPStaysDuringAPrimaryChange(t *testing.T) {
	seconds := func(cfg, backend, word string) int {
		t.Helper()
		_, rest, ok := strings.Cut(cfg, backend+"\n")
		_, rest, found := strings.Cut(rest, "default-server ")
		line, _, _ := strings.Cut(rest, "\n")
		m := regexp.MustCompile(`\b` + word + ` (\d+)s?\b`).FindStringSubmatch(line)
		if !ok || !found || m == nil {
			t.Fatalf("%s has no %s: %s", backend, word, line)
		}
		n, _ := strconv.Atoi(m[1])
		return n
	}
	for _, every := range []string{"1s", "2s", "5s", "10s"} {
		c := example(t)
		c.HAProxy.CheckInterval = every
		s, _ := c.Server("lb-a")
		files, err := Server(c, s)
		if err != nil {
			t.Fatal(err)
		}
		cfg := string(find(files, "/app/haproxy/config/haproxy.cfg").Content)
		// The longest time until a loss is seen: one interval, then the fast ones.
		latest := func(backend string) int {
			return seconds(cfg, backend, "inter") + (seconds(cfg, backend, "fall")-1)*seconds(cfg, backend, "fastinter")
		}
		known := latest("listen pg_rw") + latest("backend other_lb")
		gone := (seconds(cfg, "backend primary_gone", "fall") - 1) * seconds(cfg, "backend primary_gone", "inter")
		if keepalived := 2 * 2; gone+keepalived < known {
			t.Errorf("checks every %s: the VIP can go %d s after the loss, and the other one's loss is known after %d s", every, gone+keepalived, known)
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
	if !strings.Contains(lb, "ip daddr 10.50.0.100 tcp dport { 5432, 5433 } ip saddr @client_nets accept") ||
		!strings.Contains(lb, "ip daddr 10.50.0.100 tcp dport { 5432, 5433 } ip saddr @controller accept") {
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

// Two clusters of one controller: one Alertmanager and one Loki serve both,
// and it does not matter which cluster was applied last.
func TestControllerFilesServeEveryCluster(t *testing.T) {
	a, b := example(t), example(t)
	a.Monitoring.WebhookURL, a.Monitoring.EmailTo = "https://hooks.internal/a", nil
	a.Monitoring.Loki = spec.LokiSettings{Enabled: true, RetentionDays: 30, IngestionRateMB: 4}
	b.Name = "second"
	b.Servers[0].IP = "10.10.0.111"
	b.Monitoring.WebhookURL, b.Monitoring.EmailTo = "", []string{"b@example.internal"}
	b.Monitoring.SMTPSmarthost, b.Monitoring.SMTPFrom = "smtp-b.internal:25", "pg@example.internal"
	b.Monitoring.Loki = spec.LokiSettings{Enabled: true, RetentionDays: 7, IngestionRateMB: 2}
	a.ApplyDefaults()
	b.ApplyDefaults()
	SameController = func(c *spec.Cluster) ([]*spec.Cluster, error) {
		if c.Name == a.Name {
			return []*spec.Cluster{b}, nil
		}
		return []*spec.Cluster{a}, nil
	}
	defer func() { SameController = nil }()
	ctrl := func(c *spec.Cluster) []File {
		t.Helper()
		files, err := Server(c, c.With(spec.RoleController)[0])
		if err != nil {
			t.Fatal(err)
		}
		return files
	}
	fa, fb := ctrl(a), ctrl(b)
	for _, p := range []string{"/app/alertmanager/config/alertmanager.yml", "/app/loki/config/loki.yml", "/app/alloy/config/config.alloy", "/app/alloy/docker-compose.yml"} {
		x, y := find(fa, p), find(fb, p)
		if x == nil || y == nil || string(x.Content) != string(y.Content) {
			t.Errorf("%s depends on the cluster that is applied", p)
		}
	}

	var am struct {
		Route struct {
			Routes []struct {
				Matchers []string
				Receiver string
			}
		}
		Receivers []struct {
			Name    string
			Webhook []struct{ URL string }                 `yaml:"webhook_configs"`
			Email   []struct{ To, Smarthost, From string } `yaml:"email_configs"`
		}
	}
	if err := yaml.Unmarshal(find(fa, "/app/alertmanager/config/alertmanager.yml").Content, &am); err != nil {
		t.Fatal(err)
	}
	if len(am.Route.Routes) != 2 || am.Route.Routes[0].Receiver != "cluster-main" || am.Route.Routes[1].Matchers[0] != `cluster="second"` || len(am.Receivers) != 3 {
		t.Fatalf("routes: %+v", am)
	}
	def, ra, rb := am.Receivers[0], am.Receivers[1], am.Receivers[2]
	if len(ra.Webhook) != 1 || ra.Webhook[0].URL != "https://hooks.internal/a" || len(ra.Email) != 0 {
		t.Errorf("receiver of main: %+v", ra)
	}
	if len(rb.Webhook) != 0 || len(rb.Email) != 1 || rb.Email[0].Smarthost != "smtp-b.internal:25" || rb.Email[0].From != "pg@example.internal" {
		t.Errorf("receiver of second: %+v", rb)
	}
	if len(def.Webhook) != 1 || len(def.Email) != 1 {
		t.Errorf("default receiver: %+v", def)
	}

	loki := string(find(fa, "/app/loki/config/loki.yml").Content)
	for _, want := range []string{"retention_period: 720h", "ingestion_rate_mb: 6", "selector: '{cluster=\"main\"}'", "selector: '{cluster=\"second\"}'", "period: 168h"} {
		if !strings.Contains(loki, want) {
			t.Errorf("loki.yml lacks %q:\n%s", want, loki)
		}
	}

	// Half-set e-mail must not make Alertmanager refuse the file for everyone.
	b.Monitoring.SMTPFrom = ""
	if am := string(find(ctrl(a), "/app/alertmanager/config/alertmanager.yml").Content); strings.Contains(am, "email_configs") {
		t.Errorf("incomplete e-mail settings rendered:\n%s", am)
	}

	// Loki stays reachable when a cluster without logs is applied.
	a.Monitoring.Loki.Enabled = false
	fa = ctrl(a)
	if find(fa, "/app/loki/config/loki.yml") != nil {
		t.Error("a cluster without logs rendered Loki")
	}
	if nft := string(find(fa, NftablesPath).Content); !strings.Contains(nft, "tcp dport 3100 ip saddr @other_nodes accept") {
		t.Errorf("Loki port closed for the other cluster:\n%s", nft)
	}
	if pol, err := Firewalld(a, a.With(spec.RoleController)[0]); err != nil || !strings.Contains(string(pol), "3100") {
		t.Errorf("firewalld closed Loki for the other cluster: %v", err)
	}
}

// A database made from template0 (a restore, a migration) has no lookup
// function, so PgBouncer asks for passwords in one fixed database.
func TestPgBouncerLooksUpUsersInOneDatabase(t *testing.T) {
	b, err := templateFS.ReadFile("templates/pgbouncer.ini.tmpl")
	if err != nil || !strings.Contains(string(b), "\nauth_dbname = postgres\n") {
		t.Fatalf("auth_dbname is not set: %v", err)
	}
}
