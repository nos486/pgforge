package render

import (
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/spec"
)

func TestReadServer(t *testing.T) {
	c := example(t)
	node := c.With(spec.RoleDB)[2].Name
	for i := range c.Servers {
		if c.Servers[i].Name == node {
			c.Servers[i].ReadServer = &spec.ReadServer{Databases: []string{"sales", "x-1"}, Users: []string{"ali"}}
		}
	}
	c.ApplyDefaults()
	if fs := c.Validate(); spec.Blocked(fs) {
		t.Fatal(fs)
	}
	const dir = "/app/pgbouncer/config/"
	has := func(server, path string, want ...string) string {
		t.Helper()
		got := standardFile(t, c, server, path)
		for _, w := range want {
			if !strings.Contains(got, w) {
				t.Errorf("%s on %s has no %q", path, server, w)
			}
		}
		return got
	}
	hba := has(node, dir+"pgbouncer_hba.conf", `host "sales","x-1" "ali" 0.0.0.0/0 scram-sha-256`)
	if strings.Contains(hba, "host all") {
		t.Error("the read server opens every database")
	}
	other := c.With(spec.RoleDB)[0].Name
	has(other, dir+"pgbouncer_hba.conf", "host all \"ali\" 0.0.0.0/0 reject\nhost all all 0.0.0.0/0 scram-sha-256")
	has(other, dir+"pgbouncer.ini", "\nauth_type = hba\n")
	has(node, "/app/postgres/config/patroni.yml", "nosync: true", "failover_priority: 0", "max_standby_streaming_delay: 1h")

	lb := c.With(spec.RoleLB)[0].Name
	cfg := has(lb, "/app/haproxy/config/haproxy.cfg", "listen pg_read_"+node, ":5436\n")
	_, pool, _ := strings.Cut(cfg, "backend pg_ro_replicas")
	pool, own, _ := strings.Cut(pool, "listen pg_read_")
	if strings.Contains(pool, "server "+node+" ") || strings.Count(own, "server "+node+" ") == 0 {
		t.Error("the read server must be behind its own port and not in the general pool")
	}
	has(lb, NftablesPath, "dport 5436 ip saddr @client_nets accept")
}

// Without a read server the pooler keeps the configuration it had.
func TestNoReadServer(t *testing.T) {
	c := example(t)
	if ini := standardFile(t, c, c.With(spec.RoleDB)[0].Name, "/app/pgbouncer/config/pgbouncer.ini"); !strings.Contains(ini, "\nauth_type = scram-sha-256\nauth_user") {
		t.Error(ini)
	}
}
