package spec

import "testing"

func TestComponentRules(t *testing.T) {
	c := load(t)
	if fs := c.Validate(); has(fs, "patroni", Blocker) || has(fs, "etcd", Blocker) || has(fs, "haproxy", Blocker) || has(fs, "pgbouncer", Blocker) {
		t.Fatalf("defaults must pass: %v", fs)
	}
	cases := []struct {
		rule string
		mut  func(c *Cluster)
	}{
		{"patroni", func(c *Cluster) { c.Patroni.LoopWait, c.Patroni.RetryTimeout, c.Patroni.TTL = 10, 15, 30 }},
		{"patroni", func(c *Cluster) { c.Patroni.LogLevel = "LOUD" }},
		{"etcd", func(c *Cluster) { c.Etcd.HeartbeatInterval, c.Etcd.ElectionTimeout = 200, 900 }},
		{"etcd", func(c *Cluster) { c.Etcd.QuotaBackendBytes = 100 << 20 }},
		{"haproxy", func(c *Cluster) { c.HAProxy.TimeoutClient = "30 minutes" }},
		{"haproxy", func(c *Cluster) { c.HAProxy.AllowedNetworks = []string{"10.0.0.0/33"} }},
		{"pgbouncer", func(c *Cluster) { c.PgBouncer.PoolMode = "pooled" }},
		{"pgbouncer", func(c *Cluster) { c.PgBouncer.Databases = []PgBouncerDB{{Name: "a"}, {Name: "a"}} }},
		{"backup", func(c *Cluster) { c.Backup.CompressType = "xz" }},
		{"pg_hba", func(c *Cluster) { c.ExtraHBA = []string{"hostssl all all 10.0.0.0/8 trust"} }},
		{"pg_hba", func(c *Cluster) { c.ExtraHBA = []string{"hostssl all all 0.0.0.0/0 scram-sha-256"} }},
		{"pg_hba", func(c *Cluster) { c.ExtraHBA = []string{"hostssl replication all 10.0.0.0/8 scram-sha-256"} }},
		{"pg_hba", func(c *Cluster) { c.ExtraHBA = []string{"hostssl all all 10.0.0.0/8"} }},
	}
	for i, tc := range cases {
		c := load(t)
		tc.mut(c)
		if !has(c.Validate(), tc.rule, Blocker) {
			t.Errorf("case %d: expected %s blocker: %v", i, tc.rule, c.Validate())
		}
	}
}

func TestHBAWarnings(t *testing.T) {
	c := load(t)
	c.ExtraHBA = []string{
		"hostssl all all 10.20.0.0/16 scram-sha-256",
		"hostssl app all 10.20.1.0/24 scram-sha-256", // shadowed by line 1
		"host all all 10.30.0.0/24 md5",
	}
	fs := c.Validate()
	if has(fs, "pg_hba", Blocker) {
		t.Fatalf("no blocker expected: %v", fs)
	}
	n := 0
	for _, f := range fs {
		if f.Rule == "pg_hba" && f.Severity == Warning {
			n++
		}
	}
	if n != 3 { // shadowed, md5, no TLS
		t.Fatalf("want 3 pg_hba warnings, got %d: %v", n, fs)
	}
}

func TestMatchHBA(t *testing.T) {
	c := load(t)
	c.ExtraHBA = []string{
		"hostssl reports analyst 10.20.0.0/24 scram-sha-256",
		"hostssl all all 10.20.0.0/24 reject",
	}
	rules := c.HBARules()
	if !rules[hbaExtraAt].Extra || rules[hbaExtraAt-1].Extra || rules[len(rules)-1].Extra {
		t.Fatalf("extra flags wrong: %+v", rules)
	}
	check := func(conn HBAConnection, method string, ok bool) {
		t.Helper()
		r, got := MatchHBA(rules, conn)
		if got != ok || (ok && r.Method != method) {
			t.Fatalf("%+v: got %v %+v", conn, got, r)
		}
	}
	check(HBAConnection{Database: "reports", User: "analyst", Address: "10.20.0.7", SSL: true}, "scram-sha-256", true)
	check(HBAConnection{Database: "app", User: "analyst", Address: "10.20.0.7", SSL: true}, "reject", true)
	check(HBAConnection{Database: "reports", User: "analyst", Address: "10.20.0.7"}, "", false) // no TLS
	check(HBAConnection{Database: "app", User: "postgres", Address: "local"}, "peer", true)
	check(HBAConnection{Database: "x", User: "y", Address: "192.168.1.1", SSL: true}, "", false)
	check(HBAConnection{Database: "app", User: "y", Address: "127.0.0.1", SSL: true}, "scram-sha-256", true)
}
