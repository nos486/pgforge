package spec

import (
	"strings"
	"testing"
)

func load(t *testing.T) *Cluster {
	t.Helper()
	c, err := Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func has(fs []Finding, rule string, sev Severity) bool {
	for _, f := range fs {
		if f.Rule == rule && f.Severity == sev {
			return true
		}
	}
	return false
}

func TestStandardExampleValid(t *testing.T) {
	c := load(t)
	fs := c.Validate()
	if Blocked(fs) {
		t.Fatalf("example must be valid: %v", fs)
	}
	if c.Backup.Stanza != "pgf-main" || c.Scope() != "pgf-main" {
		t.Fatalf("defaults: %+v", c.Backup)
	}
}

func TestEvenEtcdBlocked(t *testing.T) {
	c := load(t)
	c.Servers[3].Roles = append(c.Servers[3].Roles, RoleEtcd) // lb-a becomes 4th member
	if !has(c.Validate(), "etcd.count", Blocker) {
		t.Fatal("4 etcd members must be blocked")
	}
}

func TestTwoDBNeedsWitness(t *testing.T) {
	c := load(t)
	c.Servers = append(c.Servers[:2], c.Servers[3:]...) // drop pg-node3
	if !has(c.Validate(), "etcd.count", Blocker) || !has(c.Validate(), "db.witness", Blocker) {
		t.Fatalf("expected etcd and witness blockers: %v", c.Validate())
	}
	// Add the controller as witness: Minimal-Witness profile.
	for i := range c.Servers {
		if c.Servers[i].Name == "controller" {
			c.Servers[i].Roles = append(c.Servers[i].Roles, RoleEtcd)
		}
	}
	fs := c.Validate()
	if has(fs, "db.witness", Blocker) || has(fs, "etcd.count", Blocker) {
		t.Fatalf("witness should satisfy rules: %v", fs)
	}
	if !has(fs, "controller.quorum", Warning) || !has(fs, "sync.nodes", Warning) {
		t.Fatalf("expected quorum and sync warnings: %v", fs)
	}
}

func TestSingleLBBlocked(t *testing.T) {
	c := load(t)
	c.Servers[4].Roles = []Role{RoleRepo}
	c.Servers = append(c.Servers[:6], c.Servers[7:]...)
	if !has(c.Validate(), "lb.count", Blocker) {
		t.Fatal("one LB must be blocked")
	}
}

func TestOpenCIDRBlocked(t *testing.T) {
	c := load(t)
	c.Network.ClientNets = []string{"0.0.0.0/0"}
	fs := c.Validate()
	if !has(fs, "network.cidr", Blocker) {
		t.Fatal("0.0.0.0/0 must be blocked")
	}
	for _, f := range fs {
		if strings.Contains(f.Message, "0.0.0.0/0") {
			return
		}
	}
	t.Fatal("message should name the CIDR")
}

func TestRepoAndControllerPlacement(t *testing.T) {
	c := load(t)
	c.Servers[0].Roles = append(c.Servers[0].Roles, RoleRepo, RoleController)
	fs := c.Validate()
	if !has(fs, "repo.colocated", Blocker) || !has(fs, "controller.colocated", Blocker) {
		t.Fatalf("expected placement blockers: %v", fs)
	}
}

func TestLokiSettings(t *testing.T) {
	c, err := Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if c.Monitoring.Loki.Enabled || c.Images.Loki != "" || c.Images.Alloy != "" {
		t.Fatalf("Loki must be off by default: %+v %+v", c.Monitoring.Loki, c.Images)
	}
	c.Monitoring.Loki.Enabled = true
	c.ApplyDefaults()
	if c.Monitoring.Loki.RetentionDays != 14 || c.Monitoring.Loki.IngestionRateMB != 4 || c.Images.Loki == "" || c.Images.Alloy == "" {
		t.Fatalf("defaults %+v %+v", c.Monitoring.Loki, c.Images)
	}
	for _, f := range c.Validate() {
		if f.Rule == "monitoring.loki" {
			t.Fatalf("unexpected %s", f)
		}
	}
	c.Monitoring.Loki.RetentionDays = 0
	c.Monitoring.Loki.IngestionRateMB = 5000
	var n int
	for _, f := range c.Validate() {
		if f.Rule == "monitoring.loki" && f.Severity == Blocker {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("want 2 blockers, got %d", n)
	}
	var servers []Server
	for _, s := range c.Servers {
		if !s.Has(RoleController) {
			servers = append(servers, s)
		}
	}
	c.Servers = servers
	c.Monitoring.Loki = LokiSettings{Enabled: true, RetentionDays: 7, IngestionRateMB: 4}
	found := false
	for _, f := range c.Validate() {
		found = found || (f.Rule == "monitoring.loki" && strings.Contains(f.Message, "controller"))
	}
	if !found {
		t.Fatal("Loki without a controller accepted")
	}
}

func TestUnverifiedImageBlocks(t *testing.T) {
	c := load(t)
	c.Images.Postgres = "unverified/pgforge/postgres:18-custom"
	found := false
	for _, f := range c.Validate() {
		found = found || (f.Rule == "images.unverified" && f.Severity == Blocker)
	}
	if !found {
		t.Fatal("an image under unverified/ must block the spec")
	}
}
