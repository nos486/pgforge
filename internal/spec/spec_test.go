package spec

import (
	"slices"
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

func TestRepo2Settings(t *testing.T) {
	c := load(t)
	c.Backup.Repo2 = Repo2{Type: Repo2MinIO}
	c.ApplyDefaults()
	if fs := c.Validate(); !has(fs, "backup.repo2", Blocker) {
		t.Fatalf("minio without a minio server accepted: %v", fs)
	}
	c.Servers = append(c.Servers, Server{Name: "minio", IP: "10.10.0.7", Roles: []Role{RoleMinIO}})
	if fs := c.Validate(); Blocked(fs) {
		t.Fatalf("%v", fs)
	}
	r := c.Backup.Repo2
	if r.Bucket != "pgbackrest" || r.URIStyle != "path" || r.Path != "/pgf-main" || r.RetentionFull != c.Backup.RetentionFull || c.Images.MinIO == "" {
		t.Fatalf("defaults: %+v %q", r, c.Images.MinIO)
	}
	if ep := c.Repo2Endpoint(); ep != "10.10.0.7:9000" {
		t.Fatal(ep)
	}
	if got := c.PortsOn(c.Servers[len(c.Servers)-1]); !slices.Contains(got, MinIOPort) {
		t.Fatalf("ports %v", got)
	}

	// MinIO on the repository host works, with a warning.
	c2 := load(t)
	for i := range c2.Servers {
		if c2.Servers[i].Name == "repo" {
			c2.Servers[i].Roles = append(c2.Servers[i].Roles, RoleMinIO)
		}
	}
	c2.Backup.Repo2 = Repo2{Type: Repo2MinIO}
	c2.ApplyDefaults()
	if fs := c2.Validate(); Blocked(fs) || !has(fs, "backup.repo2", Warning) {
		t.Fatalf("%v", fs)
	}

	// External S3.
	c3 := load(t)
	c3.Backup.Repo2 = Repo2{Type: Repo2S3, Endpoint: "https://s3.example"}
	c3.ApplyDefaults()
	if fs := c3.Validate(); !has(fs, "backup.repo2", Blocker) {
		t.Fatal("endpoint with a scheme accepted")
	}
	c3.Backup.Repo2.Endpoint = "s3.example.internal:9443"
	if fs := c3.Validate(); Blocked(fs) {
		t.Fatalf("%v", fs)
	}
	if c3.Backup.Repo2.URIStyle != "host" || len(c3.OperatorSecrets()) != 2 || c3.Repo2Endpoint() != "s3.example.internal:9443" {
		t.Fatalf("%+v", c3.Backup.Repo2)
	}
	for _, bad := range []Repo2{{Type: "ftp"}, {Type: Repo2S3, Endpoint: "s3", Bucket: "Bad_Bucket"}, {Type: Repo2S3, Endpoint: "s3", Path: "../x"}} {
		c4 := load(t)
		c4.Backup.Repo2 = bad
		c4.ApplyDefaults()
		if fs := c4.Validate(); !has(fs, "backup.repo2", Blocker) {
			t.Errorf("%+v accepted", bad)
		}
	}
	// A minio server without repo2 is a mistake.
	c5 := load(t)
	c5.Servers = append(c5.Servers, Server{Name: "minio", IP: "10.10.0.7", Roles: []Role{RoleMinIO}})
	if fs := c5.Validate(); !has(fs, "backup.repo2", Blocker) {
		t.Fatal("stray minio role accepted")
	}
}
