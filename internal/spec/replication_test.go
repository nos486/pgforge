package spec

import (
	"strings"
	"testing"
	"time"
)

func rules(c *Cluster) map[string]Finding {
	out := map[string]Finding{}
	for _, f := range c.Validate() {
		if strings.HasPrefix(f.Rule, "replication.") || f.Rule == "repo.count" || f.Rule == "patroni" {
			out[f.Rule] = f
		}
	}
	return out
}

func loadStandard(t *testing.T) *Cluster {
	t.Helper()
	c, err := Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestWeakNetwork(t *testing.T) {
	c := loadStandard(t)
	if r := rules(c); len(r) != 0 {
		t.Fatalf("standard cluster: %v", r)
	}
	if c.Patroni.MemberSlotsTTL != "24h" {
		t.Fatalf("slot retention %q", c.Patroni.MemberSlotsTTL)
	}
	weak := &c.Servers[2]
	weak.WeakNetwork, weak.RAMMB = true, 1024
	if weak.Promotable() || weak.SyncEligible() || c.SyncCandidates() != 2 || c.MinRAMMB() == 1024 {
		t.Fatal("a weak server still counts")
	}
	if r := rules(c); len(r) != 0 {
		t.Fatalf("one weak replica of three: %v", r)
	}
	c.Servers[1].WeakNetwork = true
	r := rules(c)
	if r["patroni"].Severity != Warning || r["replication.sync"].Severity != Warning || r["replication.etcd"].Severity != Warning {
		t.Fatalf("two weak: %v", r)
	}
	c.Replication.SynchronousStrict = true
	if r := rules(c); r["replication.sync"].Severity != Blocker {
		t.Fatalf("strict without a standby: %v", r)
	}
	c = loadStandard(t)
	c.Patroni.MemberSlotsTTL = "30min"
	if r := rules(c); r["replication.slots"].Severity != Warning {
		t.Fatalf("short retention: %v", r)
	}
	c.Patroni.MemberSlotsTTL = "soon"
	if r := rules(c); r["replication.slots"].Severity != Blocker {
		t.Fatalf("bad retention: %v", r)
	}
}

func TestWithoutRepository(t *testing.T) {
	c := loadStandard(t)
	c.Servers = c.Servers[:len(c.Servers)-1] // the repository host
	if r := rules(c); r["repo.count"].Severity != Blocker {
		t.Fatalf("%v", r)
	}
	c.Backup.WithoutRepository = true
	if r := rules(c); r["repo.count"].Severity != Warning || Blocked(c.Validate()) {
		t.Fatalf("%v", c.Validate())
	}
	c = loadStandard(t)
	c.Backup.WithoutRepository = true
	if r := rules(c); r["repo.count"].Severity != Blocker {
		t.Fatalf("repo and without_repository: %v", r)
	}
}

func TestParsePatroniTime(t *testing.T) {
	for in, want := range map[string]time.Duration{"30min": 30 * time.Minute, "24h": 24 * time.Hour, "2d": 48 * time.Hour, "90": 90 * time.Second, "5 s": 5 * time.Second} {
		if d, err := ParsePatroniTime(in); err != nil || d != want {
			t.Errorf("%q: %v %v", in, d, err)
		}
	}
	for _, in := range []string{"", "h", "-1h", "1w"} {
		if _, err := ParsePatroniTime(in); err == nil {
			t.Errorf("%q accepted", in)
		}
	}
}
