package render

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func standardFile(t *testing.T, c *spec.Cluster, node, path string) string {
	t.Helper()
	s, _ := c.Server(node)
	files, err := Server(c, s)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if f.Path == path {
			return string(f.Content)
		}
	}
	t.Fatalf("no %s on %s", path, node)
	return ""
}

func TestWeakNetworkTags(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Servers[2].WeakNetwork = true
	const yml = "/app/postgres/config/patroni.yml"
	got := standardFile(t, c, c.Servers[2].Name, yml)
	for _, want := range []string{"nosync: true", "failover_priority: 0", "clonefrom: false", "noloadbalance: false"} {
		if !strings.Contains(got, want) {
			t.Errorf("weak server: no %q", want)
		}
	}
	got = standardFile(t, c, c.Servers[1].Name, yml)
	for _, want := range []string{"nosync: false", "failover_priority: 1", "clonefrom: true", "member_slots_ttl: 24h"} {
		if !strings.Contains(got, want) {
			t.Errorf("other server: no %q", want)
		}
	}
}

// Without a repository the archive command must not fail: PostgreSQL would
// keep every segment and fill the disk whatever the other limits say.
func TestNoRepositoryKeepsNoWAL(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	with := standardFile(t, c, "pg-node1", "/app/postgres/config/patroni.yml")
	if !strings.Contains(with, "archive-push") || !strings.Contains(with, "restore_command") {
		t.Fatal("no archiving with a repository")
	}
	c.Servers = c.Servers[:len(c.Servers)-1]
	c.Backup.WithoutRepository = true
	yml := standardFile(t, c, "pg-node1", "/app/postgres/config/patroni.yml")
	if !strings.Contains(yml, "archive_command: /bin/true") || strings.Contains(yml, "restore_command") || strings.Contains(yml, "archive-push") {
		t.Fatal("a repository is still used")
	}
	if !strings.Contains(yml, "- pgforge_basebackup") || strings.Contains(yml, "- pgbackrest\n") {
		t.Fatal("replicas are still restored from the repository")
	}
	if conf := standardFile(t, c, "pg-node1", "/app/pgbackrest/config/pgbackrest.conf"); strings.Contains(conf, "repo1-host") {
		t.Fatal("pgbackrest.conf names an empty repository host")
	}
}

func TestBudgetWAL(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const gb = int64(1) << 30
	b, err := BudgetWAL(c)
	if err != nil || b.SlotLimit != 50*gb || b.ArchiveQueue != 20*gb || b.Peak != 50*gb+b.MaxWAL || b.MaxWAL < gb {
		t.Fatalf("%+v %v", b, err)
	}
	c.Parameters["max_slot_wal_keep_size"] = "10GB"
	if b, _ = BudgetWAL(c); b.Peak != 20*gb+b.MaxWAL {
		t.Fatalf("the archive queue is larger: %+v", b)
	}
	c.Parameters["max_slot_wal_keep_size"] = "-1"
	if b, _ = BudgetWAL(c); b.Peak != -1 {
		t.Fatalf("unlimited: %+v", b)
	}
}
