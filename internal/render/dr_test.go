package render

import (
	"os/exec"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
)

// primarySite is the example with the permanent DR slot.
func primarySite(t *testing.T) *spec.Cluster {
	t.Helper()
	c := example(t)
	c.Network.EnableRWDirect = true
	c.DR = spec.DR{SiteSlot: true, SiteNets: []string{"10.30.0.0/24"}}
	c.ApplyDefaults()
	if fs := c.Validate(); spec.Blocked(fs) {
		t.Fatalf("validate: %v", fs)
	}
	return c
}

// drSite is a standby cluster of primarySite reading its repo2 archive.
func drSite(t *testing.T) *spec.Cluster {
	t.Helper()
	c := example(t)
	c.Name, c.Backup.Stanza = "dr", ""
	for i := range c.Servers {
		c.Servers[i].IP = strings.Replace(c.Servers[i].IP, "10.10.", "10.30.", 1)
	}
	c.Network.ClusterCIDR, c.Network.VIP = "10.30.0.0/24", "10.60.0.100"
	c.Network.EnableRWDirect = true
	c.DR = spec.DR{SiteNets: []string{"10.10.0.0/24"}, StandbyOf: &spec.StandbyOf{Cluster: "main", Host: "10.50.0.100",
		Archive: &spec.DRArchive{Stanza: "pgf-main", Type: spec.Repo2MinIO, Endpoint: "10.10.0.7:9000", Cipher: true}}}
	c.ApplyDefaults()
	if fs := c.Validate(); spec.Blocked(fs) {
		t.Fatalf("validate: %v", fs)
	}
	return c
}

func patroniDoc(t *testing.T, c *spec.Cluster, node string) map[string]any {
	t.Helper()
	sv, _ := c.Server(node)
	b, err := Patroni(c, sv)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := yaml.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestDRPrimarySite(t *testing.T) {
	c := primarySite(t)
	dcs := patroniDoc(t, c, "pg-node1")["bootstrap"].(map[string]any)["dcs"].(map[string]any)
	if slots, _ := dcs["slots"].(map[string]any); slots["dr_site"] == nil {
		t.Fatalf("no permanent slot: %v", dcs["slots"])
	}
	if dcs["standby_cluster"] != nil {
		t.Fatal("a primary site has no standby_cluster")
	}
	hba := strings.Join(c.HBA(), "\n")
	if !strings.Contains(hba, "hostssl replication     replicator   10.30.0.0/24") || !strings.Contains(hba, "rewind_user  10.30.0.0/24") {
		t.Fatalf("pg_hba:\n%s", hba)
	}
	if DCSSettings(c)["slots"] == nil {
		t.Fatal("DCSSettings must carry the slot for PATCH on a running cluster")
	}
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	nft := string(find(all["lb-a"], NftablesPath).Content)
	if !strings.Contains(nft, "set dr_site_nets") || !strings.Contains(nft, "tcp dport 5434 ip saddr @dr_site_nets accept") {
		t.Fatalf("nftables:\n%s", nft)
	}
	rules := string(find(all["controller"], "/app/vmalert/config/rules/main.yml").Content)
	// 80% of the default max_slot_wal_keep_size (50GB).
	if !strings.Contains(rules, "alert: PgSlotRetainedBytes") || !strings.Contains(rules, "> 42949672960") {
		t.Fatalf("no slot alert:\n%s", rules)
	}
}

func TestDRStandbySite(t *testing.T) {
	c := drSite(t)
	doc := patroniDoc(t, c, "pg-node1")
	sc := doc["bootstrap"].(map[string]any)["dcs"].(map[string]any)["standby_cluster"].(map[string]any)
	if sc["host"] != "10.50.0.100" || sc["port"] != 5434 || sc["primary_slot_name"] != "dr_site" {
		t.Fatalf("standby_cluster: %v", sc)
	}
	rc := `pgbackrest --config=/etc/pgbackrest/dr-source.conf --stanza=pgf-main archive-get %f "%p"`
	if sc["restore_command"] != rc {
		t.Fatalf("restore_command: %v", sc["restore_command"])
	}
	if m := sc["create_replica_methods"].([]any); len(m) != 2 || m[0] != DRReplicaMethod {
		t.Fatalf("methods: %v", m)
	}
	pg := doc["postgresql"].(map[string]any)
	if pg[DRReplicaMethod] == nil || pg["recovery_conf"].(map[string]any)["restore_command"] != rc {
		t.Fatalf("postgresql section: %v", pg)
	}
	if got := StandbyClusterConfig(c); got["host"] != "10.50.0.100" {
		t.Fatalf("PATCH body: %v", got)
	}
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	src := string(find(all["pg-node1"], DRSourceConfig).Content)
	for _, want := range []string{"repo1-type=s3", "repo1-s3-endpoint=10.10.0.7\n", "repo1-storage-port=9000", "repo1-path=/pgf-main",
		"repo1-s3-key={{ secret:dr_source_s3_key }}", "repo1-cipher-pass={{ secret:dr_source_cipher }}", "[pgf-main]"} {
		if !strings.Contains(src, want) {
			t.Errorf("dr-source.conf lacks %q:\n%s", want, src)
		}
	}
	job := string(find(all["repo"], BackupJobPath).Content)
	if !strings.Contains(job, `"stanza": "pgf-dr"`) || strings.Contains(job, `"full": "0`) {
		t.Fatalf("a DR site takes no scheduled backups before promotion:\n%s", job)
	}
	// The shared secrets come from the primary site and are never generated.
	for _, n := range append(spec.DRSharedSecrets, spec.SecretDRSourceKey) {
		found := false
		for _, o := range c.OperatorSecrets() {
			found = found || o == n
		}
		if !found {
			t.Errorf("%s must be an operator (copied) secret", n)
		}
	}
}

func TestDRArchiveOnly(t *testing.T) {
	c := drSite(t)
	c.DR.StandbyOf.Host, c.DR.StandbyOf.Source = "", spec.DRSourceArchive
	c.ApplyDefaults()
	if fs := c.Validate(); spec.Blocked(fs) {
		t.Fatalf("%v", fs)
	}
	sc := StandbyClusterConfig(c)
	if sc["host"] != nil || sc["primary_slot_name"] != nil || sc["restore_command"] == nil {
		t.Fatalf("archive-only standby_cluster: %v", sc)
	}
}

// A standby must not replay what the archive has of a timeline from another
// history.
func TestRestoreCommandSkipsGaps(t *testing.T) {
	c := example(t)
	if got := restoreCommand(c); strings.Contains(got, "case") {
		t.Error(got)
	}
	c.DR.OwnTimeline = 1
	c.DR.EndGap(3)
	c.DR.EndGap(3) // never followed another one since
	c.DR.ArchiveGaps = c.DR.ArchiveGaps[:1]
	cmd := restoreCommand(c)
	for name, want := range map[string]string{"000000010000000000000004": "get", "00000002.history": "", "000000030000000000000004": "", "000000040000000000000004": "get"} {
		sh := strings.NewReplacer("%f", name, "%p", "x").Replace(cmd[:strings.Index(cmd, "pgbackrest")]) + "echo get"
		if out, _ := exec.Command("sh", "-c", sh).Output(); strings.TrimSpace(string(out)) != want {
			t.Errorf("%s: %q from %s", name, out, sh)
		}
	}
	// It follows another site since: its own archive ends with its own timeline.
	c.DR.OwnTimeline, c.DR.StandbyOf = 38, &spec.StandbyOf{Cluster: "other"}
	cmd = restoreCommand(c)
	for name, want := range map[string]string{"00000026000000020000000F": "get", "00000026.history": "get", "000000030000000000000004": "", "00000027.history": "", "00000027000000020000000F": "", "000000300000000200000001": ""} {
		sh := strings.NewReplacer("%f", name, "%p", "x").Replace(cmd[:strings.Index(cmd, "pgbackrest")]) + "echo get"
		if out, _ := exec.Command("sh", "-c", sh).Output(); strings.TrimSpace(string(out)) != want {
			t.Errorf("%s: %q from %s", name, out, sh)
		}
	}
}
