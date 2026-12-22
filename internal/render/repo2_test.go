package render

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
)

// withMinIO adds a dedicated MinIO server and enables repo2 on it.
func withMinIO(t *testing.T) *spec.Cluster {
	t.Helper()
	c := example(t)
	c.Servers = append(c.Servers, spec.Server{Name: "minio", IP: "10.10.0.7", Roles: []spec.Role{spec.RoleMinIO}})
	c.Backup.Repo2 = spec.Repo2{Type: spec.Repo2MinIO, RetentionFull: 4}
	c.ApplyDefaults()
	if fs := c.Validate(); spec.Blocked(fs) {
		t.Fatalf("validate: %v", fs)
	}
	return c
}

func TestRepo2OffByDefault(t *testing.T) {
	all, err := Cluster(example(t))
	if err != nil {
		t.Fatal(err)
	}
	for name, files := range all {
		for _, f := range files {
			if strings.HasPrefix(f.Path, "/app/minio/") || strings.Contains(string(f.Content), "repo2-") || strings.Contains(string(f.Content), "minio_nodes") {
				t.Errorf("%s: %s mentions repo2 while it is off", name, f.Path)
			}
		}
	}
}

func TestRepo2MinIO(t *testing.T) {
	all, err := Cluster(withMinIO(t))
	if err != nil {
		t.Fatal(err)
	}
	db := find(all["pg-node1"], "/app/pgbackrest/config/pgbackrest.conf")
	repo := find(all["repo"], "/app/pgbackrest/config/pgbackrest.conf")
	rt := find(all["repo"], "/app/pgbackrest/config/restore-test.conf")
	for _, f := range []*File{db, repo, rt} {
		s := string(f.Content)
		for _, want := range []string{"repo2-type=s3", "repo2-s3-endpoint=10.10.0.7\n", "repo2-storage-port=9000\n", "repo2-s3-uri-style=path",
			"repo2-s3-bucket=pgbackrest", "repo2-path=/pgf-main", "repo2-retention-full=4", "repo2-retention-diff=7",
			"repo2-storage-ca-file=/etc/pgbackrest/certs/ca.crt", "repo2-s3-key={{ secret:repo2_s3_key }}",
			"repo2-cipher-pass={{ secret:pgbackrest_cipher_repo2 }}"} {
			if !strings.Contains(s, want) {
				t.Errorf("%s lacks %q", f.Path, want)
			}
		}
		// repo2 belongs to [global], before the stanza section.
		if strings.Index(s, "repo2-type") > strings.Index(s, "[pgf-main]") {
			t.Errorf("%s: repo2 options after the stanza section", f.Path)
		}
	}
	if db.Mode != 0o600 {
		t.Errorf("database node pgbackrest.conf holds the S3 keys, mode %o", db.Mode)
	}
	comp := find(all["minio"], "/app/minio/docker-compose.yml")
	env := find(all["minio"], "/app/minio/.env")
	if comp == nil || env == nil || env.Mode != 0o600 {
		t.Fatal("minio files missing")
	}
	var doc map[string]any
	if err := yaml.Unmarshal(comp.Content, &doc); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(comp.Content), `"--address", "10.10.0.7:9000"`) || !strings.Contains(string(comp.Content), "pgforge/minio:") {
		t.Fatal(string(comp.Content))
	}
	if !strings.Contains(string(env.Content), "MINIO_ROOT_PASSWORD={{ secret:repo2_s3_key_secret }}") {
		t.Fatal(string(env.Content))
	}
	if find(all["repo"], "/app/minio/docker-compose.yml") != nil {
		t.Error("MinIO rendered on the repository host")
	}
	// Firewall: MinIO only from database nodes and the repository host;
	// the MinIO server reaches the registry and NTP on the controller.
	nft := string(find(all["minio"], NftablesPath).Content)
	if !strings.Contains(nft, "tcp dport 9000 ip saddr @cluster_nodes accept") || !strings.Contains(nft, "tcp dport 9000 ip saddr @repo_nodes accept") {
		t.Fatal(nft)
	}
	if ctrl := string(find(all["controller"], NftablesPath).Content); !strings.Contains(ctrl, "ip saddr @minio_nodes accept") {
		t.Fatal("controller does not serve the MinIO server")
	}
	if strings.Contains(string(find(all["pg-node1"], NftablesPath).Content), "dport 9000") {
		t.Error("MinIO port opened on a database node")
	}
	job := string(find(all["repo"], BackupJobPath).Content)
	if !strings.Contains(job, `"repo2": "minio"`) {
		t.Fatal(job)
	}
	// The alert rules know about repo2's full backups.
	rules := string(find(all["controller"], "/app/vmalert/config/rules/main.yml").Content)
	if !strings.Contains(rules, `kind="full",repo="2"`) || !strings.Contains(rules, "RepoDiskUsage") {
		t.Fatal("rules lack repo2")
	}
}

func TestRepo2Firewalld(t *testing.T) {
	c := withMinIO(t)
	c.Network.Firewall = spec.FirewallFirewalld
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	pol := string(find(all["minio"], FirewalldPath).Content)
	if !strings.Contains(pol, "9000") || !strings.Contains(pol, "10.10.0.11") || !strings.Contains(pol, "10.10.0.6") {
		t.Fatal(pol)
	}
}

func TestRepo2ExternalS3(t *testing.T) {
	c := example(t)
	c.Backup.Repo2 = spec.Repo2{Type: spec.Repo2S3, Endpoint: "s3.example.internal", Bucket: "pg-main", URIStyle: "path"}
	c.ApplyDefaults()
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	s := string(find(all["pg-node2"], "/app/pgbackrest/config/pgbackrest.conf").Content)
	if !strings.Contains(s, "repo2-s3-endpoint=s3.example.internal\n") || !strings.Contains(s, "repo2-storage-port=443") || strings.Contains(s, "repo2-storage-ca-file") {
		t.Fatal(s)
	}
	for name, files := range all {
		for _, f := range files {
			if strings.HasPrefix(f.Path, "/app/minio/") {
				t.Errorf("%s: MinIO rendered for an external store", name)
			}
		}
	}
}
