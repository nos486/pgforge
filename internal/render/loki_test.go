package render

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/spec"
)

func TestLokiOffByDefault(t *testing.T) {
	all, err := Cluster(example(t))
	if err != nil {
		t.Fatal(err)
	}
	for name, files := range all {
		for _, f := range files {
			if strings.HasPrefix(f.Path, "/app/loki/") || strings.HasPrefix(f.Path, "/app/alloy/") {
				t.Errorf("%s: %s rendered while Loki is off", name, f.Path)
			}
			if strings.HasSuffix(f.Path, "nftables.nft") && strings.Contains(string(f.Content), "3100") {
				t.Errorf("%s: Loki port open while Loki is off", name)
			}
		}
	}
}

func TestLokiEnabled(t *testing.T) {
	c := example(t)
	c.Monitoring.Loki = spec.LokiSettings{Enabled: true, RetentionDays: 30}
	c.ApplyDefaults()
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := all["controller"]
	conf := find(ctrl, "/app/loki/config/loki.yml")
	comp := find(ctrl, "/app/loki/docker-compose.yml")
	if conf == nil || comp == nil || conf.UID != UIDLoki {
		t.Fatalf("loki files on the controller: %v %v", conf, comp)
	}
	var lc map[string]any
	if err := yaml.Unmarshal(conf.Content, &lc); err != nil {
		t.Fatal(err)
	}
	srv := lc["server"].(map[string]any)
	lim := lc["limits_config"].(map[string]any)
	if srv["http_listen_address"] != "10.10.0.5" || srv["http_tls_config"].(map[string]any)["client_auth_type"] != "RequireAndVerifyClientCert" ||
		lim["retention_period"] != "720h" || lim["ingestion_rate_mb"] != 4 || lim["ingestion_burst_size_mb"] != 8 {
		t.Fatalf("loki.yml: %v %v", srv, lim)
	}
	if !strings.Contains(string(comp.Content), `io.pgforge.config-sha256: "`+conf.SHA256()+`"`) ||
		!strings.Contains(string(comp.Content), "registry.pgforge.local:5000/pgforge/loki:3.7.0") {
		t.Fatalf("loki compose:\n%s", comp.Content)
	}
	if vm := string(find(ctrl, "/app/victoriametrics/config/scrape.yml").Content); !strings.Contains(vm, `targets: ["10.10.0.5:3100"]`) {
		t.Fatalf("Loki is not scraped:\n%s", vm)
	}
	if find(all["pg-node1"], "/app/loki/docker-compose.yml") != nil {
		t.Fatal("Loki outside the controller")
	}

	for name, files := range all {
		a := find(files, "/app/alloy/config/config.alloy")
		ac := find(files, "/app/alloy/docker-compose.yml")
		if a == nil || ac == nil {
			t.Fatalf("%s: no Alloy", name)
		}
		body := string(a.Content)
		for _, want := range []string{`url = "https://10.10.0.5:3100/loki/api/v1/push"`, `host = "` + name + `"`, `cluster = "main"`, `"/app/docker/data/containers/*/*-json.log"`} {
			if !strings.Contains(body, want) {
				t.Errorf("%s config.alloy lacks %s", name, want)
			}
		}
		if strings.Contains(body, `"/app/docker/data/containers/**/*.log"`) {
			t.Errorf("%s: container logs read twice", name)
		}
		if !strings.Contains(string(ac.Content), a.SHA256()) || !strings.Contains(string(ac.Content), "- /app/docker/data/containers:/app/docker/data/containers:ro") {
			t.Errorf("%s alloy compose:\n%s", name, ac.Content)
		}
		var cf struct {
			Services map[string]struct {
				Volumes []string `yaml:"volumes"`
				CapAdd  []string `yaml:"cap_add"`
			} `yaml:"services"`
		}
		if err := yaml.Unmarshal(ac.Content, &cf); err != nil {
			t.Fatal(err)
		}
		for _, v := range cf.Services["alloy"].Volumes {
			if strings.HasPrefix(v, "/app/") && !strings.HasSuffix(v, ":ro") {
				t.Errorf("%s: writable mount %s", name, v)
			}
		}
		if strings.Join(cf.Services["alloy"].CapAdd, ",") != "DAC_READ_SEARCH" {
			t.Errorf("%s caps %v", name, cf.Services["alloy"].CapAdd)
		}
	}
	pg := string(find(all["pg-node1"], "/app/alloy/docker-compose.yml").Content)
	lb := string(find(all["lb-a"], "/app/alloy/docker-compose.yml").Content)
	if !strings.Contains(pg, "/app/postgres/logs:/app/postgres/logs:ro") || strings.Contains(lb, "/app/postgres/logs") || !strings.Contains(lb, "/app/haproxy/logs") {
		t.Errorf("log mounts per role:\n%s\n%s", pg, lb)
	}

	nft := string(find(ctrl, "/app/pgforge-agent/config/nftables.nft").Content)
	if !strings.Contains(nft, "tcp dport 3100 ip saddr @cluster_nodes accept") {
		t.Errorf("controller nftables:\n%s", nft)
	}
	if strings.Contains(string(find(all["pg-node1"], "/app/pgforge-agent/config/nftables.nft").Content), "3100") {
		t.Error("Loki port open on a DB node")
	}

	// A configuration change changes the compose file, so Apply recreates the container.
	c.Monitoring.Loki.RetentionDays = 7
	again, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	if find(again["controller"], "/app/loki/docker-compose.yml").SHA256() == comp.SHA256() {
		t.Error("compose did not change with loki.yml")
	}
}

// The log of a cluster's own backup repository carries that cluster's name.
func TestLokiOwnRepository(t *testing.T) {
	c := example(t)
	c.Monitoring.Loki = spec.LokiSettings{Enabled: true, RetentionDays: 30}
	c.Backup.OwnInstance = true
	c.ApplyDefaults()
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	conf := string(find(all[c.With(spec.RoleRepo)[0].Name], "/app/alloy/config/config.alloy").Content)
	want := `{__path__ = "` + c.RepoDir() + `/logs/**/*.log", cluster = "` + c.Name + `", component = "pgbackrest"}`
	if !strings.Contains(conf, want) || strings.Count(conf, c.RepoDir()) != 1 {
		t.Errorf("%s", conf)
	}
	if db := string(find(all[c.With(spec.RoleDB)[0].Name], "/app/alloy/config/config.alloy").Content); strings.Contains(db, `"repos"`) {
		t.Errorf("%s", db)
	}
}
