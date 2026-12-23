package render

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

// Two clusters keep their backups on one controller server: no file of one
// may replace a file of the other, except those rendered for the server.
func TestOwnBackupInstance(t *testing.T) {
	onController := func(name string, port int, own bool) *spec.Cluster {
		c := example(t)
		c.Name, c.Backup.Stanza = name, "pgf-"+name
		c.Backup.OwnInstance, c.Network.Ports.PgBackRest = own, port
		var servers []spec.Server
		for _, s := range c.Servers {
			if s.Has(spec.RoleRepo) {
				continue
			}
			if s.Has(spec.RoleController) {
				s.Roles = []spec.Role{spec.RoleController, spec.RoleRepo}
			}
			servers = append(servers, s)
		}
		c.Servers = servers
		return c
	}
	a, b := onController("main", 8432, false), onController("second", 8433, true)
	SameController = func(c *spec.Cluster) ([]*spec.Cluster, error) {
		if c.Name == "main" {
			return []*spec.Cluster{b}, nil
		}
		return []*spec.Cluster{a}, nil
	}
	defer func() { SameController = nil }()
	files := map[string]map[string]string{}
	for _, c := range []*spec.Cluster{a, b} {
		fs, err := Server(c, c.With(spec.RoleController)[0])
		if err != nil {
			t.Fatal(err)
		}
		files[c.Name] = map[string]string{}
		for _, f := range fs {
			files[c.Name][f.Path] = string(f.Content)
		}
		nft := files[c.Name][NftablesPath]
		if !strings.Contains(nft, "tcp dport 8432 ") || !strings.Contains(nft, "tcp dport 8433 ") {
			t.Errorf("%s closes a backup port:\n%s", c.Name, nft)
		}
	}
	for path, text := range files["main"] {
		if other, ok := files["second"][path]; ok && other != text && path != NftablesPath {
			t.Errorf("both clusters write %s\n%s\n%s", path, text, other)
		}
	}
	conf := files["second"]["/app/pgbackrest-repo-second/config/pgbackrest.conf"]
	compose := files["second"]["/app/pgbackrest-repo-second/docker-compose.yml"]
	if !strings.Contains(conf, "[pgf-second]") || !strings.Contains(conf, "tls-server-port=8433") || !strings.Contains(compose, "container_name: pgbackrest-repo-second") {
		t.Errorf("%s\n%s", conf, compose)
	}
	if files["second"][BackupJobFile("second")] == "" || files["second"][BackupJobPath] != "" {
		t.Error("the schedule is not the instance's own")
	}
	scrape := func(c string) string { return files[c]["/app/victoriametrics/config/scrape.d/"+c+".yml"] }
	if strings.Contains(scrape("main"), "backup_instance") || strings.Count(scrape("second"), `params: { backup_instance: ["second"] }`) != 1 {
		t.Errorf("%s\n%s", scrape("main"), scrape("second"))
	}
	if !strings.Contains(files["main"][MonitorJobPath], `"pgbackrest-repo-second"`) {
		t.Errorf("the monitor does not expect the second repository: %s", files["main"][MonitorJobPath])
	}

	// A cluster with its backups elsewhere does not report main's as its own.
	b.Servers = example(t).Servers
	fs, err := Server(b, b.With(spec.RoleController)[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fs {
		if strings.HasSuffix(f.Path, "scrape.d/second.yml") && !strings.Contains(string(f.Content), `backup_instance: ["-"]`) {
			t.Errorf("%s", f.Content)
		}
	}
}
