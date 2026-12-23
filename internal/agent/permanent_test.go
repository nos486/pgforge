package agent

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// The permanent containers of a cluster are not a restore that still runs: the
// check before an in-place restore gets the ones that really mount the data
// directory, from the compose files a cluster renders.
func TestPermanentContainersAreNoRestore(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	all, err := render.Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, sv := range c.With(spec.RoleDB) {
		var users []string
		for _, f := range all[sv.Name] {
			if filepath.Base(f.Path) != "docker-compose.yml" {
				continue
			}
			var file struct {
				Services map[string]struct {
					Name    string   `yaml:"container_name"`
					Volumes []string `yaml:"volumes"`
				} `yaml:"services"`
			}
			if err := yaml.Unmarshal(f.Content, &file); err != nil {
				t.Fatalf("%s: %v", f.Path, err)
			}
			for _, s := range file.Services {
				for _, v := range s.Volumes {
					src, _, _ := strings.Cut(v, ":")
					if strings.HasPrefix(src, ".") {
						src = filepath.Join(filepath.Dir(f.Path), src)
					}
					if src == pgDataHost {
						users = append(users, s.Name)
					}
				}
			}
		}
		names := strings.Join(users, "\n") + "\n"
		if !strings.Contains(names, "postgres\n") || !strings.Contains(names, "pgbackrest-server\n") {
			t.Fatalf("%s: the containers with the data directory were not found: %q", sv.Name, users)
		}
		// First with PostgreSQL running, then without.
		running := strings.Replace("\n"+names, "\npostgres\n", "\n", 1)
		x := &fakeExec{out: map[string]string{
			"docker inspect -f {{.State.Running}} postgres":       "false\n",
			"docker ps --filter volume=/app/postgres/data/pgdata": running,
		}}
		p := &PITR{B: &Backup{X: x, Root: t.TempDir()}}
		if err := p.freeData(context.Background()); err != nil {
			t.Errorf("%s: an in-place restore would stop with every server down: %v", sv.Name, err)
		}
		x.out["docker ps --filter volume=/app/postgres/data/pgdata"] = names
		if err := p.Ready(context.Background()); err != nil {
			t.Errorf("%s: %v", sv.Name, err)
		}
		x.out["docker ps --filter volume=/app/postgres/data/pgdata"] = names + pitrInPlaceFiles + "\n"
		if err := p.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), pitrInPlaceFiles) {
			t.Errorf("%s: a restore that runs was not seen: %v", sv.Name, err)
		}
	}
}
