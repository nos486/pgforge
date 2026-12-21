package orchestrator

import (
	"context"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestRolloutRepo2(t *testing.T) {
	w := newWorld(t)
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	if w.index("backup repo repo2-init") >= 0 {
		t.Fatal("repo2-init without repo2")
	}

	w = newWorld(t)
	w.c.Servers = append(w.c.Servers, spec.Server{Name: "minio", IP: "10.10.0.7", Roles: []spec.Role{spec.RoleMinIO}})
	w.c.Backup.Repo2 = spec.Repo2{Type: spec.Repo2MinIO}
	w.c.ApplyDefaults()
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatalf("%s\n%v", rep.Error, w.log)
	}
	up, init, pg, stanza := w.index("up minio minio"), w.index("backup repo repo2-init"), w.index("up pg-node1 postgres"), w.index("backup repo stanza-create")
	if up < 0 || init < up || pg < init || stanza < pg {
		t.Fatalf("order minio %d, repo2-init %d, postgres %d, stanza %d: %v", up, init, pg, stanza, w.log)
	}
	for _, s := range w.c.Servers {
		has := strings.Contains(strings.Join(Images(w.c, s), " "), "/pgforge/minio:")
		if has != (s.Name == "minio") {
			t.Errorf("%s pulls MinIO: %v", s.Name, has)
		}
	}
}
