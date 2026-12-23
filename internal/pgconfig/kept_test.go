package pgconfig

import (
	"context"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
)

// The replica that a major upgrade keeps stopped on the old major does not
// get the settings, and its files are no drift.
func TestSettingsWithAKeptReplica(t *testing.T) {
	const kept = "pg-node3"
	ctx := context.Background()
	cur := with(t, "work_mem", "123MB")
	for i := range cur.Servers {
		if cur.Servers[i].Name == kept {
			cur.Servers[i].Overrides = map[string]string{"maintenance_work_mem": "777MB"}
		}
	}
	e, s, log := executor(t, load(t), cur)
	e.Kept = kept
	s.members[kept].state, s.members[kept].broken = "stopped", true
	if err := e.Apply(ctx); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if e.Left[kept].Wait != orchestrator.WaitDown || s.dcs["work_mem"] != "123MB" || len(s.files) != 0 {
		t.Fatalf("%+v %v %v", e.Left, s.dcs, s.files)
	}

	files, err := render.Cluster(cur)
	if err != nil {
		t.Fatal(err)
	}
	s.hashes = map[string]string{}
	for node, fl := range files {
		for _, f := range fl {
			b, _ := render.ResolveSecrets(f.Content, e.Secrets)
			s.hashes[node+f.Path] = render.Hash(b)
			if node == kept && orchestrator.PostgresFile(f.Path) {
				s.hashes[node+f.Path] = "the file of the old major"
			}
		}
	}
	if r := e.Drift(ctx); len(r.Items) != 0 || len(r.Errors) != 0 {
		t.Fatalf("%+v %v", r.Items, r.Errors)
	}
	// An item from before the upgrade does not bring the file either.
	if err := e.RevertDrift(ctx, []DriftItem{{Kind: DriftFile, Node: kept, Key: "/app/postgres/config/patroni.yml"}}); err == nil || !strings.Contains(err.Error(), "roll") || len(s.files) != 0 {
		t.Fatalf("%v %v", err, s.files)
	}
}
