package orchestrator

import (
	"testing"

	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func TestArchivePatch(t *testing.T) {
	c := newWorld(t).c
	params, err := render.ClusterParameters(c)
	if err != nil {
		t.Fatal(err)
	}
	live := func(cmd any) map[string]any {
		return map[string]any{"postgresql": map[string]any{"parameters": map[string]any{"archive_command": cmd}}}
	}
	get := func(m map[string]any) any {
		pg, _ := m["postgresql"].(map[string]any)
		p, _ := pg["parameters"].(map[string]any)
		return p["archive_command"]
	}

	// The pg_hba part of the same patch survives.
	patch := map[string]any{"postgresql": map[string]any{"pg_hba": "x"}}
	revert := map[string]any{}
	if err := archivePatch(c, live("/bin/true"), patch, revert); err != nil {
		t.Fatal(err)
	}
	if get(patch) != params["archive_command"] || get(revert) != "/bin/true" || patch["postgresql"].(map[string]any)["pg_hba"] != "x" {
		t.Fatalf("patch %v, revert %v", patch, revert)
	}

	patch = map[string]any{}
	if err := archivePatch(c, live(params["archive_command"]), patch, revert); err != nil || len(patch) != 0 {
		t.Fatalf("no change expected: %v %v", patch, err)
	}
}

func TestReplicaPath(t *testing.T) {
	if p := ReplicaPath(spec.Server{NoLoadBalance: true}); p != "/health" {
		t.Error(p)
	}
	if p := ReplicaPath(spec.Server{}); p != "/replica" {
		t.Error(p)
	}
}

func TestMemberUpWhileReadingTheArchive(t *testing.T) {
	for state, want := range map[string]bool{"running": true, "streaming": true, "in archive recovery": true, "stopped": false, "start failed": false} {
		if got := (patroni.Member{State: state}).Up(); got != want {
			t.Errorf("%s: %v", state, got)
		}
	}
}
