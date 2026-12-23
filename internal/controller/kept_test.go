package controller

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/store"
)

func TestKeptReplica(t *testing.T) {
	for want, st := range map[string]UpgradeState{
		"a": {Phase: upgradeDone, KeptReplica: "a"},
		"b": {Phase: upgradeFinalizing, KeptReplica: "b", Joined: []string{"c"}},
	} {
		if got := st.kept(); got != want {
			t.Errorf("%+v: %q", st, got)
		}
	}
	for _, st := range []UpgradeState{{}, {Phase: upgradeDone}, {Phase: upgradeWentBack, KeptReplica: "a"},
		{Phase: upgradeFinalizing, KeptReplica: "a", Copying: []string{"a"}},
		{Phase: upgradeFinalizing, KeptReplica: "a", Joined: []string{"a"}}} {
		if got := st.kept(); got != "" {
			t.Errorf("%+v: %q", st, got)
		}
	}
}

// Between a major upgrade and Finalize a password change goes on, also one
// that found itself stuck there, and the PostgreSQL files of the kept replica
// stay those of the old major.
func TestPasswordChangeBeforeFinalize(t *testing.T) {
	for _, name := range []string{"pg_replication", "patroni_rest", "pg_monitor"} {
		t.Run(name, func(t *testing.T) {
			l, ctx := newRotLab(t), t.Context()
			b, _ := json.Marshal(UpgradeState{Phase: upgradeDone, From: 17, To: 18, KeptReplica: "pg-node3"})
			if err := l.Store.PutSetting(ctx, "upgrade/main", string(b), "ops"); err != nil {
				t.Fatal(err)
			}
			l.pg.down = "10.10.0.13"
			if _, _, _, err := l.Store.BeginRotation(ctx, "main", name, "ops"); err != nil {
				t.Fatal(err)
			}
			l.round()
			if st := l.state(name); st != store.RotationDone {
				t.Fatalf("%s %+v", st, l.rotationView(ctx, "main"))
			}
			// An entry of a version without this rule does not bring the files either.
			if err := l.setLate(ctx, "main", &lateServers{Version: 1, Servers: map[string]orchestrator.Left{"pg-node3": {Wait: orchestrator.WaitDown}}}); err != nil {
				t.Fatal(err)
			}
			l.round()
			if late, _ := l.late(ctx, "main"); late != nil && len(late.Servers) > 0 {
				t.Fatalf("%+v", late)
			}
			if i := slices.IndexFunc(l.log, func(x string) bool { return strings.HasPrefix(x, "file pg-node3 /app/postgres/") }); i >= 0 {
				t.Fatal(l.log[i])
			}
			if !l.wrote("pg-node1") {
				t.Fatal(l.log)
			}
		})
	}
}

// What the panel offers in that time, and what the rollback does about the
// passwords.
func TestClusterBetweenUpgradeAndFinalize(t *testing.T) {
	w, _, s, url := upgradeServer(t)
	ctx, u := t.Context(), url+"/api/v1/clusters/main"
	appliedOnce(t, s)
	rehearse(t, url, "19")
	if j := upgStep(t, url, "", `{"to":19}`, 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	kept := upgState(t, s).KeptReplica
	refused := func(method, path, body, want string) {
		t.Helper()
		resp, out := req(t, method, u+path, []byte(body), map[string]string{"X-PGForge-Reason": "x"})
		if e, _ := out["error"].(string); resp.StatusCode != 409 || !strings.Contains(e, want) {
			t.Fatalf("%s %s: %d %v", method, path, resp.StatusCode, out)
		}
	}
	refused("DELETE", "/nodes/"+kept, "", "finalize the upgrade, or roll it back, first")
	refused("POST", "/nodes/"+kept+"/replace", "{}", "finalize the upgrade, or roll it back, first")
	refused("POST", "/apply?version=1", "", "Only a major upgrade or its rollback changes that")
	p, err := s.planUpdate(ctx, "main", UpdateRequest{ToVersion: 1})
	if err != nil || !p.Blocked || !slices.ContainsFunc(p.Checks, func(f UpdateCheck) bool {
		return strings.Contains(f.Message, kept+" waits on the previous PostgreSQL major")
	}) {
		t.Fatalf("%v %+v", err, p)
	}

	// A password that changed since the upgrade: the files have it, and the old
	// data gets it before other servers log in to it.
	if _, _, _, err := s.Store.BeginRotation(ctx, "main", "pg_monitor", "ops"); err != nil {
		t.Fatal(err)
	}
	w.calls = nil
	if j := upgStep(t, url, "/rollback", "", 202); j["error"] != nil {
		t.Fatal(j["error"])
	}
	up, alter, repl := slices.Index(w.calls, "up "+kept), slices.Index(w.calls, "alter "+kept+" replicator"), slices.Index(w.calls, "up pg-node3")
	if up < 0 || alter < up || repl < alter {
		t.Fatal(w.calls)
	}
	rot, err := s.Store.Rotations(ctx, "main")
	if err != nil || rot["pg_monitor"].State != store.RotationRolledBack {
		t.Fatalf("%v %+v", err, rot)
	}
	// It is an ordinary member again.
	if resp, out := req(t, "DELETE", u+"/nodes/"+kept+"?dry_run=1", nil, nil); resp.StatusCode == 409 {
		t.Fatal(out)
	}
}
