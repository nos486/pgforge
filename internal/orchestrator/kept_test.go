package orchestrator

import (
	"net"
	"strings"
	"syscall"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func keptReplica(t *testing.T, w *world, primary string) string {
	t.Helper()
	for _, s := range w.c.With(spec.RoleDB) {
		if s.Name != primary {
			return s.Name
		}
	}
	t.Fatal("no replica")
	return ""
}

func postgresFilesOn(w *world, server string) (out []string) {
	for p := range w.disk {
		if strings.HasPrefix(p, server+"/app/postgres/") {
			out = append(out, p)
		}
	}
	return out
}

// A replica that a major upgrade keeps stopped on the old major gets no file
// of PostgreSQL from other jobs, and nothing starts it.
func TestRolloutLeavesTheKeptReplicaAlone(t *testing.T) {
	w := newWorld(t)
	primary := w.c.With(spec.RoleDB)[0].Name
	kept := keptReplica(t, w, primary)
	r := newRollout(t, w)
	r.Kept = kept
	// Without a primary the rollout would make one, and that is not the way out.
	rep := r.Run(t.Context())
	if !strings.Contains(rep.Error, "nothing was changed") || len(w.disk) != 0 {
		t.Fatalf("%q %v", rep.Error, w.log)
	}

	w.primary = primary
	w.running[primary] = map[string]bool{"postgres": true}
	rep = newRolloutWith(t, w, kept).Run(t.Context())
	if rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	if got := postgresFilesOn(w, kept); got != nil {
		t.Fatalf("written: %v", got)
	}
	if w.index("up "+kept+" postgres") >= 0 || w.index("files "+kept) < 0 || w.index("up "+primary+" postgres") < 0 {
		t.Fatal(strings.Join(w.log, "\n"))
	}
	if _, left := rep.Left[kept]; left {
		t.Fatalf("finished later without the upgrade: %+v", rep.Left)
	}
}

func newRolloutWith(t *testing.T, w *world, kept string) *Rollout {
	r := newRollout(t, w)
	r.Kept = kept
	return r
}

func TestReplicationChangeLeavesTheKeptReplicaAlone(t *testing.T) {
	w := newWorld(t)
	primary := w.c.With(spec.RoleDB)[0].Name
	kept := keptReplica(t, w, primary)
	w.primary = primary
	r := newRolloutWith(t, w, kept)
	before, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	r.Previous = before
	for i := range r.Cluster.Servers {
		if r.Cluster.Servers[i].Has(spec.RoleDB) {
			r.Cluster.Servers[i].Overrides = map[string]string{"work_mem": "77MB"} // a change of every patroni.yml
		}
	}
	if left, err := r.RunReplication(t.Context()); err != nil || len(left) != 0 {
		t.Fatalf("%v %v", left, err)
	}
	if postgresFilesOn(w, kept) != nil || postgresFilesOn(w, primary) == nil {
		t.Fatalf("%v", w.log)
	}
}

// A password change works while a replica is kept on the old major: its
// PostgreSQL files stay, and the change does not wait for it.
func TestRotationLeavesTheKeptReplicaAlone(t *testing.T) {
	for _, secret := range []string{"pg_replication", "patroni_rest", "pg_monitor"} {
		t.Run(secret, func(t *testing.T) {
			rw, nodes := newRotWorld(t)
			kept := keptReplica(t, rw.world, rw.primary)
			rw.patroni = map[string]error{kept: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}}
			rw.idle = map[string]bool{kept + " postgres": true}
			x := newRotation(t, rw, nodes, secret)
			x.Kept = kept
			rw.disk = map[string]string{}
			if res := x.Run(t.Context()); res.Err != nil || len(res.Left) != 0 {
				t.Fatalf("%+v\n%s", res, strings.Join(rw.log, "\n"))
			}
			if got := postgresFilesOn(rw.world, kept); got != nil {
				t.Fatalf("written: %v", got)
			}
			if rw.index("patroni-reload "+kept) >= 0 || rw.index("patroni-reload "+rw.primary) < 0 && secret != "pg_monitor" {
				t.Fatal(strings.Join(rw.log, "\n"))
			}
		})
	}
}
