package orchestrator

import (
	"context"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

// The second apply finds no changed file, but nothing loaded those of the first.
func TestApplyAfterAFailedOneReloads(t *testing.T) {
	w := newWorld(t)
	var kept map[string][]string
	run := func() Report {
		r := newRollout(t, w)
		r.Unfinished = kept
		r.KeepUnfinished = func(f map[string][]string) { kept = f }
		return r.Run(context.Background())
	}
	lb := w.c.With(spec.RoleLB)[0].Name
	down := w.c.With(spec.RoleDB)[0].Name + "/pgbouncer"
	w.failUp[down] = true
	if rep := run(); rep.Error == "" || len(kept[lb]) == 0 || w.index("reload "+lb) >= 0 {
		t.Fatalf("%q, kept %v", rep.Error, kept)
	}
	delete(w.failUp, down)
	if rep := run(); rep.Error != "" || kept != nil {
		t.Fatalf("%q, kept %v", rep.Error, kept)
	}
	if w.index("reload "+lb) < 0 {
		t.Fatal("HAProxy did not load its new configuration")
	}
	w.log = nil
	if rep := run(); rep.Error != "" || w.index("reload "+lb) >= 0 {
		t.Fatalf("an apply without changes reloaded HAProxy: %q", rep.Error)
	}
}
