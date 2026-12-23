package orchestrator

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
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

// lostNode writes the files, and its answer does not arrive.
type lostNode struct{ fakeNode }

func (n lostNode) Apply(ctx context.Context, req agent.ApplyRequest) ([]agent.FileResult, error) {
	if _, err := n.fakeNode.Apply(ctx, req); err != nil {
		return nil, err
	}
	return nil, errors.New("connection reset by peer")
}

func TestApplyAfterALostAnswerReloads(t *testing.T) {
	w := newWorld(t)
	var kept, first map[string][]string
	lb := w.c.With(spec.RoleLB)[0].Name
	r := newRollout(t, w)
	r.Nodes[lb] = lostNode{fakeNode{w, lb}}
	r.KeepUnfinished = func(f map[string][]string) {
		if first == nil {
			first = f
			if w.index("files "+lb) >= 0 {
				t.Error("recorded after the files were written")
			}
		}
		kept = f
	}
	if rep := r.Run(context.Background()); rep.Error == "" || !slices.Contains(kept[lb], haproxyCFG) || !slices.Contains(first[lb], haproxyCFG) {
		t.Fatalf("%q, kept %v", rep.Error, kept)
	}
	r = newRollout(t, w)
	r.Unfinished = kept
	if rep := r.Run(context.Background()); rep.Error != "" || w.index("reload "+lb) < 0 {
		t.Fatalf("%q: HAProxy did not load its configuration", rep.Error)
	}
	// A missing secret is found before anything is written.
	r = newRollout(t, w)
	r.Secrets = nil
	r.KeepUnfinished = func(f map[string][]string) { kept = f }
	if rep := r.Run(context.Background()); rep.Error == "" || len(kept) != 0 {
		t.Fatalf("%q, kept %v", rep.Error, kept)
	}
}
