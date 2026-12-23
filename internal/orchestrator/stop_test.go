package orchestrator

import (
	"context"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

// A stopped Apply finishes the server it works on and touches no other one.
func TestStopARollout(t *testing.T) {
	w := newWorld(t)
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	w.mu.Lock()
	w.log = nil
	w.mu.Unlock()
	stop := make(chan struct{})
	r := newRollout(t, w)
	first := ""
	r.OnEvent = func(e Event) {
		if e.Stage == "postgres" && e.Status == Started && first == "" {
			first = e.Node
			close(stop)
		}
	}
	rep := r.Run(WithStop(context.Background(), stop))
	if !strings.Contains(rep.Error, ErrStopped.Error()) {
		t.Fatalf("got %q", rep.Error)
	}
	if w.index("up "+first+" postgres") < 0 {
		t.Errorf("%s was left in the middle: %v", first, w.log)
	}
	for _, s := range w.c.With(spec.RoleDB) {
		if s.Name != first && w.index("up "+s.Name+" postgres") >= 0 {
			t.Errorf("%s was touched after the stop", s.Name)
		}
	}
	if w.index("up "+w.c.With(spec.RoleLB)[0].Name+" haproxy") >= 0 {
		t.Error("went on to the load balancers")
	}
}
