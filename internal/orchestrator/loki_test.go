package orchestrator

import (
	"context"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestRolloutLoki(t *testing.T) {
	w := newWorld(t)
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	for _, l := range w.log {
		if strings.HasSuffix(l, " loki") || strings.HasSuffix(l, " alloy") {
			t.Fatalf("Loki is off but %q ran", l)
		}
	}
	for _, s := range w.c.Servers {
		for _, i := range Images(w.c, s) {
			if strings.Contains(i, "loki") || strings.Contains(i, "alloy") {
				t.Fatalf("%s pulls %s while Loki is off", s.Name, i)
			}
		}
	}

	w = newWorld(t)
	w.c.Monitoring.Loki = spec.LokiSettings{Enabled: true}
	w.c.ApplyDefaults()
	if rep := newRollout(t, w).Run(context.Background()); rep.Error != "" {
		t.Fatalf("%s\n%v", rep.Error, w.log)
	}
	loki := w.index("up controller loki")
	if loki < 0 {
		t.Fatalf("Loki not started: %v", w.log)
	}
	for _, s := range w.c.Servers {
		i := w.index("up " + s.Name + " alloy")
		if i < loki {
			t.Errorf("%s: Alloy at %d, Loki at %d", s.Name, i, loki)
		}
		imgs := strings.Join(Images(w.c, s), " ")
		if !strings.Contains(imgs, "/pgforge/alloy:") || strings.Contains(imgs, "/pgforge/loki:") != s.Has(spec.RoleController) {
			t.Errorf("%s images %s", s.Name, imgs)
		}
	}
	if w.index("up pg-node1 loki") >= 0 {
		t.Error("Loki started on a DB node")
	}
}
