package orchestrator

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

type entryNode struct{ memberNode }

func (n entryNode) ReloadEntry(context.Context) error {
	n.w.record("entry-reload " + n.name)
	return nil
}

func TestRolloutEntry(t *testing.T) {
	w := newWorld(t)
	roll := func(prev *spec.Cluster, secrets map[string]string) []string {
		t.Helper()
		w.log = nil
		r := newRollout(t, w)
		r.Previous = prev
		for _, s := range w.c.Servers {
			r.Nodes[s.Name] = entryNode{memberNode{hbaNode{fakeNode: fakeNode{w, s.Name}}}}
		}
		for k, v := range secrets {
			r.Secrets[k] = v
		}
		if rep := r.Run(context.Background()); rep.Error != "" {
			t.Fatalf("%s\n%v", rep.Error, w.log)
		}
		var out []string
		for _, l := range w.log {
			if strings.Contains(l, spec.EntryProject) || strings.HasPrefix(l, "entry-reload") {
				out = append(out, l)
			}
		}
		return out
	}
	if l := roll(nil, nil); len(l) != 0 {
		t.Fatalf("it is off but ran %v", l)
	}
	off := *w.c
	w.c.Entry = spec.Entry{Enabled: true}
	w.c.ApplyDefaults()
	roll(&off, nil)
	if up, ha := w.index("up lb-a "+spec.EntryProject), w.index("up lb-a haproxy"); up < 0 || up > ha {
		t.Errorf("the pooler starts before HAProxy uses it: %v", w.log)
	}
	on := *w.c
	w.c.Entry.Routes = []spec.EntryRoute{{Database: "orders", Cluster: "small", Host: "10.50.0.9", Port: 5432}}
	if l := roll(&on, nil); !slices.Contains(l, "entry-reload lb-a") || slices.ContainsFunc(l, func(x string) bool { return strings.HasPrefix(x, "restart") }) {
		t.Errorf("a new route needs a reload only: %v", l)
	}
	routed := *w.c
	w.c.Entry = spec.Entry{}
	if l := roll(&routed, map[string]string{spec.EntrySecret(w.c.Name): "x"}); !slices.Contains(l, "down lb-a "+spec.EntryProject) || !slices.Contains(l, "down lb-b "+spec.EntryProject) {
		t.Errorf("not stopped: %v", l)
	}
}
