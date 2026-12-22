package orchestrator

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// recreateNode answers what compose up would replace, like a new agent.
type recreateNode struct {
	memberNode
	list []string
	err  error
}

func (n recreateNode) ComposeRecreates(context.Context, string) ([]string, error) {
	return n.list, n.err
}

func TestApplyMovesThePrimaryBeforeReplacingItsContainer(t *testing.T) {
	run := func(t *testing.T, shm int, list []string, err error) *world {
		w, before := upWorld(t)
		after := clone(t, before)
		for i := range after.Servers[:3] {
			after.Servers[i].ShmMB = shm
		}
		w.c = after
		m := newMembership(t, w, before, after, nil)
		if list != nil || err != nil {
			for name, n := range m.Nodes {
				m.Nodes[name] = recreateNode{n.(memberNode), list, err}
			}
		}
		if rep := m.Rollout.Run(context.Background()); rep.Error != "" {
			t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
		} else if rep.Primary != w.primary {
			t.Fatalf("reported primary %s, is %s", rep.Primary, w.primary)
		}
		return w
	}
	moved := func(t *testing.T, w *world) {
		t.Helper()
		sw := -1
		for i, l := range w.log {
			if strings.HasPrefix(l, "switchover pg-node1 ") {
				sw = i
			}
		}
		if r2, r3, old := w.index("up pg-node2 postgres"), w.index("up pg-node3 postgres"), w.index("up pg-node1 postgres"); sw < 0 || r2 > sw || r3 > sw || old < sw {
			t.Fatalf("want replicas, switchover, old primary:\n%s", strings.Join(w.log, "\n"))
		}
	}
	t.Run("agent says so", func(t *testing.T) { moved(t, run(t, 8192, []string{"postgres"}, nil)) })
	// The file is there since an interrupted run, only the container is old.
	t.Run("files unchanged", func(t *testing.T) { moved(t, run(t, 0, []string{"postgres"}, nil)) })
	t.Run("older agent", func(t *testing.T) { moved(t, run(t, 8192, nil, errors.New("404"))) })
	for name, list := range map[string][]string{"nothing to replace": {}, "another container": {"pgbackrest-server"}} {
		t.Run(name, func(t *testing.T) {
			w := run(t, 0, list, nil)
			if w.primary != "pg-node1" || strings.Contains(strings.Join(w.log, "\n"), "switchover") {
				t.Fatalf("the primary moved:\n%s", strings.Join(w.log, "\n"))
			}
		})
	}
}

func TestApplyLeavesPrimaryWithoutCandidate(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	w.c = after
	// Nobody may take over: it stays where it is and is replaced in place.
	after.Servers[1].NoFailover, after.Servers[2].NoFailover = true, true
	m := newMembership(t, w, before, after, nil)
	for name, n := range m.Nodes {
		m.Nodes[name] = recreateNode{n.(memberNode), []string{"postgres"}, nil}
	}
	if rep := m.Rollout.Run(context.Background()); rep.Error != "" || w.primary != "pg-node1" || w.index("up pg-node1 postgres") < 0 {
		t.Fatalf("%s %s", rep.Error, w.primary)
	}
}
