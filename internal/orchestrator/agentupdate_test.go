package orchestrator

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
)

// selfNode is an agent that can replace itself; broken ones keep the old image.
type selfNode struct {
	imageNode
	broken, old bool
}

func (n selfNode) UpdateAgent(_ context.Context, image string) error {
	if n.old {
		return agent.ErrNoSelfUpdate
	}
	n.w.record("agent " + n.name)
	if !n.broken {
		n.imgs.Store(n.name+"/"+agent.AgentProject, []string{image})
	}
	return nil
}

func TestAgentsOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		broken, old string
		fail        string
	}{
		"all":    {},
		"broken": {broken: "pg-node2", fail: "went back to its previous image"},
		"old":    {old: "pg-node2"},
	} {
		t.Run(name, func(t *testing.T) {
			w, before := upWorld(t)
			after := clone(t, before)
			after.Images.Agent = "pgforge/pgforge-agent:2"
			w.c = after
			u, imgs := newUpdate(t, w, before, after, nil)
			u.Update.AgentTimeout = 50 * time.Millisecond
			for n, node := range u.Nodes {
				u.Nodes[n] = selfNode{imageNode: node.(imageNode), broken: n == tc.broken, old: n == tc.old}
			}
			start := len(w.log)
			rep := u.Run(context.Background())
			if (tc.fail == "") != (rep.Error == "") || !strings.Contains(rep.Error, tc.fail) {
				t.Fatalf("error %q, want %q", rep.Error, tc.fail)
			}
			for _, l := range w.log[start:] {
				if strings.HasPrefix(l, "up ") || strings.HasPrefix(l, "switchover") {
					t.Fatalf("a service was touched: %s", l)
				}
			}
			for _, s := range after.Servers {
				_, ok := imgs.Load(s.Name + "/" + agent.AgentProject)
				if want := tc.broken == "" && s.Name != tc.old; want && !ok {
					t.Fatalf("%s kept the old agent", s.Name)
				}
			}
		})
	}
}
