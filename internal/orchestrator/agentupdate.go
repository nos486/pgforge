package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Agents are updated before any other image: the controller may rely on what
// the new agents can do. An agent restart does not touch PostgreSQL, etcd or
// the load balancers.

// agentUpdater is implemented by agents that can replace themselves.
type agentUpdater interface {
	UpdateAgent(ctx context.Context, image string) error
}

// AgentChanges reports whether the two versions name different agent images.
func AgentChanges(before, after *spec.Cluster) bool { return before.Images.Agent != after.Images.Agent }

// agentFile is the agent's rendered compose file on s.
func agentFile(c *spec.Cluster, s spec.Server) (render.File, string, error) {
	files, err := render.Server(c, s)
	if err != nil {
		return render.File{}, "", err
	}
	for _, f := range files {
		if f.Path == composePath(agent.AgentProject) {
			if im := composeImages(f.Content); len(im) == 1 {
				return f, im[0], nil
			}
		}
	}
	return render.File{}, "", fmt.Errorf("no agent is rendered for %s", s.Name)
}

// agents updates the agents one server at a time and stops at the first one
// that does not come back with the new image.
func (u *MinorUpdate) agents(ctx context.Context) error {
	if !AgentChanges(u.Previous, u.Cluster) {
		return nil
	}
	const stage = "agent"
	for _, s := range u.Cluster.Servers {
		f, image, err := agentFile(u.Cluster, s)
		if err != nil {
			return err
		}
		if runsAgent(ctx, u.Nodes[s.Name], image) {
			u.emit(stage, s.Name, Skipped, "already runs the new agent")
			continue
		}
		up, ok := u.Nodes[s.Name].(agentUpdater)
		if !ok {
			u.emit(stage, s.Name, Skipped, agent.ErrNoSelfUpdate.Error())
			continue
		}
		if err := u.quiet(ctx, stage); err != nil {
			return err
		}
		u.emit(stage, s.Name, Started, image)
		if err := u.Nodes[s.Name].Pull(ctx, []string{image}); err != nil {
			u.emit(stage, s.Name, Failed, err.Error())
			return fmt.Errorf("agent on %s: %w", s.Name, err)
		}
		if _, err := applyFiles(ctx, u.Nodes[s.Name], []render.File{f}, u.Secrets); err != nil {
			u.emit(stage, s.Name, Failed, err.Error())
			return fmt.Errorf("agent on %s: %w", s.Name, err)
		}
		if err := up.UpdateAgent(ctx, image); errors.Is(err, agent.ErrNoSelfUpdate) {
			u.emit(stage, s.Name, Skipped, err.Error()+"; update it once over SSH (docs/offline.md, Older agents)")
			continue
		} else if err != nil {
			u.emit(stage, s.Name, Failed, err.Error())
			return fmt.Errorf("agent on %s: %w", s.Name, err)
		}
		if err := u.waitAgent(ctx, s, image); err != nil {
			u.emit(stage, s.Name, Failed, err.Error())
			return fmt.Errorf("agent on %s: %w", s.Name, err)
		}
		u.emit(stage, s.Name, OK, "runs "+image)
	}
	return nil
}

func runsAgent(ctx context.Context, n Node, image string) bool {
	l, ok := n.(imageLister)
	if !ok {
		return false
	}
	running, err := l.RunningImages(ctx)
	return err == nil && slices.ContainsFunc(running, func(r agent.RunningImage) bool {
		return r.Project == agent.AgentProject && r.Ref == image && r.State == "running"
	})
}

func (u *MinorUpdate) waitAgent(ctx context.Context, s spec.Server, image string) error {
	timeout := u.Update.AgentTimeout
	if timeout <= 0 {
		timeout = 90 * time.Second
		if s.WeakNetwork {
			timeout = 10 * time.Minute // the update takes seconds; the link may be away
		}
	}
	deadline := time.Now().Add(timeout)
	short, _, _ := strings.Cut(image, "@")
	for {
		pctx, done := context.WithTimeout(ctx, 5*time.Second)
		ok := runsAgent(pctx, u.Nodes[s.Name], image)
		_, away := u.Nodes[s.Name].Facts(pctx)
		done()
		switch {
		case ok:
			return nil
		case time.Now().Before(deadline):
		case away != nil:
			return fmt.Errorf("this server does not answer since its agent was replaced (%w). When it is back, start the update again: it goes on with %s, or keeps the previous agent if the new one did not start", away, short)
		default:
			return fmt.Errorf("the agent went back to its previous image, because %s did not stay up (see /app/pgforge-agent/logs/update.log on the server)", short)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(u.Options.PollInterval):
		}
	}
}
