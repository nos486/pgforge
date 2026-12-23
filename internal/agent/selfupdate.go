package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// AgentProject is the agent's own compose project. The compose endpoints do
// not accept it: the agent cannot replace the container it runs in.
const AgentProject = "pgforge-agent"

// agentUpdateContainer replaces the agent's container from outside it.
const agentUpdateContainer = "pgforge-agent-update"

// ErrNoSelfUpdate means the node runs an agent from before self-update.
var ErrNoSelfUpdate = errors.New("this agent is too old to update itself")

// AgentUpdateRequest names the image the agent's compose file already holds.
type AgentUpdateRequest struct {
	Image string `json:"image"`
}

// agentUpdateScript runs in a throwaway container of the new image: $1 is the
// image that runs now. The new agent has to stay up; otherwise the compose
// file gets the previous image back and the previous agent starts again.
const agentUpdateScript = `set -u
dir=/app/pgforge-agent; old="$1"
exec >> "$dir/logs/update.log" 2>&1
sleep 2 # let the running agent answer the request
up() { docker compose --project-directory "$dir" -f "$dir/docker-compose.yml" up -d --remove-orphans; }
steady() {
  sleep 8
  [ "$(docker inspect -f '{{.State.Running}} {{.State.Restarting}} {{.RestartCount}}' pgforge-agent 2>/dev/null)" = "true false 0" ]
}
echo "$(date -u +%FT%TZ) replacing $old"
if up && steady; then echo "updated"; exit 0; fi
echo "the new agent does not stay up; its last lines:"
docker logs --tail 20 pgforge-agent
sed -i "s|^\( *image:\).*|\1 $old|" "$dir/docker-compose.yml"
up
echo "went back to $old"
exit 1
`

// UpdateAgent pulls the new agent image and hands the replacement of this
// container to a helper container, so it returns before the agent restarts.
func (o *Ops) UpdateAgent(ctx context.Context, r AgentUpdateRequest) error {
	repo, _, _ := strings.Cut(r.Image, "@")
	if i := strings.LastIndex(repo, ":"); i > strings.LastIndex(repo, "/") {
		repo = repo[:i]
	}
	if !imageRefRE.MatchString(r.Image) || !strings.HasSuffix(repo, "/"+AgentProject) {
		return fmt.Errorf("%q is not an agent image", r.Image)
	}
	if l := currentWork(); len(l) > 0 {
		return fmt.Errorf("the agent cannot be replaced now, it would cut this: %s", l[0])
	}
	old, err := o.X.Exec(ctx, "docker", "inspect", "-f", "{{.Config.Image}}", AgentProject)
	if err != nil {
		return fmt.Errorf("find the agent's image: %w", err)
	}
	if old = strings.TrimSpace(old); !imageRefRE.MatchString(old) {
		return fmt.Errorf("the running agent has no usable image name (%q)", old)
	}
	if err := o.pullOne(ctx, r.Image); err != nil {
		return err
	}
	_, err = o.X.Exec(ctx, "docker", "run", "-d", "--rm", "--name", agentUpdateContainer, "--network", "none",
		"--security-opt", "label=disable", "-v", "/app/pgforge-agent:/app/pgforge-agent", "-v", "/var/run/docker.sock:/var/run/docker.sock",
		"--entrypoint", "sh", r.Image, "-c", agentUpdateScript, "sh", old)
	return err
}

func (s *Server) updateAgent(w http.ResponseWriter, r *http.Request) {
	var req AgentUpdateRequest
	if err := decode(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	err := s.Ops.UpdateAgent(r.Context(), req)
	s.reply(w, r, "agent update to "+req.Image, map[string]bool{"started": err == nil}, err)
}

// UpdateAgent starts the agent's replacement by the image. The caller then
// waits until RunningImages reports it.
func (c *Client) UpdateAgent(ctx context.Context, image string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	var out map[string]bool
	err := c.do(ctx, http.MethodPost, "/v1/agent/update", AgentUpdateRequest{Image: image}, &out)
	if err != nil && strings.Contains(err.Error(), "404 Not Found") {
		return ErrNoSelfUpdate
	}
	return err
}
