package agent

import (
	"context"
	"net/http"
	"sort"
	"strings"
)

// RunningImage is one PGForge-managed container and the image it runs
// (plan §13b.4: which service on which node still runs an older image).
type RunningImage struct {
	Container string `json:"container"`
	Project   string `json:"project"`
	// Ref is the image reference the container was created from.
	Ref string `json:"ref"`
	// ID is the local image ID.
	ID    string `json:"id"`
	State string `json:"state"`
}

// RunningImages lists the containers of the managed compose projects and the
// agent's own.
func (o *Ops) RunningImages(ctx context.Context) ([]RunningImage, error) {
	ids, err := o.X.Exec(ctx, "docker", "ps", "--all", "--quiet", "--no-trunc", "--filter", "label=com.docker.compose.project")
	if err != nil {
		return nil, err
	}
	list := strings.Fields(ids)
	out := []RunningImage{}
	if len(list) == 0 {
		return out, nil
	}
	args := append([]string{"inspect", "--format",
		`{{.Name}}|{{index .Config.Labels "com.docker.compose.project"}}|{{.Config.Image}}|{{.Image}}|{{.State.Status}}`}, list...)
	text, err := o.X.Exec(ctx, "docker", args...)
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		f := strings.Split(line, "|")
		if len(f) != 5 || !ManagedProject(f[1]) && f[1] != AgentProject {
			continue
		}
		out = append(out, RunningImage{Container: strings.TrimPrefix(f[0], "/"), Project: f[1], Ref: f[2], ID: f[3], State: f[4]})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Container < out[j].Container })
	return out, nil
}

func (s *Server) runningImages(w http.ResponseWriter, r *http.Request) {
	l, err := s.Ops.RunningImages(r.Context())
	s.reply(w, r, "", l, err)
}

// RunningImages lists the managed containers and their images.
func (c *Client) RunningImages(ctx context.Context) ([]RunningImage, error) {
	var out []RunningImage
	return out, c.do(ctx, http.MethodGet, "/v1/images/running", nil, &out)
}
