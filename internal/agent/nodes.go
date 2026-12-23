package agent

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
)

// ComposeDownRequest stops a compose project when a node leaves the cluster
// or loses a role (plan §11.25).
type ComposeDownRequest struct {
	Project string `json:"project"`
	// RemoveData empties the project's data directory after the stop. Only
	// postgres and etcd have one PGForge may remove, and only so the node
	// cannot rejoin with a stale identity.
	RemoveData bool `json:"remove_data,omitempty"`
}

// dataDirs are the directories RemoveData may empty.
var dataDirs = map[string]string{
	"postgres": "/app/postgres/data",
	"etcd":     "/app/etcd/data",
}

// ComposeDown runs "docker compose down" for an allow-listed project and,
// when asked, empties its data directory (the directory itself stays, and the
// files go in the background).
func (o *Ops) ComposeDown(ctx context.Context, r ComposeDownRequest) error {
	if !ManagedProject(r.Project) {
		return fmt.Errorf("project %q is not managed by PGForge", r.Project)
	}
	dir, wipable := dataDirs[r.Project]
	if r.RemoveData && !wipable {
		return fmt.Errorf("project %q has no data PGForge may remove", r.Project)
	}
	done, err := o.alone(ctx, r.Project)
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := whole(ctx)
	defer cancel()
	if _, err := o.X.Exec(ctx, "docker", composeArgs(r.Project, "down", "--remove-orphans", "--timeout", "60")...); err != nil {
		return err
	}
	if r.RemoveData {
		if err := emptyDir(filepath.Join(o.Root, dir), o.Log); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) composeDown(w http.ResponseWriter, r *http.Request) {
	var req ComposeDownRequest
	if err := decode(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	msg := "compose down: " + req.Project
	if req.RemoveData {
		msg += " (data removed)"
	}
	s.reply(w, r, msg, map[string]bool{"stopped": true}, s.Ops.ComposeDown(r.Context(), req))
}

// ComposeDown stops a project on the node, optionally removing its data.
func (c *Client) ComposeDown(ctx context.Context, project string, removeData bool) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/compose/down", ComposeDownRequest{Project: project, RemoveData: removeData}, &out)
}
