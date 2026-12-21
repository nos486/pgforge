package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// backupNode returns the repository host's agent.
func (s *Server) backupNode(r *http.Request) (*spec.Cluster, *spec.Server, orchestrator.Node, int, error) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		return nil, nil, nil, 0, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, nil, nil, 0, err
	}
	repos := c.With(spec.RoleRepo)
	if len(repos) == 0 {
		return nil, nil, nil, 0, errors.New("this cluster has no backup repository")
	}
	if s.Connect == nil {
		return nil, nil, nil, 0, errors.New("agent connections are not configured")
	}
	conn, err := s.Connect(c)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	return c, &repos[0], conn.Nodes[repos[0].Name], row.Version, nil
}

// backupStatus combines the agent's schedule state with `pgbackrest info`.
func (s *Server) backupStatus(w http.ResponseWriter, r *http.Request) {
	_, repo, node, _, err := s.backupNode(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	st, err := node.BackupStatus(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	out := map[string]any{"repository": repo.Name, "status": st}
	if info, err := node.BackupInfo(r.Context()); err == nil {
		out["info"] = json.RawMessage(info)
	} else {
		out["info_error"] = err.Error()
	}
	writeJSON(w, http.StatusOK, out)
}

// backupRun starts a backup, check or restore test and follows it as a job.
func (s *Server) backupRun(w http.ResponseWriter, r *http.Request) {
	kind := r.URL.Query().Get("kind")
	switch kind {
	case agent.KindFull, agent.KindDiff, agent.KindIncr, agent.KindCheck, agent.KindRestoreTest, agent.KindStanzaCreate:
	default:
		writeErr(w, http.StatusBadRequest, fmt.Errorf("kind must be full, diff, incr, check, stanza-create or restore-test"))
		return
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	c, repo, node, version, err := s.backupNode(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	poll := s.BackupPoll
	if poll <= 0 {
		poll = 5 * time.Second
	}
	s.startJob(w, r, "backup", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		emit(orchestrator.Event{Stage: "backup", Node: repo.Name, Status: orchestrator.Started, Detail: kind})
		run, err := node.BackupRun(ctx, agent.BackupRequest{Kind: kind})
		if err != nil {
			emit(orchestrator.Event{Stage: "backup", Node: repo.Name, Status: orchestrator.Failed, Detail: err.Error()})
			return "", err
		}
		started := run.Started
		for {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(poll):
			}
			st, err := node.BackupStatus(ctx)
			if err != nil {
				continue // the repository host may be busy; keep waiting
			}
			last := st.Last[kind]
			if st.Running == kind || last == nil || last.Started.Before(started) {
				continue
			}
			if !last.OK {
				emit(orchestrator.Event{Stage: "backup", Node: repo.Name, Status: orchestrator.Failed, Detail: last.Error})
				return "", fmt.Errorf("%s failed: %s", kind, last.Error)
			}
			emit(orchestrator.Event{Stage: "backup", Node: repo.Name, Status: orchestrator.OK, Detail: strings.TrimSpace(last.Output)})
			return "", nil
		}
	})
}
