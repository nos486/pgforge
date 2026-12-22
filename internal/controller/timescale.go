package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
)

// TimescaleDB page (plan §7.2, §11.20): read on the primary, where the job
// scheduler runs.

type timescaleNode interface {
	Timescale(ctx context.Context) ([]agent.TSDatabase, error)
	TimescaleJob(ctx context.Context, req agent.TSJobRequest) error
	TimescaleOp(ctx context.Context, op agent.TSOp) error
}

func (s *Server) timescaleOn(r *http.Request) (string, timescaleNode, error) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		return "", nil, err
	}
	name, node, _, err := s.primaryNode(r.Context(), c)
	if err != nil {
		return "", nil, err
	}
	n, ok := node.(timescaleNode)
	if !ok {
		return "", nil, fmt.Errorf("the agent of the primary %s cannot read TimescaleDB", name)
	}
	return name, n, nil
}

func (s *Server) getTimescale(w http.ResponseWriter, r *http.Request) {
	primary, n, err := s.timescaleOn(r)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"error": err.Error(), "databases": []any{}})
		return
	}
	dbs, err := n.Timescale(r.Context())
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"primary": primary, "error": err.Error(), "databases": []any{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"primary": primary, "databases": dbs})
}

// timescaleJob runs (next start now), pauses or resumes a job.
func (s *Server) timescaleJob(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	id, err := strconv.Atoi(r.PathValue("id"))
	var body struct {
		Database string `json:"database"`
		Action   string `json:"action"`
	}
	if err == nil {
		err = json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body)
	}
	if err != nil || reason == "" {
		writeErr(w, http.StatusBadRequest, errors.Join(err, errors.New("a job id, {database, action} and X-PGForge-Reason are required")))
		return
	}
	req := agent.TSJobRequest{Database: body.Database, JobID: id, Action: body.Action}
	if _, err := agent.TimescaleJobSQL(req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	primary, n, err := s.timescaleOn(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if err := n.TimescaleJob(r.Context(), req); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "timescaledb.job."+body.Action, r.PathValue("name"), fmt.Sprintf("job %d in %s on %s: %s", id, body.Database, primary, reason))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "primary": primary})
}

// timescaleOp runs one wizard step (create hypertable, enable
// compression, a refresh policy) on the primary as a job. Only an empty table
// becomes a hypertable here; one with rows is converted by the browser.
func (s *Server) timescaleOp(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	var op agent.TSOp
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&op); err != nil || reason == "" {
		writeErr(w, http.StatusBadRequest, errors.Join(err, errors.New("a TimescaleDB operation and X-PGForge-Reason are required")))
		return
	}
	if _, err := agent.TimescaleOpSQL(op); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// Both would start on the whole table at once, without a preview.
	if op.Op == "add_retention_policy" || op.Op == "add_compression_policy" {
		writeErr(w, http.StatusBadRequest, errors.New("set compression and retention policies with timescale/lifetime: it shows their effect first"))
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	s.startJob(w, r, "timescaledb."+op.Op, c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		primary, node, _, err := s.primaryNode(ctx, c)
		if err != nil {
			return "", err
		}
		n, ok := node.(timescaleNode)
		if !ok {
			return primary, fmt.Errorf("the agent of the primary %s cannot run TimescaleDB operations", primary)
		}
		d := op.Op + " on " + op.Schema + "." + op.Table + " in " + op.Database
		emit(orchestrator.Event{Stage: "timescaledb", Node: primary, Status: orchestrator.Started, Detail: d})
		say := func(st orchestrator.Status, f string, a ...any) {
			emit(orchestrator.Event{Stage: "timescaledb", Node: primary, Status: st, Detail: fmt.Sprintf(f, a...)})
		}
		if err := retryLock(ctx, "the table", say, func() error { return n.TimescaleOp(ctx, op) }); err != nil {
			emit(orchestrator.Event{Stage: "timescaledb", Node: primary, Status: orchestrator.Failed, Detail: err.Error()})
			return primary, err
		}
		emit(orchestrator.Event{Stage: "timescaledb", Node: primary, Status: orchestrator.OK, Detail: d})
		return primary, nil
	})
}
