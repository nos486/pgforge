package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
)

// queriesNode is what the Query insights page needs from an agent. Agent
// clients implement it; the orchestrator.Node fakes need not.
type queriesNode interface {
	Queries(ctx context.Context, f agent.QueryFilter) (*agent.QueryReport, error)
	ResetQueries(ctx context.Context, req agent.QueryResetRequest) (*agent.QueryResetResult, error)
}

// getQueries returns the top statements of one database node
// (?node=, default the primary), filtered by ?database= and ?role=, ranked
// by ?order= (total, mean, calls, io, temp, rows), at most ?limit= rows,
// with the pg_wait_sampling profile when the extension is there.
func (s *Server) getQueries(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := agent.QueryFilter{Database: q.Get("database"), Role: q.Get("role"), Order: q.Get("order")}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, errors.New("invalid limit"))
			return
		}
		f.Limit = n
	}
	if err := f.Normalize(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	c, conn, node, err := s.activityTarget(r)
	if err != nil {
		s.writeActivityErr(w, err)
		return
	}
	n, ok := conn.Nodes[node].(queriesNode)
	if !ok {
		writeErr(w, http.StatusNotImplemented, fmt.Errorf("the agent on %s does not support Query insights", node))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	rep, err := n.Queries(ctx, f)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": node, "nodes": dbNames(c), "report": rep})
}

// resetQueries clears pg_stat_statements on one node: everything, or one
// database, role or statement, and optionally the wait profile. Statistics
// are per node, so ?node= is required. It is a write: it needs
// X-PGForge-Reason and is audited.
func (s *Server) resetQueries(w http.ResponseWriter, r *http.Request) {
	var req agent.QueryResetRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.QueryID != 0 && req.Database == "" && req.Role == "" {
		// Without both the same queryid can belong to other databases and roles.
		writeErr(w, http.StatusBadRequest, errors.New("a statement reset needs its database and role"))
		return
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if r.URL.Query().Get("node") == "" {
		writeErr(w, http.StatusBadRequest, errors.New("node is required"))
		return
	}
	c, conn, node, err := s.activityTarget(r)
	if err != nil {
		s.writeActivityErr(w, err)
		return
	}
	n, ok := conn.Nodes[node].(queriesNode)
	if !ok {
		writeErr(w, http.StatusNotImplemented, fmt.Errorf("the agent on %s does not support Query insights", node))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	res, err := n.ResetQueries(ctx, req)
	detail := "node=" + node + " scope=" + resetScope(req)
	if req.WaitSampling {
		detail += " wait_sampling=yes"
	}
	if err != nil {
		detail += " error=" + err.Error()
	}
	if aerr := s.Store.Audit(r.Context(), actor(r), "queries.reset", c.Name, detail+" reason="+reason); aerr != nil {
		s.Log.Warn("audit", "err", aerr)
	}
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": node, "result": res})
}

func resetScope(r agent.QueryResetRequest) string {
	var p []string
	if r.Database != "" {
		p = append(p, "database="+strconv.Quote(r.Database))
	}
	if r.Role != "" {
		p = append(p, "role="+strconv.Quote(r.Role))
	}
	if r.QueryID != 0 {
		p = append(p, "queryid="+strconv.FormatInt(r.QueryID, 10))
	}
	if len(p) == 0 {
		return "all"
	}
	return strings.Join(p, ",")
}
