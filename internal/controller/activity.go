package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
)

// activityNode is what the Activity page needs from an agent (plan §11.21,
// §11.8). Agent clients implement it; the orchestrator.Node fakes need not.
type activityNode interface {
	Activity(ctx context.Context) (*agent.ActivityReport, error)
	SignalBackend(ctx context.Context, req agent.SignalRequest) (*agent.SignalResult, error)
	PgBouncerPools(ctx context.Context) ([]map[string]string, error)
	WAL(ctx context.Context) (*agent.WALReport, error)
}

type diskGuardNode interface {
	DiskGuard(ctx context.Context) (*agent.DiskGuardState, error)
}

// activityTarget resolves the cluster, its connections and the database
// node to read: ?node=<name>, or the current primary, or a server that runs.
func (s *Server) activityTarget(r *http.Request) (*spec.Cluster, *orchestrator.Conn, string, error) {
	if s.Connect == nil {
		return nil, nil, "", errors.New("agent connections are not configured")
	}
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		return nil, nil, "", err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, nil, "", err
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		return nil, nil, "", err
	}
	dbs := c.With(spec.RoleDB)
	if len(dbs) == 0 {
		return nil, nil, "", errors.New("this cluster has no database servers")
	}
	node := r.URL.Query().Get("node")
	if node != "" {
		for _, sv := range dbs {
			if sv.Name == node {
				return c, conn, node, nil
			}
		}
		return nil, nil, "", fmt.Errorf("%w: %q is not a database server of this cluster", errBadInput, node)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	if st, err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).State(ctx); err == nil {
		if m, ok := st.Leader(); ok {
			return c, conn, m.Name, nil
		}
		for _, sv := range dbs { // no primary now: a member that runs
			if m, ok := st.Member(sv.Name); ok && m.Healthy() {
				return c, conn, m.Name, nil
			}
		}
	}
	return c, conn, dbs[0].Name, nil
}

var errBadInput = errors.New("bad request")

func (s *Server) writeActivityErr(w http.ResponseWriter, err error) {
	if errors.Is(err, errBadInput) {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeStoreErr(w, err)
}

func asActivity(conn *orchestrator.Conn, node string) (activityNode, error) {
	n, ok := conn.Nodes[node].(activityNode)
	if !ok {
		return nil, fmt.Errorf("the agent on %s does not support the Activity view", node)
	}
	return n, nil
}

func dbNames(c *spec.Cluster) []string {
	var out []string
	for _, sv := range c.With(spec.RoleDB) {
		out = append(out, sv.Name)
	}
	return out
}

// getActivity returns pg_stat_activity, the lock tree and the PgBouncer
// pools of one database node.
func (s *Server) getActivity(w http.ResponseWriter, r *http.Request) {
	c, conn, node, err := s.activityTarget(r)
	if err != nil {
		s.writeActivityErr(w, err)
		return
	}
	n, err := asActivity(conn, node)
	if err != nil {
		writeErr(w, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	out := map[string]any{"node": node, "nodes": dbNames(c)}
	var wg sync.WaitGroup
	var act *agent.ActivityReport
	var pools []map[string]string
	var aErr, pErr error
	wg.Add(2)
	go func() { defer wg.Done(); act, aErr = n.Activity(ctx) }()
	go func() { defer wg.Done(); pools, pErr = n.PgBouncerPools(ctx) }()
	wg.Wait()
	if aErr != nil {
		writeErr(w, http.StatusBadGateway, aErr)
		return
	}
	out["activity"] = act
	if pErr != nil {
		out["pools_error"] = pErr.Error()
	} else {
		if pools == nil {
			pools = []map[string]string{}
		}
		out["pools"] = pools
	}
	writeJSON(w, http.StatusOK, out)
}

// signalSession cancels the query of, or terminates, one session. It is a
// write: it needs X-PGForge-Reason and is audited with what was signalled.
func (s *Server) signalSession(w http.ResponseWriter, r *http.Request) {
	action := r.PathValue("action")
	if action != agent.SignalCancel && action != agent.SignalTerminate {
		writeErr(w, http.StatusBadRequest, errors.New("action must be cancel or terminate"))
		return
	}
	pid, err := strconv.Atoi(r.PathValue("pid"))
	if err != nil || pid <= 0 {
		writeErr(w, http.StatusBadRequest, errors.New("invalid pid"))
		return
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if r.URL.Query().Get("node") == "" {
		// The pid belongs to one node: never guess which.
		writeErr(w, http.StatusBadRequest, errors.New("node is required"))
		return
	}
	c, conn, node, err := s.activityTarget(r)
	if err != nil {
		s.writeActivityErr(w, err)
		return
	}
	n, err := asActivity(conn, node)
	if err != nil {
		writeErr(w, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	res, err := n.SignalBackend(ctx, agent.SignalRequest{PID: pid, Action: action})
	detail := fmt.Sprintf("node=%s pid=%d", node, pid)
	if res != nil && res.Found {
		q := res.Query
		if len(q) > 200 {
			q = q[:200]
		}
		detail += fmt.Sprintf(" user=%s db=%s query=%q", res.User, res.Database, q)
	}
	if err != nil {
		detail += " error=" + err.Error()
	}
	if aerr := s.Store.Audit(r.Context(), actor(r), "session."+action, c.Name, detail+" reason="+reason); aerr != nil {
		s.Log.Warn("audit", "err", aerr)
	}
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": node, "result": res})
}

// freeWALReserve removes the WAL reserve of one database server, so that
// PostgreSQL on a full WAL disk can start. It works while the server is down
// and while another operation runs.
func (s *Server) freeWALReserve(w http.ResponseWriter, r *http.Request) {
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
	n, ok := conn.Nodes[node].(interface {
		FreeWALReserve(ctx context.Context) (int64, error)
	})
	if !ok {
		writeErr(w, http.StatusNotImplemented, fmt.Errorf("the agent on %s has no WAL reserve; upgrade it", node))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	freed, err := n.FreeWALReserve(ctx)
	detail := fmt.Sprintf("node=%s freed_bytes=%d", node, freed)
	if err != nil {
		detail += " error=" + err.Error()
	}
	if aerr := s.Store.Audit(r.Context(), actor(r), "wal.free-reserve", c.Name, detail+" reason="+reason); aerr != nil {
		s.Log.Warn("audit", "err", aerr)
	}
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": node, "freed_bytes": freed})
}

// getWAL is the "why is pg_wal big?" widget of one database node.
func (s *Server) getWAL(w http.ResponseWriter, r *http.Request) {
	c, conn, node, err := s.activityTarget(r)
	if err != nil {
		s.writeActivityErr(w, err)
		return
	}
	n, err := asActivity(conn, node)
	if err != nil {
		writeErr(w, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	rep, err := n.WAL(ctx)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": node, "nodes": dbNames(c), "wal": rep})
}

// DiskGuardNode is one node's disk guard state or why it could not be read.
type DiskGuardNode struct {
	Node  string                `json:"node"`
	State *agent.DiskGuardState `json:"state,omitempty"`
	Error string                `json:"error,omitempty"`
}

// getDiskGuard reads the disk guard of every server of the cluster.
func (s *Server) getDiskGuard(w http.ResponseWriter, r *http.Request) {
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	conn, err := s.Connect(c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	out := make([]DiskGuardNode, len(c.Servers))
	var wg sync.WaitGroup
	for i, sv := range c.Servers {
		out[i].Node = sv.Name
		g, ok := conn.Nodes[sv.Name].(diskGuardNode)
		if !ok {
			out[i].Error = "the agent does not report a disk guard"
			continue
		}
		wg.Add(1)
		go func(i int, g diskGuardNode) {
			defer wg.Done()
			st, err := g.DiskGuard(ctx)
			if err != nil {
				out[i].Error = err.Error()
				return
			}
			out[i].State = st
		}(i, g)
	}
	wg.Wait()
	writeJSON(w, http.StatusOK, map[string]any{"cluster": c.Name, "nodes": out})
}
