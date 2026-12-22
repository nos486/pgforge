package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
	"github.com/nos486/pgforge/internal/window"
)

// restartParams are the options of a scheduled rolling restart.
type restartParams struct {
	Order string `json:"order,omitempty"`
	All   bool   `json:"all,omitempty"`
}

func clusterWindows(c *spec.Cluster) ([]window.Window, *time.Location, error) {
	ws, err := window.ParseAll(c.Maintenance.Windows)
	if err != nil {
		return nil, nil, err
	}
	loc, err := time.LoadLocation(c.Timezone)
	if err != nil {
		return nil, nil, fmt.Errorf("time zone %q: %w", c.Timezone, err)
	}
	return ws, loc, nil
}

// scheduleRestart stores a rolling restart that waits for the next
// maintenance window (plan §8b.4 step 5).
func (s *Server) scheduleRestart(ctx context.Context, c *spec.Cluster, who, reason string, p restartParams) (store.ScheduledOp, time.Time, error) {
	ws, loc, err := clusterWindows(c)
	if err != nil {
		return store.ScheduledOp{}, time.Time{}, err
	}
	next, ok := window.Next(ws, s.now(), loc)
	if !ok {
		return store.ScheduledOp{}, time.Time{}, errors.New("the cluster has no maintenance window; add maintenance.windows to the spec")
	}
	params, _ := json.Marshal(p)
	op := store.ScheduledOp{ID: newID(), Cluster: c.Name, Kind: "restart", Params: string(params), Actor: who, Reason: reason}
	if err := s.Store.AddScheduled(ctx, op); err != nil {
		return op, next, err
	}
	return op, next, nil
}

func (s *Server) now() time.Time {
	if s.Clock != nil {
		return s.Clock()
	}
	return time.Now()
}

// RunScheduled launches every waiting operation whose cluster is inside a
// maintenance window and has no other job running.
func (s *Server) RunScheduled(ctx context.Context) {
	ops, err := s.Store.Scheduled(ctx, "", true)
	if err != nil {
		s.Log.Warn("scheduler", "err", err)
		return
	}
	for i := len(ops) - 1; i >= 0; i-- { // oldest first
		op := ops[i]
		fail := func(why string) {
			_ = s.Store.SetScheduled(ctx, op.ID, store.OpFailed, "", why, "scheduler")
			s.Log.Warn("scheduled operation failed", "cluster", op.Cluster, "id", op.ID, "why", why)
		}
		row, err := s.Store.GetCluster(ctx, op.Cluster)
		if err != nil {
			fail(err.Error())
			continue
		}
		c, _, err := parseSpec(strings.NewReader(row.Spec))
		if err != nil {
			fail(err.Error())
			continue
		}
		ws, loc, err := clusterWindows(c)
		if err != nil || len(ws) == 0 {
			fail("the cluster has no valid maintenance window any more")
			continue
		}
		if open, _ := window.Open(ws, s.now(), loc); !open || s.jobs.busy(op.Cluster) {
			continue
		}
		if s.Connect == nil {
			fail("agent connections are not configured")
			continue
		}
		var p restartParams
		_ = json.Unmarshal([]byte(op.Params), &p)
		conn, secrets, err := s.connect(ctx, c)
		if err != nil {
			fail(err.Error())
			continue
		}
		reason := fmt.Sprintf("scheduled by %s: %s", op.Actor, op.Reason)
		id, err := s.launchJob(ctx, "scheduler", op.Kind, op.Cluster, row.Version, reason, s.restartJob(c, conn, secrets, p))
		if err != nil {
			continue // another job started meanwhile; try again on the next tick
		}
		if err := s.Store.SetScheduled(ctx, op.ID, store.OpStarted, id, "", "scheduler"); err != nil {
			s.Log.Warn("scheduler", "err", err)
		}
	}
}

// SchedulerLoop checks for due operations until ctx ends.
func (s *Server) SchedulerLoop(ctx context.Context, every time.Duration) {
	if every <= 0 {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.RunScheduled(ctx)
			s.RunDueDrills(ctx)
		}
	}
}

// listScheduled shows a cluster's scheduled operations and its windows.
func (s *Server) listScheduled(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	ops, err := s.Store.Scheduled(r.Context(), name, false)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := map[string]any{"operations": ops, "windows": c.Maintenance.Windows, "timezone": c.Timezone}
	if ws, loc, err := clusterWindows(c); err == nil {
		if next, ok := window.Next(ws, s.now(), loc); ok {
			out["next_window"] = next
		}
		open, until := window.Open(ws, s.now(), loc)
		out["open"] = open
		if open {
			out["open_until"] = until
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// cancelScheduled cancels a waiting operation.
func (s *Server) cancelScheduled(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	ops, err := s.Store.Scheduled(r.Context(), r.PathValue("name"), true)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for _, op := range ops {
		if op.ID == r.PathValue("id") {
			if err := s.Store.SetScheduled(r.Context(), op.ID, store.OpCancelled, "", reason, actor(r)); err != nil {
				writeStoreErr(w, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{"cancelled": op.ID})
			return
		}
	}
	writeErr(w, http.StatusNotFound, errors.New("no waiting operation with this id"))
}
