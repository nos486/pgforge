package controller

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/readiness"
)

// Production readiness of a cluster: internal/readiness holds the checks,
// readiness_collect.go gathers their evidence. The last report is kept, so
// the list of clusters shows it without reading every server again.

const (
	readinessTimeout = 45 * time.Second
	// readinessFresh is how long an opened page reuses the last report.
	readinessFresh = 5 * time.Minute
	// readinessOld is when the overview no longer shows a report. The loop
	// checks every 15 minutes, and a cluster with a long job every hour.
	readinessOld  = 3 * time.Hour
	readinessBusy = time.Hour
)

type readinessCache struct {
	mu      sync.Mutex
	m       map[string]readiness.Report
	running map[string]*readinessCall
}

// readinessCall is a check in progress; later callers wait for it.
type readinessCall struct {
	done chan struct{}
	rep  readiness.Report
	err  error
}

func (c *readinessCache) get(name string) (readiness.Report, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.m[name]
	return r, ok
}

// readinessBrief is the last result for the overview, nil when there is none
// or when it is old or was made for an older version of the cluster.
func (s *Server) readinessBrief(name string, version int) *readiness.Brief {
	r, ok := s.readiness.get(name)
	if !ok || r.Version != version || s.now().Sub(r.CheckedAt) > readinessOld {
		return nil
	}
	return &r.Brief
}

// checkReadiness runs every check on the current version and keeps the
// report. One check runs per cluster at a time.
func (s *Server) checkReadiness(ctx context.Context, name string) (readiness.Report, error) {
	c := &s.readiness
	c.mu.Lock()
	if call, ok := c.running[name]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.rep, call.err
		case <-ctx.Done():
			return readiness.Report{}, ctx.Err()
		}
	}
	if c.running == nil {
		c.running, c.m = map[string]*readinessCall{}, map[string]readiness.Report{}
	}
	call := &readinessCall{done: make(chan struct{})}
	c.running[name] = call
	c.mu.Unlock()

	// Others may wait for this result: a closed browser tab must not turn
	// half of it into "unknown".
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), readinessTimeout)
	defer cancel()
	ev, err := s.readinessEvidence(cctx, name)
	if err == nil {
		call.rep = readiness.Evaluate(ev)
	}
	call.err = err

	c.mu.Lock()
	delete(c.running, name)
	if err == nil {
		c.m[name] = call.rep
	} else {
		delete(c.m, name)
	}
	c.mu.Unlock()
	close(call.done)
	return call.rep, call.err
}

// getReadiness answers GET /api/v1/clusters/{name}/readiness. The last report
// is reused for some minutes; ?refresh=1 checks again.
func (s *Server) getReadiness(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if rep, ok := s.readiness.get(name); ok && r.URL.Query().Get("refresh") != "1" &&
		rep.Version == row.Version && s.now().Sub(rep.CheckedAt) < readinessFresh {
		writeJSON(w, http.StatusOK, rep)
		return
	}
	rep, err := s.checkReadiness(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// ReadinessLoop keeps the readiness of every cluster current until ctx ends.
// The first round waits a little, so that the drift check has run once.
func (s *Server) ReadinessLoop(ctx context.Context, first, every time.Duration) {
	if every <= 0 {
		return
	}
	t := time.NewTimer(first)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			t.Reset(every)
		}
		l, err := s.Store.ListClusters(ctx)
		if err != nil {
			s.Log.Warn("readiness check", "err", err)
			continue
		}
		for _, row := range l {
			// Servers restart on purpose during a job, but a copy of
			// terabytes takes days.
			if last, ok := s.readiness.get(row.Name); s.jobs.busy(row.Name) && ok && s.now().Sub(last.CheckedAt) < readinessBusy {
				continue
			}
			if _, err := s.checkReadiness(ctx, row.Name); err != nil {
				s.Log.Warn("readiness check", "cluster", row.Name, "err", err)
			}
		}
	}
}
