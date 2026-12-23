package controller

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/advisor"
	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

type statsNode interface {
	Stats(ctx context.Context) (*agent.PGStats, error)
}

// suggestion adds how a suggested parameter takes effect.
type suggestion struct {
	advisor.Suggestion
	Apply string `json:"apply,omitempty"` // reload | restart | new-session (from the catalog)
}

// advisorInput reads what the advisor looks at: the live RAM of every DB
// server and the primary's counters. errs names the parts it could not read.
func (s *Server) advisorInput(ctx context.Context, c *spec.Cluster) (in advisor.Input, errs []string, err error) {
	params, err := render.ClusterParameters(c)
	if err != nil {
		return in, nil, err
	}
	in = advisor.Input{Cluster: c, Params: params, RAM: map[string]int{}}
	errs = []string{}
	if s.Connect == nil {
		errs = append(errs, "agent connections are not configured")
	} else if conn, _, err := s.connect(ctx, c); err != nil {
		errs = append(errs, err.Error())
	} else {
		var mu sync.Mutex
		var wg sync.WaitGroup
		for _, sv := range c.With(spec.RoleDB) {
			n, ok := conn.Nodes[sv.Name]
			if !ok {
				continue
			}
			wg.Add(1)
			go func(name string) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				f, err := n.Facts(ctx)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					errs = append(errs, name+": "+err.Error())
					return
				}
				if f.MemTotalMB > 0 {
					in.RAM[name] = f.MemTotalMB
				}
			}(sv.Name)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			stats, late, err := s.primaryCounters(ctx, c)
			mu.Lock()
			defer mu.Unlock()
			in.Stats, in.LateJobs = stats, late
			if err != nil {
				errs = append(errs, err.Error())
			}
		}()
		wg.Wait()
	}
	return in, errs, nil
}

// primaryCounters reads the statistics of the primary and counts its overdue
// TimescaleDB jobs.
func (s *Server) primaryCounters(ctx context.Context, c *spec.Cluster) (st *agent.PGStats, late int, err error) {
	primary, node, _, err := s.primaryNode(ctx, c)
	if err != nil {
		return nil, 0, err
	}
	if tn, ok := node.(timescaleNode); ok {
		if dbs, err := tn.Timescale(ctx); err == nil {
			for _, d := range dbs {
				for _, j := range d.Jobs {
					if j.Scheduled && j.NextStart != nil && j.NextStart.Before(time.Now().Add(-5*time.Minute)) {
						late++
					}
				}
			}
		}
	}
	if sn, ok := node.(statsNode); ok {
		if st, err = sn.Stats(ctx); err != nil {
			return nil, late, fmt.Errorf("%s: %w", primary, err)
		}
	}
	return st, late, nil
}

// getSuggestions runs the advisor (plan §8b.6 auto-tune) on the live RAM of
// every DB server and the primary's counters. It changes nothing: the panel
// copies chosen suggestions into a draft change set.
func (s *Server) getSuggestions(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	in, errs, err := s.advisorInput(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	cat := s.Catalogs[c.PGMajor]
	out := []suggestion{}
	for _, sg := range advisor.Advise(in) {
		x := suggestion{Suggestion: sg}
		if cat != nil && sg.Name != "" {
			if p, ok := cat.Params[sg.Name]; ok {
				x.Apply = p.Apply
			}
		}
		out = append(out, x)
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "suggestions": out, "ram": in.RAM, "stats": in.Stats, "errors": errs})
}
