package pgmigrate

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"
)

// Materialized views are filled for the first time after the first copy, when
// nobody waits for them. During the switch only those that are quick are
// refreshed; a slow one keeps its rows from then until after the switch. On
// the source it was never newer than its last refresh either.

// refreshBudget is what the views may add to the switch.
const refreshBudget = 10 * time.Second

type matview struct {
	Name   string `json:"name"`
	Filled bool   `json:"filled"`
}

// matviews lists the materialized views in the order they were created.
func (e *Engine) matviews(ctx context.Context) ([]matview, error) {
	var l []matview
	err := e.Dst.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', pg_catalog.format('%I.%I', n.nspname, c.relname), 'filled', c.relispopulated) ORDER BY c.oid), '[]')
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'm' AND `+notUser+`;`, &l)
	return l, err
}

// firstRefresh fills the views and measures each one. One that fails is
// tried again at the switch, which reports it.
func (e *Engine) firstRefresh(ctx context.Context) error {
	l, err := e.matviews(ctx)
	if err != nil {
		return err
	}
	if e.run.Refresh == nil {
		e.run.Refresh = map[string]float64{}
	}
	for {
		var left []matview
		for _, v := range l {
			if v.Filled {
				continue
			}
			if err := e.hold.wait(ctx); err != nil {
				return err
			}
			start := time.Now()
			if _, err := e.Dst.Query(ctx, "REFRESH MATERIALIZED VIEW "+v.Name+";"); err != nil {
				if ctx.Err() != nil || unreachable(err) {
					return err
				}
				left = append(left, v)
				continue
			}
			e.run.Refresh[v.Name] = time.Since(start).Seconds()
		}
		// A view can need another one that comes later.
		if len(left) == 0 || len(left) == len(l) {
			return nil
		}
		l = left
	}
}

// splitViews decides which views fit into the switch, the quick ones first.
func splitViews(l []matview, seconds map[string]float64) (now, later []matview) {
	order := slices.Clone(l)
	slices.SortStableFunc(order, func(a, b matview) int { return cmp.Compare(seconds[a.Name], seconds[b.Name]) })
	fits, sum := map[string]bool{}, 0.0
	for _, v := range order {
		if s, known := seconds[v.Name]; v.Filled && known {
			if sum += s; sum > refreshBudget.Seconds() {
				continue
			}
		} else if v.Filled {
			continue
		}
		fits[v.Name] = true
	}
	for _, v := range l {
		if fits[v.Name] {
			now = append(now, v)
		} else {
			later = append(later, v)
		}
	}
	return now, later
}

// refreshSeconds is what the views will add to the switch.
func (e *Engine) refreshSeconds() float64 {
	var l []matview
	for n := range e.run.Refresh {
		l = append(l, matview{n, true})
	}
	now, _ := splitViews(l, e.run.Refresh)
	sum := 0.0
	for _, v := range now {
		sum += e.run.Refresh[v.Name]
	}
	return sum
}

// quickRefresh is the views' part of the switch.
func (e *Engine) quickRefresh(ctx context.Context) error {
	l, err := e.matviews(ctx)
	if err != nil {
		return err
	}
	now, _ := splitViews(l, e.run.Refresh)
	done := map[string]bool{}
	end := time.Now().Add(refreshBudget)
	for _, v := range now {
		left := time.Until(end)
		if left < time.Millisecond {
			break
		}
		if _, err := e.Dst.Query(ctx, fmt.Sprintf("SET statement_timeout = %d;\nREFRESH MATERIALIZED VIEW %s;", left.Milliseconds(), v.Name)); err == nil {
			done[v.Name] = true
		} else if ctx.Err() != nil || unreachable(err) {
			return err
		}
	}
	e.run.Later = nil
	for _, v := range l {
		if !done[v.Name] {
			e.run.Later = append(e.run.Later, v.Name)
		}
	}
	return nil
}
