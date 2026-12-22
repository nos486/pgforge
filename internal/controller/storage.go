package controller

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/correlate"
	"github.com/nos486/pgforge/internal/spec"
)

// Storage page: when the data disk of each server fills up, from its used
// space over the last 30 days in VictoriaMetrics, and what compressing each
// hypertable would free.

type storageNode interface {
	Storage(ctx context.Context) (*agent.StorageReport, error)
}

const (
	dataPath     = "/app/postgres/data/pgdata"
	forecastDays = 30
	// forecastMin is the shortest history a trend is drawn from; before that
	// the growth of the hypertables is used.
	forecastMin  = 3 * 24 * time.Hour
	forecastStep = 6 * 3600 // seconds
)

// DiskForecast is the data disk of one server.
type DiskForecast struct {
	Node       string  `json:"node"`
	SizeBytes  uint64  `json:"size_bytes"`
	AvailBytes uint64  `json:"avail_bytes"`
	UsedRatio  float64 `json:"used_ratio"`
	// PauseAt is where the disk guard stops compression jobs.
	PauseAt float64 `json:"pause_at"`
	// Source is measured (the disk's own history), tables (growth of the
	// hypertables; no history yet) or empty (growth not known).
	Source      string  `json:"source"`
	BytesPerDay float64 `json:"bytes_per_day"`
	// WeeksMin and WeeksMax are until the disk is full, at the faster and the
	// slower of the last week's and the last month's growth. nil: not growing.
	WeeksMin *float64          `json:"weeks_min"`
	WeeksMax *float64          `json:"weeks_max"`
	History  []correlate.Point `json:"history"`
	Error    string            `json:"error,omitempty"`
}

// CompressGain is a hypertable that compression would shrink.
type CompressGain struct {
	Database      string  `json:"database"`
	Schema        string  `json:"schema"`
	Name          string  `json:"name"`
	SavedBytes    int64   `json:"saved_bytes"`
	Ratio         float64 `json:"ratio"`
	RatioMeasured bool    `json:"ratio_measured"`
	// Weeks is how much later the fullest disk fills up; nil when it does not grow.
	Weeks *float64 `json:"weeks"`
}

// slope is the Theil-Sen estimate (median of all pairwise slopes) in units
// a day: one large delete or load does not bend it as it would a fitted line.
func slope(pts []correlate.Point) float64 {
	var all []float64
	for i := range pts {
		for j := i + 1; j < len(pts); j++ {
			if dt := float64(pts[j].T-pts[i].T) / 86400; dt > 0 {
				all = append(all, (pts[j].V-pts[i].V)/dt)
			}
		}
	}
	if len(all) == 0 {
		return 0
	}
	sort.Float64s(all)
	return (all[(len(all)-1)/2] + all[len(all)/2]) / 2
}

// forecast fills the growth and the weeks left. tables is the daily growth
// of the hypertables, for a disk without enough history.
func (d *DiskForecast) forecast(tables float64) {
	var rates []float64
	if n := len(d.History); n > 1 && time.Duration(d.History[n-1].T-d.History[0].T)*time.Second >= forecastMin {
		d.Source = "measured"
		week := d.History
		for len(week) > 0 && d.History[n-1].T-week[0].T > 7*86400 {
			week = week[1:]
		}
		size := float64(d.SizeBytes)
		rates = []float64{slope(d.History) * size, slope(week) * size}
	} else if tables > 0 {
		d.Source, rates = "tables", []float64{tables}
	}
	if len(rates) == 0 {
		return
	}
	d.BytesPerDay = rates[0]
	left := func(rate float64) *float64 {
		// Below 0.01% of the disk a day is noise, not growth.
		if rate <= float64(d.SizeBytes)/1e4 {
			return nil
		}
		w := math.Round(float64(d.AvailBytes)/rate/7*10) / 10
		return &w
	}
	d.WeeksMin, d.WeeksMax = left(slices.Max(rates)), left(slices.Min(rates))
}

// netGrowth is what a hypertable adds to the disk a day under its policies:
// nothing once retention deletes as much as arrives, and the compressed size
// when a policy compresses it.
func netGrowth(h agent.StorageHypertable) float64 {
	if h.DropReached {
		return 0
	}
	if h.CompressAfter != "" {
		ratio, _ := compressRatio(h)
		return h.RawBytesPerDay / ratio
	}
	return h.RawBytesPerDay
}

func compressRatio(h agent.StorageHypertable) (float64, bool) {
	if h.BeforeBytes > 0 && h.AfterBytes > 0 {
		return float64(h.BeforeBytes) / float64(h.AfterBytes), true
	}
	return agent.AssumedRatio, false
}

// compressGains ranks the hypertables by the space compression frees.
func compressGains(hs []agent.StorageHypertable, perDay float64) []CompressGain {
	out := []CompressGain{}
	for _, h := range hs {
		ratio, measured := compressRatio(h)
		saved := h.CompressibleBytes - int64(float64(h.CompressibleBytes)/ratio)
		if saved <= 0 {
			continue
		}
		g := CompressGain{Database: h.Database, Schema: h.Schema, Name: h.Name, SavedBytes: saved, Ratio: ratio, RatioMeasured: measured}
		if perDay > 0 {
			w := math.Round(float64(saved)/perDay/7*10) / 10
			g.Weeks = &w
		}
		out = append(out, g)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].SavedBytes > out[j].SavedBytes })
	return out
}

func (s *Server) getStorage(w http.ResponseWriter, r *http.Request) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	out := map[string]any{"cluster": c.Name, "disks": []DiskForecast{}, "gains": []CompressGain{}}
	primary, node, _, err := s.primaryNode(ctx, c)
	if err != nil {
		out["error"] = err.Error()
		writeJSON(w, http.StatusOK, out)
		return
	}
	out["primary"] = primary
	n, ok := node.(storageNode)
	if !ok {
		out["error"] = fmt.Sprintf("the agent of the primary %s cannot report storage; update it", primary)
		writeJSON(w, http.StatusOK, out)
		return
	}
	var rep *agent.StorageReport
	var repErr error
	var disks []DiskForecast
	var history error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); rep, repErr = n.Storage(ctx) }()
	go func() { defer wg.Done(); disks, history = s.dataDisks(ctx, c) }()
	wg.Wait()
	if history != nil {
		out["history_error"] = history.Error()
	}
	tables := 0.0
	if repErr != nil {
		out["error"] = repErr.Error()
	} else {
		for _, h := range rep.Hypertables {
			tables += netGrowth(h)
		}
		out["report"] = rep
	}
	first := -1
	for i := range disks {
		disks[i].forecast(tables)
		if d := disks[i]; d.WeeksMin != nil && (first < 0 || *d.WeeksMin < *disks[first].WeeksMin) {
			first = i
		}
	}
	if first >= 0 {
		out["first"] = disks[first].Node
	}
	if rep != nil {
		perDay := 0.0
		if first >= 0 {
			perDay = disks[first].BytesPerDay
		}
		out["gains"] = compressGains(rep.Hypertables, perDay)
	}
	out["disks"] = disks
	writeJSON(w, http.StatusOK, out)
}

// dataDisks reads the data disk of every database server and its history.
// The error says why there is no history at all.
func (s *Server) dataDisks(ctx context.Context, c *spec.Cluster) ([]DiskForecast, error) {
	dbs := c.With(spec.RoleDB)
	out := make([]DiskForecast, len(dbs))
	conn, _, err := s.connect(ctx, c)
	if err != nil {
		return []DiskForecast{}, err
	}
	fetch, noHistory := s.metricsSource(ctx, c)
	end := s.now().Unix()
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i, sv := range dbs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d := &out[i]
			d.Node, d.History = sv.Name, []correlate.Point{}
			g, ok := conn.Nodes[sv.Name].(diskGuardNode)
			if !ok {
				d.Error = "the agent does not report its disks"
				return
			}
			st, err := g.DiskGuard(ctx)
			if err != nil {
				d.Error = err.Error()
				return
			}
			d.PauseAt = st.PauseAt
			for _, p := range st.Paths {
				if p.Path == dataPath {
					d.SizeBytes, d.AvailBytes, d.UsedRatio = p.SizeBytes, p.AvailBytes, p.UsedRatio
				}
			}
			if d.SizeBytes == 0 {
				d.Error = "no data directory yet"
				return
			}
			if fetch == nil {
				return
			}
			res, err := fetch(ctx, correlate.Request{Series: "disk_data", Cluster: c.Name, Node: sv.Name, Start: end - forecastDays*86400, End: end, Step: forecastStep})
			if err != nil {
				mu.Lock()
				noHistory = err
				mu.Unlock()
				return
			}
			d.History = res.Points
		}()
	}
	wg.Wait()
	return out, noHistory
}
