package controller

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/spec"
)

// The write distribution page: how much each database writes, on which
// cluster, and whether that primary has room. PostgreSQL has one writer per
// cluster, so giving a database its own write server means giving it another
// cluster. This only reads metrics; it changes nothing.

// writeRanges are the ranges the page offers, with the step of their averages.
var writeRanges = map[string]struct {
	long time.Duration
	step time.Duration
}{
	"1h":  {time.Hour, 10 * time.Minute},
	"24h": {24 * time.Hour, 10 * time.Minute},
	"7d":  {7 * 24 * time.Hour, 30 * time.Minute},
	"30d": {30 * 24 * time.Hour, 2 * time.Hour},
}

// A primary is busy from here on, on average over the range.
const (
	busyDisk = 0.7
	busyCPU  = 0.8
)

// DatabaseWrites is the write load of one database.
type DatabaseWrites struct {
	Name      string  `json:"name"`
	SizeBytes float64 `json:"size_bytes"`
	WAL       float64 `json:"wal_bytes_per_second"`      // average of the range
	WALPeak   float64 `json:"wal_peak_bytes_per_second"` // busiest step
	Rows      float64 `json:"rows_per_second"`           // inserted, updated and deleted
	Share     float64 `json:"share"`                     // of the cluster's WAL, 0 to 1
}

// ClusterWrites is one write server and what its databases write.
type ClusterWrites struct {
	Name     string `json:"name"`
	PGMajor  int    `json:"pg_major"`
	Primary  string `json:"primary,omitempty"`
	Standby  bool   `json:"standby,omitempty"` // a DR standby site: read-only
	Measured bool   `json:"measured"`          // WAL per database is known
	// WAL is everything the primary wrote; Other is the part without a
	// database: vacuum, checkpoints and forgotten statements.
	WAL       float64          `json:"wal_bytes_per_second"`
	Other     float64          `json:"other_wal_bytes_per_second"`
	Disk      *float64         `json:"disk_busy,omitempty"` // busiest disk of the primary, 0 to 1
	CPU       *float64         `json:"cpu_busy,omitempty"`
	Busy      bool             `json:"busy"`
	Databases []DatabaseWrites `json:"databases"`
	Error     string           `json:"error,omitempty"`
}

// WriteAdvice is one line of the page's conclusion.
type WriteAdvice struct {
	Level    string `json:"level"` // ok | consider | unknown
	Cluster  string `json:"cluster"`
	Database string `json:"database,omitempty"`
	Target   string `json:"target,omitempty"` // an existing cluster with room
	Text     string `json:"text"`
}

func (s *Server) clusterWrites(ctx context.Context, c *spec.Cluster, rng string) ClusterWrites {
	out := ClusterWrites{Name: c.Name, PGMajor: c.PGMajor, Standby: c.IsStandbyCluster(), Databases: []DatabaseWrites{}}
	r := writeRanges[rng]
	step := fmt.Sprintf("%ds", int(r.step.Seconds()))
	over := func(fn, q string) string {
		return fmt.Sprintf("%s_over_time((%s)[%s:%s])", fn, q, rng, step)
	}
	get := func(q, by string) map[string]float64 {
		m, err := s.instant(ctx, c.Name, q, by)
		if err != nil && out.Error == "" {
			out.Error = err.Error()
		}
		return m
	}
	one := func(q string) *float64 {
		if v, ok := get(q, "")[""]; ok {
			return &v
		}
		return nil
	}
	for n := range get(`pgforge_pg_in_recovery == 0`, "node") {
		if out.Primary == "" || n < out.Primary {
			out.Primary = n
		}
	}
	if out.Error != "" {
		return out // monitoring does not answer
	}
	sizes := get(`max by (datname) (pg_database_size_bytes{datname!~"template.*"})`, "datname")
	wal := `sum by (datname) (rate(pgforge_pg_database_wal_bytes_total[` + step + `]))`
	avg, peak := get(over("avg", wal), "datname"), get(over("max", wal), "datname")
	rows := get(over("avg", `sum by (datname) (rate(pg_stat_database_tup_inserted[`+step+`]) + rate(pg_stat_database_tup_updated[`+step+`]) + rate(pg_stat_database_tup_deleted[`+step+`]))`), "datname")
	if v := one(over("avg", `max(rate(pgforge_pg_wal_position_bytes[`+step+`]))`)); v != nil {
		out.WAL = *v
	}
	if out.Primary != "" {
		// The series of the node exporter carry the server's name too.
		node := fmt.Sprintf("node=%q", out.Primary)
		out.Disk = one(over("avg", `max(rate(node_disk_io_time_seconds_total{`+node+`,device!~"loop.*|sr.*|zram.*"}[`+step+`]))`))
		out.CPU = one(over("avg", `1 - avg(rate(node_cpu_seconds_total{`+node+`,mode="idle"}[`+step+`]))`))
	}
	out.Busy = out.Disk != nil && *out.Disk >= busyDisk || out.CPU != nil && *out.CPU >= busyCPU
	out.Measured = len(avg) > 0
	named := 0.0
	for _, v := range avg {
		named += v
	}
	total := max(out.WAL, named)
	out.Other = total - named
	for db, size := range sizes {
		d := DatabaseWrites{Name: db, SizeBytes: size, WAL: avg[db], WALPeak: peak[db], Rows: rows[db]}
		if total > 0 {
			d.Share = d.WAL / total
		}
		out.Databases = append(out.Databases, d)
	}
	sort.Slice(out.Databases, func(i, j int) bool {
		a, b := out.Databases[i], out.Databases[j]
		if a.WAL != b.WAL {
			return a.WAL > b.WAL
		}
		return a.Name < b.Name
	})
	return out
}

// writeAdvice concludes from the load. One write server is enough for almost
// everyone, so it speaks up only for a primary that is really busy.
func writeAdvice(cl []ClusterWrites) []WriteAdvice {
	out := []WriteAdvice{}
	for _, c := range cl {
		if c.Standby {
			continue
		}
		a := WriteAdvice{Cluster: c.Name}
		load := []string{}
		if c.Disk != nil {
			load = append(load, fmt.Sprintf("its disk is busy %.0f%% of the time", *c.Disk*100))
		}
		if c.CPU != nil {
			load = append(load, fmt.Sprintf("its CPU is %.0f%% busy", *c.CPU*100))
		}
		why := strings.Join(load, " and ")
		users := 0
		for _, d := range c.Databases {
			if d.Name != "postgres" {
				users++
			}
		}
		switch {
		case c.Error != "" || c.Primary == "" || len(load) == 0:
			a.Level, a.Text = "unknown", "There is no measurement of the primary, so nothing can be said about its load."
		case !c.Busy:
			a.Level, a.Text = "ok", "One write server is enough: "+why+"."
		case !c.Measured || users == 0:
			a.Level, a.Text = "unknown", "The primary is busy: "+why+". The writes per database are not measured yet, so it is not known which database causes it."
		default:
			top := c.Databases[0]
			switch {
			case users == 1:
				a.Level, a.Text = "consider", "The primary is busy: "+why+". It has one database, so another write server does not help; look at its slowest queries or use faster hardware."
			case top.Name == "postgres" || top.Share < 0.4:
				a.Level, a.Text = "consider", "The primary is busy: "+why+", but no single database writes most of it. Moving one database would help little; look at faster hardware first."
			default:
				a.Level, a.Database, a.Target = "consider", top.Name, roomiest(cl, c)
				to := "a new cluster of its own"
				if a.Target != "" {
					to = "cluster " + a.Target + ", which has room"
				}
				a.Text = fmt.Sprintf("The primary is busy: %s. Database %s writes %.0f%% of its WAL; it could move to %s. The move needs %.0f GB of free disk there.", why, top.Name, top.Share*100, to, max(1, top.SizeBytes/(1<<30)))
			}
		}
		out = append(out, a)
	}
	return out
}

// roomiest is the least loaded other cluster that can take a database of c.
func roomiest(cl []ClusterWrites, c ClusterWrites) string {
	best, load := "", 0.5 // more than half busy is no room
	for _, o := range cl {
		if o.Name == c.Name || o.Standby || o.Busy || o.Error != "" || o.PGMajor < c.PGMajor || o.Disk == nil || o.CPU == nil {
			continue
		}
		if v := max(*o.Disk, *o.CPU); v < load {
			best, load = o.Name, v
		}
	}
	return best
}

// getWriteLoad answers GET /api/v1/write-load.
func (s *Server) getWriteLoad(w http.ResponseWriter, r *http.Request) {
	rng := r.URL.Query().Get("range")
	if rng == "" {
		rng = "24h"
	}
	if _, ok := writeRanges[rng]; !ok {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("range must be 1h, 24h, 7d or 30d, got %q", rng))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	rows, err := s.visibleClusters(r)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := make([]ClusterWrites, len(rows))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 4)
	for i, row := range rows {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			fail := func(err error) {
				out[i] = ClusterWrites{Name: row.Name, Databases: []DatabaseWrites{}, Error: err.Error()}
			}
			full, err := s.Store.GetCluster(ctx, row.Name)
			if err != nil {
				fail(err)
				return
			}
			c, _, err := parseSpec(strings.NewReader(full.Spec))
			if err != nil {
				fail(err)
				return
			}
			out[i] = s.clusterWrites(ctx, c, rng)
		})
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	writeJSON(w, http.StatusOK, map[string]any{"range": rng, "clusters": out, "advice": writeAdvice(out)})
}
