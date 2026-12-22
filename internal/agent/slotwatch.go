package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SlotWatch follows, on the primary, how far each replica really is and
// whether the WAL it needs next is still in pg_wal. pg_replication_slots
// alone cannot tell: when a slot passes max_slot_wal_keep_size, Patroni
// drops it and creates a new one at the current position, which looks
// healthy although the replica needs older WAL. The watch remembers the
// position each replica last confirmed while it was streaming.
type SlotWatch struct {
	X    Executor
	Root string
	Log  *slog.Logger

	mu     sync.Mutex
	st     slotWatchState
	loaded bool
}

const slotWatchPath = "/app/pgforge-agent/data/slotwatch-state.json"

type slotMark struct {
	LSN  int64     `json:"lsn"`
	Seen time.Time `json:"seen"` // last time it was streaming
}

type walSample struct {
	At  time.Time `json:"at"`
	LSN int64     `json:"lsn"`
}

type slotWatchState struct {
	Marks   map[string]slotMark `json:"marks"`
	Samples []walSample         `json:"samples"` // one per walSampleEvery, last 24 hours
	Report  ReplicaWALReport    `json:"report"`
}

const walSampleEvery = 5 * time.Minute

// ReplicaWAL is one replica (physical slot) as the primary sees it.
type ReplicaWAL struct {
	Slot      string     `json:"slot"`
	Streaming bool       `json:"streaming"`
	LastSeen  *time.Time `json:"last_seen,omitempty"`
	// BehindBytes is the WAL written since the position it last confirmed.
	BehindBytes int64 `json:"behind_bytes"`
	// Streamable is false once the primary has removed WAL the replica needs:
	// only a WAL archive, or a rebuild, can bring it back.
	Streamable bool `json:"streamable"`
	// BytesLeft and SecondsLeft count down to max_slot_wal_keep_size, at the
	// WAL rate of the last hour. Nil without a limit or a known rate.
	BytesLeft   *int64 `json:"bytes_left,omitempty"`
	SecondsLeft *int64 `json:"seconds_left,omitempty"`
}

// ReplicaWALReport is the last check on the primary.
type ReplicaWALReport struct {
	CheckedAt time.Time `json:"checked_at"`
	Primary   bool      `json:"primary"`
	Limit     int64     `json:"limit"` // max_slot_wal_keep_size, -1 unlimited
	// RateBytes is the WAL written per second over the last hour, PeakRate
	// the busiest hour of the last 24. 0 until enough was measured.
	RateBytes float64      `json:"rate_bytes_per_second"`
	PeakRate  float64      `json:"peak_rate_bytes_per_second"`
	Replicas  []ReplicaWAL `json:"replicas"`
}

const slotWatchSQL = `SELECT json_build_object(
  'in_recovery', pg_is_in_recovery(),
  'lsn', CASE WHEN pg_is_in_recovery() THEN 0 ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint END,
  'oldest', (SELECT min(substr(name, 9)) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'),
  'segment', pg_size_bytes(current_setting('wal_segment_size')),
  'limit', pg_size_bytes(current_setting('max_slot_wal_keep_size')),
  'slots', coalesce((SELECT json_agg(json_build_object('name', s.slot_name,
      'restart', pg_wal_lsn_diff(s.restart_lsn, '0/0')::bigint,
      'flushed', pg_wal_lsn_diff(r.flush_lsn, '0/0')::bigint) ORDER BY s.slot_name)
    FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON r.pid = s.active_pid
    WHERE s.slot_type = 'physical' AND NOT s.temporary), '[]'))`

type slotWatchRow struct {
	InRecovery bool   `json:"in_recovery"`
	LSN        int64  `json:"lsn"`
	Oldest     string `json:"oldest"`
	Segment    int64  `json:"segment"`
	Limit      int64  `json:"limit"`
	Slots      []struct {
		Name    string `json:"name"`
		Restart *int64 `json:"restart"`
		Flushed *int64 `json:"flushed"`
	} `json:"slots"`
}

// segmentStart is the first byte position of a WAL segment, given its file
// name without the timeline.
func segmentStart(name string, segment int64) (int64, bool) {
	if len(name) != 16 || segment <= 0 {
		return 0, false
	}
	hi, err1 := strconv.ParseInt(name[:8], 16, 64)
	lo, err2 := strconv.ParseInt(name[8:], 16, 64)
	return hi<<32 + lo*segment, err1 == nil && err2 == nil
}

// walRates returns the WAL rate over the last hour and the busiest hour.
func walRates(samples []walSample, now walSample) (last, peak float64) {
	all := append(append([]walSample{}, samples...), now)
	rate := func(a, b walSample) float64 {
		if d := b.At.Sub(a.At).Seconds(); d >= 60 {
			return float64(b.LSN-a.LSN) / d
		}
		return 0
	}
	from := 0
	for i := range all {
		for all[i].At.Sub(all[from].At) > time.Hour {
			from++
		}
		last = rate(all[from], all[i])
		peak = max(peak, last)
	}
	return last, peak
}

func (r *slotWatchRow) evaluate(st *slotWatchState, now time.Time) {
	if st.Marks == nil {
		st.Marks = map[string]slotMark{}
	}
	rep := ReplicaWALReport{CheckedAt: now.UTC(), Primary: !r.InRecovery, Limit: r.Limit, Replicas: []ReplicaWAL{}}
	defer func() { st.Report = rep }()
	if r.InRecovery {
		// Positions belong to the primary's agent; after a failover the new
		// primary starts from its slots, which Patroni advanced for it.
		st.Marks, st.Samples = map[string]slotMark{}, nil
		return
	}
	if n := len(st.Samples); n > 0 && st.Samples[n-1].LSN > r.LSN {
		st.Marks, st.Samples = map[string]slotMark{}, nil // restored to an earlier point
	}
	cur := walSample{At: now.UTC(), LSN: r.LSN}
	for len(st.Samples) > 0 && now.Sub(st.Samples[0].At) > 24*time.Hour {
		st.Samples = st.Samples[1:]
	}
	rep.RateBytes, rep.PeakRate = walRates(st.Samples, cur)
	if n := len(st.Samples); n == 0 || now.Sub(st.Samples[n-1].At) >= walSampleEvery {
		st.Samples = append(st.Samples, cur)
	}
	oldest, known := segmentStart(r.Oldest, r.Segment)
	seen := map[string]bool{}
	for _, s := range r.Slots {
		seen[s.Name] = true
		m, ok := st.Marks[s.Name]
		streaming := s.Flushed != nil
		switch {
		case streaming:
			m = slotMark{LSN: *s.Flushed, Seen: now.UTC()}
		case !ok && s.Restart != nil:
			m = slotMark{LSN: *s.Restart}
		case !ok:
			continue
		}
		st.Marks[s.Name] = m
		x := ReplicaWAL{Slot: s.Name, Streaming: streaming, BehindBytes: max(0, r.LSN-m.LSN)}
		if !m.Seen.IsZero() {
			t := m.Seen
			x.LastSeen = &t
		}
		x.Streamable = streaming || !known || m.LSN >= oldest
		if r.Limit >= 0 && x.Streamable {
			left := max(0, r.Limit-x.BehindBytes)
			x.BytesLeft = &left
			if rep.RateBytes >= 1 {
				secs := int64(float64(left) / rep.RateBytes)
				x.SecondsLeft = &secs
			}
		}
		rep.Replicas = append(rep.Replicas, x)
	}
	for n := range st.Marks {
		if !seen[n] {
			// Patroni recreates a lost slot on its next loop; forget the
			// replica only when it stays away.
			if now.Sub(st.Marks[n].Seen) > 24*time.Hour {
				delete(st.Marks, n)
			}
		}
	}
}

func (w *SlotWatch) load() {
	if w.loaded {
		return
	}
	w.loaded = true
	if raw, err := os.ReadFile(filepath.Join(w.Root, slotWatchPath)); err == nil {
		_ = json.Unmarshal(raw, &w.st)
	}
}

// Check reads the slots and updates the marks. Servers without PostgreSQL
// are skipped.
func (w *SlotWatch) Check(ctx context.Context, now time.Time) error {
	if _, err := os.Stat(filepath.Join(w.Root, "app/postgres")); err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out, err := (&Ops{X: w.X}).psql(ctx, "postgres", slotWatchSQL)
	if err != nil {
		return err
	}
	var row slotWatchRow
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &row); err != nil {
		return fmt.Errorf("unexpected psql output: %w", err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.load()
	was := map[string]bool{}
	for _, r := range w.st.Report.Replicas {
		was[r.Slot] = r.Streamable
	}
	row.evaluate(&w.st, now)
	for _, r := range w.st.Report.Replicas {
		if was[r.Slot] && !r.Streamable && w.Log != nil {
			w.Log.Warn("a replica needs WAL that is no longer in pg_wal", "slot", r.Slot, "behind", gib(r.BehindBytes))
		}
	}
	raw, _ := json.Marshal(w.st)
	p := filepath.Join(w.Root, slotWatchPath)
	_ = os.MkdirAll(filepath.Dir(p), 0o750)
	if os.WriteFile(p+".tmp", raw, 0o640) == nil {
		_ = os.Rename(p+".tmp", p)
	}
	return nil
}

// Report returns the last check, nil when there is none.
func (w *SlotWatch) Report() *ReplicaWALReport {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.load()
	if w.st.Report.CheckedAt.IsZero() {
		return nil
	}
	r := w.st.Report
	r.Replicas = append([]ReplicaWAL{}, r.Replicas...)
	return &r
}

// Loop checks every interval until ctx ends.
func (w *SlotWatch) Loop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := w.Check(ctx, time.Now()); err != nil && w.Log != nil {
			w.Log.Debug("slot watch", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// WriteMetrics writes the replica gauges of the primary. A report older
// than five minutes (PostgreSQL does not answer) is left out.
func (w *SlotWatch) WriteMetrics(out io.Writer, now time.Time) {
	r := w.Report()
	if r == nil || !r.Primary || now.Sub(r.CheckedAt) > 5*time.Minute {
		return
	}
	sort.Slice(r.Replicas, func(i, j int) bool { return r.Replicas[i].Slot < r.Replicas[j].Slot })
	fmt.Fprintf(out, "# HELP pgforge_wal_rate_bytes_per_second WAL written per second over the last hour.\n# TYPE pgforge_wal_rate_bytes_per_second gauge\npgforge_wal_rate_bytes_per_second %g\n", r.RateBytes)
	fmt.Fprint(out, "# HELP pgforge_replica_streamable 0 when the primary has removed WAL the replica still needs.\n# TYPE pgforge_replica_streamable gauge\n")
	for _, x := range r.Replicas {
		v := 0
		if x.Streamable {
			v = 1
		}
		fmt.Fprintf(out, "pgforge_replica_streamable{slot=%q} %d\n", x.Slot, v)
	}
	fmt.Fprint(out, "# HELP pgforge_replica_behind_bytes WAL written since the position the replica last confirmed.\n# TYPE pgforge_replica_behind_bytes gauge\n")
	for _, x := range r.Replicas {
		fmt.Fprintf(out, "pgforge_replica_behind_bytes{slot=%q} %d\n", x.Slot, x.BehindBytes)
	}
	fmt.Fprint(out, "# HELP pgforge_replica_wal_left_bytes WAL that can still be written before the replica passes max_slot_wal_keep_size.\n# TYPE pgforge_replica_wal_left_bytes gauge\n")
	for _, x := range r.Replicas {
		if x.BytesLeft != nil {
			fmt.Fprintf(out, "pgforge_replica_wal_left_bytes{slot=%q} %d\n", x.Slot, *x.BytesLeft)
		}
	}
	fmt.Fprint(out, "# HELP pgforge_replica_wal_left_seconds Time until then for a replica that is not streaming, at the WAL rate of the last hour.\n# TYPE pgforge_replica_wal_left_seconds gauge\n")
	for _, x := range r.Replicas {
		if x.SecondsLeft != nil && !x.Streaming {
			fmt.Fprintf(out, "pgforge_replica_wal_left_seconds{slot=%q} %d\n", x.Slot, *x.SecondsLeft)
		}
	}
}
