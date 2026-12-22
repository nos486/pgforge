package controller

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// How much disk the backups need. Measured values come from the backups that
// exist; for the rest these are guesses for a busy database, and the answer
// says which is which.
const (
	guessFull = 0.5  // a compressed full backup, of the data size
	guessDiff = 0.05 // a compressed differential backup
	guessIncr = 0.01 // a compressed incremental backup
	guessWAL  = 0.02 // compressed WAL of one day
	// measuredMin is the data size below which measured shares say nothing
	// about a real load.
	measuredMin = 10 << 30
	// spaceSpare keeps the disk under the first alert (RepoDiskUsage, 75%).
	spaceSpare = 0.25
)

// SpacePart is one reason for disk space.
type SpacePart struct {
	What     string `json:"what"`
	Bytes    int64  `json:"bytes"`
	Measured bool   `json:"measured"` // from the backups of this cluster, not a guess
	How      string `json:"how"`
}

// BackupSpace is the answer of GET .../backups/space.
type BackupSpace struct {
	Server    string      `json:"server"`
	DataBytes int64       `json:"data_bytes"`
	Parts     []SpacePart `json:"parts"`
	// NeedBytes is the disk size to have: the parts and the spare room.
	NeedBytes int64 `json:"need_bytes"`
	// DiskBytes and AvailBytes are the disk the repository is on now.
	DiskBytes  int64 `json:"disk_bytes,omitempty"`
	AvailBytes int64 `json:"avail_bytes,omitempty"`
}

// repoUse is what the existing backups of repo1 say; 0 is unknown.
type repoUse struct {
	data             int64   // newest full backup, restored
	full, diff, incr float64 // stored size as a share of the data
	walPerDay        int64
}

func readRepoUse(raw json.RawMessage, archive *agent.ArchiveGap) (u repoUse, err error) {
	var info []struct {
		Backup []struct {
			Type     string `json:"type"`
			Database struct {
				Repo int `json:"repo-key"`
			} `json:"database"`
			Info struct {
				Size       int64 `json:"size"`
				Repository struct {
					Delta int64 `json:"delta"`
				} `json:"repository"`
			} `json:"info"`
		} `json:"backup"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		return u, fmt.Errorf("pgbackrest info: %w", err)
	}
	sum, n := map[string]float64{}, map[string]float64{}
	for _, st := range info {
		for _, b := range st.Backup {
			if b.Database.Repo > 1 || b.Info.Size == 0 {
				continue
			}
			if b.Type == agent.KindFull {
				u.data = b.Info.Size // pgbackrest lists the oldest first
			}
			if b.Info.Size >= measuredMin {
				sum[b.Type] += float64(b.Info.Repository.Delta) / float64(b.Info.Size)
				n[b.Type]++
			}
		}
	}
	share := func(k string) float64 {
		if n[k] == 0 {
			return 0
		}
		return sum[k] / n[k]
	}
	u.full, u.diff, u.incr = share(agent.KindFull), share(agent.KindDiff), share(agent.KindIncr)
	if archive != nil && u.data >= measuredMin {
		u.walPerDay = archive.BytesPerDay
	}
	return u, nil
}

// perWeek counts how often a schedule runs in a week.
func perWeek(expr string) float64 {
	if expr == "" || expr == "off" {
		return 0
	}
	s, err := cron.Parse(expr)
	if err != nil {
		return 0
	}
	const weeks = 4 // monthly schedules
	t := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := t.AddDate(0, 0, 7*weeks)
	n := 0
	for t = s.Next(t); !t.IsZero() && t.Before(end); t = s.Next(t) {
		n++
	}
	return float64(n) / weeks
}

// estimateSpace adds up what repo1 holds at its fullest moment: while a new
// full backup is written and the oldest one is not removed yet.
func estimateSpace(b spec.Backup, data int64, u repoUse) *BackupSpace {
	out := &BackupSpace{DataBytes: data}
	if data <= 0 {
		return out
	}
	d := float64(data)
	add := func(what string, bytes float64, measured bool, how string, a ...any) {
		if bytes > 0 {
			out.Parts = append(out.Parts, SpacePart{what, int64(math.Round(bytes)), measured, fmt.Sprintf(how, a...)})
		}
	}
	or := func(measured, guess float64) (float64, bool) {
		if measured > 0 {
			return measured, true
		}
		return guess, false
	}
	fulls := float64(b.RetentionFull + 1)
	days := 7.0 // between two full backups
	if w := perWeek(b.FullSchedule); w > 0 {
		days = 7 / w
	}
	share, ok := or(u.full, guessFull)
	add("Full backups", fulls*share*d, ok, "%d kept and one being written, each %.0f%% of the data", b.RetentionFull, share*100)

	keptDays := fulls * days
	if w := perWeek(b.DiffSchedule); w > 0 {
		n := math.Min(float64(b.RetentionDiff+1), w/7*keptDays)
		share, ok = or(u.diff, guessDiff)
		add("Differential backups", n*share*d, ok, "%.0f, each %.1f%% of the data", n, share*100)
		keptDays = math.Min(keptDays, n/(w/7))
	}
	if w := perWeek(b.IncrSchedule); w > 0 {
		n := w / 7 * keptDays
		share, ok = or(u.incr, guessIncr)
		add("Incremental backups", n*share*d, ok, "%.0f, each %.1f%% of the data", n, share*100)
	}
	wal, ok := or(float64(u.walPerDay), guessWAL*d)
	if ok && u.data > 0 {
		wal *= d / float64(u.data) // planning for another size
	}
	add("Change log (WAL)", wal*fulls*days, ok, "%.0f days, since the oldest full backup", fulls*days)
	if b.RestoreTestSchedule != "off" {
		if need := agent.RestoreTestRoom(b.RestoreTestMode, data); need > 0 {
			how := "one full copy of the data, while the test runs"
			if need < data {
				how = "a sample, while the test runs"
			}
			add("Restore test", float64(need), true, "%s", how)
		}
	}
	var sum int64
	for _, p := range out.Parts {
		sum += p.Bytes
	}
	out.NeedBytes = int64(float64(sum) / (1 - spaceSpare))
	return out
}

func (s *Server) backupSpace(w http.ResponseWriter, r *http.Request) {
	var data int64
	if q := r.URL.Query().Get("data"); q != "" {
		n, err := tune.ParseBytes(q, 1)
		if err != nil || n <= 0 || n > 1<<50 {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("data must be a size like 500GB or 4TB, not %q", q))
			return
		}
		data = n
	}
	c, repo, node, _, err := s.backupNode(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	// Without the server the estimate still holds; it only measures nothing.
	var use repoUse
	st, stErr := node.BackupStatus(r.Context())
	if stErr != nil {
		st = &agent.BackupState{}
	}
	if raw, err := node.BackupInfo(r.Context()); err == nil {
		use, _ = readRepoUse(raw, st.Archive["1"])
	}
	if data == 0 {
		data = use.data
	}
	out := estimateSpace(c.Backup, data, use)
	out.Server = repo.Name
	if st.Disk != nil {
		out.DiskBytes, out.AvailBytes = int64(st.Disk.SizeBytes), int64(st.Disk.AvailBytes)
	}
	writeJSON(w, http.StatusOK, out)
}
