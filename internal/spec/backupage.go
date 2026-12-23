package spec

import (
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/cron"
)

// BackupAges say how old the newest success may be before somebody should
// look. They follow the schedules: a monthly full backup is not late after a
// week.
type BackupAges struct {
	Any         time.Duration // a backup of any kind
	Full        time.Duration
	RestoreTest time.Duration
}

// DefaultBackupAges come from the schedules alone; the alert rules start from
// them.
func (c *Cluster) DefaultBackupAges() BackupAges {
	b := c.Backup
	return BackupAges{
		Any:         max(26*time.Hour, longestPause(b.FullSchedule, b.DiffSchedule, b.IncrSchedule)+2*time.Hour),
		Full:        max(8*24*time.Hour, longestPause(b.FullSchedule)+24*time.Hour),
		RestoreTest: max(14*24*time.Hour, longestPause(b.RestoreTestSchedule)+7*24*time.Hour),
	}
}

// BackupAges are the limits in force: a threshold that the operator gave the
// alert also counts for the readiness page.
func (c *Cluster) BackupAges() BackupAges {
	a := c.DefaultBackupAges()
	for name, d := range map[string]*time.Duration{"BackupAnyTooOld": &a.Any, "BackupFullTooOld": &a.Full, "RestoreTestStale": &a.RestoreTest} {
		if t := c.Monitoring.Alerts[name].Threshold; t != nil && *t > 0 {
			*d = time.Duration(*t * float64(time.Second))
		}
	}
	return a
}

var pauses sync.Map // schedules -> time.Duration

// longestPause is the longest time between two runs of these schedules
// together, 0 when none of them ever runs.
func longestPause(exprs ...string) time.Duration {
	key := strings.Join(exprs, "|")
	if d, ok := pauses.Load(key); ok {
		return d.(time.Duration)
	}
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 3, 0) // longer than two months, so a monthly run is seen at its widest
	var next []time.Time
	var l []*cron.Schedule
	for _, e := range exprs {
		if e == "" || e == "off" {
			continue
		}
		s, err := cron.Parse(e)
		if err != nil {
			continue // the validation says so
		}
		if t := s.Next(start); !t.IsZero() {
			l, next = append(l, s), append(next, t)
		}
	}
	var longest time.Duration
	var last time.Time
	for len(l) > 0 {
		first := 0
		for i := range next {
			if next[i].Before(next[first]) {
				first = i
			}
		}
		t := next[first]
		if !last.IsZero() {
			longest = max(longest, t.Sub(last))
			if t.After(end) {
				break
			}
		}
		last = t
		if next[first] = l[first].Next(t); next[first].IsZero() {
			break
		}
	}
	pauses.Store(key, longest)
	return longest
}
