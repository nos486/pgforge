package ctlbackup

import (
	"testing"
	"time"
)

func TestMissedSchedule(t *testing.T) {
	day := func(h, m int) time.Time { return time.Date(2026, 12, 23, h, m, 0, 0, time.UTC) }
	for _, x := range []struct {
		archive, now time.Time
		want         bool
	}{
		{day(1, 0), day(2, 36), true},   // down or paused at 02:30
		{day(2, 30), day(2, 36), false}, // the nightly one ran
		{day(1, 0), day(2, 20), false},
		{day(11, 0).AddDate(0, 0, -1), day(2, 20), false},
		{day(11, 0).AddDate(0, 0, -1), day(9, 0), true},
	} {
		s := &Scheduler{At: "02:30", Location: time.UTC, Now: func() time.Time { return x.now }}
		if got := s.missed(x.archive); got != x.want {
			t.Errorf("archive %s, now %s: %v", x.archive, x.now, got)
		}
	}
}
