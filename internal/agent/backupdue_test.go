package agent

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestMissedBackupIsMadeUp(t *testing.T) {
	x := &fakeExec{}
	b := newBackup(t, x) // full on Sunday 01:00, diff on the other days, Tehran
	tehran, _ := time.LoadLocation("Asia/Tehran")
	day := func(d, h, m int) time.Time { return time.Date(2026, 12, d, h, m, 0, 0, tehran) }
	kinds := func() string {
		waitIdle(t, b)
		var out []string
		x.mu.Lock()
		for _, c := range x.calls {
			if _, k, ok := strings.Cut(c.cmd, "--type="); ok {
				out = append(out, strings.TrimSuffix(k, " backup"))
			}
		}
		x.calls = nil
		x.mu.Unlock()
		return strings.Join(out, " ")
	}
	run := func(at time.Time, kind string, ok bool) {
		fin := at.Add(time.Hour)
		b.mu.Lock()
		b.loadState()
		b.state.Last[kind] = &BackupRun{Kind: kind, Started: at.UTC(), Finished: &fin, OK: ok}
		b.countResult(1, kind, ok)
		b.mu.Unlock()
	}

	// No backup yet, and a schedule that is new: nothing is owed.
	b.Tick(day(13, 12, 0))
	run(day(8, 0, 0), KindFull, true)
	b.Tick(day(13, 12, 1))
	if got := kinds(); got != "" {
		t.Fatal(got)
	}
	// The agent was down on Monday: the diff runs later.
	run(day(14, 0, 30), KindFull, true)
	b.Tick(day(14, 1, 1)) // the minute after belongs to the schedule
	if got := kinds(); got != "" {
		t.Fatal(got)
	}
	b.Tick(day(14, 3, 0))
	if got := kinds(); got != "diff" {
		t.Fatal(got)
	}
	// The Sunday full fails. It is tried again after 10 and 30 minutes, and goes before
	// the diff of the next day.
	run(day(19, 1, 0), KindDiff, true)
	run(day(20, 1, 0), KindFull, false) // ends at 2:00
	b.Tick(day(20, 2, 9))
	if got := kinds(); got != "" {
		t.Fatal(got)
	}
	x.mu.Lock()
	x.fail = map[string]error{"docker exec pgbackrest pgbackrest --stanza=pgf-main --type=full": errors.New("link cut")}
	x.mu.Unlock()
	b.Tick(day(20, 2, 11))
	if got := kinds(); got != "full" {
		t.Fatal(got)
	}
	run(day(20, 2, 11), KindFull, false) // the real clock is not the test's
	b.Tick(day(21, 1, 0))
	if got := kinds(); got != "full" {
		t.Fatalf("the diff went first: %s", got)
	}
	// It ran on while the agent restarted: the repository has it.
	x.mu.Lock()
	x.fail = nil
	x.out = map[string]string{"docker exec pgbackrest pgbackrest --stanza=pgf-main --output=json info": strings.NewReplacer("START", itoa(day(27, 1, 0).Unix()), "STOP", itoa(day(27, 9, 0).Unix())).Replace(
		`[{"name":"pgf-main","backup":[{"label":"20261227-010000F","type":"full","timestamp":{"start":START,"stop":STOP}}]}]`)}
	x.mu.Unlock()
	run(day(21, 1, 0), KindFull, true)
	run(day(26, 1, 0), KindDiff, true)
	b.Tick(day(27, 10, 0))
	if got := kinds(); got != "" {
		t.Fatalf("a backup that is in the repository was taken again: %s", got)
	}
	if r := b.Status(day(27, 10, 0)).Last[KindFull]; !r.OK || !strings.Contains(r.Output, "20261227-010000F") {
		t.Fatalf("%+v", r)
	}
}
func itoa(n int64) string { return strconv.FormatInt(n, 10) }
