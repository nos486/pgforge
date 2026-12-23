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
	run(day(13, 23, 0), KindFull, true)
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

// TestLongBackupServesItsTimes: a full backup that runs over the next Sunday is not
// followed by a second one.
func TestLongBackupServesItsTimes(t *testing.T) {
	b := newBackup(t, &fakeExec{})
	tehran, _ := time.LoadLocation("Asia/Tehran")
	day := func(d, h int) time.Time { return time.Date(2026, 12, d, h, 0, 0, 0, tehran) }
	b.Tick(day(1, 12))
	waitIdle(t, b)
	fin := day(20, 9)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state.Last[KindFull] = &BackupRun{Kind: KindFull, Started: day(18, 2), Finished: &fin, OK: true}
	if at, due := b.missed(KindFull, 1, tehran, day(20, 10)); due {
		t.Fatalf("a second full for %s", at)
	}
	if _, due := b.missed(KindDiff, 1, tehran, day(20, 10)); due {
		t.Fatal("a diff right after the full")
	}
	if at, due := b.missed(KindFull, 1, tehran, day(27, 10)); !due || !at.Equal(day(27, 1)) {
		t.Fatalf("%s %v", at, due)
	}
}

// TestMakeUpLeavesRepo2ToTheRunningBackup: a scheduled run still copies to repo1 and goes
// on to repo2 itself.
func TestMakeUpLeavesRepo2ToTheRunningBackup(t *testing.T) {
	x := &fakeExec{}
	b := newBackupRepo2(t, x)
	tehran, _ := time.LoadLocation("Asia/Tehran")
	day := func(d, h, m int) time.Time { return time.Date(2026, 12, d, h, m, 0, 0, tehran) }
	b.Tick(day(1, 12, 0))
	waitIdle(t, b)
	old := day(13, 3, 0)
	b.mu.Lock()
	for _, m := range []map[string]*BackupRun{b.state.Last, b.state.Repo2} {
		m[KindFull] = &BackupRun{Kind: KindFull, Started: day(13, 1, 0), Finished: &old, OK: true}
	}
	b.running, b.both = KindDiff, true
	b.mu.Unlock()
	j, err := b.job()
	if err != nil {
		t.Fatal(err)
	}
	if b.makeUp(j, day(14, 1, 2)) {
		t.Fatal("repo2 was taken from the scheduled run")
	}
	b.mu.Lock()
	b.both = false // a backup on repo1 only
	b.mu.Unlock()
	if !b.makeUp(j, day(14, 1, 3)) {
		t.Fatal("repo2 is owed a backup")
	}
	b.mu.Lock()
	b.running = ""
	b.mu.Unlock()
	waitIdle(t, b)
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
