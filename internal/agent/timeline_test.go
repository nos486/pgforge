package agent

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// The archive after a restore that went back too far, and a failover:
//
//	timeline 1   backup A ... segment 0x20 (restore target) ... 0x40, left behind
//	timeline 2   from 0x20 by a restore, backup B, until 0x60
//	timeline 3   from 0x60 by a failover
func TestPITRTimelines(t *testing.T) {
	x := &fakeExec{out: map[string]string{}}
	p := &PITR{B: newBackup(t, x)}
	repo := fakeRepo{t, p.B.Root, x}
	at := func(min int) time.Time { return t0.Add(time.Duration(min) * time.Minute) }
	for i := uint64(3); i <= 0x40; i++ {
		repo.seg("00000001", i, at(int(i)))
	}
	repo.history("00000002", "1\t0/20001000\tat restore point \"x\"\n", at(100))
	for i := uint64(0x20); i < 0x60; i++ {
		repo.seg("00000002", i, at(100+int(i)))
	}
	repo.history("00000003", "1\t0/20001000\tat restore point \"x\"\n2\t0/60001000\tno recovery target specified\n", at(300))
	for i := uint64(0x60); i <= 0x70; i++ {
		repo.seg("00000003", i, at(300+int(i)-0x60))
	}
	var info []infoStanza
	raw, _ := json.Marshal([]map[string]any{{"name": "pgf-main", "archive": []map[string]any{{"database": map[string]int{"id": 1}, "id": "18-1"}},
		"backup": []map[string]any{
			{"label": "20261220-010000F", "type": "full", "database": map[string]int{"id": 1}, "archive": map[string]string{"start": "000000010000000000000003"},
				"lsn": map[string]string{"stop": "0/3000100"}, "timestamp": map[string]int64{"start": at(2).Unix(), "stop": at(3).Unix()}},
			{"label": "20261220-013000F", "type": "full", "database": map[string]int{"id": 1}, "archive": map[string]string{"start": "000000010000000000000030"},
				"lsn": map[string]string{"stop": "0/30000100"}, "timestamp": map[string]int64{"start": at(48).Unix(), "stop": at(49).Unix()}},
			{"label": "20261220-024000F", "type": "full", "database": map[string]int{"id": 1}, "archive": map[string]string{"start": "000000020000000000000025"},
				"lsn": map[string]string{"stop": "0/25000100"}, "timestamp": map[string]int64{"start": at(138).Unix(), "stop": at(139).Unix()}},
		}}})
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	const a, a2, b = "20261220-010000F", "20261220-013000F", "20261220-024000F"
	tm := func(min int) string { return at(min).Format(time.RFC3339) }
	for _, c := range []struct {
		name     string
		target   PITRTarget
		set      string
		timeline int
		to       string // last segment
		problem  string
	}{
		{"undo the restore", PITRTarget{Type: TargetName, Name: "pgforge_before_pitr_" + at(60).Format("20060102_150405")}, a2, 1, "0000003C", ""},
		{"known point, before the second backup", PITRTarget{Type: TargetName, Name: "x", NamedAt: tm(40)}, a, 1, "00000028", ""},
		{"unknown point: the newest", PITRTarget{Type: TargetName, Name: "x"}, b, 0, "00000070", ""},
		{"time left behind", PITRTarget{Type: TargetTime, Time: tm(50)}, a2, 1, "00000032", ""},
		{"after the end of the old timeline", PITRTarget{Type: TargetTime, Time: tm(90)}, a2, 1, "", "after the newest archived WAL"},
		{"before the failover, its last WAL is on timeline 3", PITRTarget{Type: TargetTime, Time: tm(299)}, b, 0, "00000060", ""},
		{"now", PITRTarget{Type: TargetTime, Time: tm(310)}, b, 0, "0000006A", ""},
		{"before the first backup of timeline 2", PITRTarget{Type: TargetTime, Time: tm(134)}, a, 0, "00000022", ""},
		{"latest", PITRTarget{Type: TargetLatest}, b, 0, "00000070", ""},
		{"latest of timeline 1", PITRTarget{Type: TargetLatest, Timeline: 1}, a2, 1, "00000040", ""},
		{"set of another timeline", PITRTarget{Type: TargetLatest, Set: a2}, a2, 0, "", "not on timeline 3"},
		{"no such timeline", PITRTarget{Type: TargetLatest, Timeline: 9}, "", 0, "", "not in the archive"},
		{"LSN", PITRTarget{Type: TargetLSN, LSN: "0/24000000"}, a, 0, "00000024", ""},
	} {
		moment, err := c.target.Validate()
		if err != nil {
			t.Fatal(c.name, err)
		}
		got := p.check(c.target, moment, "pgf-main", info, at(330))
		if c.problem != "" {
			if got.OK || !strings.Contains(strings.Join(got.Problems, "; "), c.problem) {
				t.Errorf("%s: %v", c.name, got.Problems)
			}
			continue
		}
		if !got.OK || got.Backup == nil || got.Backup.Label != c.set || !strings.HasSuffix(got.WAL.NeededTo, c.to) {
			t.Errorf("%s: %v %+v %+v", c.name, got.Problems, got.Backup, got.WAL)
		}
		if got.Target.Timeline != c.timeline {
			t.Errorf("%s: timeline %d", c.name, got.Target.Timeline)
		}
		args := strings.Join(got.Target.restoreArgs(got.Backup.Label), " ")
		if strings.Contains(args, "--target-timeline") != (c.timeline > 0) {
			t.Errorf("%s: %s", c.name, args)
		}
	}
	// A hole on the timeline that is used does not hide behind the other one.
	gap, ok, err := archiveGap("pgf-main", info, at(330), p.listWAL, p.history(t.Context(), 1, "pgf-main"))
	if err != nil || !ok || gap.Missing != 0 {
		t.Fatalf("%+v %v %v", gap, ok, err)
	}
	if n := len(x.lines()); n != 2 {
		t.Fatalf("each history file is read once, not %d times", n)
	}
}

func TestParseHistory(t *testing.T) {
	for _, bad := range []string{"", "1\n", "x\t0/1\ty\n", "5\t0/1\ty\n", "1\tzz\ty\n"} {
		if _, err := parseHistory(5, bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	h, err := parseHistory(3, "# comment\n1\t0/20001000\tbefore 2026-12-20 10:00:00+00\n\n2\t1/60001000\tno recovery target specified\n")
	if err != nil || h.Parent != 2 || h.SwitchLSN != "1/60001000" || h.Restore || len(h.path) != 3 || h.path[1].from != 0x20 || h.path[1].to != 0x160 {
		t.Fatalf("%+v %v", h, err)
	}
}

// A second repository that was added later has only the newest history file.
func TestTimelinesWithoutOldHistory(t *testing.T) {
	at := func(h int) time.Time { return t0.Add(time.Duration(h) * time.Hour) }
	hist := "1\t0/5000000\tno recovery target specified\n\n2\t0/7000000\tbefore 2026-12-20 03:00:00+00\n\n3\t0/9000000\tno recovery target specified\n"
	l, err := readTimelines("18-1", nil, []historyFile{{tl: "00000004", mtime: at(30)}}, func(string, string) (string, error) { return hist, nil })
	if err != nil || len(l) != 4 {
		t.Fatalf("%v %+v", err, l)
	}
	if !l[2].Restore || l[1].Restore || l[2].Parent != 2 || !l[3].Current || l[2].Started != nil {
		t.Fatalf("%+v", l)
	}
	if got := timelineAt(l, at(20)); got.ID != 4 { // 3 went on as 4 with a failover
		t.Fatalf("timeline %d", got.ID)
	}
	if got := timelineAt(l, at(40)); got.ID != 4 {
		t.Fatalf("timeline %d", got.ID)
	}
	if !l[3].holdsBackup("000000030000000000000008", "0/8000100") {
		t.Fatal("a backup of the older timeline is not usable")
	}
}

func TestUndoUntil(t *testing.T) {
	at := t0
	if u := undoUntil([]PITRTimeline{{ID: 1}, {ID: 2, Started: &at}}); !u.IsZero() {
		t.Fatal("a failover holds nothing")
	}
	if u := undoUntil([]PITRTimeline{{ID: 1}, {ID: 2, Started: &at, Restore: true}}); !u.Equal(t0.Add(keepAfterRestore)) {
		t.Fatal(u)
	}
}

// After a cut the waiting WAL arrives together, so its time is not known.
func TestLateHole(t *testing.T) {
	seg := func(i uint64, at time.Duration) walSeg { return walSeg{tl: "00000001", index: i, mtime: t0.Add(at)} }
	late := []walSeg{seg(10, 2*time.Hour), seg(11, 2*time.Hour+time.Second), seg(15, 2*time.Hour+2*time.Second)}
	if got := lateHole(late, t0.Add(time.Hour)); got != segName("", 12) {
		t.Fatalf("%q", got)
	}
	if got := lateHole(late, t0.Add(2*time.Hour-time.Minute)); got != "" {
		t.Fatalf("in time: %q", got)
	}
	if got := lateHole([]walSeg{seg(10, 2*time.Hour), seg(11, 3*time.Hour), seg(15, 3*time.Hour)}, t0.Add(time.Hour)); got != "" {
		t.Fatalf("the hole is from later: %q", got)
	}
}
