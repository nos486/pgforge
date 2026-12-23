package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestArchiveGap(t *testing.T) {
	x := &fakeExec{out: map[string]string{}}
	p := &PITR{B: newBackup(t, x)}
	repo := fakeRepo{t, p.B.Root, x}
	diff := t0.Add(20 * time.Hour) // the newest backup, it starts in segment 0xF3
	for i := uint64(3); i <= 0x110; i++ {
		if i == 0x50 || i == 0xF8 || i == 0xF9 { // 0x50 is before the newest backup
			continue
		}
		repo.seg("00000001", i, diff.Add(time.Duration(i)*time.Second))
	}
	now := diff.Add(time.Hour)
	repo.seg("00000001", 0x112, now.Add(-time.Minute)) // 0x111 may still arrive
	gap, ok, err := archiveGap("pgf-main", pitrInfo(), now, p.listWAL, p.history(context.Background(), 1, "pgf-main"))
	if err != nil || !ok || gap.Missing != 2 || gap.First != segName("", 0xF8) ||
		!gap.Until.Equal(diff.Add(0xF7*time.Second)) || !gap.Newest.Equal(now.Add(-time.Minute)) {
		t.Fatalf("%+v %v %v", gap, ok, err)
	}
	if len(gap.Older) != 1 || !gap.Older[0].To.After(gap.Older[0].From) || gap.Older[0].To.After(diff.Add(time.Hour)) {
		t.Fatalf("the hole before the newest backup is not told: %+v", gap.Older)
	}
	if gap, _, _ = archiveGap("pgf-main", pitrInfo(), now.Add(time.Hour), p.listWAL, p.history(context.Background(), 1, "pgf-main")); gap.Missing != 3 {
		t.Fatalf("0x111 never came: %+v", gap)
	}
	// A failover in segment 0xF8: from there on only the new timeline counts.
	repo.history("00000002", "1\t0/F8001000\tno recovery target specified\n", diff.Add(0xF8*time.Second))
	repo.seg("00000002", 0xF8, now) // the new primary archived it on its timeline
	repo.seg("00000002", 0xF9, now)
	if gap, _, _ = archiveGap("pgf-main", pitrInfo(), now.Add(time.Hour), p.listWAL, p.history(context.Background(), 1, "pgf-main")); gap.Missing != 0 {
		t.Fatalf("the old timeline's later segments do not count: %+v", gap)
	}
	if gap, _, _ = archiveGap("pgf-main", pitrInfo(), now, p.listWAL, p.history(context.Background(), 1, "pgf-main")); gap.Missing != 0 {
		t.Fatalf("%+v", gap)
	}
	if _, ok, err := archiveGap("pgf-main", nil, now, p.listWAL, p.history(context.Background(), 1, "pgf-main")); ok || err != nil {
		t.Fatal("no backup, nothing to compare")
	}
	var b strings.Builder
	p.B.writeArchiveGap(&b)
	if b.Len() != 0 {
		t.Fatal("no metric before the first check")
	}
	p.B.archive = map[int]*archiveStatus{1: {gap: &ArchiveGap{}}, 2: {gap: &ArchiveGap{Missing: 2, Newest: &now}}}
	if p.B.writeArchiveGap(&b); !strings.Contains(b.String(), "\npgforge_archive_missing_segments{repo=\"1\"} 0\npgforge_archive_missing_segments{repo=\"2\"} 2\n") {
		t.Fatal(b.String())
	}
}

func TestArchiveGrowth(t *testing.T) {
	now := t0
	var segs []walSeg
	for h := 1; h <= 10*24; h++ { // ten days, 1000 bytes an hour
		segs = append(segs, walSeg{index: uint64(h), mtime: now.Add(-time.Duration(h) * time.Hour), size: 1000})
	}
	if newest, n := archiveGrowth(segs, now); !newest.Equal(now.Add(-time.Hour)) || n < 23000 || n > 24000 {
		t.Fatal(newest, n)
	}
	if _, n := archiveGrowth(segs[:5], now); n != 0 {
		t.Fatal("five hours say nothing about a day", n)
	}
}

// gapHost is a repository host whose archive misses a segment since the newest backup.
func gapHost(t *testing.T) (*Backup, *fakeExec, time.Time) {
	t.Helper()
	raw, _ := json.Marshal(pitrInfo())
	x := &fakeExec{out: map[string]string{"docker exec pgbackrest pgbackrest --stanza=pgf-main --output=json": string(raw)}}
	b := newBackup(t, x)
	at := time.Now().Add(-2 * time.Hour)
	for i := uint64(0xF3); i <= 0xF9; i++ {
		if i != 0xF5 {
			fakeRepo{t, b.Root, nil}.seg("00000001", i, at)
		}
	}
	return b, x, time.Now()
}

func backups(x *fakeExec) (l []string) {
	for _, c := range x.lines() {
		if strings.HasSuffix(c, " backup") {
			l = append(l, c)
		}
	}
	return l
}

func TestGapTakesABackup(t *testing.T) {
	b, x, now := gapHost(t)
	b.TickArchive(now)
	waitIdle(t, b)
	if l := backups(x); len(l) != 1 || !strings.Contains(l[0], "--type=incr") {
		t.Fatalf("%v", l)
	}
	st := b.Status(now)
	if st.Archive["1"].Missing != 1 || st.Last[KindIncr].Trigger != TriggerGap {
		t.Fatalf("%+v", st)
	}
	// The backup finished after the check, so the next minute checks again.
	// The fake backup closed nothing: the agent waits before the next try.
	b.TickArchive(now.Add(time.Minute))
	b.TickArchive(now.Add(gapRepeat - time.Minute))
	waitIdle(t, b)
	if l := backups(x); len(l) != 1 {
		t.Fatalf("%v", l)
	}
	b.TickArchive(now.Add(gapRepeat + 10*time.Minute))
	waitIdle(t, b)
	if l := backups(x); len(l) != 2 {
		t.Fatalf("%v", l)
	}
}

func TestGapBackupWaits(t *testing.T) {
	b, x, now := gapHost(t)
	b.Hold = func() bool { return true }
	b.TickArchive(now)
	b.Hold = nil
	b.running = KindFull
	b.TickArchive(now)
	b.running = ""
	if l := backups(x); l != nil {
		t.Fatalf("disk guard or a running backup ignored: %v", l)
	}
	x.fail = map[string]error{"docker exec pgbackrest pgbackrest --stanza=pgf-main --type=incr": errors.New("unreachable")}
	b.TickArchive(now)
	waitIdle(t, b)
	b.TickArchive(now.Add(30 * time.Minute))
	waitIdle(t, b)
	if l := backups(x); len(l) != 1 {
		t.Fatalf("a failed try is repeated after an hour: %v", l)
	}
	b.TickArchive(now.Add(gapRetry + time.Minute))
	waitIdle(t, b)
	if l := backups(x); len(l) != 2 {
		t.Fatalf("%v", l)
	}

	// Without a schedule (a DR site) the agent takes no backup of its own.
	b, x, now = gapHost(t)
	p := filepath.Join(b.Root, "/app/pgforge-agent/config/backup.json")
	if err := os.WriteFile(p, []byte(`{"stanza":"pgf-main"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	b.TickArchive(now)
	if l := backups(x); l != nil || b.Status(now).Archive["1"].Missing != 1 {
		t.Fatalf("%v", l)
	}
}

// A gap that is only in the second repository is found there and closed there.
func TestGapInRepo2(t *testing.T) {
	b, x, now := gapHost(t)
	b.claim = func(string) (func(), error) { return func() {}, nil }
	fakeRepo{t, b.Root, nil}.seg("00000001", 0xF5, now.Add(-2*time.Hour)) // repo1 has it
	raw, _ := json.Marshal(pitrInfo())
	ls := map[string]repoLsEntry{}
	for i := uint64(0xF3); i <= 0xF9; i++ {
		if i != 0xF5 && i != 0xF6 {
			n := segName("00000001", i)
			ls[n[:16]+"/"+n+"-0123456789abcdef0123456789abcdef01234567.zst"] = repoLsEntry{Type: "file", Size: 9, Time: now.Add(-time.Hour).Unix()}
		}
	}
	lsRaw, _ := json.Marshal(ls)
	x.out = map[string]string{
		"docker exec pgbackrest pgbackrest --stanza=pgf-main --output=json": string(raw),
		"docker exec pgbackrest pgbackrest --repo=2 --output=json":          string(lsRaw),
	}
	p := filepath.Join(b.Root, "/app/pgforge-agent/config/backup.json")
	if err := os.WriteFile(p, []byte(`{"stanza":"pgf-main","full":"0 1 * * 0","repo2":"s3"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	b.TickArchive(now)
	waitIdle(t, b)
	if st := b.Status(now); st.Archive["1"].Missing != 0 || st.Archive["2"].Missing != 2 || st.Repo2[KindIncr].Trigger != TriggerGap {
		t.Fatalf("%+v", st)
	}
	if l := backups(x); len(l) != 1 || !strings.Contains(l[0], "--repo=2 --type=incr") {
		t.Fatalf("%v", l)
	}
}

func TestArchiveHoleBetweenBackups(t *testing.T) {
	backup := func(seg uint64, hour int) infoBackup {
		var b infoBackup
		b.Archive.Start, b.Timestamp.Stop = segName("", seg), t0.Add(time.Duration(hour)*time.Hour).Unix()
		return b
	}
	l := []infoBackup{backup(30, 3), backup(10, 1), backup(20, 2)}
	var segs []walSeg
	for i := uint64(10); i < 40; i++ {
		if i != 25 && i != 26 && i != 35 {
			segs = append(segs, walSeg{index: i, mtime: t0.Add(time.Duration(i) * 6 * time.Minute)})
		}
	}
	var g ArchiveGap
	g.older(l, l[0], segs)
	// 35 is after the newest backup: that is what Missing counts.
	if want := (ArchiveHole{t0.Add(24 * 6 * time.Minute), t0.Add(3 * time.Hour)}); len(g.Older) != 1 || !g.Older[0].From.Equal(want.From) || !g.Older[0].To.Equal(want.To) {
		t.Fatalf("%+v", g.Older)
	}
}
