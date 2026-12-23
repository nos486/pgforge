package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestHoldRoom(t *testing.T) {
	b := newBackupRepo2(t, &fakeExec{})
	avail := uint64(0)
	b.Statfs = func(string) (FSUsage, error) { return FSUsage{SizeBytes: 1000, AvailBytes: avail}, nil }
	back := func(kind string, stop, delta int64) infoBackup {
		x := infoBackup{Label: fmt.Sprint(stop), Type: kind}
		x.Timestamp.Stop, x.Info.Repository.Delta = stop, delta
		return x
	}
	st := infoStanza{Backup: []infoBackup{back(KindFull, 1, 900), back(KindFull, 2, 300), back(KindDiff, 3, 50)}}
	for _, c := range []struct {
		kind  string
		avail uint64
		want  bool
	}{
		{KindFull, 600, true},
		{KindFull, 450, false}, // 45 % free now, 15 % after the backup
		{KindDiff, 450, true},
		{KindDiff, 240, false},
		{KindIncr, 240, false}, // like the largest small one
	} {
		avail = c.avail
		if got := b.holdRoom(st, c.kind, 1); got != c.want {
			t.Errorf("%s with %d free: %v", c.kind, c.avail, got)
		}
	}
	// repo2 goes by the number of full backups.
	writeConf(t, b.Root, "[global]\nrepo2-retention-full=2\n")
	for fulls, want := range map[int]bool{2: true, 3: true, 4: false} {
		st.Backup = nil
		for i := range fulls {
			st.Backup = append(st.Backup, back(KindFull, int64(i+1), 300))
		}
		if got := b.holdRoom(st, KindFull, 2); got != want {
			t.Errorf("repo2 with %d full backups: %v", fulls, got)
		}
		if !b.holdRoom(st, KindDiff, 2) {
			t.Errorf("repo2 with %d full backups: a diff adds none", fulls)
		}
	}
}

func TestWaitPromotedContainerGone(t *testing.T) {
	never := func(string) (string, error) { return "", errors.New("no such container") }
	x := &fakeExec{fail: map[string]error{"docker inspect": errors.New("exit status 1: Error: No such object: pgforge-recover")}}
	begin := time.Now()
	if err := waitPromoted(context.Background(), x, "pgforge-recover", never, time.Hour); err == nil || time.Since(begin) > 3*time.Second {
		t.Fatalf("%v after %s", err, time.Since(begin))
	}
	// Docker that does not answer says nothing about the container.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	x.fail = map[string]error{"docker inspect": errors.New("Cannot connect to the Docker daemon")}
	if err := waitPromoted(ctx, x, "pgforge-recover", never, time.Hour); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestWithServerLog(t *testing.T) {
	logs := `2026-12-23 10:00:00.000 UTC [1] LOG:  starting PostgreSQL 18.1
2026-12-23 10:00:00.001 UTC [1] LOG:  could not bind IPv4 address "127.0.0.1": Address already in use
2026-12-23 10:00:00.001 UTC [1] HINT:  Is another postmaster already running on port 5433?
2026-12-23 10:00:00.002 UTC [1] FATAL:  could not create any TCP/IP sockets`
	if got := withServerLog(errStopped, logs).Error(); !strings.Contains(got, `could not bind IPv4 address "127.0.0.1": Address already in use; could not create`) || strings.Contains(got, "WAL missing") {
		t.Fatal(got)
	}
	if err := withServerLog(errStopped, "LOG:  redo starts"); !errors.Is(err, errStopped) {
		t.Fatal(err)
	}
}
