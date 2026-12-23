package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// reliefExec answers pgBackRest for repositories that are up.
type reliefExec struct {
	down map[string]bool
	got  map[string][]string
}

func (x *reliefExec) Exec(_ context.Context, name string, args ...string) (string, error) {
	for i, a := range args {
		if strings.HasPrefix(a, "/etc/pgbackrest/archive-") {
			if x.down[a] {
				return "ERROR: [049]: unable to connect", errors.New("exit status 123")
			}
			if args[i+1] != "main" {
				return "", errors.New("stanza " + args[i+1])
			}
			x.got[a] = append(x.got[a], args[i+2:]...)
			return "", nil
		}
	}
	return "", errors.New("unexpected " + strings.Join(args, " "))
}

func (x *reliefExec) ExecInput(ctx context.Context, _ []byte, name string, args ...string) (string, error) {
	return x.Exec(ctx, name, args...)
}

func TestWALRelief(t *testing.T) {
	root := t.TempDir()
	conf := filepath.Join(root, "app/pgbackrest/config/pgbackrest.conf")
	status := filepath.Join(root, pgDataHost, "pg_wal/archive_status")
	for _, d := range []string{filepath.Dir(conf), status} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(p, s string) {
		if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(conf, "[global]\nrepo1-host=r\nrepo2-type=s3\nrepo2-s3-endpoint=e\nrepo2-s3-bucket=b\nrepo2-s3-key=k\nrepo2-s3-key-secret=s\narchive-async=y\narchive-push-queue-max=20GiB\n\n[main]\npg1-path=/d\n\n[global:archive-push]\nio-timeout=20\n")
	for _, n := range []string{"000000010000000000000003.ready", "000000010000000000000001.ready", "000000010000000000000002.done", "00000002.history.ready", "$(reboot).ready"} {
		write(filepath.Join(status, n), "")
	}
	one, two := "/etc/pgbackrest/archive-repo1.conf", "/etc/pgbackrest/archive-repo2.conf"
	x := &reliefExec{down: map[string]bool{one: true}, got: map[string][]string{}}
	r := &WALRelief{X: x, Root: root}
	ctx, now := t.Context(), time.Now()

	r.Tick(ctx, now)
	if len(x.got) != 0 {
		t.Fatal("WAL that just waits its turn was taken")
	}
	now = now.Add(6 * time.Minute)
	r.Tick(ctx, now)
	want := "000000010000000000000001 000000010000000000000003 00000002.history"
	if got := strings.Join(x.got[two], " "); got != want || len(x.got[one]) != 0 {
		t.Fatalf("%q", x.got)
	}
	raw, _ := os.ReadFile(filepath.Join(filepath.Dir(conf), "archive-repo2.conf"))
	if s := string(raw); strings.Contains(s, "repo1-") || !strings.Contains(s, "repo2-type=s3") || strings.Contains(s, "archive-async") || !strings.Contains(s, "io-timeout=20") {
		t.Fatal(s)
	}

	// Nothing twice, and the lost one is tried again after a pause.
	x.down = nil
	r.Tick(ctx, now.Add(reliefEvery))
	if len(x.got[two]) != 3 || len(x.got[one]) != 0 {
		t.Fatalf("%q", x.got)
	}
	r.Tick(ctx, now.Add(reliefPause+time.Second))
	if got := strings.Join(x.got[one], " "); got != want || len(x.got[two]) != 3 {
		t.Fatalf("%q", x.got)
	}

	// All of it arrived: the files with the keys go.
	for _, n := range []string{"000000010000000000000003", "000000010000000000000001", "00000002.history"} {
		_ = os.Remove(filepath.Join(status, n+".ready"))
	}
	r.Tick(ctx, now)
	if l, _ := filepath.Glob(filepath.Join(filepath.Dir(conf), "archive-*")); len(l) != 0 {
		t.Fatal(l)
	}
	write(filepath.Join(status, "000000010000000000000004.ready"), "")

	// One repository: nothing to separate.
	write(conf, "[global]\nrepo1-host=r\n[main]\npg1-path=/d\n")
	x.got = map[string][]string{}
	(&WALRelief{X: x, Root: root}).Tick(ctx, now)
	if len(x.got) != 0 {
		t.Fatalf("%q", x.got)
	}
}
