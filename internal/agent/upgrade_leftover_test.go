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

// failRun fails every docker call, like a pg_upgrade that does not start.
type failRun struct{ fakeExec }

func (*failRun) Exec(context.Context, string, ...string) (string, error) {
	return "", errors.New("docker run: exit status 3: no")
}

// An upgrade after a rollback finds pgdata.pg17 of the first attempt.
func TestUpgradeAfterRollback(t *testing.T) {
	ctx := context.Background()
	u := &Upgrade{B: &Backup{X: &failRun{}, Root: t.TempDir()}}
	cur, parent := filepath.Join(u.B.Root, pgDataHost), filepath.Join(u.B.Root, pgDataParentHost)
	put := func(dir, major, mark string) {
		t.Helper()
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte(major+"\n"), 0o600)
		_ = os.WriteFile(filepath.Join(dir, "mark"), []byte(mark), 0o600)
	}
	mark := func(dir string) string { b, _ := os.ReadFile(filepath.Join(dir, "mark")); return string(b) }
	stopped := func(context.Context) error { return nil }
	aside := filepath.Join(parent, "pgdata.pg17")
	put(cur, "17", "live")
	put(aside, "17", "stale")

	// A failed data step must leave the live data, not the stale copy.
	if _, err := u.StartData(ctx, UpgradeRequest{Image: "pgforge/postgres:18", OldMajor: 17, NewMajor: 18, Preload: "timescaledb"}, stopped); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200 && u.Status().Status == PITRRunning; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if r := u.Status(); r.Status == PITRRunning || mark(cur) != "live" {
		t.Fatalf("live data replaced by %q (%s)", mark(cur), r.Status)
	}

	// A replica sets its data aside next to an older copy.
	put(aside, "17", "stale2")
	if _, err := u.SetAside(ctx, 17, false, stopped); err != nil || mark(aside) != "live" {
		t.Fatalf("set aside: %v %q", err, mark(aside))
	}

	// Finalize removes every copy of the old major, not a rollback's data.
	put(cur, "18", "new")
	put(filepath.Join(parent, "pgdata.pg18"), "18", "rolled back")
	msg, err := u.Finalize(ctx, 17, 18)
	if err != nil || !strings.Contains(msg, "kept ") {
		t.Fatalf("%s %v", msg, err)
	}
	if l, _ := filepath.Glob(aside + "*"); len(l) != 0 || mark(cur) != "new" || mark(filepath.Join(parent, "pgdata.pg18")) == "" {
		t.Fatalf("left %v", l)
	}
}
