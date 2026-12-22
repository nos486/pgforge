package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func newBackup(t *testing.T, x *fakeExec) *Backup {
	root := t.TempDir()
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	job, err := render.BackupJob(c)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(root, render.BackupJobPath)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, job, 0o600); err != nil {
		t.Fatal(err)
	}
	return &Backup{X: x, Root: root}
}

func TestBackupOperations(t *testing.T) {
	x := &fakeExec{}
	b := newBackup(t, x)
	ctx := context.Background()
	run, err := b.Start(ctx, BackupRequest{Kind: KindStanzaCreate, Wait: true}, "controller")
	if err != nil || !run.OK {
		t.Fatalf("%v %+v", err, run)
	}
	if x.lines()[0] != "docker exec pgbackrest pgbackrest --stanza=pgf-main stanza-create" {
		t.Fatalf("%v", x.lines())
	}
	if _, err := b.Start(ctx, BackupRequest{Kind: "rm -rf"}, "controller"); err == nil {
		t.Fatal("unknown kind accepted")
	}
	x.fail = map[string]error{"docker exec pgbackrest pgbackrest --stanza=pgf-main --type=diff": errors.New("no prior full backup")}
	run, _ = b.Start(ctx, BackupRequest{Kind: KindDiff, Wait: true}, "controller")
	if run.OK || !strings.Contains(run.Error, "no prior full") {
		t.Fatalf("%+v", run)
	}
	st := b.Status(time.Now())
	if st.Last[KindDiff] == nil || st.Last[KindDiff].OK || st.Last[KindStanzaCreate] == nil || st.Next[KindFull].IsZero() {
		t.Fatalf("%+v", st)
	}
	// State survives a restart of the agent.
	b2 := &Backup{X: x, Root: b.Root}
	if b2.Status(time.Now()).Last[KindStanzaCreate] == nil {
		t.Fatal("state not persisted")
	}
}

func TestBackupBusy(t *testing.T) {
	x := &fakeExec{}
	b := newBackup(t, x)
	b.running = KindFull
	b.loaded = true
	b.state.Last = map[string]*BackupRun{}
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindIncr}, "schedule"); !errors.Is(err, ErrBusy) {
		t.Fatalf("got %v", err)
	}
}

func waitIdle(t *testing.T, b *Backup) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if b.Status(time.Now()).Running == "" {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("still running")
}

func TestBackupSchedule(t *testing.T) {
	x := &fakeExec{}
	b := newBackup(t, x)
	tehran, _ := time.LoadLocation("Asia/Tehran")
	// Sunday 01:00 Tehran: the weekly full backup (diff runs Monday-Saturday).
	b.Tick(time.Date(2026, 12, 20, 1, 0, 0, 0, tehran))
	waitIdle(t, b)
	b.Tick(time.Date(2026, 12, 21, 1, 0, 0, 0, tehran))
	waitIdle(t, b)
	b.Tick(time.Date(2026, 12, 21, 1, 1, 0, 0, tehran)) // nothing
	waitIdle(t, b)
	l := x.lines()
	if len(l) != 2 || !strings.Contains(l[0], "--type=full backup") || !strings.Contains(l[1], "--type=diff backup") {
		t.Fatalf("%v", l)
	}
	if b.Status(time.Now()).Last[KindFull].Trigger != "schedule" {
		t.Fatal("trigger")
	}
}

func TestRestoreTest(t *testing.T) {
	x := &fakeExec{out: map[string]string{
		"docker exec pgforge-restore-test /usr/lib/postgresql/18/bin/psql -h /restore -U postgres -d postgres -X -A -t -c SELECT pg_is_in_recovery()": "f\n",
		"docker exec pgforge-restore-test /usr/lib/postgresql/18/bin/psql -h /restore -U postgres -d postgres -X -A -t -c SELECT count(*)":            "4 databases, 1203 MB\n",
	}}
	b := newBackup(t, x)
	run, err := b.Start(context.Background(), BackupRequest{Kind: KindRestoreTest, Wait: true}, "controller")
	if err != nil || !run.OK {
		t.Fatalf("%v %+v\n%v", err, run, x.lines())
	}
	if !strings.Contains(run.Output, "4 databases") {
		t.Fatalf("output: %s", run.Output)
	}
	all := strings.Join(x.lines(), "\n")
	for _, want := range []string{
		"--network none --user 999:999",
		"/app/pgbackrest/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"pgbackrest --stanza=pgf-main --link-map=pg_wal=/restore/wal --log-level-console=info restore",
		"/usr/lib/postgresql/18/bin/postgres -D /restore/pgdata",
		"docker rm -f pgforge-restore-test",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %q in\n%s", want, all)
		}
	}
	if _, err := os.Stat(filepath.Join(b.Root, b.dir(), "data/restore-test")); !os.IsNotExist(err) {
		t.Fatal("restore directory left behind")
	}

	x2 := &fakeExec{fail: map[string]error{"docker run --rm": errors.New("no backup found")}}
	b2 := newBackup(t, x2)
	run, _ = b2.Start(context.Background(), BackupRequest{Kind: KindRestoreTest, Wait: true}, "schedule")
	if run.OK || !strings.Contains(run.Error, "restore failed") {
		t.Fatalf("%+v", run)
	}
}

// Archiving on a busy database holds the lock stanza-create needs.
func TestStanzaCreateWhileArchiving(t *testing.T) {
	const pg = "docker exec pgbackrest pgbackrest --stanza=pgf-main "
	for info, want := range map[string]bool{
		`[{"name":"pgf-main","status":{"code":0}}]`: true,
		`[{"name":"pgf-main","status":{"code":2}}]`: true,
		`[{"name":"pgf-main","status":{"code":1}}]`: false,
		`[]`: false,
	} {
		x := &fakeExec{fail: map[string]error{pg + "stanza-create": errors.New("exit status 50: [050]: unable to acquire lock on file")},
			out: map[string]string{pg + "--output=json info": info}}
		run, err := newBackup(t, x).Start(context.Background(), BackupRequest{Kind: KindStanzaCreate, Wait: true}, "controller")
		if err != nil || run.OK != want {
			t.Errorf("%s: %v %+v", info, err, run)
		}
	}
}

func TestPgbackrestErrorReason(t *testing.T) {
	err := withPgbackrestError("P00   INFO: check\nP00  ERROR: [027]: primary database not found\n  HINT: check pg-path\n", errors.New("exit status 27:"))
	if err.Error() != "exit status 27: [027]: primary database not found HINT: check pg-path" {
		t.Fatal(err)
	}
}
