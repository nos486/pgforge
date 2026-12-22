package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/spec"
)

const (
	testLabel   = "20261220-010000F_20261221-010000D" // the newest of pitrInfo
	testRepo    = "docker exec pgbackrest pgbackrest --stanza=pgf-main --output=json "
	testPSQL    = "docker exec -e " + trustedPath + " pgforge-restore-test /usr/lib/postgresql/18/bin/psql -h /restore -U postgres -d "
	testRestore = "docker run --rm --name pgforge-restore-test"
)

// restoreHost is a repository host with a backup of the given size and a
// disk of 1000 GB, of which free is free.
func restoreHost(t *testing.T, size, free int64) (*Backup, *fakeExec) {
	t.Helper()
	info := pitrInfo()
	info[0].Backup[1].Info.Size = size
	raw, _ := json.Marshal(info)
	set := fmt.Sprintf(`[{"name":"pgf-main","backup":[{"label":%q,"database-ref":[{"name":"postgres","oid":5},{"name":"it's small","oid":16384},{"name":"big","oid":16385},{"name":"huge","oid":16390}]}]}]`, testLabel)
	x := &fakeExec{out: map[string]string{
		testRepo + "info": string(raw),
		testRepo + "--repo=1 --set=" + testLabel + " info": set,
		"docker exec pgbackrest sh -c":                     fmt.Sprintf("5 8000000\n16384 %d\n16385 %d\n16390 %d\n", int64(5<<30), int64(18<<30), size-23<<30),
		testPSQL + "postgres -X -A -t -c SELECT pg_is_in":  "f\n",
		testPSQL + "postgres -X -A -t -c SELECT datname":   "big\nhuge\nit's small\npostgres\n",
		testPSQL + "dbname=":                               "7\n",
	}}
	b := newBackup(t, x)
	b.Statfs = func(string) (FSUsage, error) {
		return FSUsage{SizeBytes: 1000 << 30, AvailBytes: uint64(free)}, nil
	}
	return b, x
}

func runTest(t *testing.T, b *Backup, mode string) *BackupRun {
	t.Helper()
	run, err := b.Start(context.Background(), BackupRequest{Kind: KindRestoreTest, Wait: true, Mode: mode}, "controller")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(b.Root, b.dir(), "data/restore-test")); !os.IsNotExist(err) {
		t.Fatal("restore directory left behind")
	}
	return run
}

func TestRestoreTestFull(t *testing.T) {
	b, x := restoreHost(t, 100<<30, 500<<30)
	run := runTest(t, b, "")
	if !run.OK || run.Mode != spec.RestoreTestFull || !strings.Contains(run.Output, "it's small (tables: 7)") {
		t.Fatalf("%+v\n%v", run, x.lines())
	}
	all := strings.Join(x.lines(), "\n")
	for _, want := range []string{
		"--network none --user 999:999",
		"/app/pgbackrest/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"pgbackrest --stanza=pgf-main --set=" + testLabel + " --link-map=pg_wal=/restore/wal --log-level-console=info restore",
		"/usr/lib/postgresql/18/bin/postgres -D /restore/pgdata",
		`-d dbname='it\'s small' `,
		"docker rm -f pgforge-restore-test",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %q in\n%s", want, all)
		}
	}
	if strings.Contains(all, "verify") {
		t.Error("a full restore already compared every checksum")
	}

	x.fail = map[string]error{testRestore: errors.New("bad file")}
	if run := runTest(t, b, ""); run.OK || !strings.Contains(run.Error, "restore failed") {
		t.Fatalf("%+v", run)
	}
	// Nothing to restore.
	b, _ = restoreHost(t, 1, 500<<30)
	b.X = &fakeExec{out: map[string]string{testRepo + "info": "[]"}}
	if run := runTest(t, b, ""); run.OK || !strings.Contains(run.Error, "no backup") {
		t.Fatalf("%+v", run)
	}
}

func TestRestoreTestSample(t *testing.T) {
	const verify = "docker run --rm --name pgforge-restore-test --network none --user 999:999 -v /app/pgbackrest/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro -v /app/pgbackrest/data/repo:/var/lib/pgbackrest/repo:ro registry"
	for name, c := range map[string]struct {
		size, free int64
		mode, note string
	}{
		"asked for":    {100 << 30, 500 << 30, spec.RestoreTestSample, ""},
		"no room":      {400 << 30, 500 << 30, "", "does not fit"},
		"over the max": {4 << 40, 900 << 30, "", "larger than 1.0 TB"},
	} {
		t.Run(name, func(t *testing.T) {
			b, x := restoreHost(t, c.size, c.free)
			x.out[verify] = "stanza: pgf-main\nstatus: ok\n  backup: " + testLabel + ", status: valid, total files checked: 9\n"
			run := runTest(t, b, c.mode)
			if !run.OK || run.Mode != spec.RestoreTestSample || !strings.Contains(run.Output, c.note) {
				t.Fatalf("%+v\n%v", run, x.lines())
			}
			all := strings.Join(x.lines(), "\n")
			// 5 GB fit in the sample, 5+18 do not.
			if !strings.Contains(all, "--db-exclude=big --db-exclude=huge restore") {
				t.Fatal(all)
			}
			if strings.Contains(all, "dbname='big'") || !strings.Contains(run.Output, "checksums are compared: big, huge") {
				t.Fatalf("%s\n%s", all, run.Output)
			}
			x.out[verify] = "stanza: pgf-main\nstatus: error\n  backup: " + testLabel + ", status: invalid, total files checked: 9\n    checksum invalid: 1\n"
			if run := runTest(t, b, c.mode); run.OK || !strings.Contains(run.Error, "checksum invalid: 1") {
				t.Fatalf("%+v", run)
			}
		})
	}
}

func TestRestoreTestNeedsRoom(t *testing.T) {
	b, x := restoreHost(t, 400<<30, 500<<30)
	run := runTest(t, b, spec.RestoreTestFull)
	if run.OK || !strings.Contains(run.Error, "needs 440.0 GB, and 350.0 GB can be used") {
		t.Fatalf("%+v", run)
	}
	b2, x2 := restoreHost(t, 400<<30, 150<<30)
	if run := runTest(t, b2, ""); run.OK || !strings.Contains(run.Error, "not enough disk space") {
		t.Fatalf("%+v", run)
	}
	for _, l := range append(x.lines(), x2.lines()...) {
		if strings.HasPrefix(l, "docker run") {
			t.Fatalf("something was restored: %s", l)
		}
	}

	// The disk fills up during the test.
	restoreTestWatch = time.Millisecond
	t.Cleanup(func() { restoreTestWatch = 10 * time.Second })
	b, x = restoreHost(t, 100<<30, 500<<30)
	delete(x.out, testPSQL+"postgres -X -A -t -c SELECT pg_is_in") // recovery never ends
	n := 0
	b.Statfs = func(string) (FSUsage, error) {
		n++ // the plan asks once, then the watch
		return FSUsage{SizeBytes: 1000, AvailBytes: map[bool]uint64{true: 1 << 40, false: 99}[n == 1]}, nil
	}
	run, err := b.Start(context.Background(), BackupRequest{Kind: KindRestoreTest, Wait: true}, "schedule")
	if err != nil || run.OK || !strings.Contains(run.Error, "stopped, because only") {
		t.Fatalf("%v %+v", err, run)
	}
}

// A restore test takes hours; backups go on.
func TestRestoreTestLetsBackupsRun(t *testing.T) {
	b := newBackup(t, &fakeExec{})
	b.testing = true
	run, err := b.Start(context.Background(), BackupRequest{Kind: KindDiff, Wait: true}, "schedule")
	if err != nil || !run.OK {
		t.Fatalf("%v %+v", err, run)
	}
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindRestoreTest}, "schedule"); !errors.Is(err, ErrBusy) {
		t.Fatalf("two tests at once: %v", err)
	}
	if st := b.Status(time.Now()); !st.Testing || st.Running != "" {
		t.Fatalf("%+v", st)
	}
	if _, err := b.Start(context.Background(), BackupRequest{Kind: KindDiff, Mode: "full"}, "x"); err == nil {
		t.Fatal("a mode on a backup")
	}
}
