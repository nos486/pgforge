package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPITRTargetValidate(t *testing.T) {
	for _, bad := range []PITRTarget{
		{Type: "drop"},
		{Type: TargetTime, Time: "yesterday"},
		{Type: TargetName, Name: "x'; DROP TABLE t; --"},
		{Type: TargetLSN, LSN: "0/zz"},
		{Type: TargetLatest, Set: "../../etc"},
	} {
		if _, err := bad.Validate(); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
	at, err := PITRTarget{Type: TargetTime, Time: "2026-12-21T14:00:00+03:30"}.Validate()
	if err != nil || at.Hour() != 10 || at.Minute() != 30 {
		t.Fatalf("%v %v", at, err)
	}
	args := strings.Join(PITRTarget{Type: TargetTime, Time: "2026-12-21T14:00:00+03:30"}.restoreArgs("20261220-010000F"), " ")
	if args != "--set=20261220-010000F --type=time --target=2026-12-21 10:30:00+00 --target-action=promote" {
		t.Fatalf("%s", args)
	}
	if a := strings.Join(PITRTarget{Type: TargetLatest}.restoreArgs(""), " "); a != "--type=default" {
		t.Fatalf("%s", a)
	}
}

// fakeRepo writes WAL segments into the repository's archive directory.
type fakeRepo struct {
	t    *testing.T
	root string
	x    *fakeExec
}

// history puts <tl>.history into the archive.
func (f fakeRepo) history(tl, text string, mtime time.Time) {
	p := filepath.Join(f.root, "/app/pgbackrest/data/repo/archive/pgf-main/18-1", tl+".history")
	if err := os.WriteFile(p, nil, 0o644); err != nil { // encrypted: the content is not used
		f.t.Fatal(err)
	}
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		f.t.Fatal(err)
	}
	f.x.out["docker exec pgbackrest pgbackrest --stanza=pgf-main --repo=1 repo-get archive/pgf-main/18-1/"+tl+".history"] = text
}

func (f fakeRepo) seg(tl string, idx uint64, mtime time.Time) {
	name := segName(tl, idx)
	dir := filepath.Join(f.root, "/app/pgbackrest/data/repo/archive/pgf-main/18-1", name[:16])
	if err := os.MkdirAll(dir, 0o755); err != nil {
		f.t.Fatal(err)
	}
	p := filepath.Join(dir, name+"-0123456789abcdef0123456789abcdef01234567.zst")
	if err := os.WriteFile(p, nil, 0o644); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		f.t.Fatal(err)
	}
}

var t0 = time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)

// pitrInfo: a full backup at t0 (WAL 3) and a diff at t0+20h (WAL 0xF3).
func pitrInfo() []infoStanza {
	raw := fmt.Sprintf(`[{"name":"pgf-main","archive":[{"database":{"id":1},"id":"18-1","min":"000000010000000000000001","max":"000000010000000100000010"}],
"backup":[
 {"label":"20261220-010000F","type":"full","database":{"id":1},"archive":{"start":"000000010000000000000003","stop":"000000010000000000000003"},"lsn":{"start":"0/3000028","stop":"0/3000100"},"timestamp":{"start":%d,"stop":%d},"info":{"size":1000}},
 {"label":"20261220-010000F_20261221-010000D","type":"diff","database":{"id":1},"archive":{"start":"0000000100000000000000F3","stop":"0000000100000000000000F3"},"lsn":{"start":"0/F3000028","stop":"0/F3000100"},"timestamp":{"start":%d,"stop":%d},"info":{"size":100}}
]}]`, t0.Unix()-600, t0.Unix(), t0.Add(20*time.Hour).Unix()-60, t0.Add(20*time.Hour).Unix())
	var info []infoStanza
	if err := json.Unmarshal([]byte(raw), &info); err != nil {
		panic(err)
	}
	return info
}

func TestPITRCheck(t *testing.T) {
	x := &fakeExec{}
	p := &PITR{B: newBackup(t, x)}
	repo := fakeRepo{t, p.B.Root, x}
	// Segments 3..0x110, one every 5 minutes after the full backup.
	for i := uint64(3); i <= 0x110; i++ {
		repo.seg("00000001", i, t0.Add(time.Duration(i-3)*5*time.Minute))
	}
	last := t0.Add(time.Duration(0x110-3) * 5 * time.Minute)
	now := last.Add(10 * time.Minute)

	target := func(at time.Time) PITRTarget { return PITRTarget{Type: TargetTime, Time: at.Format(time.RFC3339)} }
	run := func(tg PITRTarget) *PITRCheck {
		at, err := tg.Validate()
		if err != nil {
			t.Fatal(err)
		}
		return p.check(tg, at, "pgf-main", pitrInfo(), now)
	}

	// Between the two backups: the full one, WAL 3 up to the segment of the target.
	c := run(target(t0.Add(2 * time.Hour)))
	if !c.OK || c.Backup.Label != "20261220-010000F" || c.WAL.NeededFrom != "000000010000000000000003" || c.WAL.NeededTo != "00000001000000000000001B" {
		t.Fatalf("%+v %+v", c, c.WAL)
	}
	if c.Earliest == nil || !c.Earliest.Equal(t0) || c.Latest == nil || !c.Latest.Equal(last) {
		t.Fatalf("window %v %v", c.Earliest, c.Latest)
	}
	// After the diff: the diff is picked.
	if c := run(target(t0.Add(21 * time.Hour))); !c.OK || c.Backup.Type != "diff" {
		t.Fatalf("%+v", c)
	}
	// Before the first backup, in the future, after the last WAL.
	for _, at := range []time.Time{t0.Add(-time.Hour), now.Add(time.Hour), last.Add(5 * time.Minute)} {
		if c := run(target(at)); c.OK {
			t.Errorf("%v accepted: %+v", at, c)
		}
	}
	// Latest and LSN.
	if c := run(PITRTarget{Type: TargetLatest}); !c.OK || c.WAL.NeededTo != "000000010000000100000010" {
		t.Fatalf("%+v", c.WAL)
	}
	if c := run(PITRTarget{Type: TargetLSN, LSN: "0/9000000"}); !c.OK || c.Backup.Type != "full" || c.WAL.NeededTo != "000000010000000000000009" {
		t.Fatalf("%+v %+v", c, c.WAL)
	}
	if c := run(PITRTarget{Type: TargetLSN, LSN: "5/0"}); c.OK {
		t.Fatal("LSN beyond the archive accepted")
	}
	// A pinned set that ends after the target.
	if c := run(PITRTarget{Type: TargetTime, Time: t0.Add(2 * time.Hour).Format(time.RFC3339), Set: "20261220-010000F_20261221-010000D"}); c.OK {
		t.Fatal("pinned set after the target accepted")
	}

	// A hole in the chain: before the target blocks, after it only warns.
	gap := segName("00000001", 0x20)
	if err := os.RemoveAll(filepath.Join(p.archiveDir("pgf-main", "18-1"), gap[:16], gap+"-0123456789abcdef0123456789abcdef01234567.zst")); err != nil {
		t.Fatal(err)
	}
	if c := run(target(t0.Add(4 * time.Hour))); c.OK || len(c.WAL.Gaps) != 1 || c.WAL.Gaps[0] != "000000010000000000000020" {
		t.Fatalf("gap not found: %+v", c.WAL)
	}
	if c := run(target(t0.Add(time.Hour))); !c.OK || len(c.Warnings) == 0 {
		t.Fatalf("gap after the target: %+v", c)
	}
	// No backups.
	if c := p.check(PITRTarget{Type: TargetLatest}, time.Time{}, "pgf-main", nil, now); c.OK {
		t.Fatal("empty repository accepted")
	}
}

func TestPITRSide(t *testing.T) {
	raw, _ := json.Marshal(pitrInfo())
	const infoCmd = "docker exec pgbackrest pgbackrest --stanza=pgf-main --output=json info"
	x := &fakeExec{out: map[string]string{
		"docker inspect -f {{.State.Running}} {{.State.ExitCode}}": "false 0\n",
		infoCmd: string(raw),
		"docker exec pgforge-pitr /usr/lib/postgresql/18/bin/psql -h /restore -p 5499 -U postgres -d postgres -X -A -t -c SELECT pg_is_in_recovery()": "f\n",
		"docker exec pgforge-pitr /usr/lib/postgresql/18/bin/psql -h /restore -p 5499 -U postgres -d postgres -X -A -t -c SELECT count(*)":            "3 databases, 80 MB\n",
	}}
	p := &PITR{B: newBackup(t, x)}
	tg := PITRTarget{Type: TargetName, Name: "before_migration"}
	if _, err := p.StartSide(PITRSideRequest{Target: tg, Set: "20261220-010000F", Port: 80}); err == nil {
		t.Fatal("privileged port accepted")
	}
	// A set that is gone, a disk that is too small, a port that is taken.
	p.B.Statfs = func(string) (FSUsage, error) { return FSUsage{SizeBytes: 10000, AvailBytes: 2000}, nil }
	for set, want := range map[string]string{"20261220-020000F": "not in the repository", "20261220-010000F": "not enough disk space"} {
		if _, err := p.StartSide(PITRSideRequest{Target: tg, Set: set}); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: %v", set, err)
		}
	}
	p.B.Statfs = func(string) (FSUsage, error) { return FSUsage{SizeBytes: 10000, AvailBytes: 9000}, nil }
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	taken := l.Addr().(*net.TCPAddr).Port
	if _, err := p.StartSide(PITRSideRequest{Target: tg, Set: "20261220-010000F", Port: taken}); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("%v", err)
	}
	run, err := p.StartSide(PITRSideRequest{Target: tg, Set: "20261220-010000F"})
	if err != nil || run.Status != PITRRunning {
		t.Fatalf("%v %+v", err, run)
	}
	st := waitRun(t, p.SideStatus)
	if st.Status != PITRReady || st.Summary != "3 databases, 80 MB" || st.Port != 5499 {
		t.Fatalf("%+v", st)
	}
	all := strings.Join(x.lines(), "\n")
	for _, want := range []string{
		"--network none --user 999:999 -v /app/pgbackrest/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"--set=20261220-010000F --type=name --target=before_migration --target-action=promote restore",
		"run -d --name pgforge-pitr --network host",
		"-c listen_addresses=127.0.0.1 -c port=5499",
		"-c archive_mode=off",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %q in\n%s", want, all)
		}
	}
	// A second restore needs the first one dropped; the state survives a restart.
	if _, err := p.StartSide(PITRSideRequest{Target: tg, Set: "20261220-010000F"}); err == nil {
		t.Fatal("second side instance started")
	}
	if (&PITR{B: p.B}).SideStatus().Status != PITRReady {
		t.Fatal("state not persisted")
	}
	if err := p.DropSide(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(p.B.Root, "/app/pgbackrest/data/pitr")); !os.IsNotExist(err) {
		t.Fatal("side data left behind")
	}

	// Recovery stops (restore point not found): failed, cleaned up.
	x2 := &fakeExec{
		fail: map[string]error{"docker exec pgforge-pitr": errors.New("no connection")},
		out:  map[string]string{"docker inspect -f {{.State.Running}} {{.State.ExitCode}}": "false 0\n", infoCmd: string(raw), "docker inspect -f {{.State.Running}} pgforge-pitr": "false\n"},
	}
	p2 := &PITR{B: newBackup(t, x2)}
	p2.B.Statfs = p.B.Statfs
	if _, err := p2.StartSide(PITRSideRequest{Target: tg, Set: "20261220-010000F"}); err != nil {
		t.Fatal(err)
	}
	if st := waitRun(t, p2.SideStatus); st.Status != PITRFailed || !strings.Contains(st.Error, "stopped during recovery") {
		t.Fatalf("%+v", st)
	}
}

func waitRun(t *testing.T, f func() *PITRRun) *PITRRun {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if r := f(); r != nil && r.Status != PITRRunning {
			return r
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("still running")
	return nil
}

func TestPITRInPlace(t *testing.T) {
	x := &fakeExec{out: map[string]string{
		"docker inspect -f {{.State.Running}} {{.State.ExitCode}}":                                                                                "false 0\n",
		"docker exec pgforge-pitr-recover /usr/lib/postgresql/18/bin/psql -h /tmp -U postgres -d postgres -X -A -t -c SELECT pg_is_in_recovery()": "f\n",
		"docker exec pgforge-pitr-recover /usr/lib/postgresql/18/bin/psql -h /tmp -U postgres -d postgres -X -A -t -c SELECT timeline_id":         "3\n",
	}}
	p := &PITR{B: &Backup{X: x, Root: t.TempDir()}}
	req := PITRRestoreRequest{Target: PITRTarget{Type: TargetLSN, LSN: "1/5000000"}, Set: "20261220-010000F", Stanza: "pgf-main", Image: "registry.local:5000/pgforge/postgres:18", PGMajor: 18}

	bad := req
	bad.Image = "evil image; rm -rf /"
	if _, err := p.StartRestore(context.Background(), bad); err == nil {
		t.Fatal("bad image accepted")
	}
	// It does not start while PostgreSQL runs. A postmaster.pid without a
	// running container is left over from a crash.
	pid := filepath.Join(p.B.Root, pgDataHost, "postmaster.pid")
	_ = os.MkdirAll(filepath.Dir(pid), 0o755)
	_ = os.WriteFile(pid, []byte("1"), 0o600)
	x.out["docker inspect -f {{.State.Running}} postgres"] = "true\n"
	if _, err := p.StartRestore(context.Background(), req); err == nil || !strings.Contains(err.Error(), "still running") {
		t.Fatalf("%v", err)
	}
	delete(x.out, "docker inspect -f {{.State.Running}} postgres")

	if _, err := p.StartRestore(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	st := waitRun(t, p.RestoreStatus)
	if st.Status != PITRDone || !strings.Contains(st.Log, "timeline 3") {
		t.Fatalf("%+v\n%s", st, strings.Join(x.lines(), "\n"))
	}
	all := strings.Join(x.lines(), "\n")
	for _, want := range []string{
		"-v /app/postgres/data/pgdata:/var/lib/postgresql/data/pgdata -v /app/postgres/data/wal:/var/lib/postgresql/wal",
		"pgbackrest --stanza=pgf-main --delta --link-map=pg_wal=/var/lib/postgresql/wal/pg18 --log-level-console=detail --set=20261220-010000F --type=lsn --target=1/5000000 --target-action=promote restore",
		"run -d --name pgforge-pitr-recover --network host",
		"-c listen_addresses= -c unix_socket_directories=/tmp",
		"docker stop -t 1800 pgforge-pitr-recover",
		"docker rm -f pgforge-pitr-recover",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %q in\n%s", want, all)
		}
	}
	if strings.Contains(all, "archive_mode=off") {
		t.Error("in-place recovery must keep archiving for the new timeline")
	}

	x.out["docker inspect -f {{.State.Running}} postgres"] = "true\n"
	if err := p.StopPostgres(context.Background()); err == nil {
		t.Fatal("running container reported stopped")
	}
	if !strings.Contains(strings.Join(x.lines(), "\n"), "docker compose --project-directory /app/postgres -f /app/postgres/docker-compose.yml stop -t 1800 postgres") {
		t.Fatal("compose stop not run")
	}
}

func TestRestorePoint(t *testing.T) {
	x := &fakeExec{out: map[string]string{"docker exec -e " + trustedPath + " -u postgres postgres psql -X -q -A -t -v ON_ERROR_STOP=1 -h /var/run/postgresql -d postgres -c SELECT pg_create_restore_point": "1/2000090\n"}}
	o := newOps(t, x)
	if _, err := o.RestorePoint(context.Background(), "it's"); err == nil {
		t.Fatal("quote accepted")
	}
	lsn, err := o.RestorePoint(context.Background(), "before_upgrade")
	if err != nil || lsn != "1/2000090" {
		t.Fatalf("%q %v", lsn, err)
	}
	l := x.lines()
	if len(l) != 2 || !strings.HasSuffix(l[0], "SELECT pg_create_restore_point('before_upgrade')") || !strings.HasSuffix(l[1], "SELECT pg_switch_wal()") {
		t.Fatalf("%v", l)
	}
}
