package agent

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func restoreFakes() map[string]string {
	return map[string]string{
		"docker inspect -f {{.State.Running}} {{.State.ExitCode}}":                                                                                "false 0\n",
		"docker exec pgforge-pitr-recover /usr/lib/postgresql/18/bin/psql -h /tmp -U postgres -d postgres -X -A -t -c SELECT pg_is_in_recovery()": "f\n",
	}
}

// An agent that restarts finds the restore it started, in every step.
func TestRestoreSurvivesAgentRestart(t *testing.T) {
	req := PITRRestoreRequest{Target: PITRTarget{Type: TargetLatest}, Set: "20261220-010000F", Stanza: "pgf-main", Image: "r:5000/pgforge/postgres:18", PGMajor: 18}
	for step, runs := range map[string]int{restoreFiles: 1, restoreRecover: 0, restoreStop: 0} { // containers started
		x := &fakeExec{out: restoreFakes()}
		b := &Backup{X: x, Root: t.TempDir()}
		p := &PITR{B: b}
		p.loaded, p.restoreReq = true, &req
		p.restore = &PITRRun{Kind: "in-place", Set: req.Set, Status: PITRRunning, Step: step, Started: time.Now().UTC().Add(-time.Hour)}
		p.save()
		p = &PITR{B: b}
		if st := p.RestoreStatus(); st.Status != PITRRunning {
			t.Fatalf("%s: %+v", step, st)
		}
		if _, err := p.StartRestore(context.Background(), req); err == nil {
			t.Fatalf("%s: a second restore started", step)
		}
		p.Resume()
		if st := waitRun(t, p.RestoreStatus); st.Status != PITRDone {
			t.Fatalf("%s: %+v", step, st)
		}
		all := strings.Join(x.lines(), "\n")
		if strings.Contains(all, " restore\n") || strings.Count(all, "docker run -d") != runs || !strings.Contains(all, "docker stop -t 1800 pgforge-pitr-recover") {
			t.Fatalf("%s:\n%s", step, all)
		}
	}
}

// A replay that stopped goes on without copying the backup again, but only
// for the same request and on data that is still in recovery.
func TestRestoreGoesOnWithReplay(t *testing.T) {
	x := &fakeExec{out: restoreFakes()}
	p := &PITR{B: &Backup{X: x, Root: t.TempDir()}}
	req := PITRRestoreRequest{Target: PITRTarget{Type: TargetLatest}, Set: "20261220-010000F", Stanza: "pgf-main", Image: "r:5000/pgforge/postgres:18", PGMajor: 18}
	data := filepath.Join(p.B.Root, pgDataHost)
	_ = os.MkdirAll(data, 0o755)
	_ = os.WriteFile(filepath.Join(data, "recovery.signal"), nil, 0o600)
	failed := func() {
		p.loaded, p.restoreReq = true, &req
		p.restore = &PITRRun{Kind: "in-place", Set: req.Set, Status: PITRFailed, Step: restoreRecover}
		_ = os.WriteFile(filepath.Join(data, "postmaster.pid"), []byte("1"), 0o600) // it was killed
		x.mu.Lock()
		x.calls = nil
		x.mu.Unlock()
	}
	other := req
	other.Set = "20261221-010000F"
	// The permanent server of a cluster with a repository server is no restore.
	x.out["docker ps --filter volume=/app/postgres/data/pgdata"] = "pgbackrest-server\n"
	for _, c := range []struct {
		req  PITRRestoreRequest
		copy bool
	}{{req, false}, {other, true}} {
		failed()
		if _, err := p.StartRestore(context.Background(), c.req); err != nil {
			t.Fatal(err)
		}
		if st := waitRun(t, p.RestoreStatus); st.Status != PITRDone {
			t.Fatalf("%+v", st)
		}
		if got := strings.Contains(strings.Join(x.lines(), "\n"), "--delta"); got != c.copy {
			t.Fatalf("copied again: %v, want %v", got, c.copy)
		}
	}
	// Something else still works on the data.
	failed()
	x.out["docker ps --filter volume=/app/postgres/data/pgdata"] = "pgbackrest-server\nquirky_name\n"
	if _, err := p.StartRestore(context.Background(), req); err == nil || !strings.Contains(err.Error(), "quirky_name") {
		t.Fatalf("%v", err)
	}
}

// PostgreSQL must not take an unreachable repository for the end of the WAL.
func TestRestoreCommand(t *testing.T) {
	for _, c := range []struct {
		codes string // of the calls of pgbackrest
		exit  int
		calls int
	}{{"0", 0, 1}, {"1", 1, 1}, {"124 49 0", 0, 3}, {"124 1", 1, 2}} {
		dir := t.TempDir()
		fake := "#!/bin/sh\necho \"$@\" >> " + dir + "/calls\nset -- " + c.codes + "\nshift $(($(wc -l < " + dir + "/calls) - 1))\nexit $1\n"
		if err := os.WriteFile(filepath.Join(dir, "pgbackrest"), []byte(fake), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(dir, "sleep"), []byte("#!/bin/sh\n"), 0o755)
		cmd := exec.Command("sh", "-c", strings.NewReplacer("%f", "00000002.history", "%p", "pg_wal/X").Replace(restoreCommand("pgf-main", 2)))
		cmd.Env = []string{"PATH=" + dir + ":" + os.Getenv("PATH")}
		_ = cmd.Run()
		calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
		if got := cmd.ProcessState.ExitCode(); got != c.exit || string(calls) != strings.Repeat("--stanza=pgf-main --repo=2 archive-get 00000002.history pg_wal/X\n", c.calls) {
			t.Errorf("%s: exit %d, calls %q", c.codes, got, calls)
		}
	}
	if !strings.HasSuffix(restoreCommand("x", 0), "exit 255") {
		t.Error("giving up must stop PostgreSQL")
	}
}

func TestRestoreProgress(t *testing.T) {
	x := &fakeExec{out: map[string]string{"sh -c " + containerLog + " sh " + pitrInPlaceFiles: "P01 DETAIL: restore file /d/a (1GB, 41.20%) checksum 1\nP02 DETAIL: restore file /d/b (1GB, 41.93%) checksum 2\n",
		"sh -c " + containerLog + " sh " + pitrRecoverName: "LOG:  restored log file \"0000000100000A0000000042\" from archive\n"}}
	p := &PITR{B: &Backup{X: x, Root: t.TempDir()}}
	p.loaded, p.restore = true, &PITRRun{Status: PITRRunning, Step: restoreFiles}
	if got := p.RestoreStatus().Progress; got != "copying the backup, 41.93%" {
		t.Fatal(got)
	}
	p.restore.Step = restoreRecover
	b, _ := json.Marshal(p.RestoreStatus())
	if !strings.Contains(string(b), "replaying WAL, at 0000000100000A0000000042") {
		t.Fatal(string(b))
	}
}
