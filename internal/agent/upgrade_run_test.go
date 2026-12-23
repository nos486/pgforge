package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// upgExec is Docker for an upgrade: one container that runs until it is told to end.
type upgExec struct {
	fakeExec
	mu    sync.Mutex
	state string // of the container: "" is none
	calls []string
	psql  map[string]string // by a part of the query
	ctl   string
}

func (x *upgExec) Exec(_ context.Context, name string, args ...string) (string, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	c := name + " " + strings.Join(args, " ")
	x.calls = append(x.calls, c)
	switch {
	case strings.Contains(c, "{{.State.Running}} {{.State.ExitCode}}"):
		if x.state == "" {
			return "", errors.New("No such object")
		}
		return x.state, nil
	case strings.Contains(c, "pg_controldata"):
		return x.ctl, nil
	case strings.Contains(c, "inspect"):
		return "false", nil
	case strings.HasPrefix(c, "docker rm -f"):
		x.state = ""
	case strings.HasPrefix(c, "docker run -d"):
		x.state = "true 0"
	case strings.Contains(c, "psql"):
		for k, v := range x.psql {
			if strings.Contains(c, k) {
				return v, nil
			}
		}
	}
	return "", nil
}

func upgradeDirs(t *testing.T, root, major string) (cur, old string) {
	t.Helper()
	cur = filepath.Join(root, pgDataHost)
	if err := os.MkdirAll(filepath.Join(cur, "global"), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(cur, "PG_VERSION"), []byte(major+"\n"), 0o600)
	return cur, filepath.Join(root, pgDataParentHost, "pgdata.pg18")
}

func major(dir string) string {
	b, _ := os.ReadFile(filepath.Join(dir, "PG_VERSION"))
	return strings.TrimSpace(string(b))
}

func waitUpgradeRun(t *testing.T, u *Upgrade) *UpgradeRun {
	t.Helper()
	for i := 0; i < 500; i++ {
		if r := u.Status(); r.Status != PITRRunning {
			return r
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("still running")
	return nil
}

func TestUpgradeSurvivesAgentRestart(t *testing.T) {
	saved := pitrWait
	pitrWait = time.Millisecond
	t.Cleanup(func() { pitrWait = saved })
	stopped := func(context.Context) error { return nil }
	for _, c := range []struct{ end, status, phase, major string }{
		{"false 0", PITRDone, PhaseUpgraded, "19"},
		{"false 1", PITRFailed, PhaseReverted, "18"},
	} {
		x, root := &upgExec{}, t.TempDir()
		cur, old := upgradeDirs(t, root, "18")
		u := &Upgrade{B: &Backup{X: x, Root: root}}
		if _, err := u.StartData(context.Background(), UpgradeRequest{Image: "r/pg:18-to-19", OldMajor: 18, NewMajor: 19}, stopped); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 200 && u.Status().Phase != PhaseStarted; i++ {
			time.Sleep(time.Millisecond)
		}
		// The state file of an agent that stops now, and what the container does.
		state, err := os.ReadFile(filepath.Join(root, upgradeStatePath))
		if err != nil {
			t.Fatal(err)
		}
		root2 := t.TempDir()
		_ = os.CopyFS(root2, os.DirFS(root))
		_ = os.WriteFile(filepath.Join(root2, upgradeStatePath), state, 0o600)
		cur, old = filepath.Join(root2, pgDataHost), filepath.Join(root2, pgDataParentHost, "pgdata.pg18")
		if err := os.Rename(cur, old); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(old, "global", "pg_control.old"), nil, 0o600)
		upgradeDirs(t, root2, "19")

		x2 := &upgExec{state: "true 0"}
		u2 := &Upgrade{B: &Backup{X: x2, Root: root2}}
		u2.Resume()
		if r := u2.Status(); r.Status != PITRRunning {
			t.Fatalf("not running after the restart: %+v", r)
		}
		if _, err := u2.Revert(context.Background(), stopped); err == nil {
			t.Fatal("reverted under a running pg_upgrade")
		}
		x2.mu.Lock()
		x2.state = c.end
		x2.mu.Unlock()
		if r := waitUpgradeRun(t, u2); r.Status != c.status || r.Phase != c.phase || major(cur) != c.major {
			t.Fatalf("%s: %+v, data is %s", c.end, r, major(cur))
		}
		for _, l := range x2.calls {
			if strings.HasPrefix(l, "docker run") {
				t.Fatal("pg_upgrade was started twice")
			}
		}
		if c.phase == PhaseUpgraded {
			if _, err := u2.Revert(context.Background(), stopped); err != nil || major(cur) != "18" {
				t.Fatalf("revert: %v, data is %s", err, major(cur))
			}
		}
		if _, err := os.Stat(filepath.Join(cur, "global", "pg_control")); err != nil {
			t.Fatal("pg_control has not its name back")
		}
		x.mu.Lock()
		x.state = "false 0"
		x.mu.Unlock()
		waitUpgradeRun(t, u)
	}
}

func TestUpgradeSetAsideWithoutRoom(t *testing.T) {
	root := t.TempDir()
	cur, old := upgradeDirs(t, root, "18")
	_ = os.WriteFile(filepath.Join(cur, "table"), make([]byte, 1<<20), 0o600)
	free := uint64(1 << 19)
	u := &Upgrade{B: &Backup{X: &upgExec{}, Root: root, Statfs: func(string) (FSUsage, error) { return FSUsage{AvailBytes: free}, nil }}}
	stopped := func(context.Context) error { return nil }
	if _, err := u.SetAside(context.Background(), 18, false, stopped); err == nil || major(cur) != "18" {
		t.Fatalf("%v", err)
	}
	if msg, err := u.SetAside(context.Background(), 18, true, stopped); err != nil || !strings.Contains(msg, "deleted") || major(cur) != "" {
		t.Fatalf("%s %v", msg, err)
	}
	for i := 0; ; i++ {
		l, _ := filepath.Glob(filepath.Join(root, pgDataParentHost, trashed+"*"))
		if len(l) == 0 {
			break
		}
		if i > 200 {
			t.Fatalf("left %v", l)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The same call again, after a lost answer.
	if _, err := u.SetAside(context.Background(), 18, true, stopped); err != nil {
		t.Fatal(err)
	}
	upgradeDirs(t, root, "18")
	free = 1 << 30
	if _, err := u.SetAside(context.Background(), 18, true, stopped); err != nil || major(old) != "18" {
		t.Fatalf("with room it is kept: %v", err)
	}
}

func TestUpgradeLiveAndPosition(t *testing.T) {
	root := t.TempDir()
	upgradeDirs(t, root, "18")
	x := &upgExec{psql: map[string]string{"datallowconn": "app_old\n", "pg_prepared_xacts": "tx1 in app\n", "pg_replication_slots": "live|true|reserved\ndead|false|extended\n"},
		ctl: "Database cluster state:               shut down\nLatest checkpoint location:           1A/F0000028\n"}
	u := &Upgrade{B: &Backup{X: x, Root: root}}
	l, err := u.Live(context.Background(), 18)
	b, _ := json.Marshal(l)
	if err != nil || len(l) != 3 || !strings.Contains(l[2].Message, "dead") || l[2].Warning {
		t.Fatalf("%v %s", err, b)
	}
	if l, _ = u.Live(context.Background(), 16); len(l) != 4 || !l[3].Warning {
		t.Fatalf("%v", l)
	}
	p, err := u.Position(context.Background(), UpgradeRequest{Image: "r/pg:18-to-19", OldMajor: 18, NewMajor: 19})
	if err != nil || p.Checkpoint != "1A/F0000028" || p.State != "shut down" || p.Major != 18 || p.Running {
		t.Fatalf("%+v %v", p, err)
	}
}
