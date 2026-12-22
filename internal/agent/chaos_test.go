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

func newChaos(t *testing.T, x *fakeExec) *Chaos {
	root := t.TempDir()
	for _, p := range DefaultGuardPaths {
		if err := os.MkdirAll(filepath.Join(root, p), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return &Chaos{X: x, Root: root,
		Statfs: func(string) (FSUsage, error) {
			return FSUsage{SizeBytes: 100 << 30, AvailBytes: 40 << 30, UsedRatio: 0.6}, nil
		},
		Allocate: func(path string, size int64) error {
			return os.WriteFile(path, []byte(strings.Repeat("x", int(size>>30))), 0o600)
		},
	}
}

func TestChaosNetworkCutAndUndo(t *testing.T) {
	x := &fakeExec{}
	c := newChaos(t, x)
	ctx := context.Background()
	st, err := c.Inject(ctx, ChaosRequest{Fault: FaultNetwork, DrillID: "d1", UndoAfterSeconds: 60,
		Peers: []string{"10.0.0.2", "10.0.0.3", "10.0.0.2", "fd00::3"}}, "10.0.0.9")
	if err != nil {
		t.Fatal(err)
	}
	if !st.Active || len(st.Peers) != 3 || st.UndoAt == nil {
		t.Fatalf("state %+v", st)
	}
	if len(x.calls) != 2 || x.calls[0].cmd != "nft -c -f -" || x.calls[1].cmd != "nft -f -" {
		t.Fatalf("calls %v", x.lines())
	}
	script := x.calls[1].input
	for _, want := range []string{
		"delete table inet pgforge_chaos", "type filter hook input priority -10; policy accept;",
		"ip saddr { 10.0.0.2, 10.0.0.3 } drop", "ip daddr { 10.0.0.2, 10.0.0.3 } drop", "ip6 saddr { fd00::3 } drop",
		"chain forward",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("script lacks %q:\n%s", want, script)
		}
	}
	if strings.Contains(script, "table inet pgforge ") || strings.Contains(script, "flush ruleset") {
		t.Fatalf("the cut must not touch the managed table:\n%s", script)
	}
	if _, err := c.Inject(ctx, ChaosRequest{Fault: FaultKillContainer, UndoAfterSeconds: 60}, ""); !errors.Is(err, ErrChaosBusy) {
		t.Fatalf("second fault: %v", err)
	}
	// The state survives a restart: a new agent undoes it at start.
	c2 := &Chaos{X: x, Root: c.Root}
	c2.Recover(ctx)
	if c2.Status().Active || c2.Status().UndoneBy != "agent start" {
		t.Fatalf("recover: %+v", c2.Status())
	}
	last := x.calls[len(x.calls)-1]
	if last.cmd != "nft -f -" || last.input != "table inet pgforge_chaos\ndelete table inet pgforge_chaos\n" {
		t.Fatalf("undo %+v", last)
	}
	c.timer.Stop()
}

func TestChaosRefusesToCutTheController(t *testing.T) {
	c := newChaos(t, &fakeExec{})
	for _, peers := range [][]string{{"10.0.0.9"}, {"127.0.0.1"}, {"not-an-ip"}, nil} {
		if _, err := c.Inject(context.Background(), ChaosRequest{Fault: FaultNetwork, UndoAfterSeconds: 60, Peers: peers}, "10.0.0.9"); err == nil {
			t.Errorf("peers %v accepted", peers)
		}
	}
	if c.Status().Active {
		t.Fatal("a refused fault left state")
	}
}

func TestChaosSafetyTimer(t *testing.T) {
	x := &fakeExec{}
	c := newChaos(t, x)
	if _, err := c.Inject(context.Background(), ChaosRequest{Fault: FaultKillContainer, UndoAfterSeconds: 60}, ""); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	c.arm(10 * time.Millisecond) // shorten the deadline
	c.mu.Unlock()
	deadline := time.Now().Add(2 * time.Second)
	for c.Status().Active && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if st := c.Status(); st.Active || st.UndoneBy != "safety timer" {
		t.Fatalf("timer did not undo: %+v", st)
	}
	if l := x.lines(); l[0] != "docker kill postgres" || l[1] != "docker start postgres" {
		t.Fatalf("calls %v", l)
	}
}

func TestChaosUndoFailureRetries(t *testing.T) {
	x := &fakeExec{fail: map[string]error{"docker start": errors.New("daemon down")}}
	c := newChaos(t, x)
	if _, err := c.Inject(context.Background(), ChaosRequest{Fault: FaultKillContainer, UndoAfterSeconds: 60}, ""); err != nil {
		t.Fatal(err)
	}
	st, err := c.Undo(context.Background(), "controller")
	if err == nil || !st.Active || st.UndoError == "" {
		t.Fatalf("undo failure not kept: %+v %v", st, err)
	}
	var b strings.Builder
	c.WriteMetrics(&b)
	if !strings.Contains(b.String(), "pgforge_chaos_fault_active 1") || !strings.Contains(b.String(), "pgforge_chaos_undo_failed 1") {
		t.Fatal(b.String())
	}
	x.mu.Lock()
	x.fail = nil
	x.mu.Unlock()
	if st, err := c.Undo(context.Background(), "controller"); err != nil || st.Active || st.UndoError != "" {
		t.Fatalf("second undo: %+v %v", st, err)
	}
}

func TestChaosDiskFill(t *testing.T) {
	c := newChaos(t, &fakeExec{})
	ctx := context.Background()
	if _, err := c.Inject(ctx, ChaosRequest{Fault: FaultDiskFill, UndoAfterSeconds: 60, DiskPath: "/etc"}, ""); err == nil {
		t.Fatal("a path outside the guarded set was accepted")
	}
	if _, err := c.Inject(ctx, ChaosRequest{Fault: FaultDiskFill, UndoAfterSeconds: 60, DiskPath: "/app/postgres/data/wal", DiskRatio: 0.99}, ""); err == nil {
		t.Fatal("a ratio above the cap was accepted")
	}
	if _, err := c.Inject(ctx, ChaosRequest{Fault: FaultDiskFill, UndoAfterSeconds: 60, DiskPath: "/app/postgres/data/wal", DiskRatio: 0.55}, ""); err == nil {
		t.Fatal("a target below the current use was accepted")
	}
	st, err := c.Inject(ctx, ChaosRequest{Fault: FaultDiskFill, UndoAfterSeconds: 60, DiskPath: "/app/postgres/data/wal"}, "")
	if err != nil {
		t.Fatal(err)
	}
	// 100 GiB, 40 GiB free, 92% target: 32 GiB.
	if d := st.BalloonBytes - 32<<30; d < -(1<<20) || d > 1<<20 || filepath.Base(st.Balloon) != chaosBalloonName {
		t.Fatalf("balloon %+v", st)
	}
	if _, err := os.Stat(st.Balloon); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Undo(ctx, "controller"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(st.Balloon); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("balloon still there: %v", err)
	}
}

func TestChaosKillPostgresLeavesNothing(t *testing.T) {
	x := &fakeExec{}
	c := newChaos(t, x)
	st, err := c.Inject(context.Background(), ChaosRequest{Fault: FaultKillPostgres, UndoAfterSeconds: 60}, "")
	if err != nil || st.Active {
		t.Fatalf("%+v %v", st, err)
	}
	if l := x.lines(); len(l) != 1 || !strings.HasPrefix(l[0], "docker exec postgres pg_ctl stop -m immediate") {
		t.Fatalf("calls %v", l)
	}
	if _, err := c.Inject(context.Background(), ChaosRequest{Fault: "rm-rf", UndoAfterSeconds: 60}, ""); err == nil {
		t.Fatal("unknown fault accepted")
	}
	if _, err := c.Inject(context.Background(), ChaosRequest{Fault: FaultKillContainer, UndoAfterSeconds: 5}, ""); err == nil {
		t.Fatal("too short deadline accepted")
	}
}

func TestAllocateWritesTheFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "b")
	if err := allocate(p, 5<<20); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil || fi.Size() != 5<<20 {
		t.Fatalf("%v %v", fi, err)
	}
	if err := allocate(p, 1); err == nil {
		t.Fatal("an existing file was overwritten")
	}
}
