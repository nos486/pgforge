package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type call struct {
	cmd   string
	input string
}

type fakeExec struct {
	mu    sync.Mutex
	calls []call
	fail  map[string]error // prefix of the command line -> error
	out   map[string]string
}

func (f *fakeExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return f.ExecInput(ctx, nil, name, args...)
}

func (f *fakeExec) ExecInput(_ context.Context, in []byte, name string, args ...string) (string, error) {
	line := name + " " + strings.Join(args, " ")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{line, string(in)})
	for p, err := range f.fail {
		if strings.HasPrefix(line, p) {
			return "", err
		}
	}
	for p, o := range f.out {
		if strings.HasPrefix(line, p) {
			return o, nil
		}
	}
	return "", nil
}

func (f *fakeExec) lines() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var l []string
	for _, c := range f.calls {
		l = append(l, c.cmd)
	}
	return l
}

func newOps(t *testing.T, x *fakeExec) *Ops {
	dir := t.TempDir()
	rules := filepath.Join(dir, "nftables.nft")
	if err := os.WriteFile(rules, []byte("table inet pgforge {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &Ops{X: x, NftTable: "pgforge", RulesPath: rules, BackupPath: filepath.Join(dir, "prev.nft")}
}

func TestComposeAllowList(t *testing.T) {
	x := &fakeExec{}
	o := newOps(t, x)
	if _, err := o.ComposeUp(context.Background(), ComposeRequest{Project: "../etc"}); err == nil {
		t.Fatal("unmanaged project accepted")
	}
	if _, err := o.ComposePS(context.Background(), "random"); err == nil {
		t.Fatal("unmanaged project accepted")
	}
	if len(x.calls) != 0 {
		t.Fatalf("commands ran: %v", x.lines())
	}
	if _, err := o.ComposeUp(context.Background(), ComposeRequest{Project: "etcd", Pull: true}); err != nil {
		t.Fatal(err)
	}
	l := x.lines()
	want := []string{
		"docker compose --project-directory /app/etcd -f /app/etcd/docker-compose.yml pull --quiet",
		"docker compose --project-directory /app/etcd -f /app/etcd/docker-compose.yml up -d --remove-orphans",
		"docker compose --project-directory /app/etcd -f /app/etcd/docker-compose.yml ps --all --quiet",
	}
	if strings.Join(l, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got %q", l)
	}
}

func TestPullRejectsBadRefs(t *testing.T) {
	x := &fakeExec{}
	o := newOps(t, x)
	for _, bad := range []string{"", "-v", "img; rm -rf /", "UPPER/case", "a b"} {
		if err := o.Pull(context.Background(), PullRequest{Images: []string{bad}}); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	good := []string{"registry.pgforge.local:5000/pgforge/postgres:18-ts2.30", "pgforge/etcd:3.6.6",
		"registry.pgforge.local:5000/pgforge/haproxy@sha256:" + strings.Repeat("a", 64)}
	if err := o.Pull(context.Background(), PullRequest{Images: good}); err != nil {
		t.Fatal(err)
	}
	if len(x.calls) != 4 { // the one with a digest is looked up first
		t.Fatalf("got %v", x.lines())
	}
	x.fail = map[string]error{"docker pull --quiet pgforge/etcd": errors.New("manifest unknown")}
	if err := o.Pull(context.Background(), PullRequest{Images: good}); err == nil {
		t.Fatal("pull failure was ignored")
	}
}

func TestHAProxyReloadRefusesBadConfig(t *testing.T) {
	x := &fakeExec{fail: map[string]error{"docker exec haproxy haproxy -c": errors.New("parsing error")}}
	o := newOps(t, x)
	if err := o.ReloadHAProxy(context.Background()); err == nil {
		t.Fatal("reload went ahead")
	}
	for _, l := range x.lines() {
		if strings.Contains(l, "USR2") {
			t.Fatal("signal sent after failed check")
		}
	}
	x.fail = nil
	if err := o.ReloadHAProxy(context.Background()); err != nil {
		t.Fatal(err)
	}
	if l := x.lines(); l[len(l)-1] != "docker exec haproxy sh -c kill -USR2 1" {
		t.Fatalf("got %v", l)
	}
}

func TestFirewallRejectedRulesetIsNotLoaded(t *testing.T) {
	x := &fakeExec{fail: map[string]error{"nft -c": errors.New("syntax error")}}
	o := newOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{}); err == nil {
		t.Fatal("bad ruleset accepted")
	}
	for _, l := range x.lines() {
		if strings.HasPrefix(l, "nft -f") {
			t.Fatal("ruleset loaded after a failed check")
		}
	}
}

func TestFirewallMissingRules(t *testing.T) {
	o := newOps(t, &fakeExec{})
	o.RulesPath = filepath.Join(t.TempDir(), "none")
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{}); !errors.Is(err, ErrNoRules) {
		t.Fatalf("got %v", err)
	}
}

func TestFirewallConfirmCancelsRollback(t *testing.T) {
	x := &fakeExec{}
	o := newOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{ConfirmSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if !o.ConfirmFirewall() {
		t.Fatal("confirm failed")
	}
	if o.ConfirmFirewall() {
		t.Fatal("second confirm should report nothing pending")
	}
	time.Sleep(1200 * time.Millisecond)
	for _, c := range x.calls {
		if c.cmd == "nft -f -" {
			t.Fatal("rollback ran after confirm")
		}
	}
}

func TestFirewallRollbackRestoresPrevious(t *testing.T) {
	prev := "table inet pgforge {\n  chain input { type filter hook input priority filter; policy accept; }\n}\n"
	x := &fakeExec{out: map[string]string{"nft list table inet pgforge": prev}}
	o := newOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{ConfirmSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	var restore *call
	for time.Now().Before(deadline) && restore == nil {
		time.Sleep(50 * time.Millisecond)
		x.mu.Lock()
		for i := range x.calls {
			if x.calls[i].cmd == "nft -f -" {
				c := x.calls[i]
				restore = &c
			}
		}
		x.mu.Unlock()
	}
	if restore == nil {
		t.Fatal("rollback did not run")
	}
	if !strings.HasPrefix(restore.input, "table inet pgforge\ndelete table inet pgforge\n") || !strings.Contains(restore.input, "policy accept") {
		t.Fatalf("restore script:\n%s", restore.input)
	}
	if o.ConfirmFirewall() {
		t.Fatal("confirm after rollback must fail")
	}
}

func TestFirewallFirstApplyRollbackDeletesTable(t *testing.T) {
	x := &fakeExec{fail: map[string]error{"nft list table": errors.New("No such file or directory")}}
	o := newOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{ConfirmSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if err := o.restoreFirewall(context.Background()); err != nil {
		t.Fatal(err)
	}
	last := x.calls[len(x.calls)-1]
	if last.input != "table inet pgforge\ndelete table inet pgforge\n" {
		t.Fatalf("got %q", last.input)
	}
	o.ConfirmFirewall()
}

func TestPGSettings(t *testing.T) {
	x := &fakeExec{out: map[string]string{"docker exec -e " + trustedPath + " -u postgres postgres psql": `{"settings":{"work_mem":{"setting":"65536","pending_restart":false}},"file_errors":[],"auto_conf":["work_mem"],"any_pending_restart":false}` + "\n"}}
	o := newOps(t, x)
	s, err := o.PGSettings(context.Background(), PGSettingsRequest{Names: []string{"work_mem", "timescaledb.max_background_workers"}})
	if err != nil {
		t.Fatal(err)
	}
	if s.Settings["work_mem"].Setting != "65536" || len(s.AutoConf) != 1 {
		t.Fatalf("%+v", s)
	}
	if !strings.Contains(x.calls[0].cmd, "'work_mem,timescaledb.max_background_workers'") {
		t.Fatalf("query: %s", x.calls[0].cmd)
	}
	if _, err := o.PGSettings(context.Background(), PGSettingsRequest{Names: []string{"x'); drop table t; --"}}); err == nil {
		t.Fatal("injection accepted")
	}
}

func TestRunningImages(t *testing.T) {
	x := &fakeExec{out: map[string]string{
		"docker ps":      "aaa\nbbb\nccc\n",
		"docker inspect": "/postgres|postgres|reg/pgforge/postgres:18.7@sha256:x|sha256:1|running\n/other|someone|x:1|sha256:2|running\n/etcd|etcd|reg/pgforge/etcd:3.6|sha256:3|exited\n",
	}}
	l, err := (&Ops{X: x}).RunningImages(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(l) != 2 || l[0].Container != "etcd" || l[1].Ref != "reg/pgforge/postgres:18.7@sha256:x" || l[0].State != "exited" {
		t.Fatalf("%+v", l)
	}
}

func TestUnsettled(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 10, 0, time.UTC)
	for in, want := range map[string]string{
		"/etcd running 2026-12-22T10:00:00.5Z\n":                                                     "",
		"/postgres running 2026-12-22T09:00:00Z\n/pgbackrest-server restarting 2026-12-22T10:00:01Z": "pgbackrest-server",
		"/keepalived running 2026-12-22T10:00:09Z":                                                   "keepalived", // up for one second
		"": "",
	} {
		if got, _ := unsettled(in, now); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}

// A PostgreSQL with much memory needs longer than the two minutes of its compose
// file to stop; it writes its pages out before that, while it still works.
func TestComposeUpLetsPostgresStop(t *testing.T) {
	x := &fakeExec{out: map[string]string{"sh -c exec docker": " DRY-RUN MODE -  Container postgres  Recreate\n"}}
	o := newOps(t, x)
	if _, err := o.ComposeUp(context.Background(), ComposeRequest{Project: "postgres"}); err != nil {
		t.Fatal(err)
	}
	l := strings.Join(x.lines(), "\n")
	i, j := strings.Index(l, "CHECKPOINT"), strings.Index(l, "up -d --remove-orphans --timeout 600")
	if i < 0 || j < i {
		t.Fatalf("got %s", l)
	}
	x.calls, x.out = nil, map[string]string{"sh -c exec docker": " DRY-RUN MODE -  Container postgres  Running\n"}
	if _, err := o.ComposeUp(context.Background(), ComposeRequest{Project: "postgres"}); err != nil {
		t.Fatal(err)
	}
	if l := strings.Join(x.lines(), "\n"); strings.Contains(l, "CHECKPOINT") {
		t.Fatalf("a checkpoint although nothing is replaced: %s", l)
	}
}
