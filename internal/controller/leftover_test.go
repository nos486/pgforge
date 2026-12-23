package controller

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/doctor"
	"github.com/nos486/pgforge/internal/spec"
)

// leftoverRemote is a server that answers only the look for old data.
type leftoverRemote string

func (r leftoverRemote) Run(_ context.Context, cmd string, _ []byte) (string, error) {
	if cmd == leftoverScript {
		return string(r), nil
	}
	return "", errors.New("exit status 1")
}
func (leftoverRemote) Close() error { return nil }

func TestLeftover(t *testing.T) {
	ctx := context.Background()
	s, api, _ := removalWorld(t)
	const all = "data db\ndata etcd\nstate main\n"
	check := func(out, ip string) *doctor.Check { return s.leftover(ctx, leftoverRemote(out), ip, false) }

	// main is stored, and 10.10.0.11 runs a database and etcd for it.
	for what, c := range map[string]struct{ out, ip string }{
		"an empty server":                        {"", "10.10.0.99"},
		"only settings are left":                 {"state old\n", "10.10.0.99"},
		"a setup is repeated":                    {all, "10.10.0.11"},
		"before the agent kept the settings":     {"data db\n", "10.10.0.11"},
		"a server that was taken out comes back": {all, "10.10.0.99"},
	} {
		if ch := check(c.out, c.ip); ch != nil {
			t.Errorf("%s: %s", what, ch.Detail)
		}
	}
	for what, c := range map[string]struct {
		out, ip string
		detail  []string
		not     string
	}{
		"another controller's":              {"data db\nstate shop\n", "10.10.0.99", []string{"a PostgreSQL database of cluster shop, which"}, "take shop back"},
		"nobody's":                          {"data db\n", "10.10.0.99", []string{"of a cluster that PGForge does not manage"}, "back ("},
		"a database on the repository's":    {"data db\nstate shop\n", "10.10.0.6", []string{"a PostgreSQL database of cluster shop"}, "etcd"},
		"a role that main has not on there": {"data db\ndata etcd\nstate shop\n", "10.10.0.6", []string{"a PostgreSQL database and the data of etcd of cluster shop"}, "main"},
	} {
		ch := check(c.out, c.ip)
		if ch == nil {
			t.Errorf("%s: not noticed", what)
			continue
		}
		if ch.ID != "leftover" || ch.Status != doctor.Fail || !ch.Required || ch.Fix == "" {
			t.Errorf("%s: %+v", what, ch)
		}
		for _, d := range c.detail {
			if !strings.Contains(ch.Detail, d) {
				t.Errorf("%s: %s", what, ch.Detail)
			}
		}
		if strings.Contains(ch.Detail, c.not) {
			t.Errorf("%s says %q: %s", what, c.not, ch.Detail)
		}
	}

	// The version and its time say which main it is.
	v, err := s.Store.GetVersion(ctx, "main", 1)
	if err != nil {
		t.Fatal(err)
	}
	mine := "data db\ndata etcd\nstate main 1 " + v.CreatedAt + "\n"
	if ch := check(mine, "10.10.0.99"); ch != nil {
		t.Errorf("it was taken out of main: %s", ch.Detail)
	}
	if ch := check("data db\nstate main 1 2020-01-01T00:00:00Z\n", "10.10.0.99"); ch == nil {
		t.Error("another main was not noticed")
	}

	// After the removal the same server is a stranger, and the way back is named.
	if resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main"}`), retireWhy); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	if ch := check(all, "10.10.0.11"); ch == nil || !strings.Contains(ch.Detail, "take main back") {
		t.Errorf("after the removal: %+v", ch)
	}
	// Also when a new cluster on other servers has the name.
	b, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", api+"/clusters/main", []byte(ownServers(string(b), "main", 1)), map[string]string{"If-Match": "0", "X-PGForge-Reason": "again"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	if ch := check(mine, "10.10.0.11"); ch == nil || !strings.Contains(ch.Detail, "take main back") {
		t.Errorf("a new main: %+v", ch)
	}
	if resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main"}`), retireWhy); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	s.SetupDial = func(context.Context, string, SetupSSH, string) (*SetupRemote, error) {
		return &SetupRemote{Remote: leftoverRemote(all), HostKey: "SHA256:x"}, nil
	}
	_, out := req(t, "POST", api+"/setup/probe", []byte(`{"servers":["10.10.0.11"],"ssh":{"user":"root","password":"x"}}`), nil)
	if text := texts(out); !strings.Contains(text, `"id":"leftover"`) || !strings.Contains(text, "take main back") {
		t.Errorf("the check of a server does not show it: %s", text)
	}
}

// The commands run for real on a copy of the directories, with a docker that
// only writes down what it was asked.
func TestLeftoverCommands(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no shell")
	}
	for _, controller := range []bool{false, true} {
		root := t.TempDir()
		app, bin := filepath.Join(root, "app"), filepath.Join(root, "bin")
		write := func(path, text string, mode os.FileMode) {
			t.Helper()
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(text), mode); err != nil {
				t.Fatal(err)
			}
		}
		for _, p := range []string{"postgres", "etcd", "pgforge", "pgforge-agent", "pgbouncer"} {
			write(filepath.Join(app, p, "docker-compose.yml"), "x", 0o644)
		}
		write(filepath.Join(app, "postgres/data/pgdata/PG_VERSION"), "18", 0o644)
		write(filepath.Join(app, "postgres/data/wal/000000010000000000000001"), "x", 0o644)
		write(filepath.Join(app, "etcd/data/member/snap/db"), "x", 0o644)
		v := agent.ControllerVault{Dir: filepath.Join(app, "pgforge-agent/data/controller")}
		if err := v.PutState(agent.ControllerState{Cluster: "main", Version: 12, UpdatedAt: "2026-12-23T07:25:00.5Z", Spec: "name: main\n  \"version\": 7,\n"}); err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(bin, "docker"), "#!/bin/sh\necho \"$@\" >> "+root+"/log\n[ ! -e "+root+"/fail ]\n", 0o755)
		run := func(script string) (string, error) {
			cmd := exec.Command("sh", "-c", strings.ReplaceAll(script, "/app/", app+"/"))
			cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
			out, err := cmd.CombinedOutput()
			return string(out), err
		}
		found, err := run(leftoverScript)
		if err != nil || found != "data db\ndata etcd\nstate main 12 2026-12-23T07:25:00.5Z\n" {
			t.Fatalf("found %q %v", found, err)
		}
		ch := leftoverCheck([]spec.Role{spec.RoleDB, spec.RoleEtcd}, []string{"main"}, nil, controller)

		write(filepath.Join(root, "fail"), "", 0o644) // a service does not stop
		if out, err := run(ch.Fix); err == nil {
			t.Errorf("a service that runs on: %s", out)
		}
		if again, _ := run(leftoverScript); again != found {
			t.Errorf("data moved under a running service: %q", again)
		}
		for _, f := range []string{"fail", "log"} {
			if err := os.Remove(filepath.Join(root, f)); err != nil {
				t.Fatal(err)
			}
		}
		if out, err := run(ch.Fix); err != nil {
			t.Fatalf("%s: %v", out, err)
		}
		if again, _ := run(leftoverScript); again != "state main 12 2026-12-23T07:25:00.5Z\n" {
			t.Errorf("still there: %q", again)
		}
		for _, p := range []string{"postgres/data/pgdata.old-*/PG_VERSION", "postgres/data/wal.old-*/000000010000000000000001", "etcd/data.old-*/member/snap/db"} {
			if l, _ := filepath.Glob(filepath.Join(app, p)); len(l) != 1 {
				t.Errorf("%s was not kept", p)
			}
		}
		for _, p := range []string{"postgres/data/pgdata", "postgres/data/wal", "etcd/data"} {
			if l, err := os.ReadDir(filepath.Join(app, p)); err != nil || len(l) != 0 {
				t.Errorf("%s is not an empty directory: %v %v", p, l, err)
			}
		}
		log, _ := os.ReadFile(filepath.Join(root, "log"))
		if stopped := strings.Contains(string(log), "/app/pgforge/ down") || strings.Contains(string(log), "/app/pgforge-agent/ down"); stopped == controller {
			t.Errorf("controller %v: %s", controller, log)
		}
		if !strings.Contains(string(log), "/app/postgres/ down") || !strings.Contains(string(log), "/app/etcd/ down") {
			t.Errorf("not stopped: %s", log)
		}
	}
	if b, _ := json.Marshal(leftoverCheck([]spec.Role{spec.RoleEtcd}, nil, nil, true)); strings.Contains(string(b), "postgres/") {
		t.Errorf("a server with only etcd: %s", b)
	}
}
