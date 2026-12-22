package bootstrap

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/doctor"
)

type streamRemote struct {
	fakeRemote
	dir  string
	runs []string
}

// Stream runs the receiving script for real, in a temporary directory.
func (s *streamRemote) Stream(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	c := exec.CommandContext(ctx, "sh", "-c", strings.ReplaceAll(cmd, "/var/tmp/pgforge-packages", s.dir))
	c.Stdin = stdin
	out, err := c.CombinedOutput()
	return string(out), err
}

func (s *streamRemote) Run(_ context.Context, cmd string, _ []byte) (string, error) {
	s.runs = append(s.runs, cmd)
	return "", nil
}

func TestInstallPackagesCopiesTheRepository(t *testing.T) {
	repo := t.TempDir()
	files := map[string][]byte{"Packages": []byte("index\n"), "docker-ce_5%3a29_amd64.deb": bytes.Repeat([]byte{0, '\n', 0xff, 'x'}, 70000), "repodata/empty": {}, "z.deb": []byte("last, no newline")}
	for n, b := range files {
		p := filepath.Join(repo, n)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	r := &streamRemote{dir: filepath.Join(t.TempDir(), "in")}
	if err := installPackages(context.Background(), r, repo, "deb", []string{"docker-ce", "chrony"}); err != nil {
		t.Fatal(err)
	}
	for n, b := range files {
		got, err := os.ReadFile(filepath.Join(r.dir, n))
		if err != nil || !bytes.Equal(got, b) {
			t.Errorf("%s: %d bytes, want %d (%v)", n, len(got), len(b), err)
		}
	}
	if len(r.runs) != 1 || !strings.Contains(r.runs[0], "docker-ce chrony;") || !strings.Contains(r.runs[0], "enable --now docker") {
		t.Fatalf("%q", r.runs)
	}
	if err := installPackages(context.Background(), r, repo, "deb", []string{"x; reboot"}); err == nil {
		t.Fatal("a shell command passed as a package name")
	}
}

func TestInstallable(t *testing.T) {
	docker := []string{"docker-ce", "docker-ce-cli", "containerd.io", "docker-compose-plugin"}
	for _, c := range []struct {
		name string
		ch   doctor.Check
		want int
	}{
		{"no docker", doctor.Check{ID: "docker.engine", Status: doctor.Fail, AutoFix: true, Detail: doctor.DockerMissing, Install: docker}, 4},
		{"old docker stays", doctor.Check{ID: "docker.engine", Status: doctor.Fail, AutoFix: true, Detail: "docker 24.0.1 is older than 29.0", Install: docker}, 0},
		{"compose plugin", doctor.Check{ID: "docker.engine", Status: doctor.Fail, AutoFix: true, Detail: "docker compose plugin missing", Install: docker[3:]}, 1},
		{"tools", doctor.Check{ID: "tools", Status: doctor.Fail, AutoFix: true, Install: []string{"chrony"}}, 1},
		{"passed", doctor.Check{ID: "tools", Status: doctor.Pass, AutoFix: true, Install: []string{"chrony"}}, 0},
		{"removal", doctor.Check{ID: "docker.conflicts", Status: doctor.Fail, AutoFix: true, Remove: []string{"podman"}}, 0},
	} {
		if got := Installable(c.ch); len(got) != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}
