package adopt

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/sshx"
)

// localShell runs the remote commands with sh, with /app moved to a temp dir.
type localShell struct{ root string }

func (l localShell) Run(ctx context.Context, cmd string, _ []byte) (string, error) {
	cmd = strings.ReplaceAll(cmd, "/app/", l.root+"/app/")
	out, err := exec.CommandContext(ctx, "sh", "-c", cmd).Output()
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return string(out), &sshx.RunError{Cmd: cmd, Status: ee.ExitCode(), Stderr: string(ee.Stderr)}
	}
	return string(out), err
}

func (localShell) Close() error { return nil }

func TestSSHRemote(t *testing.T) {
	root := t.TempDir()
	s := SSH{R: localShell{root}}
	ctx := context.Background()
	if sts, err := s.States(ctx); err != nil || len(sts) != 0 {
		t.Fatalf("no state dir: %v %v", err, sts)
	}
	dir := filepath.Join(root, StateDir)
	os.MkdirAll(dir, 0o700)
	os.WriteFile(filepath.Join(dir, "main.json"), []byte(`{"cluster":"main","version":5,"spec":"name: main\n"}`), 0o600)
	os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("ignored"), 0o600)
	sts, err := s.States(ctx)
	if err != nil || len(sts) != 1 || sts[0].Version != 5 || sts[0].Spec != "name: main\n" {
		t.Fatalf("%v %+v", err, sts)
	}
	if _, err := s.ReadFile(ctx, "/app/missing it's"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	b, err := s.ReadFile(ctx, StateDir+"/main.json")
	if err != nil || !strings.HasPrefix(string(b), `{"cluster"`) {
		t.Fatalf("%v %q", err, b)
	}
}
