// Package doctor is the Prerequisites Doctor of plan §5c and the read-only
// checks of the Standards step (§5.1, §5b.5). It runs against a Host, which is
// the local machine for pgforge-check and the agent, and an SSH session during
// bootstrap, so the same checks give the same answers everywhere.
package doctor

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

// Host is the minimal read-only view of a server the checks need.
type Host interface {
	ReadFile(path string) ([]byte, error)
	Stat(path string) (fs.FileInfo, error)
	ReadDir(path string) ([]fs.DirEntry, error)
	// Run executes a program (never a shell string) and returns stdout.
	Run(ctx context.Context, name string, args ...string) (string, error)
	LookPath(name string) bool
}

// Local is the machine the process runs on. Root lets the agent container read
// the host through a bind mount such as /host.
type Local struct{ Root string }

func (l Local) p(path string) string {
	if l.Root == "" || l.Root == "/" {
		return path
	}
	return filepath.Join(l.Root, path)
}

func (l Local) ReadFile(path string) ([]byte, error)       { return os.ReadFile(l.p(path)) }
func (l Local) Stat(path string) (fs.FileInfo, error)      { return os.Stat(l.p(path)) }
func (l Local) ReadDir(path string) ([]fs.DirEntry, error) { return os.ReadDir(l.p(path)) }

func (l Local) LookPath(name string) bool {
	_, err := exec.LookPath(name)
	return err == nil
}

func (l Local) Run(ctx context.Context, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var out bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout = &out
	err := cmd.Run()
	return out.String(), err
}

// ErrNotFound is returned by fake hosts for missing paths.
var ErrNotFound = errors.New("not found")
