package sshx

import (
	"context"
	"io/fs"
	"os"
	"strings"
	"time"
)

// Host adapts a Remote to doctor.Host so the Prerequisites Doctor runs over
// SSH without copying any binary to the server.
type Host struct {
	R   Remote
	Ctx context.Context
}

func (h Host) ctx() context.Context {
	if h.Ctx != nil {
		return h.Ctx
	}
	return context.Background()
}

// ReadFile reads a remote file.
func (h Host) ReadFile(p string) ([]byte, error) {
	out, err := h.R.Run(h.ctx(), "cat -- "+Quote(p), nil)
	if err != nil {
		return nil, os.ErrNotExist
	}
	return []byte(out), nil
}

type rinfo struct {
	name string
	dir  bool
}

func (r rinfo) Name() string { return r.name }
func (r rinfo) Size() int64  { return 0 }
func (r rinfo) Mode() fs.FileMode {
	if r.dir {
		return fs.ModeDir | 0o755
	}
	return 0o644
}
func (r rinfo) ModTime() time.Time { return time.Time{} }
func (r rinfo) IsDir() bool        { return r.dir }
func (r rinfo) Sys() any           { return nil }

// Stat reports existence and whether the path is a directory.
func (h Host) Stat(p string) (fs.FileInfo, error) {
	out, err := h.R.Run(h.ctx(), "if [ -d "+Quote(p)+" ]; then echo d; elif [ -e "+Quote(p)+" ]; then echo f; else exit 1; fi", nil)
	if err != nil {
		return nil, os.ErrNotExist
	}
	return rinfo{name: p, dir: strings.TrimSpace(out) == "d"}, nil
}

// ReadDir lists a remote directory.
func (h Host) ReadDir(p string) ([]fs.DirEntry, error) {
	out, err := h.R.Run(h.ctx(), "ls -1A -- "+Quote(p), nil)
	if err != nil {
		return nil, os.ErrNotExist
	}
	var es []fs.DirEntry
	for _, n := range strings.Split(strings.TrimSpace(out), "\n") {
		if n != "" {
			es = append(es, fs.FileInfoToDirEntry(rinfo{name: n, dir: true}))
		}
	}
	return es, nil
}

// Run executes a program with quoted arguments.
func (h Host) Run(ctx context.Context, name string, args ...string) (string, error) {
	parts := []string{Quote(name)}
	for _, a := range args {
		parts = append(parts, Quote(a))
	}
	return h.R.Run(ctx, strings.Join(parts, " "), nil)
}

// LookPath reports whether a program is on the remote PATH (including sbin).
func (h Host) LookPath(name string) bool {
	_, err := h.R.Run(h.ctx(), "PATH=$PATH:/usr/sbin:/sbin command -v "+Quote(name), nil)
	return err == nil
}
