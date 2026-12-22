// Package gitops reads cluster.yaml files from a directory or from a local
// git repository (plan §17 item 7). It never talks to a remote: the
// controller polls a repository on its own disk (a mirror pushed to by the
// internal git server, or a bare repository), so no outbound connection is
// needed.
package gitops

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Limits keep a mistaken checkout (a data directory, a huge file) out.
const (
	MaxFiles    = 500
	MaxFileSize = 4 << 20
)

// File is one cluster spec with its path relative to the repository root.
type File struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// IsClusterFile reports whether a path holds a cluster spec: cluster.yaml,
// cluster.yml, or NAME.cluster.yaml / NAME.cluster.yml.
func IsClusterFile(p string) bool {
	b := path.Base(filepath.ToSlash(p))
	return b == "cluster.yaml" || b == "cluster.yml" || strings.HasSuffix(b, ".cluster.yaml") || strings.HasSuffix(b, ".cluster.yml")
}

// ReadDir walks dir (skipping .git and other hidden directories) and returns
// every cluster file, sorted by path.
func ReadDir(dir string) ([]File, error) {
	var out []File
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != dir && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || !IsClusterFile(p) {
			return nil
		}
		if len(out) >= MaxFiles {
			return fmt.Errorf("more than %d cluster files under %s", MaxFiles, dir)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Size() > MaxFileSize {
			return fmt.Errorf("%s is larger than %d bytes", p, MaxFileSize)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		out = append(out, File{Path: filepath.ToSlash(rel), Content: string(b)})
		return nil
	})
	return out, err
}

// Commit identifies the revision a plan was made from.
type Commit struct {
	SHA     string    `json:"sha"`
	Subject string    `json:"subject"`
	Author  string    `json:"author"`
	Time    time.Time `json:"time"`
}

// Short is the abbreviated commit id.
func (c Commit) Short() string {
	if len(c.SHA) > 12 {
		return c.SHA[:12]
	}
	return c.SHA
}

// Repo is a git repository on the local disk (bare or with a work tree).
type Repo struct {
	Dir string
	// Git is the git binary (default "git").
	Git string
}

func (r Repo) run(ctx context.Context, args ...string) ([]byte, error) {
	bin := r.Git
	if bin == "" {
		bin = "git"
	}
	// safe.directory: the controller user may not own the repository.
	full := append([]string{"-c", "safe.directory=*", "-C", r.Dir}, args...)
	cmd := exec.CommandContext(ctx, bin, full...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0", "LC_ALL=C")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return nil, fmt.Errorf("git %s: %s", args[0], msg)
	}
	return out, nil
}

// Head resolves ref (a branch, tag or commit) to a commit.
func (r Repo) Head(ctx context.Context, ref string) (Commit, error) {
	if strings.HasPrefix(ref, "-") {
		return Commit{}, errors.New("invalid ref")
	}
	out, err := r.run(ctx, "log", "-1", "--format=%H%x00%s%x00%an%x00%cI", ref+"^{commit}", "--")
	if err != nil {
		return Commit{}, err
	}
	f := strings.SplitN(strings.TrimRight(string(out), "\n"), "\x00", 4)
	if len(f) != 4 {
		return Commit{}, fmt.Errorf("git log: unexpected output %q", out)
	}
	t, _ := time.Parse(time.RFC3339, f[3])
	return Commit{SHA: f[0], Subject: f[1], Author: f[2], Time: t}, nil
}

// Files returns the cluster files of a commit, sorted by path.
func (r Repo) Files(ctx context.Context, sha string) ([]File, error) {
	out, err := r.run(ctx, "ls-tree", "-r", "-z", "--long", sha)
	if err != nil {
		return nil, err
	}
	var files []File
	for _, ent := range strings.Split(string(out), "\x00") {
		// "<mode> <type> <object> <size>\t<path>"
		meta, p, ok := strings.Cut(ent, "\t")
		if !ok || !IsClusterFile(p) {
			continue
		}
		f := strings.Fields(meta)
		if len(f) != 4 || f[1] != "blob" || f[0] == "120000" {
			continue
		}
		if len(files) >= MaxFiles {
			return nil, fmt.Errorf("more than %d cluster files in %s", MaxFiles, sha)
		}
		var size int
		fmt.Sscan(f[3], &size)
		if size > MaxFileSize {
			return nil, fmt.Errorf("%s is larger than %d bytes", p, MaxFileSize)
		}
		b, err := r.run(ctx, "cat-file", "blob", f[2])
		if err != nil {
			return nil, err
		}
		files = append(files, File{Path: p, Content: string(b)})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	return files, nil
}
