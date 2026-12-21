package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// FileSpec is a file the controller asks the agent to write.
type FileSpec struct {
	Path    string      `json:"path"`
	Mode    fs.FileMode `json:"mode"`
	UID     int         `json:"uid"`
	GID     int         `json:"gid"`
	Content []byte      `json:"content"`
}

// FileResult reports what happened to one file.
type FileResult struct {
	Path    string `json:"path"`
	SHA256  string `json:"sha256"`
	Changed bool   `json:"changed"`
}

// Files writes rendered configuration under an allow-listed root (plan §14:
// "allow-list of paths under /app"). Every replaced file is kept in history so
// the previous version can be restored without the controller.
type Files struct {
	Root    string // usually "/" — tests use a temp dir
	Allowed string // usually "/app/"
	History string // /app/pgforge-agent/data/config-history
	Chown   bool
	Keep    int // versions kept per file
}

func (f *Files) resolve(p string) (string, error) {
	clean := filepath.Clean(p)
	if !filepath.IsAbs(clean) || clean != p || !strings.HasPrefix(clean, f.Allowed) {
		return "", fmt.Errorf("path %q is outside %s", p, f.Allowed)
	}
	return filepath.Join(f.Root, clean), nil
}

// Apply writes files atomically. Unchanged files are left untouched.
func (f *Files) Apply(specs []FileSpec) ([]FileResult, error) {
	// Validate every path before writing anything.
	for _, s := range specs {
		if _, err := f.resolve(s.Path); err != nil {
			return nil, err
		}
	}
	var out []FileResult
	for _, s := range specs {
		target, _ := f.resolve(s.Path)
		sum := sha(s.Content)
		old, err := os.ReadFile(target)
		if err == nil && sha(old) == sum {
			if err := f.fixMeta(target, s); err != nil {
				return out, err
			}
			out = append(out, FileResult{s.Path, sum, false})
			continue
		}
		if err == nil {
			if err := f.archive(s.Path, old); err != nil {
				return out, err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return out, err
		}
		if err := writeAtomic(target, s.Content, s.Mode); err != nil {
			return out, err
		}
		if err := f.fixMeta(target, s); err != nil {
			return out, err
		}
		out = append(out, FileResult{s.Path, sum, true})
	}
	return out, nil
}

func (f *Files) fixMeta(target string, s FileSpec) error {
	if err := os.Chmod(target, s.Mode.Perm()); err != nil {
		return err
	}
	if f.Chown {
		return os.Lchown(target, s.UID, s.GID)
	}
	return nil
}

// archive keeps a timestamped copy of the replaced content and prunes old ones.
func (f *Files) archive(p string, content []byte) error {
	if f.History == "" {
		return nil
	}
	dir := filepath.Join(f.Root, f.History, strings.TrimPrefix(p, "/"))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	name := time.Now().UTC().Format("20060102T150405.000000000Z")
	if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	keep := f.Keep
	if keep <= 0 {
		keep = 10
	}
	for i := 0; i < len(entries)-keep; i++ {
		os.Remove(filepath.Join(dir, entries[i].Name()))
	}
	return nil
}

// Hashes returns the sha256 of each path, or "" if missing (drift detection, §8b.1).
func (f *Files) Hashes(paths []string) (map[string]string, error) {
	out := map[string]string{}
	for _, p := range paths {
		target, err := f.resolve(p)
		if err != nil {
			return nil, err
		}
		b, err := os.ReadFile(target)
		switch {
		case err == nil:
			out[p] = sha(b)
		case errors.Is(err, os.ErrNotExist):
			out[p] = ""
		default:
			return nil, err
		}
	}
	return out, nil
}

func sha(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func writeAtomic(target string, content []byte, mode fs.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(target), ".pgforge-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(mode.Perm()); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), target)
}
