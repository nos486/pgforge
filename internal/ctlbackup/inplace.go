package ctlbackup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

// Restoring from the panel of a new controller: the running controller only
// unpacks and checks the archive (Stage) and restarts; the state directory,
// which is a mount point and cannot be renamed, changes at the next start,
// before anything has it open (FinishRestore).

const (
	restoreDir  = ".restore"
	readyFile   = "ready"
	movedFile   = "old-moved"
	asidePrefix = "pre-restore-"
)

// Stage restores an archive next to the present state of dataDir and marks
// it for the next start. edit may change the restored state first.
func Stage(ctx context.Context, sealed []byte, k Key, dataDir, actor string, edit func(dir string) error) (*RestoreResult, error) {
	d := filepath.Join(dataDir, restoreDir)
	if err := os.RemoveAll(d); err != nil {
		return nil, err
	}
	fail := func(err error) (*RestoreResult, error) {
		_ = os.RemoveAll(d)
		return nil, err
	}
	res, err := Restore(ctx, sealed, k, RestoreOptions{DataDir: filepath.Join(d, "new"), Actor: actor})
	if err != nil {
		return fail(err)
	}
	if edit != nil {
		if err := edit(filepath.Join(d, "new")); err != nil {
			return fail(err)
		}
	}
	if err := os.WriteFile(filepath.Join(d, readyFile), nil, 0o600); err != nil {
		return fail(err)
	}
	return res, nil
}

// FinishRestore puts a staged state in place and returns the folder with the
// previous one; empty when nothing was staged. Interrupted, it goes on at the
// next start.
func FinishRestore(dataDir string, now time.Time) (string, error) {
	d := filepath.Join(dataDir, restoreDir)
	moved := filepath.Join(d, movedFile)
	if _, err := os.Stat(filepath.Join(d, readyFile)); err == nil {
		// The folder's name is kept in the mark, for a second attempt.
		b, err := os.ReadFile(filepath.Join(d, readyFile))
		if err != nil {
			return "", err
		}
		aside := string(b)
		if aside == "" {
			aside = asidePrefix + now.UTC().Format("20060102T150405Z")
			if err := writeFile(filepath.Join(d, readyFile), []byte(aside), 0o600); err != nil {
				return "", err
			}
		}
		if err := os.MkdirAll(filepath.Join(dataDir, aside), 0o700); err != nil {
			return "", err
		}
		ents, err := os.ReadDir(dataDir)
		if err != nil {
			return "", err
		}
		for _, e := range ents {
			n := e.Name()
			// The bundles and their keys belong to this server's installation.
			if n == restoreDir || n == "bundles" || n == "bundle-keys" || n == store.CopiesDir || strings.HasPrefix(n, asidePrefix) {
				continue
			}
			if err := os.Rename(filepath.Join(dataDir, n), filepath.Join(dataDir, aside, n)); err != nil {
				return "", err
			}
		}
		if err := os.Rename(filepath.Join(d, readyFile), moved); err != nil {
			return "", err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	b, err := os.ReadFile(moved)
	if errors.Is(err, os.ErrNotExist) {
		// Nothing staged, or an archive that was never completed.
		return "", os.RemoveAll(d)
	}
	if err != nil {
		return "", err
	}
	if err := moveInto(filepath.Join(d, "new"), dataDir); err != nil {
		return "", err
	}
	return filepath.Join(dataDir, string(b)), os.RemoveAll(d)
}

// moveInto moves the entries of src into dst; folders that exist are merged.
func moveInto(src, dst string) error {
	ents, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, e := range ents {
		from, to := filepath.Join(src, e.Name()), filepath.Join(dst, e.Name())
		if fi, err := os.Stat(to); err == nil && fi.IsDir() && e.IsDir() {
			if err := moveInto(from, to); err != nil {
				return err
			}
			continue
		}
		if err := os.Rename(from, to); err != nil {
			return err
		}
	}
	return nil
}
