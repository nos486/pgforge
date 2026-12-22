package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Copies of the database taken before another version of the controller opens
// it, so that an update has a way back (pgforge undo-update).

const (
	// CopiesDir holds the copies, inside the state directory.
	CopiesDir   = "before-update"
	dbName      = "pgforge.db"
	versionFile = "version"
	keepCopies  = 3
)

// UpdateCopy is one copy; its name carries the version that wrote it.
type UpdateCopy struct {
	Path    string
	Version string
	Time    time.Time
}

var (
	copyName   = regexp.MustCompile(`^pgforge-(.+)-(\d{8}T\d{6}Z)\.db$`)
	notVersion = regexp.MustCompile(`[^A-Za-z0-9._+-]`)
)

// StateVersion is the version of the controller that last used dir; empty
// when that was a version that did not record it, or none.
func StateVersion(dir string) string {
	b, _ := os.ReadFile(filepath.Join(dir, versionFile))
	return strings.TrimSpace(string(b))
}

func setStateVersion(dir, version string) error {
	p := filepath.Join(dir, versionFile)
	if err := os.WriteFile(p+".tmp", []byte(version+"\n"), 0o600); err != nil {
		return err
	}
	return os.Rename(p+".tmp", p)
}

// CopyBeforeUpdate runs before Open: when another version used dir last, it
// copies the database, keeps the newest three copies and records version. It
// returns the new copy, or nil when none was needed. Without a copy (a full
// disk) the update does not go on.
func CopyBeforeUpdate(ctx context.Context, dir, version string, now time.Time) (*UpdateCopy, error) {
	old := StateVersion(dir)
	if old == version {
		return nil, nil
	}
	var c *UpdateCopy
	if _, err := os.Stat(filepath.Join(dir, dbName)); err == nil {
		if old == "" {
			old = "unknown"
		}
		if c, err = copyDB(ctx, dir, old, now); err != nil {
			return nil, fmt.Errorf("copy of the database before the update: %w", err)
		}
		l, err := UpdateCopies(dir)
		if err != nil {
			return nil, err
		}
		for i := keepCopies; i < len(l); i++ {
			_ = os.Remove(l[i].Path)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return c, setStateVersion(dir, version)
}

func copyDB(ctx context.Context, dir, version string, now time.Time) (*UpdateCopy, error) {
	d := filepath.Join(dir, CopiesDir)
	if err := os.MkdirAll(d, 0o700); err != nil {
		return nil, err
	}
	version = notVersion.ReplaceAllString(version, "_")
	c := &UpdateCopy{Version: version, Time: now.UTC().Truncate(time.Second)}
	c.Path = filepath.Join(d, "pgforge-"+version+"-"+c.Time.Format("20060102T150405Z")+".db")
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, dbName)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	tmp := c.Path + ".tmp"
	_ = os.Remove(tmp)
	if _, err := db.ExecContext(ctx, `VACUUM INTO ?`, tmp); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		return nil, err
	}
	return c, os.Rename(tmp, c.Path)
}

// UpdateCopies lists the copies, newest first.
func UpdateCopies(dir string) ([]UpdateCopy, error) {
	ents, err := os.ReadDir(filepath.Join(dir, CopiesDir))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []UpdateCopy
	for _, e := range ents {
		m := copyName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		t, err := time.Parse("20060102T150405Z", m[2])
		if err != nil {
			continue
		}
		out = append(out, UpdateCopy{Path: filepath.Join(dir, CopiesDir, e.Name()), Version: m[1], Time: t})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.After(out[j].Time) })
	return out, nil
}

// UndoUpdate puts copy c back as the database. The controller must be
// stopped. The present database is kept as a copy of its own first.
func UndoUpdate(ctx context.Context, dir string, c UpdateCopy, now time.Time) (*UpdateCopy, error) {
	cur := StateVersion(dir)
	if cur == "" {
		cur = "unknown"
	}
	kept, err := copyDB(ctx, dir, cur, now)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(c.Path)
	if err != nil {
		return nil, err
	}
	db := filepath.Join(dir, dbName)
	if err := os.WriteFile(db+".undo", b, 0o600); err != nil {
		return nil, err
	}
	// The write-ahead log belongs to the database that goes away.
	for _, s := range []string{"-wal", "-shm"} {
		if err := os.Remove(db + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	if err := os.Rename(db+".undo", db); err != nil {
		return nil, err
	}
	return kept, setStateVersion(dir, c.Version)
}
