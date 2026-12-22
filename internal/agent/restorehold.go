package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// After an in-place restore the history before it is the way back. The usual
// expiry counts full backups, and the new ones push the old history out within
// days. So nothing expires for a while after a restore.

const (
	keepAfterRestore = 14 * 24 * time.Hour
	// holdMaxUsed is how full the repository's disk may be for that: a full disk stops
	// the backups and the WAL, which is worse.
	holdMaxUsed = 80
)

// undoUntil is until when the history before the newest restore is kept.
func undoUntil(l []PITRTimeline) time.Time {
	var at time.Time
	for _, t := range l {
		if t.Restore && t.Started != nil && t.Started.After(at) {
			at = *t.Started
		}
	}
	if at.IsZero() {
		return at
	}
	return at.Add(keepAfterRestore)
}

// holdExpiry reports whether a backup on repo must not expire older ones.
func (b *Backup) holdExpiry(ctx context.Context, j *render.BackupJobSpec, repo int, now time.Time) bool {
	// The history file of a new timeline reaches both repositories, and only a
	// recent one matters.
	p := &PITR{B: b}
	recent := false
	files, _ := filepath.Glob(filepath.Join(p.archiveDir(j.Stanza, "*"), "*.history"))
	for _, f := range files {
		if fi, err := os.Stat(f); err == nil && now.Sub(fi.ModTime()) < keepAfterRestore {
			recent = true
		}
	}
	if !recent {
		return false
	}
	raw, err := b.InfoRepo(ctx, repo)
	if err != nil {
		return false
	}
	var info []infoStanza
	if json.Unmarshal(raw, &info) != nil {
		return false
	}
	for _, st := range info {
		if st.Name != j.Stanza || len(st.Backup) == 0 {
			continue
		}
		archive := ""
		for _, a := range st.Archive {
			if a.Database.ID == st.newest().Database.ID {
				archive = a.ID
			}
		}
		var segs []walSeg
		var files []historyFile
		if repo == 2 {
			segs, files, err = p.listWALRemote(ctx, 2, j.Stanza, archive)
		} else {
			segs, files, err = p.listWAL(j.Stanza, archive)
		}
		if err != nil {
			return false
		}
		all, err := readTimelines(archive, segs, files, p.history(ctx, repo, j.Stanza))
		if err != nil || !now.Before(undoUntil(all)) {
			return false
		}
		if repo != 2 {
			if u, err := b.statfs(b.path(b.dir() + "/data")); err == nil && u.SizeBytes > 0 && u.AvailBytes*100/u.SizeBytes < 100-holdMaxUsed {
				if b.Log != nil {
					b.Log.Warn("the history before the last restore is not kept: the backup disk is too full")
				}
				return false
			}
		}
		return true
	}
	return false
}
