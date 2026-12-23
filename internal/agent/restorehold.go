package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// After an in-place restore the history before it is the way back. The usual
// expiry counts full backups, and the new ones push the old history out within
// days. So nothing expires for a while after a restore.

const (
	keepAfterRestore = 14 * 24 * time.Hour
	// holdMaxUsed is how full the repository's disk may be with the next backup on it:
	// a full disk stops the backups and the WAL, which is worse.
	holdMaxUsed = 80
	// holdMaxFulls is for repo2, whose free space nobody knows: this many times the
	// full backups that the retention keeps.
	holdMaxFulls = 2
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

// nextSize is about what the next backup of kind adds to the repository.
func (s infoStanza) nextSize(kind string) int64 {
	var same, small, full infoBackup
	for _, b := range s.Backup {
		if b.Type == kind && b.Timestamp.Stop >= same.Timestamp.Stop {
			same = b
		}
		if b.Type == KindFull {
			if b.Timestamp.Stop >= full.Timestamp.Stop {
				full = b
			}
		} else if b.Info.Repository.Delta > small.Info.Repository.Delta {
			small = b
		}
	}
	switch {
	case same.Label != "":
		return same.Info.Repository.Delta
	case kind == KindFull:
		return full.Info.Repository.Delta
	}
	return small.Info.Repository.Delta
}

// holdRoom reports whether the repository has room for the next backup without
// expiring anything.
func (b *Backup) holdRoom(st infoStanza, kind string, repo int) bool {
	if repo == 2 {
		fulls := 0
		for _, x := range st.Backup {
			if x.Type == KindFull {
				fulls++
			}
		}
		if kind == KindFull {
			fulls++
		}
		keep := repo2RetentionFull(b.path(b.dir() + "/" + pgbackrestConfPath))
		return keep == 0 || fulls <= holdMaxFulls*keep
	}
	u, err := b.statfs(b.path(b.dir() + "/data"))
	if err != nil || u.SizeBytes == 0 {
		return true
	}
	return u.AvailBytes >= uint64(max(st.nextSize(kind), 0))+u.SizeBytes/100*(100-holdMaxUsed)
}

var repo2RetentionRE = regexp.MustCompile(`(?m)^repo2-retention-full=([0-9]+)\s*$`)

func repo2RetentionFull(conf string) int {
	raw, err := os.ReadFile(conf)
	if err != nil {
		return 0
	}
	m := repo2RetentionRE.FindSubmatch(raw)
	if m == nil {
		return 0
	}
	n, _ := strconv.Atoi(string(m[1]))
	return n
}

// holdExpiry reports whether a backup of kind on repo should not expire older
// ones, and whether there is room for that.
func (b *Backup) holdExpiry(ctx context.Context, j *render.BackupJobSpec, kind string, repo int, now time.Time) (hold, room bool) {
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
		return false, false
	}
	raw, err := b.InfoRepo(ctx, repo)
	if err != nil {
		return false, false
	}
	var info []infoStanza
	if json.Unmarshal(raw, &info) != nil {
		return false, false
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
			return false, false
		}
		all, err := readTimelines(archive, segs, files, p.history(ctx, repo, j.Stanza))
		if err != nil || !now.Before(undoUntil(all)) {
			return false, false
		}
		room = b.holdRoom(st, kind, repo)
		if !room && b.Log != nil {
			b.Log.Warn("the history before the last restore is not kept: the repository has no room for it and the next backup", "repo", max(repo, 1))
		}
		return true, room
	}
	return false, false
}
