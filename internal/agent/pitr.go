package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Point-in-time recovery (plan §11.17). Two targets:
//
//   - a side instance on the repository host: the backup is restored into
//     a separate directory and PostgreSQL runs on 127.0.0.1 next to the
//     repository until an operator drops it. Production is never touched.
//   - in place on one database node: the controller stops every member,
//     this agent restores the node's own data directory, replays WAL to the
//     target in a temporary container and promotes it; Patroni then starts
//     it as the leader of a new timeline.
//
// Both use fixed docker invocations with validated arguments only.

// Recovery target types.
const (
	TargetTime   = "time"
	TargetName   = "name"
	TargetLSN    = "lsn"
	TargetLatest = "latest"
)

// PITRTarget is where recovery stops.
type PITRTarget struct {
	Type string `json:"type"`
	// Time is RFC 3339 (type time).
	Time string `json:"time,omitempty"`
	// Name is a restore point created with pg_create_restore_point (type name).
	Name string `json:"name,omitempty"`
	// LSN is like 0/3000100 (type lsn).
	LSN string `json:"lsn,omitempty"`
	// Set pins the backup set; empty picks the newest one before the target.
	Set string `json:"set,omitempty"`
	// Repo is the repository to restore from: 1, or 2 for backup.repo2. 0
	// means repo1.
	Repo int `json:"repo,omitempty"`
	// Timeline to recover along; 0 lets the pre-check find it. The check answers
	// with a number only when it is not the newest timeline.
	Timeline int `json:"timeline,omitempty"`
	// NamedAt is when the restore point was made (RFC 3339), if known. The
	// repository does not know it, and it decides backup and timeline.
	NamedAt string `json:"named_at,omitempty"`
}

var (
	restorePointRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,63}$`)
	lsnRE          = regexp.MustCompile(`^[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}$`)
	backupLabelRE  = regexp.MustCompile(`^[0-9]{8}-[0-9]{6}F(_[0-9]{8}-[0-9]{6}[DI])?$`)
	stanzaRE       = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// Validate checks the target and returns the parsed time for type time.
func (t PITRTarget) Validate() (time.Time, error) {
	var at time.Time
	switch t.Type {
	case TargetTime:
		v, err := time.Parse(time.RFC3339, t.Time)
		if err != nil {
			return at, fmt.Errorf("time must be RFC 3339, e.g. 2026-12-21T10:30:00Z: %w", err)
		}
		at = v.UTC()
	case TargetName:
		if !restorePointRE.MatchString(t.Name) {
			return at, errors.New("restore point names use letters, digits, '_', '.' and '-' (at most 63)")
		}
	case TargetLSN:
		if !lsnRE.MatchString(t.LSN) {
			return at, errors.New("LSN must look like 0/3000100")
		}
	case TargetLatest:
	default:
		return at, fmt.Errorf("target type must be time, name, lsn or latest, not %q", t.Type)
	}
	if t.Set != "" && !backupLabelRE.MatchString(t.Set) {
		return at, fmt.Errorf("invalid backup set label %q", t.Set)
	}
	if t.Repo < 0 || t.Repo > 2 {
		return at, fmt.Errorf("repo must be 1 or 2, not %d", t.Repo)
	}
	if t.Timeline < 0 || t.Timeline > 1<<30 {
		return at, fmt.Errorf("invalid timeline %d", t.Timeline)
	}
	if t.NamedAt != "" {
		if _, err := time.Parse(time.RFC3339, t.NamedAt); err != nil {
			return at, fmt.Errorf("named_at must be RFC 3339: %w", err)
		}
	}
	return at, nil
}

// ownPointRE matches the restore points PGForge makes itself; they end in
// their time in UTC.
var ownPointRE = regexp.MustCompile(`^(?:pgforge[A-Za-z0-9_.-]*|before_delete)[_-]([0-9]{8})[_-]([0-9]{6})$`)

// moment is when the target was, if that is known.
func (t PITRTarget) moment() (time.Time, bool) {
	switch t.Type {
	case TargetTime:
		at, err := time.Parse(time.RFC3339, t.Time)
		return at.UTC(), err == nil
	case TargetName:
		if at, err := time.Parse(time.RFC3339, t.NamedAt); err == nil {
			return at.UTC(), true
		}
		if m := ownPointRE.FindStringSubmatch(t.Name); m != nil {
			at, err := time.Parse("20060102150405", m[1]+m[2])
			return at, err == nil
		}
	}
	return time.Time{}, false
}

// Moment is when the target was, if that is known.
func (t PITRTarget) Moment() (time.Time, bool) { return t.moment() }

// String describes the target for logs and the audit trail.
func (t PITRTarget) String() string {
	if t.Repo == 2 {
		t.Repo = 0
		return t.String() + " from repo2"
	}
	if tl := t.Timeline; tl > 0 {
		t.Timeline = 0
		return t.String() + " on timeline " + strconv.Itoa(tl)
	}
	switch t.Type {
	case TargetTime:
		return "time " + t.Time
	case TargetName:
		return "restore point " + t.Name
	case TargetLSN:
		return "LSN " + t.LSN
	}
	return "end of the archived WAL"
}

// restoreArgs are the pgbackrest restore options for the target. set is
// the backup set the pre-check picked (always passed so the choice is
// deterministic and matches what the panel showed).
func (t PITRTarget) restoreArgs(set string) []string {
	var a []string
	if t.Repo > 0 {
		a = append(a, "--repo="+strconv.Itoa(t.Repo))
	}
	if set != "" {
		a = append(a, "--set="+set)
	}
	if t.Timeline > 0 {
		a = append(a, "--target-timeline="+strconv.Itoa(t.Timeline))
	}
	switch t.Type {
	case TargetTime:
		at, _ := time.Parse(time.RFC3339, t.Time)
		a = append(a, "--type=time", "--target="+at.UTC().Format("2006-01-02 15:04:05.999999-07"), "--target-action=promote")
	case TargetName:
		a = append(a, "--type=name", "--target="+t.Name, "--target-action=promote")
	case TargetLSN:
		a = append(a, "--type=lsn", "--target="+t.LSN, "--target-action=promote")
	default:
		a = append(a, "--type=default")
	}
	return a
}

// ---- pre-check -------------------------------------------------------------

// PITRBackup is one backup set as the wizard shows it.
type PITRBackup struct {
	Label     string    `json:"label"`
	Type      string    `json:"type"`
	Started   time.Time `json:"started"`
	Stopped   time.Time `json:"stopped"`
	LSNStop   string    `json:"lsn_stop,omitempty"`
	WALStart  string    `json:"wal_start,omitempty"`
	ArchiveID string    `json:"archive_id,omitempty"`
	Size      int64     `json:"size,omitempty"`
}

// PITRWAL summarises the archived WAL the target needs.
type PITRWAL struct {
	ArchiveID string `json:"archive_id,omitempty"`
	First     string `json:"first,omitempty"`
	Last      string `json:"last,omitempty"`
	// Needed is the range replay has to read: from the backup's first
	// segment to the segment that contains the target.
	NeededFrom string   `json:"needed_from,omitempty"`
	NeededTo   string   `json:"needed_to,omitempty"`
	Segments   int      `json:"segments"`
	Gaps       []string `json:"gaps,omitempty"`
	Timelines  []string `json:"timelines,omitempty"`
}

// PITRCheck is the pre-check result: the restorable window, the backup set
// that will be used, and the WAL chain from it to the target.
type PITRCheck struct {
	OK       bool         `json:"ok"`
	Target   PITRTarget   `json:"target"`
	Problems []string     `json:"problems"`
	Warnings []string     `json:"warnings"`
	Backup   *PITRBackup  `json:"backup,omitempty"`
	Backups  []PITRBackup `json:"backups"`
	// Earliest is the end of the oldest backup: nothing before it can be restored.
	Earliest *time.Time `json:"earliest,omitempty"`
	// Latest is when the newest WAL segment reached the repository.
	Latest *time.Time `json:"latest,omitempty"`
	WAL    PITRWAL    `json:"wal"`
	// Timelines of the archive, the newest last.
	Timelines []PITRTimeline `json:"timelines,omitempty"`
	// UndoUntil: older backups are kept until then, so that the last in-place
	// restore can be undone.
	UndoUntil *time.Time `json:"undo_until,omitempty"`
}

// walSegSize is PostgreSQL's default WAL segment size; PGForge never
// changes it at initdb, so 256 segments make one log file.
const walSegSize = 16 << 20

const segsPerLog = 0x100000000 / walSegSize

var walFileRE = regexp.MustCompile(`^([0-9A-F]{8})([0-9A-F]{8})([0-9A-F]{8})-[0-9a-f]{40}(\.[a-z0-9]+)?$`)

type walSeg struct {
	tl    string
	index uint64
	mtime time.Time
	size  int64
}

func segIndex(log, seg uint64) uint64 { return log*segsPerLog + seg }

func segName(tl string, idx uint64) string {
	if tl == "" {
		tl = "00000001"
	}
	return fmt.Sprintf("%s%08X%08X", tl, idx/segsPerLog, idx%segsPerLog)
}

func parseSegName(name string) (tl string, idx uint64, ok bool) {
	if len(name) < 24 {
		return "", 0, false
	}
	log, err1 := strconv.ParseUint(name[8:16], 16, 32)
	seg, err2 := strconv.ParseUint(name[16:24], 16, 32)
	if err1 != nil || err2 != nil || seg >= segsPerLog {
		return "", 0, false
	}
	return name[:8], segIndex(log, seg), true
}

func lsnSegIndex(lsn string) (uint64, bool) {
	hi, lo, ok := strings.Cut(lsn, "/")
	if !ok {
		return 0, false
	}
	h, err1 := strconv.ParseUint(hi, 16, 32)
	l, err2 := strconv.ParseUint(lo, 16, 32)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return (h<<32 | l) / walSegSize, true
}

func lsnLess(a, b string) bool {
	x, ok1 := lsnValue(a)
	y, ok2 := lsnValue(b)
	return ok1 && ok2 && x < y
}

func lsnValue(lsn string) (uint64, bool) {
	hi, lo, ok := strings.Cut(lsn, "/")
	if !ok {
		return 0, false
	}
	h, err1 := strconv.ParseUint(hi, 16, 32)
	l, err2 := strconv.ParseUint(lo, 16, 32)
	return h<<32 | l, err1 == nil && err2 == nil
}

// pgbackrest info --output=json, the fields the check reads.
type infoStanza struct {
	Name    string `json:"name"`
	Archive []struct {
		Database struct {
			ID int `json:"id"`
		} `json:"database"`
		ID  string `json:"id"`
		Min string `json:"min"`
		Max string `json:"max"`
	} `json:"archive"`
	Backup []infoBackup `json:"backup"`
}

type infoBackup struct {
	Label    string `json:"label"`
	Type     string `json:"type"`
	Database struct {
		ID int `json:"id"`
	} `json:"database"`
	Archive struct {
		Start string `json:"start"`
		Stop  string `json:"stop"`
	} `json:"archive"`
	LSN struct {
		Start string `json:"start"`
		Stop  string `json:"stop"`
	} `json:"lsn"`
	Timestamp struct {
		Start int64 `json:"start"`
		Stop  int64 `json:"stop"`
	} `json:"timestamp"`
	// DatabaseRef lists the databases, only when one set is asked for.
	DatabaseRef []struct {
		Name string `json:"name"`
		OID  int64  `json:"oid"`
	} `json:"database-ref"`
	Info struct {
		Size       int64 `json:"size"`
		Repository struct {
			Delta int64 `json:"delta"` // what this backup added to the repository
		} `json:"repository"`
	} `json:"info"`
}

// newest is the backup that finished last; the stanza has at least one.
func (s infoStanza) newest() infoBackup {
	last := s.Backup[0]
	for _, b := range s.Backup {
		if b.Timestamp.Stop > last.Timestamp.Stop {
			last = b
		}
	}
	return last
}

// archiveDir is where the repository host keeps the stanza's WAL.
func (p *PITR) archiveDir(stanza, archiveID string) string {
	return filepath.Join(p.B.Root, p.B.dir(), "data/repo/archive", stanza, archiveID)
}

// listWAL reads the archived segment files of one archive id.
func (p *PITR) listWAL(stanza, archiveID string) ([]walSeg, []historyFile, error) {
	dir := p.archiveDir(stanza, archiveID)
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	var segs []walSeg
	var timelines []historyFile
	for _, e := range ents {
		if !e.IsDir() {
			if strings.HasSuffix(e.Name(), ".history") {
				h := historyFile{tl: strings.TrimSuffix(e.Name(), ".history")}
				if fi, err := e.Info(); err == nil {
					h.mtime = fi.ModTime().UTC()
				}
				timelines = append(timelines, h)
			}
			continue
		}
		files, err := os.ReadDir(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		for _, f := range files {
			m := walFileRE.FindStringSubmatch(f.Name())
			if m == nil {
				continue // .partial, .backup and anything else
			}
			tl, idx, ok := parseSegName(m[1] + m[2] + m[3])
			if !ok {
				continue
			}
			fi, err := f.Info()
			if err != nil {
				continue
			}
			segs = append(segs, walSeg{tl: tl, index: idx, mtime: fi.ModTime().UTC(), size: fi.Size()})
		}
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].index < segs[j].index })
	return segs, timelines, nil
}

// lateArrival is a delay that archive_timeout (5 minutes) does not explain.
const lateArrival = 10 * time.Minute

// lateHole: segments are mapped to time by their arrival. After a cut the
// waiting ones arrive together, so the target can be in any of them. It returns
// the first one missing among them; segs starts with the first that arrived
// after the target.
func lateHole(segs []walSeg, moment time.Time) string {
	if segs[0].mtime.Sub(moment) < lateArrival {
		return ""
	}
	for i := 1; i < len(segs); i++ {
		if segs[i].index > segs[i-1].index+1 {
			return segName("", segs[i-1].index+1)
		}
		if segs[i].mtime.Sub(segs[i-1].mtime) > lateArrival/2 {
			break // from here on they arrived in time again
		}
	}
	return ""
}

// beforeHole is the arrival of the last segment before the late ones.
func beforeHole(segs []walSeg, from, late uint64, b *PITRBackup) time.Time {
	at := b.Stopped
	for _, s := range segs {
		if s.index >= from && s.index < late && s.mtime.After(at) {
			at = s.mtime
		}
	}
	return at
}

// Check runs the pre-checks for a target against the repository.
func (p *PITR) Check(ctx context.Context, t PITRTarget, now time.Time) (*PITRCheck, error) {
	at, err := t.Validate()
	if err != nil {
		return nil, err
	}
	j, err := p.B.job()
	if err != nil {
		return nil, err
	}
	if t.Repo == 2 && j.Repo2 == "" {
		return nil, ErrNoRepo2
	}
	repo := t.Repo
	if repo == 0 && j.Repo2 != "" {
		repo = 1 // never mix both repositories' backups in one answer
	}
	raw, err := p.B.InfoRepo(ctx, repo)
	if err != nil {
		return nil, err
	}
	var info []infoStanza
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, fmt.Errorf("pgbackrest info: %w", err)
	}
	list := p.listWAL
	if repo == 2 {
		list = func(stanza, archiveID string) ([]walSeg, []historyFile, error) {
			return p.listWALRemote(ctx, 2, stanza, archiveID)
		}
	}
	return p.checkWith(t, at, j.Stanza, info, now, list, p.history(ctx, repo, j.Stanza)), nil
}

func (p *PITR) check(t PITRTarget, at time.Time, stanza string, info []infoStanza, now time.Time) *PITRCheck {
	return p.checkWith(t, at, stanza, info, now, p.listWAL, p.history(context.Background(), 1, stanza))
}

func (p *PITR) checkWith(t PITRTarget, at time.Time, stanza string, info []infoStanza, now time.Time,
	listWAL func(stanza, archiveID string) ([]walSeg, []historyFile, error), history historyReader) *PITRCheck {
	res := &PITRCheck{Target: t, Problems: []string{}, Warnings: []string{}, Backups: []PITRBackup{}}
	problem := func(f string, a ...any) { res.Problems = append(res.Problems, fmt.Sprintf(f, a...)) }
	warn := func(f string, a ...any) { res.Warnings = append(res.Warnings, fmt.Sprintf(f, a...)) }
	defer func() { res.OK = len(res.Problems) == 0 }()

	var st *infoStanza
	for i := range info {
		if info[i].Name == stanza {
			st = &info[i]
		}
	}
	if st == nil || len(st.Backup) == 0 {
		problem("the repository has no backup of stanza %s yet", stanza)
		return res
	}
	archiveOf := map[int]string{}
	for _, a := range st.Archive {
		archiveOf[a.Database.ID] = a.ID
	}
	for _, b := range st.Backup {
		res.Backups = append(res.Backups, PITRBackup{
			Label: b.Label, Type: b.Type, Started: time.Unix(b.Timestamp.Start, 0).UTC(), Stopped: time.Unix(b.Timestamp.Stop, 0).UTC(),
			LSNStop: b.LSN.Stop, WALStart: b.Archive.Start, ArchiveID: archiveOf[b.Database.ID], Size: b.Info.Size,
		})
	}
	sort.Slice(res.Backups, func(i, j int) bool { return res.Backups[i].Stopped.Before(res.Backups[j].Stopped) })
	earliest := res.Backups[0].Stopped
	res.Earliest = &earliest

	// The newest archive id holds the current WAL; read it for the window.
	newest := res.Backups[len(res.Backups)-1].ArchiveID
	if t.Type == TargetTime && at.After(now) {
		problem("the target time %s is in the future", at.Format(time.RFC3339))
	}

	// The archive the target is in: of the pinned set, or the newest.
	archive := newest
	for _, b := range res.Backups {
		if b.Label == t.Set {
			archive = b.ArchiveID
		}
	}
	moment, timed := t.moment()
	if t.Set == "" && timed {
		for _, b := range res.Backups { // the last one before the target
			if !b.Stopped.After(moment) {
				archive = b.ArchiveID
			}
		}
	}
	segs, files, listErr := listWAL(stanza, archive)
	// Which timeline: the one asked for, the one of that moment, or the newest.
	var tl *PITRTimeline
	if listErr == nil {
		all, err := readTimelines(archive, segs, files, history)
		switch {
		case err != nil && t.Timeline > 0:
			problem("the timelines of the archive cannot be read: %v", err)
			return res
		case err != nil:
			warn("the timelines of the archive cannot be read, so the newest one is used: %v", err)
		case t.Timeline > 0:
			if tl = findTimeline(all, t.Timeline); tl == nil {
				problem("timeline %d is not in the archive", t.Timeline)
				return res
			}
		case timed:
			tl = timelineAt(all, moment)
		default:
			tl = &all[len(all)-1]
		}
		res.Timelines = all
		if until := undoUntil(all); now.Before(until) {
			res.UndoUntil = &until
		}
		if tl != nil {
			res.Target.Timeline = tl.ID
			if tl.Current {
				res.Target.Timeline = 0 // follow a failover that happens before the restore runs
			} else {
				warn("the target is on timeline %d, which an earlier restore left behind; WAL and backups after that restore are not used", tl.ID)
			}
			for _, x := range all {
				if t.Type == TargetLSN && t.Timeline == 0 && x.ID != tl.ID && x.Restore && lsnLess(x.SwitchLSN, t.LSN) {
					warn("LSN %s is on more than one timeline, because timeline %d began with a restore to an earlier point; timeline %d is used unless you choose another", t.LSN, x.ID, tl.ID)
					break
				}
			}
		}
	}

	// Pick the backup set.
	var pick *PITRBackup
	for i := range res.Backups {
		b := &res.Backups[i]
		if t.Set != "" {
			if b.Label == t.Set {
				pick = b
			}
			continue
		}
		if tl != nil && b.ArchiveID == archive && !tl.holdsBackup(b.WALStart, b.LSNStop) {
			continue
		}
		switch {
		case timed:
			if !b.Stopped.After(moment) {
				pick = b
			}
		case t.Type == TargetLSN:
			if !lsnLess(t.LSN, b.LSNStop) {
				pick = b
			}
		default:
			pick = b
		}
	}
	switch {
	case t.Set != "" && pick == nil:
		problem("backup set %s is not in the repository", t.Set)
		return res
	case pick == nil && timed:
		problem("no backup finished before %s; the earliest restorable time is %s", moment.Format(time.RFC3339), earliest.Format(time.RFC3339))
		return res
	case pick == nil && t.Type != TargetLSN:
		problem("no backup belongs to timeline %d", tl.ID)
		return res
	case pick == nil:
		problem("no backup ends before LSN %s", t.LSN)
		return res
	}
	if t.Set != "" && tl != nil && !tl.holdsBackup(pick.WALStart, pick.LSNStop) {
		problem("backup set %s is not on timeline %d; choose another set or timeline", pick.Label, tl.ID)
	}
	if t.Set != "" && timed && pick.Stopped.After(moment) {
		problem("backup set %s ended at %s, after the target", pick.Label, pick.Stopped.Format(time.RFC3339))
	}
	if t.Set != "" && t.Type == TargetLSN && lsnLess(t.LSN, pick.LSNStop) {
		problem("backup set %s ends at LSN %s, after the target", pick.Label, pick.LSNStop)
	}
	res.Backup = pick
	if pick.ArchiveID != newest {
		warn("backup set %s belongs to an older database system (%s); WAL is checked in that archive", pick.Label, pick.ArchiveID)
	}
	if t.Type == TargetName && !timed {
		warn("PostgreSQL finds a restore point only while it replays: %q has to be newer than this backup, or the restore fails. Choose a backup set from before the restore point if you are not sure", t.Name)
	}
	if listErr != nil {
		problem("cannot read the WAL archive %s: %v", pick.ArchiveID, listErr)
		return res
	}
	res.WAL.ArchiveID = pick.ArchiveID
	for _, f := range files {
		res.WAL.Timelines = append(res.WAL.Timelines, f.tl)
	}
	sort.Strings(res.WAL.Timelines)
	if tl != nil {
		segs = tl.only(segs)
	}
	if len(segs) == 0 {
		problem("the WAL archive %s is empty", pick.ArchiveID)
		return res
	}
	last := segs[len(segs)-1]
	res.WAL.First, res.WAL.Last = segName(segs[0].tl, segs[0].index), segName(last.tl, last.index)
	latest := last.mtime
	for _, s := range segs {
		if s.mtime.After(latest) {
			latest = s.mtime
		}
	}
	res.Latest = &latest

	_, from, ok := parseSegName(pick.WALStart)
	if !ok {
		problem("backup set %s has no WAL start segment", pick.Label)
		return res
	}
	to := last.index
	switch {
	case timed:
		// The segment that contains the target is the first one that
		// reached the repository at or after it.
		found := false
		for i, s := range segs {
			if s.index >= from && !s.mtime.Before(moment) {
				to, found = s.index, true
				if lost := lateHole(segs[i:], moment); lost != "" {
					problem("the WAL of that time reached the repository late, and %s of the same time is missing: whether %s lies before or after the hole is not known. Choose a time before %s, or an LSN", lost, moment.Format(time.RFC3339), beforeHole(segs, from, s.index, res.Backup).Format(time.RFC3339))
				}
				break
			}
		}
		if !found {
			problem("the target %s is after the newest archived WAL (%s); wait for archiving or pick an earlier time", moment.Format(time.RFC3339), latest.Format(time.RFC3339))
		}
	case t.Type == TargetLSN:
		idx, _ := lsnSegIndex(t.LSN)
		if idx > last.index {
			problem("LSN %s is beyond the newest archived WAL %s", t.LSN, res.WAL.Last)
		} else {
			to = idx
		}
	}
	if to < from {
		to = from
	}
	present := map[uint64]bool{}
	for _, s := range segs {
		present[s.index] = true
	}
	res.WAL.NeededFrom, res.WAL.NeededTo = segName("", from), segName("", to)
	var missing []string
	for i := from; i <= to; i++ {
		if !present[i] {
			missing = append(missing, segName("", i))
		} else {
			res.WAL.Segments++
		}
	}
	if len(missing) > 0 {
		shown := missing
		if len(shown) > 10 {
			shown = append(append([]string{}, shown[:10]...), fmt.Sprintf("... %d more", len(missing)-10))
		}
		res.WAL.Gaps = shown
		problem("the WAL chain from backup %s to the target has %d missing segment(s), first %s (timeline digits ignored)", pick.Label, len(missing), missing[0])
	}
	// Gaps after the target do not block this restore but do block later ones.
	var after int
	for i := to + 1; i <= last.index; i++ {
		if !present[i] {
			after++
		}
	}
	if after > 0 {
		warn("%d WAL segment(s) are missing after the target; restores to later points will fail", after)
	}
	if now.Sub(latest) > time.Hour {
		warn("no WAL has reached the repository since %s; check archiving (pgbackrest check)", latest.Format(time.RFC3339))
	}
	return res
}

// ---- runs ------------------------------------------------------------------

// PITR status values.
const (
	PITRRunning = "running"
	PITRReady   = "ready"
	PITRFailed  = "failed"
	PITRDone    = "done"
)

// PITRRun is the state of one side restore or in-place restore.
type PITRRun struct {
	Kind     string     `json:"kind"` // side | in-place
	Target   PITRTarget `json:"target"`
	Set      string     `json:"set,omitempty"`
	Status   string     `json:"status"`
	Started  time.Time  `json:"started"`
	Finished *time.Time `json:"finished,omitempty"`
	Error    string     `json:"error,omitempty"`
	Log      string     `json:"log,omitempty"`
	// Side instance only.
	Port      int    `json:"port,omitempty"`
	Container string `json:"container,omitempty"`
	Summary   string `json:"summary,omitempty"`
	// Step is where the restore is: files, recover or stop.
	Step string `json:"step,omitempty"`
	// RootWAL: the old pg_wal was the WAL mount itself; its files are removed.
	RootWAL bool `json:"root_wal,omitempty"`
	// Progress is read when the status is asked for.
	Progress string `json:"progress,omitempty"`
}

// PITRSideRequest starts a side restore on the repository host.
type PITRSideRequest struct {
	Target PITRTarget `json:"target"`
	Set    string     `json:"set"`
	// Port on 127.0.0.1 of the repository host; 0 is the first free one from 5499.
	Port int `json:"port,omitempty"`
}

// PITRRestoreRequest restores a database node's data directory in place.
// The node has no backup schedule, so the controller sends what it needs.
type PITRRestoreRequest struct {
	Target  PITRTarget `json:"target"`
	Set     string     `json:"set"`
	Stanza  string     `json:"stanza"`
	Image   string     `json:"image"`
	PGMajor int        `json:"pg_major"`
}

// PITR runs point-in-time restores. B supplies the executor, the files
// root, the repository host's schedule (stanza, image) and pgbackrest info.
type PITR struct {
	B *Backup

	mu      sync.Mutex
	side    *PITRRun
	restore *PITRRun
	// What the runs were asked to do, for a restart of the agent.
	sideReq    *PITRSideRequest
	restoreReq *PITRRestoreRequest
	loaded     bool
}

const (
	pitrContainer    = "pgforge-pitr"
	pitrRecoverName  = "pgforge-pitr-recover"
	pitrStatePath    = "/app/pgforge-agent/data/pitr-state.json"
	pgDataHost       = "/app/postgres/data/pgdata"
	pgWALHost        = "/app/postgres/data/wal"
	defaultPITRPort  = 5499
	pitrRecoverLimit = 14 * 24 * time.Hour // the replay of a week of WAL takes days
)

// ErrPITRBusy means a restore is already running on this node.
var ErrPITRBusy = errors.New("a point-in-time restore is already running on this node")

type pitrState struct {
	Side    *PITRRun `json:"side,omitempty"`
	Restore *PITRRun `json:"restore,omitempty"`

	SideRequest    *PITRSideRequest    `json:"side_request,omitempty"`
	RestoreRequest *PITRRestoreRequest `json:"restore_request,omitempty"`
}

func (p *PITR) load() {
	if p.loaded {
		return
	}
	p.loaded = true
	raw, err := os.ReadFile(p.B.path(p.B.own(pitrStatePath)))
	if err != nil {
		return
	}
	var st pitrState
	if json.Unmarshal(raw, &st) == nil {
		p.side, p.restore, p.sideReq, p.restoreReq = st.Side, st.Restore, st.SideRequest, st.RestoreRequest
	}
	// Resume goes on with a restore whose step is known; another run that the
	// agent was restarted in the middle of did not finish.
	for _, r := range []*PITRRun{p.side, p.restore} {
		if r != nil && r.Status == PITRRunning && r.Step == "" {
			now := time.Now().UTC()
			r.Status, r.Finished, r.Error = PITRFailed, &now, "the agent restarted during the restore"
		}
	}
}

func (p *PITR) save() {
	raw, _ := json.MarshalIndent(pitrState{Side: p.side, Restore: p.restore, SideRequest: p.sideReq, RestoreRequest: p.restoreReq}, "", "  ")
	path := p.B.path(p.B.own(pitrStatePath))
	_ = os.MkdirAll(filepath.Dir(path), 0o750)
	tmp := path + ".tmp"
	if os.WriteFile(tmp, raw, 0o640) == nil {
		_ = os.Rename(tmp, path)
	}
}

func copyRun(r *PITRRun) *PITRRun {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}

// SideStatus is the side instance's last run.
func (p *PITR) SideStatus() *PITRRun {
	p.mu.Lock()
	p.load()
	run := copyRun(p.side)
	p.mu.Unlock()
	if run != nil {
		run.Progress = p.progress(run, p.B.own(pitrSideFiles), p.B.own(pitrContainer))
	}
	return run
}

// RestoreStatus is the in-place restore's last run on this node.
func (p *PITR) RestoreStatus() *PITRRun {
	p.mu.Lock()
	p.load()
	run := copyRun(p.restore)
	p.mu.Unlock()
	if run != nil {
		run.Progress = p.progress(run, pitrInPlaceFiles, pitrRecoverName)
	}
	return run
}

// begin claims a slot; slot points to p.side or p.restore.
func (p *PITR) begin(slot **PITRRun, run *PITRRun, keep func()) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.load()
	for _, r := range []*PITRRun{p.side, p.restore} {
		if r != nil && r.Status == PITRRunning {
			return ErrPITRBusy
		}
	}
	if slot == &p.side && p.side != nil && p.side.Status == PITRReady {
		return errors.New("a side instance is still running; drop it first")
	}
	*slot = run
	if keep != nil {
		keep()
	}
	p.save()
	return nil
}

func (p *PITR) finish(run *PITRRun, status string, log string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now().UTC()
	run.Finished, run.Status, run.Log = &now, status, tail(log, 8192)
	if err != nil {
		run.Status, run.Error = PITRFailed, err.Error()
	}
	p.save()
	if p.B.Log != nil {
		p.B.Log.Info("point-in-time restore finished", "kind", run.Kind, "target", run.Target.String(), "status", run.Status, "err", run.Error)
	}
}

// StartSide restores into a side instance on the repository host and
// keeps it running on 127.0.0.1:port. It returns at once; SideStatus follows it.
func (p *PITR) StartSide(req PITRSideRequest) (*PITRRun, error) {
	if _, err := req.Target.Validate(); err != nil {
		return nil, err
	}
	if req.Set != "" && !backupLabelRE.MatchString(req.Set) {
		return nil, fmt.Errorf("invalid backup set label %q", req.Set)
	}
	if req.Port != 0 && (req.Port < 1024 || req.Port > 65535) {
		return nil, errors.New("port must be between 1024 and 65535")
	}
	j, err := p.B.job()
	if err != nil {
		return nil, err
	}
	if req.Target.Repo == 2 && j.Repo2 == "" {
		return nil, ErrNoRepo2
	}
	if req.Target.Repo == 0 && j.Repo2 != "" {
		req.Target.Repo = 1
	}
	if st := p.SideStatus(); st == nil || st.Status != PITRReady { // begin refuses the others
		if req.Port, err = sidePort(req.Port, p.B.own(pitrContainer)); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := p.B.roomForCopy(ctx, j.Stanza, req.Target.Repo, req.Set, 1); err != nil {
			if st == nil || st.Status != PITRRunning {
				freeSidePort(p.B.own(pitrContainer))
			}
			return nil, err
		}
	}
	run := &PITRRun{Kind: "side", Target: req.Target, Set: req.Set, Status: PITRRunning, Step: restoreFiles, Started: time.Now().UTC(), Port: req.Port, Container: p.B.own(pitrContainer)}
	if err := p.begin(&p.side, run, func() { p.sideReq = &req }); err != nil {
		if !errors.Is(err, ErrPITRBusy) { // the running one keeps its port
			freeSidePort(p.B.own(pitrContainer))
		}
		return nil, err
	}
	started := copyRun(run) // before the goroutine can change run
	p.goSide(run, req, false)
	return started, nil
}

func (p *PITR) goSide(run *PITRRun, req PITRSideRequest, resume bool) {
	step := run.Step
	keepSidePort(req.Port, p.B.own(pitrContainer))
	go func() {
		defer working("restore into a side instance")()
		// PostgreSQL has the port itself by then.
		defer freeSidePort(p.B.own(pitrContainer))
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		go p.B.watchRestoreDisk(ctx, cancel, time.NewTicker(restoreTestWatch))
		var log, summary string
		j, err := p.B.job()
		if err == nil {
			log, summary, err = p.runSide(ctx, run, req, j.Stanza, j.Image, j.PGBin, j.RepoPath, step, resume)
		}
		if cause := context.Cause(ctx); err != nil && cause != nil {
			err = cause
		}
		p.mu.Lock()
		run.Summary = summary
		p.mu.Unlock()
		p.finish(run, PITRReady, log, err)
	}()
}

// sidePorts holds the port of every side restore that runs, by its container.
// PostgreSQL listens there only after the files are back, which takes hours
// for a large database, and another cluster of this server can start one
// meanwhile.
var (
	sidePortsMu sync.Mutex
	sidePorts   = map[string]int{}
)

func keepSidePort(port int, owner string) {
	sidePortsMu.Lock()
	defer sidePortsMu.Unlock()
	sidePorts[owner] = port
}

func freeSidePort(owner string) {
	sidePortsMu.Lock()
	defer sidePortsMu.Unlock()
	delete(sidePorts, owner)
}

// sidePort is the port asked for, or the first free one: other clusters can
// have their side instances on the same server. owner keeps it.
func sidePort(want int, owner string) (int, error) {
	sidePortsMu.Lock()
	defer sidePortsMu.Unlock()
	if port := sidePorts[owner]; port != 0 {
		return port, nil // its own restore runs; begin refuses a second one
	}
	taken := map[int]bool{}
	for _, port := range sidePorts {
		taken[port] = true
	}
	from, to := want, want
	if want == 0 {
		from, to = defaultPITRPort, defaultPITRPort+100
	}
	for port := from; port <= to; port++ {
		if taken[port] {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			_ = l.Close()
			sidePorts[owner] = port
			return port, nil
		}
	}
	if want != 0 {
		return 0, fmt.Errorf("port %d is in use on the backup server; choose another one, or leave it empty", want)
	}
	return 0, fmt.Errorf("no port from %d to %d is free on the backup server", from, to)
}

// runSide starts at the step at; with resume its container is there already.
func (p *PITR) runSide(ctx context.Context, run *PITRRun, req PITRSideRequest, stanza, image, pgBin, repoPath, at string, resume bool) (string, string, error) {
	var log strings.Builder
	step := func(format string, a ...any) { fmt.Fprintf(&log, format+"\n", a...) }
	x := p.B.X
	pitrDir, pitrContainer := p.B.dir()+"/data/pitr", p.B.own(pitrContainer)
	dir := p.B.path(pitrDir)
	drop := func() {
		_, _ = x.Exec(context.Background(), "docker", "rm", "-f", p.B.own(pitrSideFiles), pitrContainer)
		_ = os.RemoveAll(dir)
	}
	if !resume {
		drop()
	}
	fail := func(err error) (string, string, error) {
		logs, _ := x.Exec(context.Background(), "sh", "-c", containerLog, "sh", pitrContainer, "400")
		if logs != "" {
			step("postgres log:\n%s", logs)
			err = withServerLog(err, logs)
		}
		drop()
		return log.String(), "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fail(err)
	}
	hba := filepath.Join(dir, "pg_hba.conf")
	// Local socket for docker exec; TCP only from the repository host itself
	// with the restored roles' own passwords.
	if err := os.WriteFile(hba, []byte("local all all trust\nhost all all 127.0.0.1/32 scram-sha-256\n"), 0o600); err != nil {
		return fail(err)
	}
	for _, path := range []string{dir, hba} {
		_ = os.Chown(path, 999, 999)
	}
	mounts := []string{
		"-v", p.B.dir() + "/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"-v", p.B.dir() + "/data/repo:" + repoPath + ":ro",
		"-v", pitrDir + ":/restore",
		"-v", p.B.dir() + "/config/certs:/etc/pgbackrest/certs:ro",
	}
	// The local repo1 needs no network; repo2 is reached over S3.
	network := "none"
	if req.Target.Repo == 2 {
		network = "host"
	}
	started := run.Started
	if at == restoreFiles {
		args := append([]string{"--network", network, "--user", "999:999"}, mounts...)
		args = append(args, image, "pgbackrest", "--stanza="+stanza, "--link-map=pg_wal=/restore/wal", "--log-level-console=detail")
		args = append(args, req.Target.restoreArgs(req.Set)...)
		out, err := p.runFiles(ctx, p.B.own(pitrSideFiles), resume, append(args, "restore"))
		step("restore: %s", strings.TrimSpace(tail(out, 1500)))
		if err != nil {
			return fail(fmt.Errorf("pgbackrest restore failed: %w", err))
		}
		step("restore took %s", time.Since(started).Round(time.Second))
		p.setStep(run, restoreRecover)
		resume = false
	}

	if !resume {
		// Host network so the instance listens on 127.0.0.1 only; archiving is
		// off so it never writes to the repository.
		args := append([]string{"run", "-d", "--name", pitrContainer, "--network", "host", "--user", "999:999", "--restart", "no"}, mounts...)
		args = append(args, image, pgBin+"/postgres", "-D", "/restore/pgdata",
			"-c", "hba_file=/restore/pg_hba.conf", "-c", "listen_addresses=127.0.0.1", "-c", "port="+strconv.Itoa(req.Port),
			"-c", "unix_socket_directories=/restore", "-c", "ssl=off", "-c", "archive_mode=off", "-c", "hot_standby=on",
			"-c", "shared_buffers=256MB", "-c", "huge_pages=off", "-c", "logging_collector=off", "-c", "log_destination=stderr", "-c", "cluster_name="+pitrContainer,
			"-c", "primary_conninfo=", "-c", "primary_slot_name=", "-c", "restore_command="+restoreCommand(stanza, req.Target.Repo))
		if _, err := x.Exec(ctx, "docker", args...); err != nil {
			return fail(fmt.Errorf("could not start PostgreSQL on the restored data: %w", err))
		}
	}
	psql := func(q string) (string, error) {
		return x.Exec(ctx, "docker", "exec", pitrContainer, pgBin+"/psql", "-h", "/restore", "-p", strconv.Itoa(req.Port), "-U", "postgres", "-d", "postgres", "-X", "-A", "-t", "-c", q)
	}
	if err := waitPromoted(ctx, x, pitrContainer, psql, pitrRecoverLimit); err != nil {
		return fail(err)
	}
	out, err := psql("SELECT count(*) || ' databases, ' || pg_size_pretty(sum(pg_database_size(oid))) FROM pg_database WHERE datallowconn")
	if err != nil {
		return fail(fmt.Errorf("sanity query failed: %w", err))
	}
	summary := strings.TrimSpace(out)
	step("recovered and promoted after %s: %s", time.Since(started).Round(time.Second), summary)
	step("connect on the repository host: docker exec -it %s psql -h /restore -p %d -U postgres", pitrContainer, req.Port)
	return log.String(), summary, nil
}

// noContainer reports whether docker inspect failed because there is no such
// container, and not because Docker did not answer.
func noContainer(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "no such")
}

// errStopped is all that waitPromoted knows; withServerLog tells more.
var errStopped = errors.New("PostgreSQL stopped during recovery (target not found, or WAL missing)")

// withServerLog replaces the guess in errStopped by what PostgreSQL wrote before
// it stopped, such as a port that is in use.
func withServerLog(err error, logs string) error {
	if !errors.Is(err, errStopped) {
		return err
	}
	var why []string
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, "LOG:  could not ") {
			_, l, _ = strings.Cut(l, "LOG:  ")
		} else if _, m, ok := strings.Cut(l, "FATAL:  "); ok {
			l = m
		} else {
			continue
		}
		if l = strings.TrimSpace(l); !slices.Contains(why, l) {
			why = append(why, l)
		}
	}
	if len(why) == 0 {
		return err
	}
	return fmt.Errorf("PostgreSQL stopped during recovery: %s", tail(strings.Join(why[max(0, len(why)-3):], "; "), 600))
}

// waitPromoted polls until PostgreSQL in container left recovery.
var waitPromoted = func(ctx context.Context, x Executor, container string, psql func(string) (string, error), limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for {
		out, err := psql("SELECT pg_is_in_recovery()")
		if err == nil && strings.TrimSpace(out) == "f" {
			return nil
		}
		running, err := x.Exec(ctx, "docker", "inspect", "-f", "{{.State.Running}}", container)
		if strings.TrimSpace(running) == "false" {
			return errStopped
		}
		if noContainer(err) {
			return fmt.Errorf("the container %s is gone: somebody removed it during the recovery", container)
		}
		if time.Now().After(deadline) {
			return errors.New("recovery did not finish in time")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

// DropSide stops and removes the side instance and its data.
func (p *PITR) DropSide(ctx context.Context) error {
	p.mu.Lock()
	p.load()
	if p.side != nil && p.side.Status == PITRRunning {
		p.mu.Unlock()
		return ErrPITRBusy
	}
	p.mu.Unlock()
	if _, err := p.B.X.Exec(ctx, "docker", "rm", "-f", p.B.own(pitrContainer)); err != nil && !strings.Contains(err.Error(), "No such container") {
		return err
	}
	if err := os.RemoveAll(p.B.path(p.B.dir() + "/data/pitr")); err != nil {
		return err
	}
	p.mu.Lock()
	if p.side != nil {
		p.side.Status = "dropped"
		p.save()
	}
	p.mu.Unlock()
	return nil
}

// ---- in place (database node) ----------------------------------------------

// postgresStopped reports whether the postgres container is down and left
// no postmaster.pid behind (a clean shutdown).
func (p *PITR) postgresStopped(ctx context.Context) error {
	if err := p.postgresDown(ctx); err != nil {
		return err
	}
	if _, err := os.Stat(p.B.path(filepath.Join(pgDataHost, "postmaster.pid"))); err == nil {
		return errors.New("postmaster.pid is still present: PostgreSQL did not shut down cleanly")
	}
	return nil
}

// postgresDown reports whether the postgres container is down.
func (p *PITR) postgresDown(ctx context.Context) error {
	out, err := p.B.X.Exec(ctx, "docker", "inspect", "-f", "{{.State.Running}}", "postgres")
	if err == nil && strings.TrimSpace(out) == "true" {
		return errors.New("the postgres container is still running")
	}
	return nil
}

// StopPostgres stops Patroni and PostgreSQL on this node (the pgBackRest
// TLS server keeps running) and confirms a clean shutdown.
func (p *PITR) StopPostgres(ctx context.Context) error {
	ctx, cancel := whole(ctx)
	defer cancel()
	// The checkpoint at the shutdown is short after this one.
	_, _ = p.B.X.Exec(ctx, "docker", "exec", "-u", "postgres", "postgres", "psql", "-X", "-c", "CHECKPOINT")
	if _, err := p.B.X.Exec(ctx, "docker", composeArgs("postgres", "stop", "-t", "1800", "postgres")...); err != nil {
		return err
	}
	return p.postgresStopped(ctx)
}

// StartRestore restores this node's data directory to the target, replays
// WAL in a temporary container until promotion and shuts it down cleanly.
// Patroni is started afterwards by the controller.
func (p *PITR) StartRestore(ctx context.Context, req PITRRestoreRequest) (*PITRRun, error) {
	if _, err := req.Target.Validate(); err != nil {
		return nil, err
	}
	if !backupLabelRE.MatchString(req.Set) {
		return nil, fmt.Errorf("invalid backup set label %q", req.Set)
	}
	if !stanzaRE.MatchString(req.Stanza) {
		return nil, fmt.Errorf("invalid stanza %q", req.Stanza)
	}
	if !imageRefRE.MatchString(req.Image) {
		return nil, fmt.Errorf("invalid image %q", req.Image)
	}
	if req.PGMajor < 13 || req.PGMajor > 99 {
		return nil, fmt.Errorf("invalid PostgreSQL major %d", req.PGMajor)
	}
	p.mu.Lock()
	p.load()
	again := p.restore != nil && p.restore.Kind == "in-place" && p.restore.Status == PITRFailed
	step := restoreFiles
	if p.recoverable(req) {
		step = restoreRecover
	}
	link, _ := os.Readlink(p.B.path(pgDataHost + "/pg_wal"))
	rootWAL := link == walMountContainer || again && p.restore.RootWAL
	p.mu.Unlock()
	if err := p.freeData(ctx); err != nil {
		return nil, fmt.Errorf("stop PostgreSQL first: %w", err)
	}
	run := &PITRRun{Kind: "in-place", Target: req.Target, Set: req.Set, Status: PITRRunning, Step: step, RootWAL: rootWAL, Started: time.Now().UTC()}
	if err := p.begin(&p.restore, run, func() { p.restoreReq = &req }); err != nil {
		return nil, err
	}
	started := copyRun(run) // before the goroutine can change run
	p.goInPlace(run, req, false)
	return started, nil
}

func (p *PITR) goInPlace(run *PITRRun, req PITRRestoreRequest, resume bool) {
	step := run.Step
	go func() {
		defer working("restore in place")()
		log, err := p.inPlace(context.Background(), run, req, step, resume)
		p.finish(run, PITRDone, log, err)
	}()
}

// inPlace starts at the step at; with resume its container is there already.
func (p *PITR) inPlace(ctx context.Context, run *PITRRun, req PITRRestoreRequest, at string, resume bool) (string, error) {
	var log strings.Builder
	step := func(format string, a ...any) { fmt.Fprintf(&log, format+"\n", a...) }
	x := p.B.X
	pgBin := fmt.Sprintf("/usr/lib/postgresql/%d/bin", req.PGMajor)
	// The same mounts as the postgres service, so restored symlinks
	// (pg_wal) and Patroni's postgresql.conf paths resolve.
	mounts := []string{
		"-v", "/app/postgres/config:/etc/patroni:ro",
		"-v", pgDataHost + ":/var/lib/postgresql/data/pgdata",
		"-v", pgWALHost + ":/var/lib/postgresql/wal",
		"-v", "/app/pgbackrest/config:/etc/pgbackrest:ro",
		"-v", "/app/pgbackrest/data/spool:/var/spool/pgbackrest",
		"-v", "/app/pgbackrest/logs:/var/log/pgbackrest",
		"-e", "PGBACKREST_CONFIG=/etc/pgbackrest/pgbackrest.conf",
	}
	started := run.Started
	if at == restoreFiles {
		args := append([]string{"--network", "host", "--user", "999:999"}, mounts...)
		// The link is not restored by itself: pg_wal would become a directory on the data disk.
		args = append(args, req.Image, "pgbackrest", "--stanza="+req.Stanza, "--delta", "--link-map=pg_wal="+walTarget(p.B.Root, req.PGMajor), "--log-level-console=detail")
		args = append(args, req.Target.restoreArgs(req.Set)...)
		out, err := p.runFiles(ctx, pitrInPlaceFiles, resume, append(args, "restore"))
		step("restore: %s", strings.TrimSpace(tail(out, 1500)))
		if err != nil {
			return log.String(), fmt.Errorf("pgbackrest restore failed: %w", err)
		}
		step("restore took %s", time.Since(started).Round(time.Second))
		if run.RootWAL {
			step("removed %d WAL files of the old data", removeRootWAL(p.B.Root))
		}
		p.setStep(run, restoreRecover)
		at, resume = restoreRecover, false
	} else if !resume {
		step("the backup is copied already; the replay goes on from where it stopped")
	}

	psql := func(q string) (string, error) {
		return x.Exec(ctx, "docker", "exec", pitrRecoverName, pgBin+"/psql", "-h", "/tmp", "-U", "postgres", "-d", "postgres", "-X", "-A", "-t", "-c", q)
	}
	if at == restoreRecover {
		if !resume {
			_, _ = x.Exec(context.Background(), "docker", "rm", "-f", pitrRecoverName)
			// Socket only; archiving stays as configured so the new timeline's
			// history file and first segments reach the repository.
			args := append([]string{"run", "-d", "--name", pitrRecoverName, "--network", "host", "--user", "999:999", "--restart", "no"}, mounts...)
			args = append(args, req.Image, pgBin+"/postgres", "-D", "/var/lib/postgresql/data/pgdata",
				"-c", "listen_addresses=", "-c", "unix_socket_directories=/tmp", "-c", "hot_standby=off",
				"-c", "logging_collector=off", "-c", "log_destination=stderr",
				"-c", "cluster_name="+pitrRecoverName, "-c", "primary_conninfo=", "-c", "primary_slot_name=",
				"-c", "restore_command="+restoreCommand(req.Stanza, req.Target.Repo))
			if _, err := x.Exec(ctx, "docker", args...); err != nil {
				return log.String(), fmt.Errorf("could not start PostgreSQL for recovery: %w", err)
			}
		}
		if err := waitPromoted(ctx, x, pitrRecoverName, psql, pitrRecoverLimit); err != nil {
			logs, _ := x.Exec(context.Background(), "sh", "-c", containerLog, "sh", pitrRecoverName, "400")
			step("postgres log:\n%s", logs)
			_, _ = x.Exec(context.Background(), "docker", "stop", "-t", "600", pitrRecoverName)
			_, _ = x.Exec(context.Background(), "docker", "rm", "-f", pitrRecoverName)
			return log.String(), withServerLog(err, logs)
		}
		tl, _ := psql("SELECT timeline_id FROM pg_control_checkpoint()")
		_, _ = psql("CHECKPOINT")
		step("recovered and promoted after %s, timeline %s", time.Since(started).Round(time.Second), strings.TrimSpace(tl))
		p.setStep(run, restoreStop)
	}
	// A clean shutdown leaves no postmaster.pid, which Patroni needs to start
	// it as the leader.
	if _, err := x.Exec(ctx, "docker", "stop", "-t", "1800", pitrRecoverName); err != nil && !strings.Contains(err.Error(), "No such container") {
		return log.String(), fmt.Errorf("could not stop the recovery instance: %w", err)
	}
	_, _ = x.Exec(context.Background(), "docker", "rm", "-f", pitrRecoverName)
	if _, err := os.Stat(p.B.path(filepath.Join(pgDataHost, "postmaster.pid"))); err == nil {
		return log.String(), errors.New("the recovery instance did not shut down cleanly")
	}
	step("recovery instance stopped cleanly; Patroni can start the node")
	return log.String(), nil
}

// RestorePoint runs pg_create_restore_point on this node (the primary) and
// switches WAL so the point reaches the repository at once.
func (o *Ops) RestorePoint(ctx context.Context, name string) (string, error) {
	if !restorePointRE.MatchString(name) {
		return "", errors.New("restore point names use letters, digits, '_', '.' and '-' (at most 63)")
	}
	out, err := o.psql(ctx, "postgres", "SELECT pg_create_restore_point("+quoteLiteral(name)+")")
	if err != nil {
		return "", err
	}
	lsn := strings.TrimSpace(out)
	if lsn == "" {
		return "", errors.New("pg_create_restore_point returned nothing")
	}
	if _, err := o.psql(ctx, "postgres", "SELECT pg_switch_wal()"); err != nil {
		return lsn, fmt.Errorf("restore point %s created at %s, but the WAL switch failed: %w", name, lsn, err)
	}
	return lsn, nil
}
