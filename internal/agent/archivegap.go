package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"time"
)

// ArchiveGap is the state of the archived WAL in one repository, above all
// the WAL that is missing since the newest backup.
// pgBackRest drops WAL when its queue passes archive-push-queue-max and then
// reports success, so PostgreSQL's archiver counters show nothing: only a look
// at the archive tells that a restore to a later point would fail.
type ArchiveGap struct {
	Checked time.Time `json:"checked"`
	Missing int       `json:"missing"`
	First   string    `json:"first,omitempty"`
	// Until is when the last file before the gap arrived: a restore works up
	// to about then.
	Until *time.Time `json:"until,omitempty"`
	// Newest is when the newest WAL file arrived.
	Newest *time.Time `json:"newest,omitempty"`
	// Older are holes before the newest backup: moments in them cannot be restored,
	// and nothing closes them. The oldest hole is first; at most maxOlder.
	Older []ArchiveHole `json:"older,omitempty"`
	// BytesPerDay is what the archive grew per day over the last week, as
	// stored; 0 while there is less than a day of it.
	BytesPerDay int64 `json:"bytes_per_day,omitempty"`
}

// ArchiveHole is WAL that is missing between two backups. A restore reaches
// moments up to From, and again from To on, when the next backup ended.
type ArchiveHole struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

const maxOlder = 10

// older finds, for each backup but the newest one, where the WAL after it breaks
// off before the next backup.
func (g *ArchiveGap) older(backups []infoBackup, newest infoBackup, segs []walSeg) {
	type point struct {
		from uint64
		end  time.Time
	}
	var l []point
	for _, b := range backups {
		_, i, ok := parseSegName(b.Archive.Start)
		if ok && b.Database.ID == newest.Database.ID && b.Timestamp.Stop <= newest.Timestamp.Stop {
			l = append(l, point{i, time.Unix(b.Timestamp.Stop, 0).UTC()})
		}
	}
	slices.SortFunc(l, func(a, b point) int { return cmp.Compare(a.from, b.from) })
	arrived := map[uint64]time.Time{}
	for _, s := range segs {
		if t, ok := arrived[s.index]; !ok || s.mtime.Before(t) {
			arrived[s.index] = s.mtime
		}
	}
	for n := 0; n+1 < len(l) && len(g.Older) < maxOlder; n++ {
		for i := l[n].from; i < l[n+1].from; i++ {
			if _, ok := arrived[i]; ok {
				continue
			}
			from := l[n].end
			if t, ok := arrived[i-1]; ok && t.After(from) && t.Before(l[n+1].end) {
				from = t // not when it waited for the repository and arrived late
			}
			g.Older = append(g.Older, ArchiveHole{from, l[n+1].end})
			break
		}
	}
}

// archiveStatus is the last check of one repository.
type archiveStatus struct {
	tried time.Time
	gap   *ArchiveGap // nil: never succeeded, or no backup yet
}

const (
	// archiveSettle is how long a segment may arrive after a later one:
	// parallel archiving does not keep the order.
	archiveSettle = 10 * time.Minute
	// How often each repository is checked. Listing repo2 costs one request
	// per 1000 files.
	archiveEvery1 = 5 * time.Minute
	archiveEvery2 = 30 * time.Minute
	// How long the agent waits before it takes another backup because of a
	// gap: after a failed backup, and after one it already took for a gap.
	gapRetry  = time.Hour
	gapRepeat = 6 * time.Hour
)

// TriggerGap marks a backup the agent took because WAL is missing.
const TriggerGap = "wal-gap"

// archiveGap compares the archive with the newest backup. ok is false when
// there is no backup to restore from.
func archiveGap(stanza string, info []infoStanza, now time.Time, listWAL func(stanza, archiveID string) ([]walSeg, []historyFile, error), history historyReader) (gap ArchiveGap, ok bool, err error) {
	gap.Checked = now.UTC()
	for _, st := range info {
		if st.Name != stanza || len(st.Backup) == 0 {
			continue
		}
		last, chain := st.newest(), st.Backup
		archive := ""
		for _, a := range st.Archive {
			if a.Database.ID == last.Database.ID {
				archive = a.ID
			}
		}
		if archive == "" {
			return gap, false, nil
		}
		segs, files, err := listWAL(stanza, archive)
		if err != nil {
			return gap, false, err
		}
		gap.Newest, gap.BytesPerDay = archiveGrowth(segs, now)
		// Only the newest timeline counts: WAL that a restore left behind would
		// hide what is missing. Without the history, every segment counts.
		if all, err := readTimelines(archive, segs, files, history); err == nil {
			tl := all[len(all)-1]
			segs = tl.only(segs)
			found := false
			var on []infoBackup
			for _, b := range st.Backup {
				if b.Database.ID != last.Database.ID || !tl.holdsBackup(b.Archive.Start, b.LSN.Stop) {
					continue
				}
				on = append(on, b)
				if !found || b.Timestamp.Stop > last.Timestamp.Stop {
					last, found = b, true
				}
			}
			chain = on
			if !found {
				return gap, false, nil
			}
		}
		_, from, valid := parseSegName(last.Archive.Start)
		if !valid {
			return gap, false, nil
		}
		arrived := map[uint64]time.Time{}
		to := from
		for _, s := range segs {
			if t, ok := arrived[s.index]; !ok || s.mtime.Before(t) {
				arrived[s.index] = s.mtime
			}
			if now.Sub(s.mtime) > archiveSettle && s.index > to {
				to = s.index
			}
		}
		gap.older(chain, last, segs)
		for i := from; i <= to; i++ {
			if _, ok := arrived[i]; ok {
				continue
			}
			if gap.Missing == 0 {
				gap.First = segName("", i)
				if t, ok := arrived[i-1]; ok {
					gap.Until = &t
				}
			}
			gap.Missing++
		}
		return gap, true, nil
	}
	return gap, false, nil
}

// archiveGrowth returns when the newest segment arrived and the bytes per day
// of the last week.
func archiveGrowth(segs []walSeg, now time.Time) (*time.Time, int64) {
	if len(segs) == 0 {
		return nil, 0
	}
	oldest, newest := segs[0].mtime, segs[0].mtime
	var sum int64
	week := now.Add(-7 * 24 * time.Hour)
	for _, s := range segs {
		if s.mtime.Before(oldest) {
			oldest = s.mtime
		}
		if s.mtime.After(newest) {
			newest = s.mtime
		}
		if s.mtime.After(week) {
			sum += s.size
		}
	}
	if oldest.Before(week) {
		oldest = week
	}
	days := now.Sub(oldest).Hours() / 24
	if days < 1 {
		return &newest, 0
	}
	return &newest, int64(float64(sum) / days)
}

// TickArchive runs every minute: it checks the archive of each repository
// when that is due, and takes a backup when WAL is missing.
func (b *Backup) TickArchive(now time.Time) {
	j, err := b.job()
	if err != nil || !b.archiveMu.TryLock() {
		return
	}
	defer b.archiveMu.Unlock()
	repos := []int{1}
	if j.Repo2 != "" {
		repos = append(repos, 2)
	}
	for _, repo := range repos {
		if b.archiveDue(repo, now) {
			b.checkArchive(repo, j.Repo2 != "", j.Stanza, now)
		}
	}
	b.mu.Lock()
	for repo := range b.archive {
		if !slices.Contains(repos, repo) {
			delete(b.archive, repo) // repo2 was removed
		}
	}
	b.mu.Unlock()
	if j.Full == "" && j.Diff == "" && j.Incr == "" {
		return // the schedules are off, or this is a DR site
	}
	for _, repo := range repos {
		if !b.wantsGapBackup(repo, now) {
			continue
		}
		req := BackupRequest{Kind: KindIncr}
		if j.Repo2 != "" {
			req.Repo = repo
		}
		_, err := b.Start(context.Background(), req, TriggerGap)
		if b.Log != nil {
			b.Log.Warn("WAL is missing in the repository: taking a backup, so that point-in-time restore works again", "repo", repo, "err", err)
		}
		return // one at a time; the next minute looks at the other repository
	}
}

// backupRuns are the last backups of a repository. The caller holds b.mu.
func (b *Backup) backupRuns(repo int) []*BackupRun {
	b.loadState()
	m := b.state.Last
	if repo == 2 {
		m = b.state.Repo2
	}
	var l []*BackupRun
	for _, k := range []string{KindFull, KindDiff, KindIncr} {
		if r := m[k]; r != nil && r.Finished != nil {
			l = append(l, r)
		}
	}
	return l
}

// archiveDue: the interval passed, or a backup finished since the last check.
func (b *Backup) archiveDue(repo int, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	a := b.archive[repo]
	every := archiveEvery1
	if repo == 2 {
		every = archiveEvery2
	}
	if a == nil || now.Sub(a.tried) >= every {
		return true
	}
	for _, r := range b.backupRuns(repo) {
		if r.OK && r.Finished.After(a.tried) {
			return true
		}
	}
	return false
}

func (b *Backup) checkArchive(repo int, two bool, stanza string, now time.Time) {
	// The first list of a repository behind a poor link is long (remoteWAL).
	ctx, cancel := context.WithTimeout(context.Background(), map[int]time.Duration{1: 4 * time.Minute, 2: 25 * time.Minute}[repo])
	defer cancel()
	p := &PITR{B: b}
	list := p.listWAL
	if repo == 2 {
		list = func(stanza, archiveID string) ([]walSeg, []historyFile, error) {
			return p.listWALRemote(ctx, 2, stanza, archiveID)
		}
	}
	ask := 0
	if two {
		ask = repo
	}
	var gap ArchiveGap
	var ok bool
	raw, err := b.InfoRepo(ctx, ask)
	if err == nil {
		var info []infoStanza
		if err = json.Unmarshal(raw, &info); err == nil {
			gap, ok, err = archiveGap(stanza, info, now, list, p.history(ctx, repo, stanza))
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.archive == nil {
		b.archive = map[int]*archiveStatus{}
	}
	a := b.archive[repo]
	if a == nil {
		a = &archiveStatus{}
		b.archive[repo] = a
	}
	a.tried = now
	switch {
	case err != nil: // keep the last answer
		if b.Log != nil {
			b.Log.Warn("could not check the WAL archive for gaps", "repo", repo, "err", err)
		}
	case ok:
		a.gap = &gap
	default:
		a.gap = nil
	}
}

// wantsGapBackup: WAL is missing since the newest backup, and later WAL
// arrives again, so the repository is reachable and a new backup closes the gap.
func (b *Backup) wantsGapBackup(repo int, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	a := b.archive[repo]
	running := b.running
	if repo == 2 {
		running = b.running2
	}
	if a == nil || a.gap == nil || a.gap.Missing == 0 || running != "" || b.Hold != nil && b.Hold() {
		return false
	}
	for _, r := range b.backupRuns(repo) {
		switch {
		case r.OK && r.Finished.After(a.gap.Checked):
			return false // the gap was found before this backup
		case !r.OK && now.Sub(*r.Finished) < gapRetry:
			return false
		case r.OK && r.Trigger == TriggerGap && now.Sub(*r.Finished) < gapRepeat:
			return false
		}
	}
	return true
}

func (b *Backup) writeArchiveGap(w io.Writer) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var repos []int
	for repo, a := range b.archive {
		if a.gap != nil {
			repos = append(repos, repo)
		}
	}
	if len(repos) == 0 {
		return
	}
	slices.Sort(repos)
	fmt.Fprint(w, "# HELP pgforge_archive_missing_segments WAL segments missing in the backup repository since the newest backup.\n# TYPE pgforge_archive_missing_segments gauge\n")
	for _, repo := range repos {
		fmt.Fprintf(w, "pgforge_archive_missing_segments{repo=\"%d\"} %d\n", repo, b.archive[repo].gap.Missing)
	}
	fmt.Fprint(w, "# HELP pgforge_archive_newest_timestamp_seconds When the newest WAL segment reached the backup repository.\n# TYPE pgforge_archive_newest_timestamp_seconds gauge\n")
	for _, repo := range repos {
		if t := b.archive[repo].gap.Newest; t != nil {
			fmt.Fprintf(w, "pgforge_archive_newest_timestamp_seconds{repo=\"%d\"} %d\n", repo, t.Unix())
		}
	}
}
