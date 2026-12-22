package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

// ArchiveGap is the WAL missing in the repository since the newest backup.
// pgBackRest drops WAL when its queue passes archive-push-queue-max and then
// reports success, so PostgreSQL's archiver counters show nothing: only a look
// at the archive tells that a restore to a later point would fail.
type ArchiveGap struct {
	Checked time.Time
	Missing int
	First   string
}

// archiveSettle is how long a segment may arrive after a later one: parallel
// archiving does not keep the order.
const archiveSettle = 10 * time.Minute

// archiveGap compares the archive with the newest backup. ok is false when
// there is no backup to restore from.
func (p *PITR) archiveGap(stanza string, info []infoStanza, now time.Time) (gap ArchiveGap, ok bool, err error) {
	gap.Checked = now
	for _, st := range info {
		if st.Name != stanza || len(st.Backup) == 0 {
			continue
		}
		last := st.Backup[0]
		for _, b := range st.Backup {
			if b.Timestamp.Stop > last.Timestamp.Stop {
				last = b
			}
		}
		_, from, valid := parseSegName(last.Archive.Start)
		archive := ""
		for _, a := range st.Archive {
			if a.Database.ID == last.Database.ID {
				archive = a.ID
			}
		}
		if !valid || archive == "" {
			return gap, false, nil
		}
		segs, _, err := p.listWAL(stanza, archive)
		if err != nil {
			return gap, false, err
		}
		present := map[uint64]bool{}
		to := from
		for _, s := range segs {
			present[s.index] = true
			if now.Sub(s.mtime) > archiveSettle && s.index > to {
				to = s.index
			}
		}
		for i := from; i <= to; i++ {
			if !present[i] {
				if gap.Missing == 0 {
					gap.First = segName("", i)
				}
				gap.Missing++
			}
		}
		return gap, true, nil
	}
	return gap, false, nil
}

// TickArchive refreshes the gap for the metrics, every five minutes.
func (b *Backup) TickArchive(now time.Time) {
	j, err := b.job()
	if err != nil || now.Minute()%5 != 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	repo := 0
	if j.Repo2 != "" {
		repo = 1
	}
	var gap ArchiveGap
	var ok bool
	raw, err := b.InfoRepo(ctx, repo)
	if err == nil {
		var info []infoStanza
		if err = json.Unmarshal(raw, &info); err == nil {
			gap, ok, err = (&PITR{B: b}).archiveGap(j.Stanza, info, now)
		}
	}
	if err != nil {
		if b.Log != nil {
			b.Log.Warn("could not check the WAL archive for gaps", "err", err)
		}
		return // keep the last answer
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gap = nil; ok {
		b.gap = &gap
	}
}

func (b *Backup) writeArchiveGap(w io.Writer) {
	b.mu.Lock()
	gap := b.gap
	b.mu.Unlock()
	if gap == nil {
		return
	}
	fmt.Fprintf(w, "# HELP pgforge_archive_missing_segments WAL segments missing in the backup repository since the newest backup.\n# TYPE pgforge_archive_missing_segments gauge\npgforge_archive_missing_segments %d\n", gap.Missing)
}
