package agent

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Timelines. Every promotion starts a new timeline: a failover continues the
// old one, and a point-in-time restore leaves the rest of the old one behind.
// By default PostgreSQL recovers along the newest timeline, which is wrong
// for a target on a part that was left behind, such as the restore point made
// before an earlier restore.

// historyFile is <timeline>.history in the archive.
type historyFile struct {
	tl    string
	mtime time.Time // when the timeline began
}

type historyReader func(archiveID, tl string) (string, error)

// PITRTimeline is one timeline of the archive, as the wizard shows it.
type PITRTimeline struct {
	ID      int        `json:"id"`
	Parent  int        `json:"parent,omitempty"`
	Started *time.Time `json:"started,omitempty"`
	// SwitchLSN is where it left its parent.
	SwitchLSN string `json:"switch_lsn,omitempty"`
	// Restore: it began with a point-in-time restore, not with a failover.
	Restore bool   `json:"restore,omitempty"`
	Reason  string `json:"reason,omitempty"`
	// Current is the one the cluster is on.
	Current bool `json:"current,omitempty"`

	path []pathPart
}

// pathPart is the part of a timeline that a recovery reads: from the segment
// it starts in up to, but without, the one where the next timeline starts.
// The WAL of that segment before the switch is in the next timeline's copy too.
type pathPart struct {
	tl       string
	from, to uint64
	end      string // LSN of the switch; "" on the last part
}

func tlName(id int) string { return fmt.Sprintf("%08X", id) }

func tlID(name string) int {
	n, _ := strconv.ParseUint(name, 16, 31)
	return int(n)
}

const noSegLimit = ^uint64(0)

func historyLines(raw string) []string {
	var out []string
	for _, l := range strings.Split(raw, "\n") {
		if l = strings.TrimSpace(l); l != "" && l[0] != '#' {
			out = append(out, l)
		}
	}
	return out
}

// parseHistory reads a history file: one line for each ancestor, the oldest first.
func parseHistory(id int, raw string) (PITRTimeline, error) {
	t := PITRTimeline{ID: id}
	from := uint64(0)
	for _, l := range historyLines(raw) {
		f := strings.SplitN(l, "\t", 3)
		if len(f) < 2 {
			return t, fmt.Errorf("unexpected line %q in %s.history", l, tlName(id))
		}
		parent, err := strconv.Atoi(strings.TrimSpace(f[0]))
		seg, ok := lsnSegIndex(strings.TrimSpace(f[1]))
		if err != nil || !ok || parent >= id {
			return t, fmt.Errorf("unexpected line %q in %s.history", l, tlName(id))
		}
		t.Parent, t.SwitchLSN, t.Reason = parent, strings.TrimSpace(f[1]), ""
		if len(f) == 3 {
			t.Reason = strings.TrimSpace(f[2])
		}
		t.path = append(t.path, pathPart{tlName(parent), from, seg, t.SwitchLSN})
		from = seg
	}
	if len(t.path) == 0 {
		return t, fmt.Errorf("%s.history is empty", tlName(id))
	}
	// PostgreSQL writes this for a promotion without a target: a failover, a
	// switchover, or a restore to the end of the WAL. None leaves WAL behind.
	t.Restore = !strings.Contains(t.Reason, "no recovery target specified")
	t.path = append(t.path, pathPart{tlName(id), from, noSegLimit, ""})
	return t, nil
}

// readTimelines returns the timelines of an archive, by number.
func readTimelines(archiveID string, segs []walSeg, files []historyFile, read historyReader) ([]PITRTimeline, error) {
	out := []PITRTimeline{{ID: 1, path: []pathPart{{tlName(1), 0, noSegLimit, ""}}}}
	raws := map[int]string{}
	for _, f := range files {
		id := tlID(f.tl)
		if id < 2 {
			continue
		}
		raw, err := read(archiveID, f.tl)
		if err != nil {
			return nil, fmt.Errorf("cannot read %s.history: %w", f.tl, err)
		}
		t, err := parseHistory(id, raw)
		if err != nil {
			return nil, err
		}
		started := f.mtime
		t.Started = &started
		out = append(out, t)
		raws[id] = raw
	}
	// A repository that was added later has no history files of older timelines.
	// The newer ones begin with the same lines.
	for _, t := range slices.Clone(out) {
		lines := historyLines(raws[t.ID])
		for i := 1; i < len(lines); i++ {
			id, err := strconv.Atoi(strings.TrimSpace(strings.SplitN(lines[i], "\t", 2)[0]))
			if err != nil || findTimeline(out, id) != nil {
				continue
			}
			old, err := parseHistory(id, strings.Join(lines[:i], "\n"))
			if err != nil {
				return nil, err
			}
			out = append(out, old)
		}
	}
	slices.SortFunc(out, func(a, b PITRTimeline) int { return a.ID - b.ID })
	newest := &out[len(out)-1]
	newest.Current = true
	for _, s := range segs {
		if tlID(s.tl) > newest.ID {
			return nil, fmt.Errorf("the archive has WAL of timeline %d and no %s.history", tlID(s.tl), s.tl)
		}
	}
	return out, nil
}

func findTimeline(l []PITRTimeline, id int) *PITRTimeline {
	for i := range l {
		if l[i].ID == id {
			return &l[i]
		}
	}
	return nil
}

// timelineAt is the timeline that a recovery to a moment has to follow: the one the
// cluster was on then, and on through every failover after it, because the
// last WAL before a failover is only in the first segment of the next timeline.
func timelineAt(l []PITRTimeline, at time.Time) *PITRTimeline {
	cur := 0
	for i := range l {
		if l[i].Started == nil || !l[i].Started.After(at) {
			cur = i
		}
	}
	for i := cur + 1; i < len(l); i++ {
		if l[i].Parent == l[cur].ID && !l[i].Restore {
			cur = i
		}
	}
	return &l[cur]
}

// holds reports whether a recovery along t reads this segment.
func (t *PITRTimeline) holds(s walSeg) bool {
	for _, p := range t.path {
		if p.tl == s.tl {
			return s.index >= p.from && s.index < p.to
		}
	}
	return false
}

// holdsBackup reports whether a backup lies on t: it starts on one of its
// parts and ends before the cluster left that part.
func (t *PITRTimeline) holdsBackup(walStart, lsnStop string) bool {
	tl, _, ok := parseSegName(walStart)
	if !ok {
		return false
	}
	for _, p := range t.path {
		if p.tl == tl {
			return p.end == "" || !lsnLess(p.end, lsnStop)
		}
	}
	return false
}

// only keeps the segments that a recovery along t reads.
func (t *PITRTimeline) only(segs []walSeg) []walSeg {
	var out []walSeg
	for _, s := range segs {
		if t.holds(s) {
			out = append(out, s)
		}
	}
	return out
}

// history returns a reader of history files. They never change, so each is
// read once.
func (p *PITR) history(ctx context.Context, repo int, stanza string) historyReader {
	return func(archiveID, tl string) (string, error) {
		if !stanzaRE.MatchString(stanza) || !repoLsArchiveIDRE.MatchString(archiveID) || len(tl) != 8 || tlID(tl) == 0 {
			return "", fmt.Errorf("invalid stanza %q, archive id %q or timeline %q", stanza, archiveID, tl)
		}
		key := fmt.Sprintf("%d/%s/%s/%s", max(repo, 1), stanza, archiveID, tl)
		b := p.B
		b.mu.Lock()
		raw, ok := b.histories[key]
		b.mu.Unlock()
		if ok {
			return raw, nil
		}
		raw, err := b.X.Exec(ctx, "docker", "exec", b.project(), "pgbackrest", "--stanza="+stanza, "--repo="+strconv.Itoa(max(repo, 1)),
			"repo-get", "archive/"+stanza+"/"+archiveID+"/"+tl+".history")
		if err != nil {
			return "", err
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.histories == nil {
			b.histories = map[string]string{}
		}
		b.histories[key] = raw
		return raw, nil
	}
}
