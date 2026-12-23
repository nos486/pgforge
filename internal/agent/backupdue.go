package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/render"
)

// A scheduled backup that found another one running, failed, or fell into a
// time when the agent was down is made up for. Without this a full backup
// that a link cut stops waits a whole week.

// TriggerRetry marks a backup that makes up for a scheduled one.
const TriggerRetry = "retry"

// retryAfter is the wait after each failure in a row. After the last one the
// next scheduled time is the next try.
var retryAfter = []time.Duration{10 * time.Minute, 30 * time.Minute, time.Hour, 2 * time.Hour, 4 * time.Hour, 4 * time.Hour, 4 * time.Hour, 4 * time.Hour}

// ScheduleSeen is since when the agent knows a schedule: one that is new or was
// changed owes nothing for the time before.
type ScheduleSeen struct {
	Expr  string    `json:"expr"`
	Since time.Time `json:"since"`
}

// stronger are the kinds that also do for kind, itself included.
func stronger(kind string) []string {
	all := []string{KindFull, KindDiff, KindIncr}
	return all[:slices.Index(all, kind)+1]
}

func (b *Backup) seeSchedules(j *render.BackupJobSpec, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.loadState()
	changed := false
	for kind, expr := range map[string]string{KindFull: j.Full, KindDiff: j.Diff, KindIncr: j.Incr} {
		if b.state.Seen[kind].Expr == expr {
			continue
		}
		if b.state.Seen == nil {
			b.state.Seen = map[string]ScheduleSeen{}
		}
		b.state.Seen[kind] = ScheduleSeen{Expr: expr, Since: now.UTC()}
		changed = true
	}
	if changed {
		b.saveState()
	}
}

// missed is the scheduled time of kind that no backup on repo has served, and
// whether it is time to try. The caller holds b.mu.
func (b *Backup) missed(kind string, repo int, loc *time.Location, now time.Time) (time.Time, bool) {
	seen := b.state.Seen[kind]
	if seen.Expr == "" {
		return time.Time{}, false
	}
	s, err := cron.Parse(seen.Expr)
	if err != nil {
		return time.Time{}, false
	}
	m := b.state.Last
	if repo == 2 {
		m = b.state.Repo2
	}
	from, any := seen.Since, false
	for _, k := range stronger(kind) {
		r := m[k]
		if r == nil {
			continue
		}
		any = true
		// A backup serves the times that pass while it runs too: it holds the
		// data up to its end.
		if r.OK && r.Started.After(from) {
			from = r.Started
		}
		if r.OK && r.Finished != nil && r.Finished.After(from) {
			from = *r.Finished
		}
	}
	if !any {
		return time.Time{}, false // the first backup is taken by setup
	}
	at := s.Next(from.In(loc))
	if at.IsZero() || !at.Before(now.Add(-time.Minute)) {
		return time.Time{}, false // this minute belongs to the schedule itself
	}
	if r := m[kind]; r != nil && !r.OK && r.Finished != nil && !r.Started.Before(at) {
		n := b.failures[repo][kind]
		if n > len(retryAfter) {
			return time.Time{}, false
		}
		return at, !now.Before(r.Finished.Add(retryAfter[max(n, 1)-1]))
	}
	return at, true
}

// countResult keeps the failures in a row. The caller holds b.mu.
func (b *Backup) countResult(repo int, kind string, ok bool) {
	repo = max(repo, 1)
	if b.failures == nil {
		b.failures = map[int]map[string]int{}
	}
	if b.failures[repo] == nil {
		b.failures[repo] = map[string]int{}
	}
	if ok {
		b.failures[repo][kind] = 0
		return
	}
	b.failures[repo][kind]++
}

// makeUp starts at most one backup that a schedule still owes, the
// strongest kind first. It reports whether it started one.
func (b *Backup) makeUp(j *render.BackupJobSpec, now time.Time) bool {
	repos := []int{1}
	if j.Repo2 != "" {
		repos = append(repos, 2)
	}
	for _, repo := range repos {
		b.mu.Lock()
		b.loadState()
		busy := b.running
		if repo == 2 {
			busy = b.running2
			if b.both { // the running one gets there
				busy = b.running
			}
		}
		kind, at := "", time.Time{}
		for _, k := range []string{KindFull, KindDiff, KindIncr} {
			if t, due := b.missed(k, repo, location(j.Timezone), now); due {
				kind, at = k, t
				break
			}
		}
		b.mu.Unlock()
		if kind == "" || busy != "" {
			continue
		}
		if b.finishedUnseen(j, repo, kind, at) {
			continue
		}
		req := BackupRequest{Kind: kind}
		if j.Repo2 != "" {
			req.Repo = repo
		}
		_, err := b.Start(context.Background(), req, TriggerRetry)
		if b.Log != nil {
			b.Log.Warn("making up for a scheduled backup", "kind", kind, "repo", repo, "scheduled", at, "err", err)
		}
		if err == nil {
			return true
		}
	}
	return false
}

// finishedUnseen looks for the backup in the repository: one that ran while the
// agent restarted goes on without it, and its result is not in the state.
func (b *Backup) finishedUnseen(j *render.BackupJobSpec, repo int, kind string, at time.Time) bool {
	n := repo
	if j.Repo2 == "" {
		n = 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	raw, err := b.InfoRepo(ctx, n)
	if err != nil {
		return false
	}
	var info []infoStanza
	if json.Unmarshal(raw, &info) != nil {
		return false
	}
	for _, st := range info {
		if st.Name != j.Stanza {
			continue
		}
		for _, x := range st.Backup {
			started, fin := time.Unix(x.Timestamp.Start, 0).UTC(), time.Unix(x.Timestamp.Stop, 0).UTC()
			if fin.Before(at) || !slices.Contains(stronger(kind), x.Type) {
				continue
			}
			run := &BackupRun{Kind: x.Type, Trigger: "schedule", Started: started, Finished: &fin, OK: true, Output: fmt.Sprintf("backup %s, found in the repository", x.Label)}
			b.mu.Lock()
			if repo == 2 {
				b.state.Repo2[x.Type] = run
			} else {
				b.state.Last[x.Type] = run
			}
			b.countResult(repo, x.Type, true)
			b.saveState()
			b.mu.Unlock()
			return true
		}
	}
	return false
}
