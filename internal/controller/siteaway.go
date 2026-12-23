package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/store"
)

// The archive of a site ends when another site takes the role over, and goes
// on when the role comes back. In between it lacks the WAL of the other site.
// It may even have wrong WAL there: a replaced primary site that comes back
// elects a leader, which archives under the timeline number that the other
// site took as well. PostgreSQL replays that without an error, so no
// recovery may lead through such a time.

// siteAway is a time in which another site was the primary one.
type siteAway struct {
	From time.Time
	To   *time.Time // nil: it still is
}

// sitesAway lists these times of a cluster, oldest first. The stored versions
// tell them, so role changes from before this check are in it too.
func (s *Server) sitesAway(ctx context.Context, cluster string) ([]siteAway, error) {
	versions, err := s.Store.Specs(ctx, cluster)
	if err != nil {
		return nil, err
	}
	var out []siteAway
	var since time.Time // the last version as a primary site began
	primary := false
	for _, v := range versions {
		at, err := time.Parse(time.RFC3339, v.CreatedAt)
		if err != nil {
			return nil, fmt.Errorf("version %d of %s: %w", v.Version, cluster, err)
		}
		other := ""
		if strings.Contains(v.Spec, "standby_of") {
			c, _, err := parseSpec(strings.NewReader(v.Spec))
			if err != nil {
				return nil, fmt.Errorf("version %d of %s: %w", v.Version, cluster, err)
			}
			if c.IsStandbyCluster() {
				other = c.DR.StandbyOf.Cluster
			}
		}
		away := len(out) > 0 && out[len(out)-1].To == nil
		switch {
		case other != "" && !away:
			from := at
			if primary {
				if from, err = s.roleLost(ctx, cluster, other, since, at); err != nil {
					return nil, err
				}
			}
			out = append(out, siteAway{From: from})
			primary = false
		case other == "" && away:
			out[len(out)-1].To = &at
			fallthrough
		case other == "" && !primary:
			primary, since = true, at
		}
	}
	return out, nil
}

// roleLost is when the role change began that made other the primary site. The
// version of the old one is stored later: after a promotion only by its
// failback, which can be days.
func (s *Server) roleLost(ctx context.Context, cluster, other string, since, stored time.Time) (time.Time, error) {
	from := time.Time{}
	for _, action := range []string{"dr-promote.start", "dr-switchover.start", "dr-drill.start"} {
		for _, target := range []string{other, cluster} {
			l, err := s.Store.SearchAudit(ctx, store.AuditFilter{Action: action, Target: target, Since: since, Until: stored.Add(time.Second), Limit: 5000})
			if err != nil {
				return from, err
			}
			for _, e := range l { // newest first; the filter knows only seconds and parts of names
				at, err := time.Parse(time.RFC3339, e.TS)
				if err == nil && e.Target == target && at.After(since) && at.Before(stored) {
					if at.After(from) {
						from = at
					}
					break
				}
			}
		}
	}
	if from.IsZero() {
		from = stored
	}
	return from, nil
}

// archiveUnbroken reports whether a recovery from a backup to the end of the
// archive stays in the history of the cluster: the backup was started after
// the site became the primary one again.
func archiveUnbroken(away []siteAway, backupStarted time.Time) bool {
	if len(away) == 0 {
		return true
	}
	to := away[len(away)-1].To
	return to != nil && !backupStarted.Before(to.Truncate(time.Second))
}

// refuseAway adds a problem to a pre-check whose recovery would lead through a
// time in which another site was the primary one.
func refuseAway(chk *agent.PITRCheck, t agent.PITRTarget, away []siteAway) {
	if chk.Backup == nil || archiveUnbroken(away, chk.Backup.Started) {
		return
	}
	at, timed := t.Moment()
	for _, a := range away {
		if a.To != nil && !chk.Backup.Started.Before(a.To.Truncate(time.Second)) {
			continue // the backup is from after it
		}
		if timed && !at.After(a.From) && !chk.Backup.Stopped.After(a.From) {
			return // the recovery ends before it
		}
		const layout = "2006-01-02 15:04:05"
		from := a.From.UTC().Format(layout)
		chk.OK = false
		if a.To == nil {
			chk.Problems = append(chk.Problems, fmt.Sprintf("another site has been the primary one since %s UTC, and this archive does not have its WAL. Choose a time before that, or restore from the backups of that site", from))
			return
		}
		chk.Problems = append(chk.Problems, fmt.Sprintf("another site was the primary one from %s to %s UTC. This archive does not have the WAL of that time and may have wrong WAL in its place, and backup %s is from before the return. Choose a time before %s, or one after the first backup that was started since the return (take one now if there is none); for the time in between use the backups of the other site",
			from, a.To.UTC().Format(layout), chk.Backup.Label, from))
		return
	}
}
