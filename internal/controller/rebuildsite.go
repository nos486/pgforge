package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// How a site becomes a standby of the other one again. Terabytes over a poor
// link take days, and a second copy needs the disk for it.

type rebuildHow struct {
	// Rewind takes the data of the first server back to where the sites parted
	// (pg_rewind) and copies only what changed since. What only this site has
	// is lost, also from a copy that is kept.
	Rewind bool `json:"rewind,omitempty"`
	// Discard deletes the old data of the servers that are cloned again.
	// Otherwise it is set aside.
	Discard bool `json:"discard_old_data,omitempty"`
}

func (h rebuildHow) steps(c *spec.Cluster, from string) []string {
	aside := "set the data aside (kept as pgdata.dr-rebuild-<time>; delete it on the DR site page)"
	if h.Discard {
		aside = "delete the data"
	}
	first := "the first server"
	if sv, err := orchestrator.BootstrapNode(c); err == nil {
		first = sv.Name
	}
	if h.Rewind {
		return []string{"stop PostgreSQL on every database server",
			"rewind " + first + " to where the sites parted and copy what changed since from " + from + "; writes that only " + c.Name + " has are lost",
			"other servers: " + aside + " and clone from " + first}
	}
	return []string{"stop PostgreSQL on every database server and " + aside,
		"remove the site's state from etcd and clone " + first + " from " + from + " (the whole database), then the others"}
}

// serverSpace is one server's room for a second copy of its data.
type serverSpace struct {
	Server string `json:"server"`
	*agent.DRSpace
	Fits  bool   `json:"fits"`
	Error string `json:"error,omitempty"`
}

func fits(x *agent.DRSpace) bool { return x.FreeBytes > x.DataBytes+x.DataBytes/20 }

func noCopyRoom(server string, x *agent.DRSpace) error {
	if x.DataBytes == 0 || fits(x) {
		return nil
	}
	return fmt.Errorf("a second copy does not fit on %s: it has %s free and its data takes %s. Delete copies that were set aside before, or choose to delete the old data",
		server, tune.HumanBytes(x.FreeBytes), tune.HumanBytes(x.DataBytes))
}

// room refuses a rebuild that keeps the old data where it does not fit. A
// server that does not answer now is looked at in the job.
func (h rebuildHow) room(c *spec.Cluster, l []serverSpace) error {
	first, err := orchestrator.BootstrapNode(c)
	if err != nil || h.Discard {
		return err
	}
	for _, x := range l {
		if x.DRSpace == nil || h.Rewind && x.Server == first.Name {
			continue
		}
		if err := noCopyRoom(x.Server, x.DRSpace); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) siteSpace(ctx context.Context, sc *siteCtx) []serverSpace {
	dbs := sc.c.With(spec.RoleDB)
	out := make([]serverSpace, len(dbs))
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i, sv := range dbs {
		wg.Go(func() {
			out[i].Server = sv.Name
			ag, err := sc.agentOf(sv.Name)
			if err == nil {
				out[i].DRSpace, err = ag.DRSpace(ctx)
			}
			if err != nil {
				out[i].DRSpace, out[i].Error = nil, err.Error()
				return
			}
			out[i].Fits = fits(out[i].DRSpace)
		})
	}
	wg.Wait()
	return out
}

// follows tells whether the site is a standby of next's primary site already,
// for example after a role change by hand.
func (s *Server) follows(ctx context.Context, sc *siteCtx, next *spec.Cluster) bool {
	cfg, err := sc.config(ctx)
	if err != nil {
		return false
	}
	live, _ := cfg["standby_cluster"].(map[string]any)
	want := render.StandbyClusterConfig(next)
	if live == nil || want["host"] == nil || fmt.Sprint(live["host"], live["port"]) != fmt.Sprint(want["host"], want["port"]) {
		return false
	}
	_, ag, err := s.siteLeader(ctx, sc)
	if err != nil {
		return false
	}
	pos, err := ag.Position(ctx)
	return err == nil && pos.WALReceiver == "streaming"
}

// sourceRuns refuses to touch a site's data while the site it is to be copied
// from runs no primary: this data may be the last copy.
func (s *Server) sourceRuns(ctx context.Context, name string) error {
	p, err := s.siteContext(ctx, name, nil)
	if err != nil {
		return err
	}
	switch _, known, primary := s.sitePrimary(ctx, p); {
	case primary:
		return nil
	case !known:
		return fmt.Errorf("no database server of %s answers this controller, and there is nothing to copy without it. If that site is lost, the data here may be the last copy", name)
	}
	return fmt.Errorf("%s runs no primary now, and there is nothing to copy without it. If that site is lost, the data here may be the last copy", name)
}

// rebuildSite makes a site a standby of its primary site again: PostgreSQL
// stops everywhere, one server gets the primary site's data, and the others
// are cloned after it.
func (s *Server) rebuildSite(ctx context.Context, sc *siteCtx, how rebuildHow, ev func(string, string, orchestrator.Status, string, ...any)) (string, error) {
	fail := func(stage, node string, err error) (string, error) {
		ev(stage, node, orchestrator.Failed, "%v", err)
		return "", err
	}
	dbs := sc.c.With(spec.RoleDB)
	first, err := orchestrator.BootstrapNode(sc.c)
	if err != nil {
		return fail("clone", "", err)
	}
	if node, err := s.stopReturning(ctx, sc, ev); err != nil {
		return fail("stop", node, err)
	}
	if !how.Discard {
		for _, sv := range dbs {
			if how.Rewind && sv.Name == first.Name {
				continue
			}
			ag, err := sc.agentOf(sv.Name)
			if err != nil {
				return fail("space", sv.Name, err)
			}
			x, err := ag.DRSpace(ctx)
			if err != nil {
				return fail("space", sv.Name, err)
			}
			if why := noCopyRoom(sv.Name, x); why != nil {
				return fail("space", sv.Name, fmt.Errorf("PostgreSQL is stopped, its data is as it was: %w; run Rebuild then", why))
			}
		}
	}
	// The servers may have needed long to come back.
	if err := s.retry(ctx, drStartLimit, func() error { return s.sourceRuns(ctx, sc.c.DR.StandbyOf.Cluster) }); err != nil {
		return fail("source", "", fmt.Errorf("PostgreSQL is stopped, its data is as it was: %w; run Rebuild when it runs", err))
	}
	if how.Rewind {
		if err := s.partedClearly(ctx, sc, first.Name); err != nil {
			return fail("rewind", first.Name, fmt.Errorf("PostgreSQL is stopped, its data is as it was: %w", err))
		}
	}
	if !how.Rewind {
		for _, sv := range dbs {
			if err := s.setAside(ctx, sc, sv.Name, how, ev); err != nil {
				return "", err
			}
		}
	}
	if p, err := s.siteContext(ctx, sc.c.DR.StandbyOf.Cluster, nil); err == nil {
		s.repairSlot(ctx, p)
	}
	// etcd and the repository server may still be starting. A server that finds
	// no configuration in etcd takes the one in its data, and that is a
	// primary's: it would promote itself.
	if err := s.retry(ctx, drStartLimit, func() error { return dcsReset(ctx, sc.conn, sc.c) }); err != nil {
		return fail("dcs", "", err)
	}
	ev("dcs", "", orchestrator.OK, "%s starts as a standby cluster", sc.c.Scope())
	for _, sv := range sc.c.Servers {
		if sv.Has(spec.RoleDB) || sv.Has(spec.RoleRepo) {
			if err := s.retry(ctx, drStartLimit, func() error {
				_, err := orchestrator.WriteServerFiles(ctx, sc.c, sc.conn.Nodes[sv.Name], sv.Name, sc.secrets)
				return err
			}); err != nil {
				return fail("files", sv.Name, err)
			}
		}
	}
	stage, what := "clone", "cloning %s from the primary site"
	if how.Rewind {
		stage, what = "rewind", "rewinding %s to the primary site's history"
	}
	ev(stage, first.Name, orchestrator.Started, what, sc.c.Name)
	if err := sc.conn.Nodes[first.Name].ComposeUp(ctx, "postgres", false); err != nil {
		return fail(stage, first.Name, err)
	}
	if how.Rewind {
		if err := s.waitRewind(ctx, sc, first.Name); err != nil {
			return fail(stage, first.Name, err)
		}
	}
	return s.endCopy(ctx, sc, how, true, ev)
}

// partedClearly refuses a rewind that pg_rewind would get wrong without an
// error. PostgreSQL numbers its timelines, and an old primary site that elects a
// leader when it comes back takes the same number as the DR site took at its
// promotion. pg_rewind then sees one timeline where there are two, and the old
// site would go on with rows of its own under the WAL of the new one.
func (s *Server) partedClearly(ctx context.Context, sc *siteCtx, first string) error {
	ag, err := sc.agentOf(first)
	if err != nil {
		return err
	}
	old, err := ag.DRSpace(ctx)
	if err != nil {
		return err
	}
	name := sc.c.DR.StandbyOf.Cluster
	p, err := s.siteContext(ctx, name, nil)
	if err != nil {
		return err
	}
	m, pag, err := s.siteLeader(ctx, p)
	if err != nil {
		return err
	}
	now, err := pag.DRSpace(ctx)
	if err != nil {
		return err
	}
	for _, x := range []struct{ server, history string }{{first, old.History}, {m.Name, now.History}} {
		if x.history == "" {
			return fmt.Errorf("the agent on %s cannot tell the history of its data, which a rewind has to compare: update the agents, or run Rebuild without the rewind", x.server)
		}
	}
	mark, err := s.supersededBy(ctx, sc.c.Name)
	if err != nil {
		return err
	}
	return rewindable(parseHistory(old.History), parseHistory(now.History), mark, name)
}

// timeline is one timeline in the history of a server's data.
type timeline struct {
	id    int
	begin string // where it left the one before it
}

// parseHistory reads DRSpace.History, oldest timeline first.
func parseHistory(h string) []timeline {
	file, lines, _ := strings.Cut(h, "\n")
	var out []timeline
	begin := ""
	for l := range strings.Lines(lines) {
		f := strings.Fields(l)
		if len(f) < 2 {
			continue
		}
		id, err := strconv.Atoi(f[0])
		if err != nil {
			continue // a comment
		}
		out, begin = append(out, timeline{id, begin}), f[1]
	}
	id, _ := strconv.ParseInt(strings.TrimSuffix(file, ".history"), 16, 64)
	return append(out, timeline{int(id), begin})
}

// rewindable compares the histories of the site to rewind and of the site name,
// which it is to follow. mark is nil for a site that was a DR site all the time:
// it takes its timelines from the other one.
func rewindable(old, now []timeline, mark *superseded, name string) error {
	common := 0
	for i := 0; i < len(old) && i < len(now) && old[i] == now[i]; i++ {
		common = old[i].id
	}
	last := old[len(old)-1].id
	if last == now[len(now)-1].id && common != last {
		return fmt.Errorf("both sites were promoted to timeline %d after they parted, and pg_rewind cannot tell the two apart. Switch over once inside %s (its page Nodes and components), which gives it a new timeline, and run it with the rewind again; or run it without the rewind", last, name)
	}
	// Timeline 1 is from the creation of the database. A later one can be in
	// both histories because both sites were promoted at the same position: a
	// primary that was stopped cleanly and started again does that.
	if mark != nil && common > max(mark.Timeline, 1) {
		return fmt.Errorf("both sites have timeline %d from the same position, and it is not certain that this one got it from %s: it may have been promoted by itself. pg_rewind would then keep its rows without an error. Run it without the rewind", common, name)
	}
	return nil
}

func (s *Server) setAside(ctx context.Context, sc *siteCtx, name string, how rebuildHow, ev func(string, string, orchestrator.Status, string, ...any)) error {
	ag, err := sc.agentOf(name)
	if err == nil {
		var msg string
		if msg, err = ag.SetAsideData(ctx, "dr-rebuild", how.Discard); err == nil {
			ev("set-aside", name, orchestrator.OK, "%s", msg)
			return nil
		}
	}
	ev("set-aside", name, orchestrator.Failed, "%v", err)
	return err
}

// endCopy waits until the first server has the primary site's data and then
// clones the others. From then on the site cannot run a primary of its own, so
// it is no longer marked as replaced: Apply and repairs work again even when
// one of the others fails.
func (s *Server) endCopy(ctx context.Context, sc *siteCtx, how rebuildHow, stopped bool, ev func(string, string, orchestrator.Status, string, ...any)) (string, error) {
	stage := "clone"
	if how.Rewind {
		stage = "rewind"
	}
	m, err := s.waitLeaderRole(ctx, sc, "standby_leader", drCloneLimit)
	if err == nil {
		ev(stage, m.Name, orchestrator.OK, "standby_leader")
		err = s.putSuperseded(ctx, sc.c.Name, nil)
	}
	if err != nil {
		ev(stage, m.Name, orchestrator.Failed, "%v", err)
		return "", err
	}
	if err := s.waitCaughtUp(ctx, sc, ev); err != nil {
		return "", err
	}
	return m.Name, s.cloneRest(ctx, sc, how, m.Name, stopped, ev)
}

// waitCaughtUp waits until the site has replayed what its primary site had
// written when the copy ended, and streams from it. The role alone says nothing:
// a standby with the wrong WAL, or without a source for it, has it too.
func (s *Server) waitCaughtUp(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) error {
	name := sc.c.DR.StandbyOf.Cluster
	fail := func(err error) error {
		ev("catch-up", "", orchestrator.Failed, "%v", err)
		return err
	}
	var target string
	if err := s.retry(ctx, drStartLimit, func() error {
		p, err := s.siteContext(ctx, name, nil)
		if err != nil {
			return err
		}
		_, ag, err := s.siteLeader(ctx, p)
		if err != nil {
			return err
		}
		pos, err := ag.Position(ctx)
		if err == nil && pos.InRecovery {
			err = fmt.Errorf("%s runs no primary", name)
		}
		if err == nil {
			target = pos.CurrentLSN
		}
		return err
	}); err != nil {
		return fail(fmt.Errorf("the position of %s is not known, so it is not certain that %s follows it: %w", name, sc.c.Name, err))
	}
	want, ok := agent.LSN(target)
	if !ok {
		return fail(fmt.Errorf("%s gave no position", name))
	}
	ev("catch-up", "", orchestrator.Started, "%s has to reach %s", sc.c.Name, target)
	streams := sc.c.DR.StandbyOf.Source != spec.DRSourceArchive
	at, last, moved := uint64(0), "nothing", time.Now()
	for {
		if _, ag, err := s.siteLeader(ctx, sc); err == nil {
			if pos, err := ag.Position(ctx); err == nil && pos.ReplayLSN != "" {
				if n, ok := agent.LSN(pos.ReplayLSN); ok && n > at {
					at, last, moved = n, pos.ReplayLSN, time.Now()
				}
				if at >= want && (!streams || pos.WALReceiver == "streaming") {
					ev("catch-up", "", orchestrator.OK, "%s follows %s and has everything up to %s", sc.c.Name, name, target)
					return nil
				}
			}
		}
		if time.Since(moved) > drCatchUpLimit {
			return fail(fmt.Errorf("%s stands still at %s, and %s was at %s when the copy ended. If the link was down, it goes on by itself. If not, see the PostgreSQL log there: it may need WAL that %s no longer has, and then only Rebuild helps", sc.c.Name, last, name, target, name))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.pitrPoll()):
		}
	}
}

// cloneRest starts the servers besides the standby_leader and waits for them.
// stopped: all of them are down; otherwise those that run are left as they are.
func (s *Server) cloneRest(ctx context.Context, sc *siteCtx, how rebuildHow, leader string, stopped bool, ev func(string, string, orchestrator.Status, string, ...any)) error {
	fail := func(node string, err error) error {
		ev("replica", node, orchestrator.Failed, "%v", err)
		return err
	}
	for _, sv := range sc.c.With(spec.RoleDB) {
		if sv.Name == leader {
			continue
		}
		cl, err := sc.ex.State(ctx)
		if err != nil {
			return fail(sv.Name, err)
		}
		if m, ok := cl.Member(sv.Name); stopped || !ok || !m.Up() && m.State != patroni.CreatingReplica {
			// Patroni does not rewind a replica of a standby_leader. After a
			// clone there is nothing left to set aside. In a job that goes on
			// for another one, nobody knows which of the two that one did.
			if !stopped {
				ag, err := sc.agentOf(sv.Name)
				if err == nil {
					err = ag.StopForRebuild(ctx)
				}
				if err != nil {
					return fail(sv.Name, err)
				}
			}
			if how.Rewind || !stopped {
				if err := s.setAside(ctx, sc, sv.Name, how, ev); err != nil {
					return err
				}
			}
			if err := sc.conn.Nodes[sv.Name].ComposeUp(ctx, "postgres", false); err != nil {
				return fail(sv.Name, err)
			}
		}
		if err := waitState(ctx, sc.ex, s.pitrPoll(), drCloneLimit, func(cl *patroni.Cluster) bool {
			m, ok := cl.Member(sv.Name)
			return ok && m.Up()
		}, sv.Name+" did not become a healthy replica"); err != nil {
			return fail(sv.Name, err)
		}
		ev("replica", sv.Name, orchestrator.OK, "following the standby_leader")
	}
	return nil
}

// copied tells whether a site whose failback did not end has the data of its
// primary site already: rebuildSite makes it a standby cluster only after the
// old data is out of the way.
func (s *Server) copied(ctx context.Context, sc *siteCtx) bool {
	m, up := s.leaderRunning(ctx, sc)
	standby, err := sc.standby(ctx)
	return up && m.Role == "standby_leader" && err == nil && standby
}

// copying tells whether Patroni still copies that data. It does so without the
// controller, and terabytes take days: starting again would lose them.
func (s *Server) copying(ctx context.Context, sc *siteCtx) bool {
	first, err := orchestrator.BootstrapNode(sc.c)
	if err != nil {
		return false
	}
	cl, err := sc.ex.State(ctx)
	if err != nil {
		return false
	}
	m, _ := cl.Member(first.Name)
	standby, err := sc.standby(ctx)
	return m.State == patroni.CreatingReplica && err == nil && standby
}

var errRewind = errors.New("Patroni could not rewind this server: the WAL from before the sites parted may be gone. Its data is not usable as it is; run Rebuild without the rewind, which copies the whole database")

// waitRewind waits while Patroni rewinds and starts the server. After a rewind
// that failed it tries to start the server for ever.
func (s *Server) waitRewind(ctx context.Context, sc *siteCtx, name string) error {
	var failing time.Time
	for {
		if cl, err := sc.ex.State(ctx); err == nil {
			m, _ := cl.Member(name)
			switch {
			case m.Up() && m.IsLeader():
				return nil
			case failing.IsZero():
				// Patroni starts it only after the rewind ended.
				if m.State == "start failed" {
					failing = time.Now()
				}
			case time.Since(failing) > drRewindLimit:
				return errRewind
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.pitrPoll()):
		}
	}
}

// newHistory are the jobs that give a primary site a new history, or stop it
// for good, while its DR site is being copied from it. An in-place restore is
// not one of them: whoever needs it cannot wait for days, and its request says
// that the DR site has to be rebuilt.
var newHistory = []string{"upgrade", "upgrade-rollback", "dr-switchover", "dr-drill"}

type errCopied struct{ name, dr string }

func (e errCopied) Error() string {
	return fmt.Sprintf("DR site %s is being rebuilt from %s now: wait until that ends", e.dr, e.name)
}

// refuseWhileCopied: the rebuild of a DR site takes days and holds only that
// site, so that work on the primary site can go on. These jobs would make the
// copy useless.
func (s *Server) refuseWhileCopied(ctx context.Context, j jobStart) error {
	if !slices.Contains(newHistory, j.kind) {
		return nil
	}
	for _, d := range s.drSitesOf(ctx, j.cluster) {
		if id, busy := s.jobIn(d.Name); busy && !slices.Contains(j.slots, d.Name) {
			if job, ok := s.jobs.get(id); ok && (job.Kind == "dr-failback" || job.Kind == "dr-rebuild") {
				return errCopied{j.cluster, d.Name}
			}
		}
	}
	return nil
}

type drOldDataBody struct {
	Confirm string `json:"confirm"`
	Server  string `json:"server"`
	Copy    string `json:"copy"`
}

// drSpace lists the room and the copies that were set aside on the site.
func (s *Server) drSpace(w http.ResponseWriter, r *http.Request) {
	sc, err := s.siteContext(r.Context(), r.PathValue("name"), nil)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"servers": s.siteSpace(r.Context(), sc)})
}

// drDropCopy deletes one of them.
func (s *Server) drDropCopy(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b drOldDataBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	name := r.PathValue("name")
	if b.Confirm != name {
		writeErr(w, http.StatusBadRequest, errors.New("confirm must be the cluster's name"))
		return
	}
	sc, err := s.siteContext(r.Context(), name, nil)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	ag, err := sc.agentOf(b.Server)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.startJob(w, r, "dr-drop-copy", name, sc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := evFunc(emit)
		ev("delete", b.Server, orchestrator.Started, "%s", b.Copy)
		if err := ag.DropCopy(ctx, b.Copy); err != nil {
			ev("delete", b.Server, orchestrator.Failed, "%v", err)
			return "", err
		}
		ev("delete", b.Server, orchestrator.OK, "%s", b.Copy)
		return "", nil
	})
}
