package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
)

// While the backup server is down, the database servers work on the second
// repository themselves (agent/direct.go): one of them lists and checks it, and the
// primary takes the backups that the backup server's schedule would have
// taken. Nothing of it runs while the backup server answers.

// directAgent is the part of the agent API for that.
type directAgent interface {
	DirectStatus(ctx context.Context) (*agent.BackupState, error)
	DirectInfo(ctx context.Context) (json.RawMessage, error)
	DirectCheck(ctx context.Context, t agent.PITRTarget) (*agent.PITRCheck, error)
	DirectRun(ctx context.Context, kind string) (*agent.BackupRun, error)
	DirectWriter(ctx context.Context) (*agent.Repo2Writer, error)
	DirectRepo1(ctx context.Context) error
}

const (
	// repoAnswer is how long the backup server has for a short question.
	repoAnswer = 10 * time.Second
	// repoDownFor is how long it is away before backups go around it.
	repoDownFor = 30 * time.Minute
	// directRetry is the pause after a backup that did not start or failed.
	directRetry = 2 * time.Hour
	// directLate: a backup is only made up for when its time is this long ago, so that
	// one the backup server may be running is not started twice.
	directLate = time.Hour
)

var errOldDirect = errors.New("update the agents of the database servers to use the second repository without the backup server")

// repo1AgentWait is how long an in-place restore waits for the backup server's
// agent while its repository answers.
const repo1AgentWait = 15 * time.Minute

// repo1Read reports whether a database server reads the first repository.
func repo1Read(ctx context.Context, ag directAgent) bool {
	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	return ag.DirectRepo1(cctx) == nil
}

// backupRunner is the part of a node that takes backups.
type backupRunner interface {
	BackupRun(ctx context.Context, req agent.BackupRequest) (*agent.BackupRun, error)
	BackupStatus(ctx context.Context) (*agent.BackupState, error)
}

// directRunner takes backups into the second repository from the primary.
type directRunner struct{ ag directAgent }

func (d directRunner) BackupRun(ctx context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	return d.ag.DirectRun(ctx, r.Kind)
}

func (d directRunner) BackupStatus(ctx context.Context) (*agent.BackupState, error) {
	return d.ag.DirectStatus(ctx)
}

// repoAnswers reports whether the backup server's agent answers.
func repoAnswers(ctx context.Context, n backupRunner) bool {
	cctx, cancel := context.WithTimeout(ctx, repoAnswer)
	defer cancel()
	_, err := n.BackupStatus(cctx)
	return err == nil
}

// directCheck asks the database servers, one after the other, for the
// second repository.
func directCheck[T any](ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, ask func(context.Context, directAgent) (T, error)) (T, string, error) {
	var zero T
	var errs []error
	for _, sv := range c.With(spec.RoleDB) {
		if sv.Has(spec.RoleRepo) {
			continue
		}
		ag, ok := conn.Nodes[sv.Name].(directAgent)
		if !ok {
			errs = append(errs, errOldDirect)
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		out, err := ask(cctx, ag)
		cancel()
		if err == nil {
			return out, sv.Name, nil
		}
		if strings.Contains(err.Error(), ": 404 ") {
			err = errOldDirect
		}
		errs = append(errs, fmt.Errorf("%s: %w", sv.Name, err))
	}
	if len(errs) == 0 {
		errs = append(errs, errors.New("no other database server can reach the second repository"))
	}
	return zero, "", errors.Join(errs...)
}

// check runs the pre-check and refuses what the archive cannot tell by itself:
// a way that leads through the time of another site.
func (pc *pitrCtx) check(ctx context.Context, t agent.PITRTarget) (*agent.PITRCheck, error) {
	chk, err := pc.ask(ctx, t)
	if err == nil {
		refuseAway(chk, t, pc.away)
	}
	return chk, err
}

// ask runs the pre-check on the backup server, or for the second repository
// on a database server when the backup server is down.
func (pc *pitrCtx) ask(ctx context.Context, t agent.PITRTarget) (*agent.PITRCheck, error) {
	if repoAnswers(ctx, pc.conn.Nodes[pc.repo.Name]) {
		return pc.repoAg.PITRCheck(ctx, t)
	}
	if !pc.c.Backup.Repo2.Enabled() {
		return nil, fmt.Errorf("the backup server %s does not answer", pc.repo.Name)
	}
	if t.Repo != 2 {
		return nil, fmt.Errorf("the backup server %s does not answer. Choose repo2 as the repository to restore without it", pc.repo.Name)
	}
	out, _, err := directCheck(ctx, pc.c, pc.conn, func(ctx context.Context, ag directAgent) (*agent.PITRCheck, error) { return ag.DirectCheck(ctx, t) })
	if err != nil {
		return nil, fmt.Errorf("the backup server %s does not answer, and repo2 cannot be read without it: %w", pc.repo.Name, err)
	}
	out.Warnings = append(out.Warnings, "the backup server "+pc.repo.Name+" does not answer; this was read from repo2 by a database server")
	return out, nil
}

// backups is who takes the backups of the restored data: the backup server, or
// the restored node itself when that is down. repo limits them (0: all).
// The backup for the replicas must be in the repository they read: pgBackRest takes
// repo1 as long as it answers, also when only the agent there is silent.
func (x *inPlaceJob) backups(ctx context.Context, replicas bool) (name string, n backupRunner, repo int) {
	host := x.pc.conn.Nodes[x.pc.repo.Name]
	if !x.pc.c.Backup.Repo2.Enabled() {
		return x.pc.repo.Name, host, 0
	}
	ag, direct := x.pc.conn.Nodes[x.run.Node].(directAgent)
	told, begin := false, time.Now()
	for i := 0; ; i++ {
		if repoAnswers(ctx, host) {
			return x.pc.repo.Name, host, 0
		}
		if i >= 2 && (!replicas || !direct || !repo1Read(ctx, ag)) {
			break
		}
		if time.Since(begin) > repo1AgentWait {
			return x.pc.repo.Name, host, 0 // the backup there says what is wrong
		}
		if i >= 2 && !told {
			told = true
			x.ev("backup", x.pc.repo.Name, orchestrator.Started, "the agent of the backup server does not answer, but its repository does, and the replicas read from there: waiting for the agent")
		}
		select {
		case <-ctx.Done():
			return x.pc.repo.Name, host, 0
		case <-time.After(x.poll):
		}
	}
	if direct {
		x.ev("backup", x.pc.repo.Name, orchestrator.Skipped, "the backup server does not answer; %s works with repo2 itself", x.run.Node)
		return x.run.Node, directRunner{ag}, 2
	}
	return x.pc.repo.Name, host, 0
}

// directPrimary is the primary's agent, for a backup into the second repository.
func (s *Server) directPrimary(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, repo string) (string, backupRunner, error) {
	cl, err := s.executor(c, c, pgconfig.Plan{}, conn, nil, nil).State(ctx)
	if err != nil {
		return "", nil, err
	}
	m, ok := cl.Leader()
	if !ok {
		return "", nil, errors.New("there is no running primary")
	}
	if m.Name == repo {
		return "", nil, fmt.Errorf("the primary %s is the backup server itself", repo)
	}
	ag, ok := conn.Nodes[m.Name].(directAgent)
	if !ok {
		return "", nil, errOldDirect
	}
	if _, err := ag.DirectStatus(ctx); err != nil {
		if strings.Contains(err.Error(), ": 404 ") {
			err = errOldDirect
		}
		return "", nil, fmt.Errorf("%s: %w", m.Name, err)
	}
	return m.Name, directRunner{ag}, nil
}

// directDue is the backup that the schedule owes repo2, from what is stored
// there ("" for none).
func directDue(c *spec.Cluster, info json.RawMessage, now time.Time) (string, error) {
	var l []struct {
		Name   string `json:"name"`
		Backup []struct {
			Type      string `json:"type"`
			Timestamp struct {
				Stop int64 `json:"stop"` // the backup serves the times that passed while it ran
			} `json:"timestamp"`
		} `json:"backup"`
	}
	if err := json.Unmarshal(info, &l); err != nil {
		return "", err
	}
	loc, err := time.LoadLocation(c.Timezone)
	if err != nil {
		loc = time.UTC
	}
	var last [3]time.Time // the newest full, full or diff, any
	kinds := []string{agent.KindFull, agent.KindDiff, agent.KindIncr}
	for _, st := range l {
		for _, b := range st.Backup {
			if st.Name != c.Backup.Stanza {
				continue
			}
			for i := max(slices.Index(kinds, b.Type), 0); i < 3; i++ {
				if at := time.Unix(b.Timestamp.Stop, 0); at.After(last[i]) {
					last[i] = at
				}
			}
		}
	}
	if last[0].IsZero() {
		return agent.KindFull, nil
	}
	for i, expr := range []string{c.Backup.FullSchedule, c.Backup.DiffSchedule, c.Backup.IncrSchedule} {
		if expr == "" || expr == "off" {
			continue
		}
		sch, err := cron.Parse(expr)
		if err != nil {
			return "", err
		}
		if at := sch.Next(last[i].In(loc)); !at.IsZero() && at.Before(now.Add(-directLate)) {
			return kinds[i], nil
		}
	}
	return "", nil
}

// directState is what DirectBackupLoop remembers of one cluster.
type directState struct{ down, tried time.Time }

// DirectBackupLoop takes the scheduled backups of clusters whose backup server is
// down, from the primary into the second repository.
func (s *Server) DirectBackupLoop(ctx context.Context, every time.Duration) {
	seen := map[string]*directState{}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.directBackups(ctx, seen)
		}
	}
}

func (s *Server) directBackups(ctx context.Context, seen map[string]*directState) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil || s.Connect == nil {
		return
	}
	for _, r := range rows {
		row, err := s.Store.GetCluster(ctx, r.Name)
		if err != nil {
			continue
		}
		c, _, err := parseSpec(strings.NewReader(row.Spec))
		if err != nil || !c.Backup.Repo2.Enabled() || c.IsStandbyCluster() || len(c.With(spec.RoleRepo)) == 0 {
			continue
		}
		if err := s.directBackup(ctx, c, row.Version, seen); err != nil {
			s.Log.Warn("backup without the backup server", "cluster", c.Name, "err", err)
		}
	}
}

func (s *Server) directBackup(ctx context.Context, c *spec.Cluster, version int, seen map[string]*directState) error {
	now, repo := s.now(), c.With(spec.RoleRepo)[0].Name
	conn, err := s.Connect(c)
	if err != nil {
		return err
	}
	if repoAnswers(ctx, conn.Nodes[repo]) {
		delete(seen, c.Name)
		return nil
	}
	st := seen[c.Name]
	if st == nil {
		st = &directState{down: now}
		seen[c.Name] = st
	}
	if now.Sub(st.down) < repoDownFor || now.Sub(st.tried) < directRetry || s.jobs.busy(c.Name) {
		return nil
	}
	// An in-place restore takes its own backups. One that failed waits for a person,
	// maybe for days. When the cluster has a primary meanwhile, it needs backups.
	if run, err := s.inPlaceState(ctx, c.Name); err != nil || run != nil && run.Error == "" {
		return err
	}
	info, _, err := directCheck(ctx, c, conn, func(ctx context.Context, ag directAgent) (json.RawMessage, error) { return ag.DirectInfo(ctx) })
	if err != nil {
		st.tried = now
		return err
	}
	kind, err := directDue(c, info, now)
	if err != nil || kind == "" {
		return err
	}
	name, n, err := s.directPrimary(ctx, c, conn, repo)
	if err != nil {
		st.tried = now
		return err
	}
	if cur, err := n.BackupStatus(ctx); err != nil || cur.RunningRepo2 != "" {
		return err
	}
	// Silence of its agent does not mean that the backup server is down: it may be
	// writing this very backup.
	w, err := n.(directRunner).ag.DirectWriter(ctx)
	if err != nil {
		st.tried = now
		if strings.Contains(err.Error(), ": 404 ") {
			err = errOldDirect
		}
		return fmt.Errorf("%s: %w", name, err)
	}
	if w != nil {
		s.Log.Info("no backup from the primary: another server writes into repo2", "cluster", c.Name, "who", w.Who, "kind", w.Kind)
		return nil
	}
	st.tried = now
	_, err = s.launchJobIn(ctx, c.Name+"/backup", "scheduler", "backup", c.Name, version, "scheduled "+kind+" backup on repo2 from "+name+": the backup server "+repo+" does not answer", func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return "", runBackupAndWait(ctx, n, name, agent.BackupRequest{Kind: kind, Repo: 2}, s.pitrPoll(), emit)
	})
	return err
}
