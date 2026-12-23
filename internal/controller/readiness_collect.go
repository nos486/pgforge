package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/advisor"
	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/chaos"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/readiness"
	"github.com/nos486/pgforge/internal/spec"
)

// readinessRun is one collection. conn is nil when connErr is set.
type readinessRun struct {
	s       *Server
	c       *spec.Cluster
	conn    *orchestrator.Conn
	secrets map[string]string
	connErr error
	ev      *readiness.Evidence
}

// readinessCollectors fill the evidence. They run at the same time, so each
// one writes only its own fields. What a collector leaves unset, or marks
// Missing, shows as "unknown".
var readinessCollectors = []func(context.Context, *readinessRun){
	collectPatroni, collectBackups, collectServers, collectCertificates, collectAlerts,
	collectStored, collectTuning, collectControllerBackup,
}

func (s *Server) readinessEvidence(ctx context.Context, name string) (*readiness.Evidence, error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, err
	}
	run := &readinessRun{s: s, c: c, ev: &readiness.Evidence{Cluster: c, Version: row.Version, Now: s.now()}}
	if s.Connect == nil {
		run.connErr = errors.New("agent connections are not configured")
	} else {
		run.conn, run.secrets, run.connErr = s.connect(ctx, c)
	}
	var wg sync.WaitGroup
	for _, collect := range readinessCollectors {
		wg.Add(1)
		go func() { defer wg.Done(); collect(ctx, run) }()
	}
	wg.Wait()
	return run.ev, nil
}

// eachServer runs f for every server at once and returns the answers.
func eachServer[T any](r *readinessRun, f func(orchestrator.Node) (T, error)) map[string]readiness.Known[T] {
	out := map[string]readiness.Known[T]{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, sv := range r.c.Servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var k readiness.Known[T]
			if n := r.node(sv.Name); n != nil {
				k = readiness.From(f(n))
			} else {
				k = readiness.Missing[T](r.noNode(sv.Name))
			}
			mu.Lock()
			out[sv.Name] = k
			mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

func (r *readinessRun) node(name string) orchestrator.Node {
	if r.conn == nil {
		return nil
	}
	return r.conn.Nodes[name]
}

func (r *readinessRun) noNode(name string) error {
	if r.connErr != nil {
		return r.connErr
	}
	return errors.New("no connection to the agent of " + name)
}

// collectPatroni reads the members, and the archiver of the primary.
func collectPatroni(ctx context.Context, r *readinessRun) {
	if r.connErr != nil {
		r.ev.Patroni = readiness.Missing[*patroni.Cluster](r.connErr)
		r.ev.WAL = readiness.Missing[*agent.WALReport](r.connErr)
		return
	}
	pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cl, err := r.s.executor(r.c, r.c, pgconfig.Plan{}, r.conn, r.secrets, nil).State(pctx)
	r.ev.Patroni = readiness.From(cl, err)
	if err != nil {
		r.ev.WAL = readiness.Missing[*agent.WALReport](err)
		return
	}
	leader, ok := cl.Leader()
	if !ok {
		r.ev.WAL = readiness.Missing[*agent.WALReport](errors.New("there is no primary"))
		return
	}
	n, err := asActivity(r.conn, leader.Name)
	if err != nil {
		r.ev.WAL = readiness.Missing[*agent.WALReport](err)
		return
	}
	wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	r.ev.WAL = readiness.From(n.WAL(wctx))
	r.ev.Conversions = readiness.From(r.conversions(wctx, leader.Name))
}

// conversions lists the unfinished table conversions that no job works on.
func (r *readinessRun) conversions(ctx context.Context, primary string) ([]string, error) {
	n, ok := r.node(primary).(interface {
		OpenConversions(ctx context.Context) ([]agent.OpenConversion, error)
	})
	if !ok {
		return nil, errors.New("the agent of " + primary + " is too old")
	}
	l, err := n.OpenConversions(ctx)
	if err != nil {
		return nil, err
	}
	out := []string{}
	for _, c := range l {
		if !r.s.jobs.busy(r.s.tableSlot(r.c.Name, c.Database, c.Schema, c.Table)) {
			out = append(out, c.Schema+"."+c.Table+" in "+c.Database)
		}
	}
	return out, nil
}

func collectBackups(ctx context.Context, r *readinessRun) {
	repos := r.c.With(spec.RoleRepo)
	if len(repos) == 0 {
		return // the checks answer that from the spec
	}
	n := r.node(repos[0].Name)
	if n == nil {
		err := r.noNode(repos[0].Name)
		r.ev.BackupState = readiness.Missing[*agent.BackupState](err)
		r.ev.Backups = readiness.Missing[[]readiness.BackupSet](err)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r.ev.BackupState = readiness.From(n.BackupStatus(ctx))
	raw, err := n.BackupInfo(ctx)
	if err != nil {
		r.ev.Backups = readiness.Missing[[]readiness.BackupSet](err)
		return
	}
	r.ev.Backups = readiness.From(readiness.ParseBackups(raw))
}

// collectServers reads the disks and the hardware of every server.
func collectServers(ctx context.Context, r *readinessRun) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	r.ev.Disks = eachServer(r, func(n orchestrator.Node) (*agent.DiskGuardState, error) {
		g, ok := n.(diskGuardNode)
		if !ok {
			return nil, errors.New("the agent does not report its disks")
		}
		return g.DiskGuard(ctx)
	})
	r.ev.Facts = eachServer(r, func(n orchestrator.Node) (agent.Facts, error) { return n.Facts(ctx) })
}

func collectCertificates(ctx context.Context, r *readinessRun) {
	r.ev.Certs = map[string]readiness.Known[[]readiness.Cert]{}
	if r.s.CA != nil {
		d, st := certStatus(r.s.CA.Cert.NotAfter, true, r.ev.Now)
		r.ev.Certs[readiness.InternalCA] = readiness.Got([]readiness.Cert{{DaysLeft: d, OK: st == "ok"}})
	}
	if r.connErr != nil {
		return
	}
	for _, nc := range r.s.collectCerts(ctx, r.c, r.conn) {
		if nc.Error != "" {
			r.ev.Certs[nc.Node] = readiness.Missing[[]readiness.Cert](errors.New(nc.Error))
			continue
		}
		l := []readiness.Cert{}
		for _, c := range nc.Certs {
			l = append(l, readiness.Cert{Node: nc.Node, Path: c.Path, DaysLeft: c.DaysLeft, OK: c.Status == "ok"})
		}
		r.ev.Certs[nc.Node] = readiness.Got(l)
	}
}

func collectAlerts(ctx context.Context, r *readinessRun) {
	a, err := r.s.countAlerts(ctx, r.c.Name)
	if err == nil {
		// Trouble of the controller (nobody gets the alerts, its disk is
		// full) is trouble of every cluster.
		var l []Alert
		if l, err = r.s.alerts(ctx, ""); err == nil {
			for _, x := range l {
				if x.Cluster == "" && x.State == "firing" && x.Severity == "critical" {
					a.Controller++
				}
			}
		}
	}
	r.ev.Alerts = readiness.From(a, err)
}

// collectStored reads what the controller already knows: the last drift
// check, the rollouts, the client probe, the drill reports and the DR sites.
func collectStored(ctx context.Context, r *readinessRun) {
	s, name := r.s, r.c.Name
	if d := s.drift.get(name); d != nil {
		r.ev.Drift = readiness.Got(d)
	} else {
		r.ev.Drift = readiness.Missing[*pgconfig.DriftReport](errors.New("no comparison ran since the controller started"))
	}

	r.ev.Rollout = readiness.From(func() (readiness.Rollout, error) {
		applied, _, err := s.Store.LatestApplies(ctx)
		if err != nil {
			return readiness.Rollout{}, err
		}
		last, err := s.Store.LastApplyOK(ctx)
		return readiness.Rollout{Applied: applied[name].Version, LastOK: last[name]}, err
	}())

	r.ev.Drills = readiness.From(func() ([]chaos.Report, error) {
		rows, err := s.Store.Drills(ctx, name, 50)
		if err != nil {
			return nil, err
		}
		out := make([]chaos.Report, len(rows))
		for i, d := range rows {
			if err := json.Unmarshal(d.Report, &out[i]); err != nil {
				return nil, err
			}
			out[i].Status, out[i].Started = d.Status, d.Started
		}
		return out, nil
	}())

	r.ev.DRSites = readiness.From(func() ([]string, error) {
		if _, err := s.Store.ListClusters(ctx); err != nil {
			return nil, err // drSitesOf would answer "none"
		}
		var out []string
		for _, d := range s.drSitesOf(ctx, name) {
			out = append(out, d.Name)
		}
		return out, nil
	}())

	r.ev.ClientProbe = readiness.Missing[readiness.ClientProbe](errors.New("no test ran yet; it needs the cluster address, a load balancer and an applied version"))
	for _, p := range s.probes.all() {
		if p.Cluster == name && p.Service == "rw" {
			r.ev.ClientProbe = readiness.Got(readiness.ClientProbe{At: p.At, OK: p.Up})
		}
	}

	var last *readiness.DRDrill
	if l := s.drDrills(ctx, name); len(l) > 0 {
		last = &readiness.DRDrill{At: l[0].Started, OK: l[0].OK}
	}
	r.ev.DRDrill = readiness.Got(last)
}

func collectTuning(ctx context.Context, r *readinessRun) {
	in, errs, err := r.s.advisorInput(ctx, r.c)
	if err == nil && len(errs) > 0 {
		err = errors.New(strings.Join(errs, "; "))
	}
	if err == nil && in.Stats == nil {
		err = errors.New("the agent of the primary does not report statistics")
	}
	if err != nil {
		r.ev.Tuning = readiness.Missing[[]advisor.Suggestion](err)
		return
	}
	r.ev.Tuning = readiness.Got(advisor.Advise(in))
}

func collectControllerBackup(_ context.Context, r *readinessRun) {
	r.ev.ControllerBackup = readiness.From(r.s.controllerBackupState())
}

func (s *Server) controllerBackupState() (readiness.ControllerBackup, error) {
	b := s.CtlBackup
	if b == nil || b.Key() == nil {
		return readiness.ControllerBackup{}, nil
	}
	out := readiness.ControllerBackup{Configured: true, Copies: -1}
	if last := b.Last(); last != nil {
		out.Error = last.Error
		out.Copies = 0
		for _, sh := range last.Shipped {
			if sh.Error == "" {
				out.Copies++
			}
		}
	}
	// The run result is lost at a restart; the archives are not.
	files, err := ctlbackup.List(b.Dir)
	if err != nil {
		return readiness.ControllerBackup{}, err
	}
	for _, f := range files {
		if t, err := time.Parse(time.RFC3339, f.ModTime); err == nil && t.After(out.Last) {
			out.Last = t
		}
	}
	return out, nil
}

// controllerBackupMetrics writes nothing without a recovery key: then there
// are no backups to watch, and the readiness page says so.
func (s *Server) controllerBackupMetrics(w io.Writer) {
	b, err := s.controllerBackupState()
	if err != nil || !b.Configured {
		return
	}
	var at int64
	if !b.Last.IsZero() {
		at = b.Last.Unix()
	}
	fmt.Fprintf(w, "# HELP pgforge_controller_backup_timestamp_seconds Newest backup of the controller itself (0: none).\n# TYPE pgforge_controller_backup_timestamp_seconds gauge\npgforge_controller_backup_timestamp_seconds %d\n", at)
	// Copies are unknown (-1) after a restart of the controller.
	fmt.Fprintf(w, "# HELP pgforge_controller_backup_ok 1 if the last backup of the controller worked and another server has a copy.\n# TYPE pgforge_controller_backup_ok gauge\npgforge_controller_backup_ok %d\n", b2i(b.Error == "" && b.Copies != 0))
}
