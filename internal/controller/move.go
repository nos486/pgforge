package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/migrate"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/pgmigrate"
	"github.com/nos486/pgforge/internal/pgobjects"
	"github.com/nos486/pgforge/internal/scram"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Moving a database to another cluster behind the shared address. The
// application keeps working on the old cluster while the migration engine
// copies the database. For the switch the shared address holds the queries,
// the old database is closed for writes, the last changes are copied and
// compared, and the route changes.
//
// Up to the route change every failure goes back: the old database opens
// again and nobody notices more than a pause. From then on a move only goes
// forward, because the application may have written to the new cluster. The
// phase is stored before each of these steps, so a controller that restarts
// in the middle knows which of the two applies.

// Phases of a move.
const (
	movePrepare = "prepare" // the clusters open themselves for the copy
	moveCopy    = "copy"    // the engine copies and follows
	moveSwitch  = "switch"  // the application waits; everything can go back
	moveRoute   = "route"   // the new cluster has the database; only forward
	moveFinish  = "finish"  // the application works; cleaning up
	moveDone    = "moved"
	moveCancel  = "cancel"
)

// dbMove is one move, stored with the cluster that has the shared address.
type dbMove struct {
	Database string    `json:"database"`
	From     string    `json:"from"`
	To       string    `json:"to"`
	Phase    string    `json:"phase"`
	By       string    `json:"by"`
	Started  time.Time `json:"started"`
	Workers  int       `json:"workers"`
	// PoolMode is the database's in the shared address.
	PoolMode string `json:"pool_mode"`
	// Tables are kept in sync with logical replication.
	Tables         []pgcopy.Rel `json:"tables,omitempty"`
	AcceptProblems bool         `json:"accept_problems,omitempty"`
	// Back: the switch is being taken back. Once the old database may have
	// opened again, the copy no longer counts, however complete it is.
	Back bool `json:"back,omitempty"`
	// Stopped: the copy waits for the user, who stopped it or must read Error.
	Stopped bool   `json:"stopped,omitempty"`
	Error   string `json:"error,omitempty"`
	// Held: only a person goes on with it (HoldOperations).
	Held bool `json:"held,omitempty"`
	// Roles were created on the target by this move.
	Roles []string `json:"roles,omitempty"`
	// Stored are the versions this move saved, by cluster: only those it may
	// apply without asking.
	Stored map[string]int `json:"stored,omitempty"`
	// Tries and Retry space the attempts of MoveLoop to end a switch.
	Tries int        `json:"tries,omitempty"`
	Retry *time.Time `json:"retry,omitempty"`
	// Job is the running or last job.
	Job          string     `json:"job,omitempty"`
	Switched     *time.Time `json:"switched,omitempty"`
	PauseSeconds float64    `json:"pause_seconds,omitempty"`
	Notes        []string   `json:"notes,omitempty"`
}

func (m *dbMove) active() bool { return m.Phase != moveDone }

// halfway is true while the application may be waiting in the shared address.
func (m *dbMove) halfway() bool { return m.Phase == moveSwitch || m.Phase == moveRoute }

// moveNode is what a move needs from an agent.
type moveNode interface {
	MoveInspect(ctx context.Context, database string, port int) (*agent.MoveSource, error)
	MoveSource(ctx context.Context, r agent.MoveSourceRequest) error
	MoveRoles(ctx context.Context, r agent.MoveRolesRequest) (*agent.MoveRoles, error)
	MoveSettings(ctx context.Context, r agent.MoveSettingsRequest) error
	EntryPause(ctx context.Context, r agent.EntryPauseRequest) error
	MigrationTargetFacts(ctx context.Context) (*agent.MigrationTarget, error)
	migrationCopyNode
}

// moveMu guards the read-change-write of the stored moves.
var moveMu sync.Mutex

func (s *Server) moves(ctx context.Context, home string) (map[string]*dbMove, error) {
	out := map[string]*dbMove{}
	v, err := s.Store.Setting(ctx, "moves/"+home)
	if err != nil || v == "" {
		return out, err
	}
	return out, json.Unmarshal([]byte(v), &out)
}

func (s *Server) activeMove(ctx context.Context, home string) (*dbMove, error) {
	all, err := s.moves(ctx, home)
	for _, m := range all {
		if m.active() {
			return m, err
		}
	}
	return nil, err
}

// putMove stores m; a nil m removes the database's move.
func (s *Server) putMove(ctx context.Context, home, database string, m *dbMove) error {
	moveMu.Lock()
	defer moveMu.Unlock()
	all, err := s.moves(ctx, home)
	if err != nil {
		return err
	}
	who := "move"
	if m == nil {
		delete(all, database)
	} else {
		all[database], who = m, m.By
	}
	v := ""
	if len(all) > 0 {
		b, err := json.Marshal(all)
		if err != nil {
			return err
		}
		v = string(b)
	}
	return s.Store.PutSetting(ctx, "moves/"+home, v, who)
}

// moveSide is one cluster of a move.
type moveSide struct {
	c       *spec.Cluster
	version int
}

func (s *Server) moveSide(ctx context.Context, name string) (moveSide, error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return moveSide{}, fmt.Errorf("cluster %s: %w", name, err)
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	return moveSide{c, row.Version}, err
}

// moveSpecs loads the home cluster, the source and the target.
func (s *Server) moveSpecs(ctx context.Context, home string, m *dbMove) (h, from, to *spec.Cluster, err error) {
	for _, x := range []struct {
		name string
		c    **spec.Cluster
	}{{home, &h}, {m.From, &from}, {m.To, &to}} {
		side, err := s.moveSide(ctx, x.name)
		if err != nil {
			return nil, nil, nil, err
		}
		*x.c = side.c
	}
	return h, from, to, nil
}

func (s *Server) moveAgent(ctx context.Context, c *spec.Cluster) (moveNode, error) {
	if c.IsStandbyCluster() {
		return nil, fmt.Errorf("cluster %s is a DR standby site now, so it cannot take part in a move", c.Name)
	}
	name, n, _, err := s.primaryNode(ctx, c)
	if err != nil {
		return nil, fmt.Errorf("cluster %s: %w", c.Name, err)
	}
	x, ok := n.(moveNode)
	if !ok {
		return nil, fmt.Errorf("the agent of %s cannot move a database; upgrade it", name)
	}
	return x, nil
}

// actingAgent is moveAgent for what must be undone where the databases of c
// are now, also after a DR operation.
func (s *Server) actingAgent(ctx context.Context, c *spec.Cluster) (moveNode, error) {
	c, err := s.actingPrimary(ctx, c)
	if err != nil {
		return nil, err
	}
	return s.moveAgent(ctx, c)
}

// moveSourceConn is how the target reads the source: any database server of
// it, whichever is the primary.
func moveSourceConn(from *spec.Cluster, database, password string) agent.MigrationSource {
	var ips []string
	for _, sv := range from.With(spec.RoleDB) {
		ips = append(ips, sv.IP)
	}
	return agent.MigrationSource{Host: strings.Join(ips, ","), Port: from.Network.Ports.Postgres, Database: database, User: spec.MoveRole, Password: password, SSLMode: "require"}
}

const moveSecret = "move_reader"

// moveSyncFrom is the size from which a table that changes is kept in sync
// instead of being copied again during the pause.
const moveSyncFrom = 64 << 20

func moveTables(f *agent.MigrationFacts) []pgcopy.Rel {
	var out []pgcopy.Rel
	if f.WALLevel != "logical" {
		return nil
	}
	for _, t := range f.Tables {
		if t.Changes > 0 && t.ReplicaIdent && !t.IsPartitioned && t.CopyBytes >= moveSyncFrom {
			out = append(out, pgcopy.Rel{Schema: t.Schema, Name: t.Name})
		}
	}
	return out
}

// entryRouteOf is where the shared address sends a database now.
func entryRouteOf(home *spec.Cluster, database string) spec.EntryRoute {
	for _, r := range home.Entry.Routes {
		if r.Database == database {
			return r
		}
	}
	return resolveRoute(database, home)
}

// moveCheck is the answer of the check.
type moveCheck struct {
	Database string            `json:"database"`
	From     string            `json:"from"`
	To       string            `json:"to"`
	Bytes    int64             `json:"bytes"`
	Roles    []string          `json:"roles"` // to be created on the target
	PoolMode string            `json:"pool_mode"`
	Synced   int               `json:"synced_tables"`
	Findings []migrate.Finding `json:"findings"`
	source   *agent.MoveSource
}

func (k *moveCheck) blocker() string {
	for _, f := range k.Findings {
		if f.Severity == migrate.Blocker {
			return f.Message
		}
	}
	return ""
}

// checkMove judges a move. It changes nothing.
func (s *Server) checkMove(ctx context.Context, home, database, to string) (*moveCheck, error) {
	h, err := s.moveSide(ctx, home)
	if err != nil {
		return nil, err
	}
	out := &moveCheck{Database: database, To: to, Roles: []string{}, Findings: []migrate.Finding{}}
	add := func(sev, code, fix, format string, a ...any) {
		out.Findings = append(out.Findings, migrate.Finding{Severity: sev, Code: code, Message: fmt.Sprintf(format, a...), Fix: fix})
	}
	if !h.c.Entry.Enabled {
		return nil, errors.New("turn the shared address on first: it holds the application's queries during the switch")
	}
	route := entryRouteOf(h.c, database)
	out.From, out.PoolMode = route.Cluster, route.PoolMode
	if out.From == to {
		return nil, fmt.Errorf("database %s is on cluster %s already", database, to)
	}
	from, err := s.moveSide(ctx, out.From)
	if err != nil {
		return nil, err
	}
	dst, err := s.moveSide(ctx, to)
	if err != nil {
		return nil, err
	}
	for _, x := range []moveSide{from, dst} {
		if x.c.IsStandbyCluster() {
			return nil, fmt.Errorf("cluster %s is a DR standby site and read-only", x.c.Name)
		}
	}
	if to != home {
		sx, err := s.sites(ctx)
		if err != nil {
			return nil, err
		}
		if why := sx.cannotServe(h.c, dst.c); why != "" {
			return nil, fmt.Errorf("cluster %s cannot take the database: %s", to, why)
		}
	}
	applied, _, err := s.Store.LatestApplies(ctx)
	if err != nil {
		return nil, err
	}
	for _, x := range []moveSide{h, from, dst} {
		if x.c.Name == home && (out.From == home || to == home) && x.c != h.c {
			continue // the same cluster twice
		}
		if applied[x.c.Name].Version != x.version {
			add(migrate.Blocker, "pending", "apply that cluster first", "cluster %s has saved changes that are not applied; the move would apply them too", x.c.Name)
		}
	}
	if m, err := s.activeMove(ctx, home); err != nil {
		return nil, err
	} else if m != nil {
		add(migrate.Blocker, "busy", "", "database %s is moving; one database moves at a time", m.Database)
	}
	if all, err := s.moves(ctx, home); err != nil {
		return nil, err
	} else if m := all[database]; m != nil && !m.active() {
		add(migrate.Blocker, "old_copy", "drop the old copy first", "the old copy of the last move is still on cluster %s", m.From)
	}
	sn, err := s.moveAgent(ctx, from.c)
	if err != nil {
		return nil, err
	}
	src, err := sn.MoveInspect(ctx, database, from.c.Network.Ports.Postgres)
	if err != nil {
		return nil, fmt.Errorf("cluster %s: %w", out.From, err)
	}
	dn, err := s.moveAgent(ctx, dst.c)
	if err != nil {
		return nil, err
	}
	facts, err := dn.MigrationTargetFacts(ctx)
	if err != nil {
		return nil, fmt.Errorf("cluster %s: %w", to, err)
	}
	out.source, out.Bytes = src, src.Facts.DBBytes
	tables := moveTables(src.Facts)
	out.Synced = len(tables)
	for _, f := range migrate.Check(src.Facts, facts, database) {
		switch f.Code {
		case "ssl", "physical.possible", "table.big": // about other servers, or said below
		case "database.exists":
			add(migrate.Blocker, f.Code, "drop it there if it is an old copy", "cluster %s already has a database named %s", to, database)
		default:
			out.Findings = append(out.Findings, f)
		}
	}
	var slow []string
	for _, t := range src.Facts.Tables {
		if t.Changes > 0 && t.CopyBytes >= migrate.LogicalFrom && !slices.Contains(tables, pgcopy.Rel{Schema: t.Schema, Name: t.Name}) {
			slow = append(slow, t.Schema+"."+t.Name)
		}
	}
	if len(slow) > 0 {
		fix := "give them a primary key"
		if src.Facts.WALLevel != "logical" {
			fix = "set wal_level = logical on the source cluster; that takes a restart"
		}
		add(migrate.Warning, "table.big", fix, "%d tables over 1 GB change and must be copied again during the pause: %s", len(slow), listNames(slow))
	}
	roles, err := dn.MoveRoles(ctx, agent.MoveRolesRequest{Roles: src.Roles})
	if err != nil {
		return nil, fmt.Errorf("roles on cluster %s: %w", to, err)
	}
	out.Roles = roles.Missing
	if len(roles.Conflicts) > 0 {
		add(migrate.Blocker, "role.password", "rename the role on one side, or drop it on the target if nothing uses it", "these users exist on cluster %s with another password: %s", to, listNames(roles.Conflicts))
	}
	for _, r := range src.Roles {
		if r.Superuser && slices.Contains(roles.Missing, r.Name) {
			add(migrate.Warning, "role.superuser", "", "%s is a superuser; it is created on cluster %s without that", r.Name, to)
		}
	}
	if src.Prepared > 0 {
		add(migrate.Warning, "prepared", "commit or roll them back before the switch", "%d prepared transactions are open", src.Prepared)
	}
	if out.PoolMode == "session" {
		add(migrate.Info, "pool.session", "", "the database uses session pooling, so the switch disconnects its clients; they wait when they connect again")
	}
	if n := src.Facts.MatViews; n > 0 {
		add(migrate.Warning, "matviews", "", "%d materialized views are filled during the pause; large ones make it long", n)
	}
	for _, l := range from.c.Backup.Logical {
		if l.Database == database {
			add(migrate.Info, "backup.logical", "", "the backup schedule %s stays on cluster %s and fails after the move; set it up on cluster %s", l.Name, out.From, to)
		}
	}
	slices.SortStableFunc(out.Findings, func(a, b migrate.Finding) int {
		order := map[string]int{migrate.Blocker: 0, migrate.Warning: 1, migrate.Info: 2}
		return cmp.Compare(order[a.Severity], order[b.Severity])
	})
	return out, nil
}

func listNames(l []string) string {
	if len(l) > 5 {
		return strings.Join(l[:5], ", ") + fmt.Sprintf(" and %d more", len(l)-5)
	}
	return strings.Join(l, ", ")
}

// mayApply says whether version of a cluster holds nothing but what is applied
// already or what this move saved.
func (r *moveRun) mayApply(ctx context.Context, name string, version int) (bool, error) {
	applied, _, err := r.s.Store.LatestApplies(ctx)
	return err == nil && (applied[name].Version == version || r.m.Stored[name] == version), err
}

func (r *moveRun) stored(ctx context.Context, name string, version int) error {
	if r.m.Stored == nil {
		r.m.Stored = map[string]int{}
	}
	r.m.Stored[name] = version
	return r.save(ctx, r.m.Phase)
}

// rollout stores a change of one cluster of the move and applies it, or takes
// up the rollout that an earlier attempt did not finish. A move can take days:
// settings that somebody saved in that time are not its to apply. When the
// move cannot go on without the rollout it stops there (must); otherwise the
// change is stored and waits for the next Apply too.
func (r *moveRun) rollout(ctx context.Context, name, reason string, must bool, change func(c *spec.Cluster)) error {
	s, who, emit := r.s, r.who, r.emit
	side, err := s.moveSide(ctx, name)
	if err != nil {
		return err
	}
	c, version := side.c, side.version
	ours, err := r.mayApply(ctx, name, version)
	if err != nil {
		return err
	}
	before, err := yaml.Marshal(c)
	if err != nil {
		return err
	}
	change(c)
	c.ApplyDefaults()
	text, err := yaml.Marshal(c)
	if err != nil {
		return err
	}
	changed := string(before) != string(text)
	if !ours && must {
		return fmt.Errorf("cluster %s has saved changes that are not applied, and the move would apply them too: apply them first, then try again", name)
	}
	if changed {
		if rep := s.report(ctx, c); rep.Blocked {
			for _, f := range rep.Findings {
				if f.Severity == spec.Blocker {
					return fmt.Errorf("cluster %s: %s", name, f.Message)
				}
			}
		}
		if version, err = s.Store.PutCluster(ctx, name, string(text), version, who, reason); err != nil {
			return err
		}
		if ours {
			if err := r.stored(ctx, name, version); err != nil {
				return err
			}
		}
	} else if ours {
		applied, _, err := s.Store.LatestApplies(ctx)
		if err != nil {
			return err
		}
		if applied[name].Version == version {
			return nil
		}
	}
	if !ours {
		note := "apply cluster " + name + ": it has saved changes of its own, so the move did not apply it"
		if !slices.Contains(r.m.Notes, note) {
			r.m.Notes = append(r.m.Notes, note)
		}
		emit(orchestrator.Event{Stage: "apply", Node: name, Status: orchestrator.Skipped, Detail: "it has saved changes of its own; the change of the move waits for its next Apply"})
		return nil
	}
	if err := s.storeSecretsFor(ctx, name, c); err != nil {
		return err
	}
	run, err := s.rolloutJob(ctx, c, name, version)
	if err != nil {
		return err
	}
	emit(orchestrator.Event{Stage: "apply", Node: name, Status: orchestrator.Started, Detail: fmt.Sprintf("version %d", version)})
	start := time.Now().UTC()
	_, err = run(ctx, func(e orchestrator.Event) {
		if e.Status == orchestrator.Failed { // the steps are many; the job shows the ones that matter
			emit(e)
		}
	})
	s.recordApply(Job{ID: newID(), Kind: "apply", Cluster: name, Version: version, Actor: who, Reason: reason, Started: start}, time.Now().UTC(), err)
	if err != nil {
		emit(orchestrator.Event{Stage: "apply", Node: name, Status: orchestrator.Failed, Detail: err.Error()})
		return fmt.Errorf("apply cluster %s: %w", name, err)
	}
	emit(orchestrator.Event{Stage: "apply", Node: name, Status: orchestrator.OK})
	return nil
}

// moveRun is one job of a move.
type moveRun struct {
	s        *Server
	home     string
	m        *dbMove
	who      string
	reason   string
	emit     func(orchestrator.Event)
	waitOpen int // seconds for open transactions
	maxPause int
}

func (r *moveRun) event(st orchestrator.Status, stage, format string, a ...any) {
	r.emit(orchestrator.Event{Stage: stage, Status: st, Detail: fmt.Sprintf(format, a...)})
}

func (r *moveRun) save(ctx context.Context, phase string) error {
	r.m.Phase = phase
	if !r.m.halfway() {
		r.m.Tries, r.m.Retry = 0, nil
	}
	return r.s.putMove(ctx, r.home, r.m.Database, r.m)
}

func (r *moveRun) clusters() []string {
	l := []string{r.home, r.m.From, r.m.To}
	slices.Sort(l)
	return slices.Compact(l)
}

// launchMove starts fn as a job that holds all clusters of the move.
func (s *Server) launchMove(ctx context.Context, home string, m *dbMove, kind, who, reason string, fn func(ctx context.Context, r *moveRun) error, set func(*moveRun)) (string, error) {
	r := &moveRun{s: s, home: home, m: m, who: who, reason: reason}
	if set != nil {
		set(r)
	}
	h, err := s.moveSide(ctx, home)
	if err != nil {
		return "", err
	}
	started := make(chan string, 1)
	id, err := s.launchJobOn(ctx, r.clusters(), who, "move."+kind, home, h.version, m.Database+": "+reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		r.emit = emit
		m.Job, m.Error, m.Held = <-started, "", false // an interrupted job is one without an error
		err := s.putMove(ctx, home, m.Database, m)
		if err == nil {
			err = fn(ctx, r)
		}
		if err != nil {
			m.Error = err.Error()
			if m.halfway() {
				m.Tries++
				at := time.Now().UTC().Add(min(time.Duration(m.Tries)*30*time.Second, 10*time.Minute))
				m.Retry = &at
			}
			if perr := s.putMove(ctx, home, m.Database, m); perr != nil {
				err = errors.Join(err, perr)
			}
		}
		return "", err
	})
	started <- id
	return id, err
}

// prepare opens the clusters for the copy and starts it. It can run again.
func (r *moveRun) prepare(ctx context.Context) error {
	s, m := r.s, r.m
	h, from, to, err := s.moveSpecs(ctx, r.home, m)
	if err != nil {
		return err
	}
	sx, err := s.sites(ctx)
	if err != nil {
		return err
	}
	route := entryRouteOf(h, m.Database)
	why := "database " + m.Database + " moves here"
	if err := r.rollout(ctx, m.To, why+": "+r.reason, true, func(c *spec.Cluster) {
		if c.Name != r.home {
			c.Network.EntrySources = sx.entryFrom(h)
		}
		// The pool settings move along, whatever the defaults here are.
		if !slices.ContainsFunc(c.PgBouncer.Databases, func(d spec.PgBouncerDB) bool { return d.Name == m.Database }) {
			c.PgBouncer.Databases = append(c.PgBouncer.Databases, spec.PgBouncerDB{Name: m.Database, PoolMode: route.PoolMode, PoolSize: route.PoolSize})
		}
	}); err != nil {
		return err
	}
	var readers []string
	for _, sv := range to.With(spec.RoleDB) {
		readers = append(readers, sv.IP)
	}
	if err := r.rollout(ctx, m.From, "database "+m.Database+" is copied from here: "+r.reason, true, func(c *spec.Cluster) { c.Network.MoveReaders = readers }); err != nil {
		return err
	}
	if m.To != r.home {
		name := spec.EntrySecret(m.To)
		if err := s.Store.EnsureSecrets(ctx, r.home, []string{name}); err != nil {
			return err
		}
		sec, err := s.Store.Secrets(ctx, r.home)
		if err != nil {
			return err
		}
		if err := s.setEntryRole(ctx, to, sec[name]); err != nil {
			return fmt.Errorf("role of the shared address on cluster %s: %w", m.To, err)
		}
	}
	r.event(orchestrator.Started, "roles", "")
	if err := s.Store.EnsureSecrets(ctx, m.From, []string{moveSecret}); err != nil {
		return err
	}
	sec, err := s.Store.Secrets(ctx, m.From)
	if err != nil {
		return err
	}
	verifier, err := scram.Verifier(sec[moveSecret])
	if err != nil {
		return err
	}
	sn, err := s.moveAgent(ctx, from)
	if err != nil {
		return err
	}
	if err := sn.MoveSource(ctx, agent.MoveSourceRequest{Database: m.Database, Action: "open", Password: verifier, Tables: m.Tables}); err != nil {
		return err
	}
	if err := r.takeRoles(ctx, sn, to); err != nil {
		return err
	}
	r.event(orchestrator.OK, "roles", "%d roles created on cluster %s", len(m.Roles), m.To)
	if err := r.save(ctx, moveCopy); err != nil {
		return err
	}
	if err := s.startMoveCopy(ctx, m, false); err != nil {
		m.Stopped = true
		return err
	}
	r.event(orchestrator.OK, "copy", "started on cluster %s", m.To)
	return nil
}

// takeRoles creates missing roles on the target and follows password changes
// of those the move created.
func (r *moveRun) takeRoles(ctx context.Context, sn moveNode, to *spec.Cluster) error {
	src, err := sn.MoveInspect(ctx, r.m.Database, moveFromPort(ctx, r))
	if err != nil {
		return err
	}
	dn, err := r.s.moveAgent(ctx, to)
	if err != nil {
		return err
	}
	res, err := dn.MoveRoles(ctx, agent.MoveRolesRequest{Roles: src.Roles, Create: true, Update: r.m.Roles})
	if err != nil {
		return fmt.Errorf("roles on cluster %s: %w", r.m.To, err)
	}
	if len(res.Conflicts) > 0 {
		return fmt.Errorf("these users exist on cluster %s with another password: %s", r.m.To, listNames(res.Conflicts))
	}
	r.m.Roles = append(r.m.Roles, res.Created...)
	return r.s.putMove(ctx, r.home, r.m.Database, r.m)
}

func moveFromPort(ctx context.Context, r *moveRun) int {
	c, err := r.s.loadSpec(ctx, r.m.From)
	if err != nil {
		return spec.DefaultPorts().Postgres
	}
	return c.Network.Ports.Postgres
}

func (s *Server) startMoveCopy(ctx context.Context, m *dbMove, acceptSchema bool) error {
	from, err := s.loadSpec(ctx, m.From)
	if err != nil {
		return err
	}
	to, err := s.loadSpec(ctx, m.To)
	if err != nil {
		return err
	}
	sec, err := s.Store.Secrets(ctx, m.From)
	if err != nil {
		return err
	}
	n, err := s.moveAgent(ctx, to)
	if err != nil {
		return err
	}
	return n.MigrationCopyStart(ctx, agent.MigrationCopyRequest{Source: moveSourceConn(from, m.Database, sec[moveSecret]), Database: m.Database,
		Options: pgmigrate.Options{Workers: m.Workers, AcceptProblems: m.AcceptProblems, AcceptSchema: acceptSchema, Logical: len(m.Tables) > 0}})
}

// poolers calls fn on every load balancer of the shared address at once.
func (r *moveRun) poolers(ctx context.Context, h *spec.Cluster, fn func(ctx context.Context, sv spec.Server, n orchestrator.Node, x moveNode) error) error {
	conn, _, err := r.s.connect(ctx, h)
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	lbs := h.With(spec.RoleLB)
	errs := make([]error, len(lbs))
	for i, sv := range lbs {
		wg.Go(func() {
			n := conn.Nodes[sv.Name]
			x, ok := n.(moveNode)
			if !ok {
				errs[i] = fmt.Errorf("the agent of %s cannot hold a database; upgrade it", sv.Name)
				return
			}
			if err := fn(ctx, sv, n, x); err != nil {
				errs[i] = fmt.Errorf("%s: %w", sv.Name, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (r *moveRun) resume(ctx context.Context, h *spec.Cluster) error {
	return r.poolers(ctx, h, func(ctx context.Context, _ spec.Server, _ orchestrator.Node, x moveNode) error {
		return x.EntryPause(ctx, agent.EntryPauseRequest{Database: r.m.Database, Action: "resume"})
	})
}

// movePoll is how often the switch asks for the engine's state.
var movePoll = 500 * time.Millisecond

// switchOver moves the application. It is also the way back into a switch
// that a restart of the controller interrupted.
func (r *moveRun) switchOver(ctx context.Context) error {
	s, m := r.s, r.m
	h, from, to, err := s.moveSpecs(ctx, r.home, m)
	if err != nil {
		return err
	}
	sn, err := s.moveAgent(ctx, from)
	if err != nil {
		return err
	}
	dn, err := s.moveAgent(ctx, to)
	if err != nil {
		return err
	}
	if row, err := s.Store.GetCluster(ctx, r.home); err != nil {
		return err
	} else if ok, err := r.mayApply(ctx, r.home, row.Version); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("cluster %s has saved changes that are not applied, and the switch writes its shared address: apply them first", r.home)
	}
	if err := r.takeRoles(ctx, sn, to); err != nil {
		return err
	}
	src, err := sn.MoveInspect(ctx, m.Database, from.Network.Ports.Postgres)
	if err != nil {
		return err
	}
	if src.Prepared > 0 {
		return fmt.Errorf("%d prepared transactions are open in %s; commit or roll them back first", src.Prepared, m.Database)
	}
	st, err := dn.MigrationCopyStatus(ctx, m.Database)
	if err != nil {
		return err
	}
	if st == nil || !st.Running || st.Phase != pgmigrate.PhaseFollowing {
		return errors.New("the first copy is not complete yet")
	}
	if err := dn.MoveSettings(ctx, agent.MoveSettingsRequest{Database: m.Database, MoveSettings: src.Settings}); err != nil {
		return fmt.Errorf("settings on cluster %s: %w", m.To, err)
	}

	if err := r.save(ctx, moveSwitch); err != nil {
		return err
	}
	start := time.Now()
	r.event(orchestrator.Started, "pause", "new queries of %s wait", m.Database)
	err = r.poolers(ctx, h, func(ctx context.Context, _ spec.Server, _ orchestrator.Node, x moveNode) error {
		return x.EntryPause(ctx, agent.EntryPauseRequest{Database: m.Database, Action: "pause", Kill: m.PoolMode == "session", WaitSeconds: r.waitOpen})
	})
	if err != nil {
		return r.goBack(ctx, err)
	}
	r.event(orchestrator.OK, "pause", "")
	r.event(orchestrator.Started, "last-copy", "writes in the old database are closed")
	if err := sn.MoveSource(ctx, agent.MoveSourceRequest{Database: m.Database, Action: "lock"}); err != nil {
		return r.goBack(ctx, err)
	}
	left := r.maxPause - int(time.Since(start).Seconds())
	if left < 10 {
		return r.goBack(ctx, fmt.Errorf("the open transactions took most of the %d seconds", r.maxPause))
	}
	if err := dn.MigrationCopyAction(ctx, agent.MigrationAction{Database: m.Database, Action: "switch", MaxPauseSeconds: left}); err != nil {
		return r.goBack(ctx, err)
	}
	if err := r.waitSwitched(ctx, dn, start.Add(time.Duration(r.maxPause)*time.Second)); err != nil {
		return r.goBack(ctx, err)
	}
	r.event(orchestrator.OK, "last-copy", "complete and compared")
	m.PauseSeconds = time.Since(start).Seconds()
	if err := r.save(ctx, moveRoute); err != nil {
		return r.goBack(ctx, err)
	}
	return r.route(ctx, start)
}

// moveGrace is how much longer the switch may take once every row is copied.
const moveGrace = 5 * time.Minute

// waitSwitched waits until the copy is complete. An error means that the
// application goes back to the old database.
func (r *moveRun) waitSwitched(ctx context.Context, dn moveNode, deadline time.Time) error {
	var last error
	copied := false
	for {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		st, err := dn.MigrationCopyStatus(cctx, r.m.Database)
		cancel()
		switch {
		case err != nil:
			last = err
		case st == nil:
			return errors.New("the copy is gone")
		case st.Phase == pgmigrate.PhaseSwitched:
			return nil
		case st.Switch != nil && st.Switch.Finished != nil && !st.Switch.OK:
			return errors.New(st.Switch.Error)
		case !st.Running:
			return fmt.Errorf("the copy stopped: %s", cmp.Or(st.Error, "the agent restarted"))
		case st.Switch != nil && st.Switch.Copied && !copied:
			// Going back from here would throw the whole copy away. What is
			// left takes seconds, unless there are large materialized views.
			copied, deadline = true, deadline.Add(moveGrace)
		}
		if time.Now().After(deadline) {
			if last != nil {
				return fmt.Errorf("cluster %s does not answer: %w", r.m.To, last)
			}
			return errors.New("the last copy was not complete in time")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(movePoll):
		}
	}
}

// goBack opens the old database again and lets the application go on there.
func (r *moveRun) goBack(ctx context.Context, cause error) error {
	r.event(orchestrator.Failed, "switch", "%v", cause)
	r.m.Back = true
	var err error
	for i := range 6 {
		if i > 0 && !pause(ctx, time.Duration(i)*movePoll*4) {
			break
		}
		if err = r.save(ctx, moveSwitch); err == nil {
			err = r.reopen(ctx)
		}
		if err == nil {
			break
		}
		r.event(orchestrator.Failed, "go-back", "%v", err)
	}
	if err != nil {
		// The phase stays: MoveLoop tries again until it works.
		return fmt.Errorf("%w; the old database could not be opened again yet: %w", cause, err)
	}
	r.event(orchestrator.OK, "go-back", "the application works on cluster %s as before", r.m.From)
	r.m.Back = false
	if err := r.save(ctx, moveCopy); err != nil {
		return errors.Join(cause, err)
	}
	return fmt.Errorf("nothing changed, the application works as before: %w", cause)
}

func (r *moveRun) reopen(ctx context.Context) error {
	h, from, _, err := r.s.moveSpecs(ctx, r.home, r.m)
	if err != nil {
		return err
	}
	sn, err := r.s.actingAgent(ctx, from)
	if err != nil {
		return err
	}
	if err := sn.MoveSource(ctx, agent.MoveSourceRequest{Database: r.m.Database, Action: "unlock"}); err != nil {
		return err
	}
	return r.resume(ctx, h)
}

// pause waits, unless the job ends first.
func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// storeRoute saves the database's new route in the shared address.
func (r *moveRun) storeRoute(ctx context.Context) (h *spec.Cluster, want spec.EntryRoute, secrets map[string]string, err error) {
	s, m := r.s, r.m
	side, err := s.moveSide(ctx, r.home)
	if err != nil {
		return nil, want, nil, err
	}
	h = side.c
	to, err := s.loadSpec(ctx, m.To)
	if err != nil {
		return nil, want, nil, err
	}
	want = resolveRoute(m.Database, to)
	routes := slices.DeleteFunc(slices.Clone(h.Entry.Routes), func(x spec.EntryRoute) bool { return x.Database == m.Database })
	if m.To != r.home {
		routes = append(routes, want)
	}
	if !slices.Equal(routes, h.Entry.Routes) {
		ours, err := r.mayApply(ctx, r.home, side.version)
		if err != nil {
			return nil, want, nil, err
		}
		h.Entry.Routes = routes
		text, err := yaml.Marshal(h)
		if err != nil {
			return nil, want, nil, err
		}
		v, err := s.Store.PutCluster(ctx, r.home, string(text), side.version, r.who, "database "+m.Database+" moved: "+r.reason)
		if err != nil {
			return nil, want, nil, err
		}
		if ours {
			if err := r.stored(ctx, r.home, v); err != nil {
				return nil, want, nil, err
			}
		}
	}
	if err := s.storeSecretsFor(ctx, r.home, h); err != nil {
		return nil, want, nil, err
	}
	secrets, err = s.Store.Secrets(ctx, r.home)
	return h, want, secrets, err
}

// route sends the application to the new cluster. It only goes forward, and
// can run again.
func (r *moveRun) route(ctx context.Context, start time.Time) error {
	m := r.m
	r.event(orchestrator.Started, "route", "%s leads to cluster %s", m.Database, m.To)
	// The application waits: an error that can pass is tried again at once.
	h, want, secrets, err := r.storeRoute(ctx)
	for i := 1; err != nil && i < 6; i++ {
		r.event(orchestrator.Failed, "route", "%v", err)
		if !pause(ctx, time.Duration(i)*movePoll*2) {
			break
		}
		h, want, secrets, err = r.storeRoute(ctx)
	}
	if err != nil {
		return fmt.Errorf("the database is on cluster %s now, but its route could not be saved: %w. PGForge tries again by itself", m.To, err)
	}
	push := func(ctx context.Context, sv spec.Server, n orchestrator.Node, x moveNode) error {
		if err := orchestrator.WriteEntry(ctx, h, n, sv, secrets); err != nil {
			return err
		}
		if err := x.EntryPause(ctx, agent.EntryPauseRequest{Database: m.Database, Action: "reload", Host: want.Host, Port: want.Port}); err != nil {
			return err
		}
		return x.EntryPause(ctx, agent.EntryPauseRequest{Database: m.Database, Action: "resume"})
	}
	for i := range 5 {
		if i > 0 && !pause(ctx, time.Duration(i)*movePoll*4) {
			break
		}
		if err = r.poolers(ctx, h, push); err == nil {
			break
		}
		r.event(orchestrator.Failed, "route", "%v", err)
	}
	if err != nil {
		return fmt.Errorf("the database is on cluster %s now, but a load balancer does not send it there yet: %w. PGForge tries again by itself", m.To, err)
	}
	now := time.Now().UTC()
	m.Switched = &now
	if !start.IsZero() {
		m.PauseSeconds = time.Since(start).Seconds()
		r.event(orchestrator.OK, "route", "the application waited %.1f seconds", m.PauseSeconds)
	} else {
		r.event(orchestrator.OK, "route", "")
	}
	if err := r.save(ctx, moveFinish); err != nil {
		return err
	}
	return r.finish(ctx)
}

// finish removes what the move needed. The application already works on the
// new cluster. It can run again.
func (r *moveRun) finish(ctx context.Context) error {
	s, m := r.s, r.m
	_, from, to, err := s.moveSpecs(ctx, r.home, m)
	if err != nil {
		return err
	}
	sn, err := s.moveAgent(ctx, from)
	if err != nil {
		return err
	}
	// First the old copy: a client of the direct address gets an error
	// instead of old rows.
	if err := sn.MoveSource(ctx, agent.MoveSourceRequest{Database: m.Database, Action: "seal"}); err != nil {
		return err
	}
	r.event(orchestrator.OK, "old-copy", "closed on cluster %s", m.From)
	if err := r.settleCopy(ctx, to); err != nil {
		return err
	}
	if err := sn.MoveSource(ctx, agent.MoveSourceRequest{Database: m.Database, Action: "close"}); err != nil {
		return err
	}
	if err := s.Store.DeleteSecret(ctx, m.From, moveSecret); err != nil {
		return err
	}
	if err := r.moveDeclaration(ctx, from); err != nil {
		return err
	}
	if err := r.save(ctx, moveDone); err != nil {
		return err
	}
	r.event(orchestrator.OK, "finish", "take a full backup of cluster %s", m.To)
	return nil
}

// settleCopy waits until the engine has checked the foreign keys and refreshed
// the large materialized views, and removes its records. An agent that
// restarts in that time, or a new primary, starts this work again.
func (r *moveRun) settleCopy(ctx context.Context, to *spec.Cluster) error {
	m := r.m
	step := func() (done bool, err error) {
		dn, err := r.s.moveAgent(ctx, to)
		if err != nil {
			return false, err
		}
		st, err := dn.MigrationCopyStatus(ctx, m.Database)
		switch {
		case err != nil:
			return false, err
		case st == nil:
			return true, nil // done by an earlier attempt
		case st.Running:
			return false, nil
		case !st.Settled && st.Error == "":
			return false, r.s.startMoveCopy(ctx, m, false)
		}
		m.Notes = slices.Clone(st.Problems)
		if !st.Settled {
			m.Notes = append(m.Notes, "checking the foreign keys and refreshing the materialized views stopped: "+st.Error)
		}
		err = dn.MigrationCopyAction(ctx, agent.MigrationAction{Database: m.Database, Action: "forget"})
		return err == nil, err
	}
	for failures := 0; ; {
		done, err := step()
		if done {
			return nil
		}
		if err == nil {
			failures = 0
		} else if failures++; failures > 150 { // about five minutes
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(movePoll * 4):
		}
	}
}

// moveDeclaration moves the database's entries from one spec to the other and
// rolls out every cluster of the move.
func (r *moveRun) moveDeclaration(ctx context.Context, from *spec.Cluster) error {
	s, m := r.s, r.m
	// Readers of one cluster see its history, so it does not name the others.
	why := "database " + m.Database + " moved: " + r.reason
	var decl *spec.Database
	users := map[string]spec.User{}
	for _, u := range from.Users {
		users[u.Name] = u
	}
	for _, d := range from.Databases {
		if d.Name == m.Database {
			decl = &d
		}
	}
	var move []spec.User // the owner and its groups; the other roles exist without a declaration
	if decl != nil {
		for next := []string{decl.Owner}; len(next) > 0; next = next[1:] {
			u, ok := users[next[0]]
			if ok && !slices.ContainsFunc(move, func(x spec.User) bool { return x.Name == u.Name }) {
				move, next = append(move, u), append(next, u.MemberOf...)
			}
		}
		slices.Reverse(move)
		sec, err := s.Store.Secrets(ctx, m.From)
		if err != nil {
			return err
		}
		have, err := s.Store.Secrets(ctx, m.To)
		if err != nil {
			return err
		}
		for _, u := range move {
			if n := pgobjects.SecretName(u.Name); sec[n] != "" && have[n] == "" {
				if err := s.Store.PutSecret(ctx, m.To, n, sec[n]); err != nil {
					return err
				}
			}
		}
	}
	if err := r.rollout(ctx, m.To, why, false, func(c *spec.Cluster) {
		if decl == nil || slices.ContainsFunc(c.Databases, func(d spec.Database) bool { return d.Name == m.Database }) {
			return
		}
		for _, u := range move {
			if !slices.ContainsFunc(c.Users, func(x spec.User) bool { return x.Name == u.Name }) {
				c.Users = append(c.Users, u)
			}
		}
		c.Databases = append(c.Databases, *decl)
	}); err != nil {
		return err
	}
	// The home cluster before the source, which may lose its last route.
	for _, name := range slices.Compact([]string{r.home, m.From}) {
		h, err := s.loadSpec(ctx, r.home)
		if err != nil {
			return err
		}
		if err := r.rollout(ctx, name, why, false, func(c *spec.Cluster) {
			if name != m.From {
				return
			}
			c.Network.MoveReaders = nil
			c.Databases = slices.DeleteFunc(c.Databases, func(d spec.Database) bool { return d.Name == m.Database })
			c.PgBouncer.Databases = slices.DeleteFunc(c.PgBouncer.Databases, func(d spec.PgBouncerDB) bool { return d.Name == m.Database })
			if name != r.home && !slices.ContainsFunc(h.Entry.Routes, func(x spec.EntryRoute) bool { return x.Cluster == name }) {
				c.Network.EntrySources = nil
			}
		}); err != nil {
			return err
		}
	}
	return nil
}

// cancel removes the copy and everything the move changed. The application
// was on the old cluster all the time.
func (r *moveRun) cancel(ctx context.Context) error {
	s, m := r.s, r.m
	h, from, to, err := s.moveSpecs(ctx, r.home, m)
	if err != nil {
		return err
	}
	if err := r.save(ctx, moveCancel); err != nil {
		return err
	}
	dn, err := s.moveAgent(ctx, to)
	if err != nil {
		return err
	}
	st, err := dn.MigrationCopyStatus(ctx, m.Database)
	if err != nil {
		return err
	}
	if st != nil {
		// Only a database that holds this very copy may be dropped.
		if want := moveSourceConn(from, m.Database, "").ID(); st.Source != want {
			return fmt.Errorf("database %s on cluster %s is not the copy of this move (it says %s); drop it by hand", m.Database, m.To, st.Source)
		}
		if err := dn.MigrationCopyAction(ctx, agent.MigrationAction{Database: m.Database, Action: "stop"}); err != nil {
			return err
		}
		if err := dn.MigrationCopyAction(ctx, agent.MigrationAction{Database: m.Database, Action: "forget"}); err != nil {
			return err
		}
		if _, err := s.runObjectOps(ctx, to, r.emit, agent.ObjectOp{Op: "drop_database", Name: m.Database}); err != nil {
			return err
		}
	}
	for _, role := range slices.Backward(m.Roles) {
		// A role that something else uses by now stays.
		_, _ = s.runObjectOps(ctx, to, func(orchestrator.Event) {}, agent.ObjectOp{Op: "drop_role", Name: role})
	}
	sn, err := s.moveAgent(ctx, from)
	if err != nil {
		return err
	}
	if err := sn.MoveSource(ctx, agent.MoveSourceRequest{Database: m.Database, Action: "close"}); err != nil {
		return err
	}
	if err := s.Store.DeleteSecret(ctx, m.From, moveSecret); err != nil {
		return err
	}
	why := "the move of database " + m.Database + " was cancelled: " + r.reason
	if err := r.rollout(ctx, m.From, why, false, func(c *spec.Cluster) { c.Network.MoveReaders = nil }); err != nil {
		return err
	}
	unused := m.To != r.home && !slices.ContainsFunc(h.Entry.Routes, func(x spec.EntryRoute) bool { return x.Cluster == m.To })
	if unused {
		if err := s.setEntryRole(ctx, to, ""); err != nil {
			return err
		}
		if err := s.Store.DeleteSecret(ctx, r.home, spec.EntrySecret(m.To)); err != nil {
			return err
		}
	}
	if err := r.rollout(ctx, m.To, why, false, func(c *spec.Cluster) {
		if unused {
			c.Network.EntrySources = nil
		}
		c.PgBouncer.Databases = slices.DeleteFunc(c.PgBouncer.Databases, func(d spec.PgBouncerDB) bool { return d.Name == m.Database })
	}); err != nil {
		return err
	}
	return s.putMove(ctx, r.home, m.Database, nil)
}

// lostCluster says why a move cannot go on nor be cancelled, or nothing.
func (s *Server) lostCluster(ctx context.Context, m *dbMove) string {
	for _, name := range []string{m.From, m.To} {
		c, err := s.loadSpec(ctx, name)
		if err == nil {
			_, err = s.moveAgent(ctx, c)
		}
		if err != nil {
			return err.Error()
		}
	}
	return ""
}

// lostOld says why the old copy of a finished move cannot be dropped, or
// nothing when its cluster answers.
func (s *Server) lostOld(ctx context.Context, m *dbMove) string {
	c, err := s.loadSpec(ctx, m.From)
	if errors.Is(err, store.ErrNotFound) {
		return "cluster " + m.From + " is not managed here any more"
	}
	if err == nil {
		c, err = s.actingPrimary(ctx, c)
	}
	if err == nil {
		_, _, _, err = s.primaryNode(ctx, c)
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

// backedUp checks that the new cluster has a backup with the moved database.
func (s *Server) backedUp(ctx context.Context, m *dbMove) error {
	to, err := s.loadSpec(ctx, m.To)
	if err != nil {
		return err
	}
	repos := to.With(spec.RoleRepo)
	if len(repos) == 0 {
		return fmt.Errorf("cluster %s has no backup repository", m.To)
	}
	conn, err := s.Connect(to)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	n := conn.Nodes[repos[0].Name]
	if n == nil {
		return fmt.Errorf("%s of cluster %s has no agent", repos[0].Name, m.To)
	}
	raw, err := n.BackupInfo(ctx)
	if err != nil {
		return fmt.Errorf("the backups of cluster %s cannot be read: %w", m.To, err)
	}
	if m.Switched == nil || !lastBackup(raw).After(*m.Switched) {
		return fmt.Errorf("cluster %s has no backup from after the move", m.To)
	}
	return nil
}

// abandon ends a move that lost one of its clusters. It undoes what it can
// reach and names the rest. The shared address stays as it is.
func (r *moveRun) abandon(ctx context.Context) error {
	s, m := r.s, r.m
	h, from, to, err := s.moveSpecs(ctx, r.home, m)
	if err != nil {
		return err
	}
	// The route is stored before any load balancer gets it.
	routed := m.Phase == moveFinish || m.Phase == moveRoute && entryRouteOf(h, m.Database).Cluster == m.To
	locked := m.Phase == moveSwitch || m.Phase == moveRoute && !routed
	try := func(stage string, err error) {
		if err != nil {
			r.event(orchestrator.Failed, stage, "left to do by hand: %v", err)
		} else {
			r.event(orchestrator.OK, stage, "")
		}
	}
	// The copy first: it must not follow a database that is written again.
	forget := func() error {
		dn, err := s.actingAgent(ctx, to)
		if err != nil {
			return err
		}
		st, err := dn.MigrationCopyStatus(ctx, m.Database)
		if err != nil || st == nil {
			return err
		}
		for _, a := range []string{"stop", "forget"} {
			if err := dn.MigrationCopyAction(ctx, agent.MigrationAction{Database: m.Database, Action: a}); err != nil {
				return err
			}
		}
		return nil
	}
	try("copy", forget())
	sn, err := s.actingAgent(ctx, from)
	if locked {
		uerr := err
		if uerr == nil {
			uerr = sn.MoveSource(ctx, agent.MoveSourceRequest{Database: m.Database, Action: "unlock"})
		}
		try("unlock", uerr)
	}
	if err == nil {
		err = sn.MoveSource(ctx, agent.MoveSourceRequest{Database: m.Database, Action: "close"})
	}
	if err == nil {
		err = s.Store.DeleteSecret(ctx, m.From, moveSecret)
	}
	try("role", err)
	if m.Phase == moveSwitch || m.Phase == moveRoute {
		try("resume", r.resume(ctx, h))
	}
	// Stored only: the servers may be gone. The next Apply brings it there.
	side, err := s.moveSide(ctx, m.From)
	if err == nil && len(side.c.Network.MoveReaders) > 0 {
		side.c.Network.MoveReaders = nil
		var text []byte
		if text, err = yaml.Marshal(side.c); err == nil {
			_, err = s.Store.PutCluster(ctx, m.From, string(text), side.version, r.who, "the move of database "+m.Database+" was abandoned: "+r.reason)
		}
	}
	try("access", err)
	if err := s.putMove(ctx, r.home, m.Database, nil); err != nil {
		return err
	}
	if routed {
		r.event(orchestrator.OK, "next", "the application was on cluster %s already. The copy on %s has the rows from before the switch only and refuses connections; drop it when you do not need it", m.To, m.From)
	} else {
		r.event(orchestrator.OK, "next", "the application stays on cluster %s. Drop the unfinished copy of %s on cluster %s before you use that name there", m.From, m.Database, m.To)
	}
	r.event(orchestrator.OK, "next", "send databases of a DR standby site to its primary site and save the shared address, then apply the clusters")
	return nil
}

// dropOld drops the locked copy on the old cluster.
func (r *moveRun) dropOld(ctx context.Context) error {
	from, err := r.s.loadSpec(ctx, r.m.From)
	if err != nil {
		return err
	}
	if from, err = r.s.actingPrimary(ctx, from); err != nil {
		return err
	}
	_, n, _, err := r.s.primaryObjects(ctx, from)
	if err != nil {
		return err
	}
	live, err := n.Objects(ctx)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(live.Databases, func(d agent.PGDatabase) bool { return d.Name == r.m.Database })
	if i >= 0 {
		if live.Databases[i].AllowConn {
			return fmt.Errorf("database %s on cluster %s accepts connections again, so it is not the old copy any more; drop it on the Databases page if you mean it", r.m.Database, r.m.From)
		}
		if _, err := r.s.runObjectOps(ctx, from, r.emit, agent.ObjectOp{Op: "drop_database", Name: r.m.Database}); err != nil {
			return err
		}
	}
	return r.s.putMove(ctx, r.home, r.m.Database, nil)
}

// settle ends a switch that was interrupted.
func (r *moveRun) settle(ctx context.Context) error {
	cause := errors.New("the controller restarted during the switch")
	_, _, to, err := r.s.moveSpecs(ctx, r.home, r.m)
	if err != nil {
		return err
	}
	if r.m.Back {
		return r.goBack(ctx, cause)
	}
	if dn, err := r.s.moveAgent(ctx, to); err == nil {
		if st, err := dn.MigrationCopyStatus(ctx, r.m.Database); err == nil && st != nil && st.Phase == pgmigrate.PhaseSwitched {
			if err := r.save(ctx, moveRoute); err != nil {
				return err
			}
			return r.route(ctx, time.Time{})
		}
	}
	return r.goBack(ctx, cause)
}

// next is the job that brings a move forward from its phase.
func (r *moveRun) next(ctx context.Context) error {
	switch r.m.Phase {
	case movePrepare:
		return r.prepare(ctx)
	case moveSwitch:
		return r.settle(ctx)
	case moveRoute:
		return r.route(ctx, time.Time{})
	case moveFinish:
		return r.finish(ctx)
	case moveCancel:
		return r.cancel(ctx)
	}
	return nil
}

// MoveLoop keeps the copies of moves running and takes up moves that a
// restart of the controller interrupted.
func (s *Server) MoveLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.resumeMoves(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) resumeMoves(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("moves", "err", err)
		return
	}
	for _, row := range rows {
		all, err := s.moves(ctx, row.Name)
		if err != nil {
			s.Log.Warn("moves", "cluster", row.Name, "err", err)
			continue
		}
		for db, m := range all {
			switch {
			case m.Phase == moveDone || m.Held || s.jobs.busy(row.Name):
			case m.halfway() && m.Retry != nil && time.Now().Before(*m.Retry):
			case m.Phase == moveCopy:
				if err := s.resumeMoveCopy(ctx, row.Name, m); err != nil {
					s.Log.Warn("the copy of a move was not continued", "cluster", row.Name, "database", db, "err", err)
				}
			// A switch must never stay half done. The other phases wait for
			// the user after an error; without one they were interrupted.
			case m.halfway() || m.Error == "":
				if _, err := s.launchMove(ctx, row.Name, m, "continue", m.By, "taken up again by the controller", func(ctx context.Context, r *moveRun) error { return r.next(ctx) }, nil); err != nil {
					s.Log.Warn("a move was not continued", "cluster", row.Name, "database", db, "err", err)
				}
			}
		}
	}
}

// resumeMoveCopy starts the copy again after a failover or a restart of the
// target. A copy that stopped with an error waits for the user.
func (s *Server) resumeMoveCopy(ctx context.Context, home string, m *dbMove) error {
	if m.Stopped {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	to, err := s.loadSpec(ctx, m.To)
	if err != nil {
		return err
	}
	from, err := s.loadSpec(ctx, m.From)
	if err != nil {
		return err
	}
	for _, c := range []*spec.Cluster{from, to} {
		if c.IsStandbyCluster() {
			m.Stopped, m.Error = true, "cluster "+c.Name+" is a DR standby site now, so this move cannot go on. Abandon it"
			return s.putMove(ctx, home, m.Database, m)
		}
	}
	n, err := s.moveAgent(ctx, to)
	if err != nil {
		return err
	}
	st, err := n.MigrationCopyStatus(ctx, m.Database)
	switch {
	case err != nil:
		return err
	case st != nil && st.Running:
		return nil
	case st != nil && st.Phase == pgmigrate.PhaseSwitched:
		// The switch went back although the copy was complete by then. The
		// old database has changed since, so this copy is worthless.
		m.Stopped, m.Error = true, "the last switch went back after the copy was complete, so the copy is out of date. Cancel the move and start it again"
		return s.putMove(ctx, home, m.Database, m)
	case st != nil && st.Error != "":
		m.Stopped, m.Error = true, st.Error
		return s.putMove(ctx, home, m.Database, m)
	}
	return s.startMoveCopy(ctx, m, false)
}

// moveView is a move with the live state of its copy.
type moveView struct {
	*dbMove
	Running bool              `json:"running"` // a job works on it
	Copy    *pgmigrate.Status `json:"copy,omitempty"`
	// Lost says which cluster of the move does not work.
	Lost string `json:"lost,omitempty"`
}

func (s *Server) seesMove(r *http.Request, home string, m *dbMove) bool {
	return sees(r, home) && sees(r, m.From) && sees(r, m.To)
}

func (s *Server) getMoves(w http.ResponseWriter, r *http.Request) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	all, err := s.moves(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := []moveView{}
	for _, db := range slices.Sorted(maps.Keys(all)) {
		m := all[db]
		if !s.seesMove(r, c.Name, m) {
			continue
		}
		v := moveView{dbMove: m}
		if j, ok := s.jobs.get(m.Job); ok {
			v.Running = j.Running
		}
		if m.Phase == moveCopy || m.Phase == moveSwitch {
			ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			if to, err := s.loadSpec(ctx, m.To); err == nil {
				if n, err := s.moveAgent(ctx, to); err == nil {
					v.Copy, _ = n.MigrationCopyStatus(ctx, db)
				}
			}
			cancel()
		}
		if !v.Running {
			ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			if m.active() {
				v.Lost = s.lostCluster(ctx, m)
			} else {
				v.Lost = s.lostOld(ctx, m)
			}
			cancel()
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, map[string]any{"moves": out})
}

// mayMove checks that the user may change every cluster of a move.
func mayMove(r *http.Request, clusters ...string) error {
	for _, c := range clusters {
		if !canOn(r, PermConfigApply, c) {
			return fmt.Errorf("cluster %q: not found, or you may not change it", c)
		}
	}
	return nil
}

type moveRequest struct {
	Database string `json:"database"`
	To       string `json:"to"`
	Workers  int    `json:"workers"`
}

func (s *Server) moveChecked(w http.ResponseWriter, r *http.Request) (*moveCheck, moveRequest, bool) {
	var req moveRequest
	if !decodeStrict(w, r, &req) {
		return nil, req, false
	}
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return nil, req, false
	}
	if req.Database == "" || spec.ReservedDatabases[req.Database] {
		writeErr(w, http.StatusBadRequest, errors.New("name the database to move"))
		return nil, req, false
	}
	if req.Workers == 0 {
		req.Workers = 4
	}
	if req.Workers < 1 || req.Workers > agent.MigrationMaxWorkers {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("workers must be between 1 and %d", agent.MigrationMaxWorkers))
		return nil, req, false
	}
	if err := mayMove(r, req.To, entryRouteOf(c, req.Database).Cluster); err != nil {
		writeErr(w, http.StatusForbidden, err)
		return nil, req, false
	}
	k, err := s.checkMove(r.Context(), c.Name, req.Database, req.To)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return nil, req, false
	}
	return k, req, true
}

func (s *Server) postMoveCheck(w http.ResponseWriter, r *http.Request) {
	if k, _, ok := s.moveChecked(w, r); ok {
		writeJSON(w, http.StatusOK, k)
	}
}

// moveJob starts a job of a move and answers the request.
func (s *Server) moveJob(w http.ResponseWriter, r *http.Request, home string, m *dbMove, kind, reason string, fn func(ctx context.Context, run *moveRun) error, set func(*moveRun)) {
	id, err := s.launchMove(r.Context(), home, m, kind, actor(r), reason, fn, set)
	var busy errBusy
	switch {
	case errors.As(err, &busy):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "another operation is running on one of the clusters of this move", "job": busy.job})
	case err != nil:
		writeErr(w, http.StatusInternalServerError, err)
	default:
		w.Header().Set("Location", "/api/v1/jobs/"+id)
		writeJSON(w, http.StatusAccepted, map[string]any{"job": id})
	}
}

func (s *Server) postMove(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	k, req, ok := s.moveChecked(w, r)
	if !ok {
		return
	}
	if b := k.blocker(); b != "" {
		writeErr(w, http.StatusConflict, fmt.Errorf("the check found a blocker: %s", b))
		return
	}
	home := r.PathValue("name")
	m := &dbMove{Database: k.Database, From: k.From, To: k.To, Phase: movePrepare, By: actor(r), Started: time.Now().UTC(), Workers: req.Workers,
		PoolMode: k.PoolMode, Tables: moveTables(k.source.Facts)}
	s.moveJob(w, r, home, m, "start", reason, func(ctx context.Context, run *moveRun) error { return run.prepare(ctx) }, nil)
}

// moveAction is the body of POST .../moves/{database}.
type moveAction struct {
	Action string `json:"action"` // switch, stop, continue, cancel, abandon or drop_old
	// MaxPauseSeconds is how long the application may wait (default 60).
	MaxPauseSeconds int `json:"max_pause_seconds"`
	// WaitSeconds is how long open transactions may take (default 20).
	WaitSeconds    int    `json:"wait_seconds"`
	AcceptProblems bool   `json:"accept_problems"`
	AcceptSchema   bool   `json:"accept_schema"`
	Confirm        string `json:"confirm"` // drop_old: the database's name
	// WithoutBackup drops the old copy although the new cluster has no backup
	// from after the move.
	WithoutBackup bool `json:"without_backup"`
}

func (s *Server) postMoveAction(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var a moveAction
	if !decodeStrict(w, r, &a) {
		return
	}
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	all, err := s.moves(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	m := all[r.PathValue("database")]
	if m == nil || !s.seesMove(r, c.Name, m) {
		writeErr(w, http.StatusNotFound, errors.New("this database is not moving"))
		return
	}
	if err := mayMove(r, m.From, m.To); err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	if s.jobs.busy(c.Name) {
		writeErr(w, http.StatusConflict, errBusy{})
		return
	}
	wrong := func() {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s is not possible in phase %s", a.Action, m.Phase))
	}
	switch a.Action {
	case "switch":
		if m.Phase != moveCopy {
			wrong()
			return
		}
		if a.MaxPauseSeconds == 0 {
			a.MaxPauseSeconds = min(60, c.Entry.QueryWaitTimeout-10)
		}
		if a.WaitSeconds == 0 {
			a.WaitSeconds = min(20, a.MaxPauseSeconds/2)
		}
		switch limit := c.Entry.QueryWaitTimeout - 10; {
		case a.MaxPauseSeconds < 20 || a.MaxPauseSeconds > limit:
			writeErr(w, http.StatusBadRequest, fmt.Errorf("max_pause_seconds must be between 20 and %d: a query that waits longer than the shared address' limit (%d seconds) fails. Raise that limit first if the pause needs more", limit, c.Entry.QueryWaitTimeout))
			return
		case a.WaitSeconds < 1 || a.WaitSeconds > a.MaxPauseSeconds-10:
			writeErr(w, http.StatusBadRequest, errors.New("wait_seconds must leave at least 10 seconds of the pause for the last copy"))
			return
		}
		s.moveJob(w, r, c.Name, m, "switch", reason, func(ctx context.Context, run *moveRun) error { return run.switchOver(ctx) },
			func(run *moveRun) { run.maxPause, run.waitOpen = a.MaxPauseSeconds, a.WaitSeconds })
	case "stop":
		if m.Phase != moveCopy {
			wrong()
			return
		}
		m.Stopped = true
		if err := s.putMove(r.Context(), c.Name, m.Database, m); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		to, err := s.loadSpec(r.Context(), m.To)
		if err == nil {
			var n moveNode
			if n, err = s.moveAgent(r.Context(), to); err == nil {
				err = n.MigrationCopyAction(r.Context(), agent.MigrationAction{Database: m.Database, Action: "stop"})
			}
		}
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		_ = s.Store.Audit(r.Context(), actor(r), "move.stop", c.Name, m.Database+": "+reason)
		writeJSON(w, http.StatusOK, map[string]any{"stopped": m.Database})
	case "continue":
		switch m.Phase {
		case moveDone:
			wrong()
		case moveCopy:
			m.AcceptProblems = m.AcceptProblems || a.AcceptProblems
			if err := s.startMoveCopy(r.Context(), m, a.AcceptSchema); err != nil {
				writeErr(w, http.StatusConflict, err)
				return
			}
			m.Stopped, m.Error, m.Held = false, "", false
			if err := s.putMove(r.Context(), c.Name, m.Database, m); err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			_ = s.Store.Audit(r.Context(), actor(r), "move.continue", c.Name, m.Database+": "+reason)
			writeJSON(w, http.StatusOK, map[string]any{"continued": m.Database})
		default:
			s.moveJob(w, r, c.Name, m, "continue", reason, func(ctx context.Context, run *moveRun) error { return run.next(ctx) }, nil)
		}
	case "cancel":
		if m.Phase != movePrepare && m.Phase != moveCopy && m.Phase != moveCancel {
			wrong()
			return
		}
		s.moveJob(w, r, c.Name, m, "cancel", reason, func(ctx context.Context, run *moveRun) error { return run.cancel(ctx) }, nil)
	case "abandon":
		if m.Phase == moveDone {
			wrong()
			return
		}
		if s.lostCluster(r.Context(), m) == "" {
			writeErr(w, http.StatusConflict, errors.New("both clusters of the move work: finish it, or cancel it before the switch"))
			return
		}
		s.moveJob(w, r, c.Name, m, "abandon", reason, func(ctx context.Context, run *moveRun) error { return run.abandon(ctx) }, nil)
	case "forget":
		switch {
		case m.Held:
		case m.active():
			writeErr(w, http.StatusConflict, errors.New("only a move that this controller found unfinished in its backup can be forgotten: cancel it, or finish it"))
			return
		case s.lostOld(r.Context(), m) == "":
			writeErr(w, http.StatusConflict, fmt.Errorf("cluster %s works: drop the old copy there", m.From))
			return
		}
		if err := s.putMove(r.Context(), c.Name, m.Database, nil); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		_ = s.Store.Audit(r.Context(), actor(r), "move.forget", c.Name, m.Database+" in phase "+m.Phase+": "+reason)
		writeJSON(w, http.StatusOK, map[string]any{"forgotten": m.Database})
	case "drop_old":
		if m.Phase != moveDone {
			wrong()
			return
		}
		if a.Confirm != m.Database {
			writeErr(w, http.StatusBadRequest, errors.New("confirm must be the name of the database"))
			return
		}
		if !a.WithoutBackup {
			if err := s.backedUp(r.Context(), m); err != nil {
				writeErr(w, http.StatusConflict, fmt.Errorf("%w: take one first, or accept that the old copy is the only other one (without_backup)", err))
				return
			}
		}
		s.moveJob(w, r, c.Name, m, "drop-old", reason, func(ctx context.Context, run *moveRun) error { return run.dropOld(ctx) }, nil)
	default:
		writeErr(w, http.StatusBadRequest, errors.New("action must be switch, stop, continue, cancel, abandon, forget or drop_old"))
	}
}
