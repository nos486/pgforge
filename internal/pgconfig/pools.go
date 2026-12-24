package pgconfig

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/standards"
	"github.com/nos486/pgfort/internal/tune"
)

// Per-server settings that are not PostgreSQL parameters: the PgBouncer
// connection limits, the failover priority, and the host memory that follows
// shared_buffers.

const pgbouncerINI = "/app/pgbouncer/config/pgbouncer.ini"

// ReservedConnections of max_connections are kept away from PgBouncer, for
// superusers, Patroni, monitoring and backups.
const ReservedConnections = 20

// PoolChange is one server whose PgBouncer limits change.
type PoolChange struct {
	Server string `json:"server"`
	// Before and After are the most connections PgBouncer opens (spec.ConnectionCap).
	Before int `json:"before"`
	After  int `json:"after"`
	// NeedsRestart: the new limit counts on a higher max_connections that is
	// active only after the rolling restart.
	NeedsRestart bool `json:"needs_restart,omitempty"`
}

// PostgresChanges counts the changes of PostgreSQL parameters in the DCS and
// in the servers' overrides (what the sandbox checks).
func (p *Plan) PostgresChanges() int {
	n := 0
	for _, c := range p.Changes {
		if !strings.ContainsAny(c.Scope, ":/") {
			n++
		}
	}
	return n
}

// PoolsNeedRestart reports whether a pool counts on a pending max_connections.
func (p *Plan) PoolsNeedRestart() bool {
	for _, c := range p.Pools {
		if c.NeedsRestart {
			return true
		}
	}
	return false
}

func (p *Plan) diffPools(old, cur *spec.Cluster, oldP, newP map[string]string) {
	oldMax, _ := strconv.Atoi(oldP["max_connections"])
	newMax, _ := strconv.Atoi(newP["max_connections"])
	for _, s := range cur.With(spec.RoleDB) {
		o, ok := old.Server(s.Name)
		if !ok || !o.Has(spec.RoleDB) {
			continue
		}
		before, after := old.PgBouncerFor(o), cur.PgBouncerFor(s)
		changed := false
		for _, n := range spec.PoolSettings {
			b, a := *before.Field(n), *after.Field(n)
			if b == a {
				continue
			}
			changed = true
			p.Changes = append(p.Changes, Change{Name: n, Scope: "pgbouncer/" + s.Name, Before: limitText(b), After: limitText(a), Apply: "reload"})
		}
		if !changed {
			continue
		}
		pc := PoolChange{Server: s.Name}
		pc.Before, _ = old.ConnectionCap(o)
		pc.After, _ = cur.ConnectionCap(s)
		pc.NeedsRestart = newMax > oldMax && pc.After > pc.Before && pc.After+ReservedConnections > oldMax
		p.Pools = append(p.Pools, pc)
	}
}

func limitText(n int) string {
	if n == 0 {
		return "no limit"
	}
	return strconv.Itoa(n)
}

// diffServer compares the other per-server settings; true means the server
// needs a new patroni.yml.
func (p *Plan) diffServer(o, s spec.Server) bool {
	prio := func(s spec.Server) int { return max(s.FailoverPriority, 1) }
	if s.RAMMB != o.RAMMB {
		p.Changes = append(p.Changes, Change{Name: "ram_mb", Scope: "server/" + s.Name, Before: strconv.Itoa(o.RAMMB), After: strconv.Itoa(s.RAMMB), Apply: "none"})
	}
	if s.CPUs != o.CPUs {
		p.Changes = append(p.Changes, Change{Name: "cpus", Scope: "server/" + s.Name, Before: strconv.Itoa(o.CPUs), After: strconv.Itoa(s.CPUs), Apply: "none"})
	}
	if s.Shm() != o.Shm() {
		p.Changes = append(p.Changes, Change{Name: "shm_mb", Scope: "server/" + s.Name, Before: strconv.Itoa(o.Shm()), After: strconv.Itoa(s.Shm()), Apply: "restart"})
		p.Containers = append(p.Containers, s.Name)
		p.Restart = true
	}
	if s.NoFailover || prio(o) == prio(s) {
		return false
	}
	p.Changes = append(p.Changes, Change{Name: "failover_priority", Scope: "server/" + s.Name, Before: strconv.Itoa(prio(o)), After: strconv.Itoa(prio(s)), Apply: "reload"})
	return true
}

type poolPhase int

const (
	poolsLower  poolPhase = iota // limits that go down, before PostgreSQL changes
	poolsRaise                   // the others, once PostgreSQL runs the new values
	poolsRevert                  // undo what was written
	poolsAll                     // the rest, after the rolling restart
)

// FinishPools writes the limits that waited for the rolling restart.
func (e *Executor) FinishPools(ctx context.Context) error {
	return e.writePools(ctx, e.Cluster, poolsAll)
}

func (e *Executor) writePools(ctx context.Context, c *spec.Cluster, phase poolPhase) error {
	for _, pc := range e.Plan.Pools {
		done := e.poolsDone[pc.Server]
		switch phase {
		case poolsLower:
			if pc.After >= pc.Before {
				continue
			}
		case poolsRaise:
			if done {
				continue
			}
			if pc.NeedsRestart {
				e.emit("pgbouncer", pc.Server, orchestrator.Skipped, "the higher limits wait for the restart that raises max_connections")
				continue
			}
		case poolsRevert:
			if !done {
				continue
			}
		case poolsAll:
			if done {
				continue
			}
		}
		s, ok := c.Server(pc.Server)
		if !ok || e.away(pc.Server) {
			continue
		}
		if e.poolsDone == nil {
			e.poolsDone = map[string]bool{}
		}
		e.poolsDone[pc.Server] = phase != poolsRevert
		e.emit("pgbouncer", pc.Server, orchestrator.Started, "")
		err := e.writeFile(ctx, c, s, pgbouncerINI)
		if err == nil {
			err = e.Nodes[pc.Server].ReloadPgBouncer(ctx)
		}
		if err != nil {
			e.emit("pgbouncer", pc.Server, orchestrator.Failed, err.Error())
			return fmt.Errorf("PgBouncer on %s: %w", pc.Server, err)
		}
		e.emit("pgbouncer", pc.Server, orchestrator.OK, "limits written and reloaded")
	}
	return nil
}

// hostMemoryNode is an agent that can move the huge page reservation.
type hostMemoryNode interface {
	SetHostMemory(ctx context.Context, req agent.HostMemoryRequest) (*agent.HostMemory, error)
}

func kernelFor(c *spec.Cluster, s spec.Server) (standards.Kernel, map[string]string, error) {
	p, err := render.ServerParameters(c, s)
	if err != nil {
		return standards.Kernel{}, nil, err
	}
	return standards.ComputeKernel(c, standards.Host{Server: s}, p), p, nil
}

// ReserveHostMemory is for work that starts PostgreSQL with the stored
// settings in another way than a rolling restart: a value that still waits for
// its restart takes effect there too. Without names it is for every server.
func (e *Executor) ReserveHostMemory(ctx context.Context, names ...string) error {
	return e.reserveHostMemory(ctx, false, names...)
}

// reserveHostMemory makes sure the host reserves the huge pages the desired
// shared_buffers needs. With huge_pages=on PostgreSQL would not start
// without them, so a failure stops the work; with "try" it only warns.
// changedOnly looks at the servers whose reservation this plan raises;
// otherwise every server is compared with what its kernel reports (a rolling
// restart may bring in values that were stored another way).
func (e *Executor) reserveHostMemory(ctx context.Context, changedOnly bool, names ...string) error {
	var bad []error
	for _, s := range e.Cluster.With(spec.RoleDB) {
		if len(names) > 0 && !slices.Contains(names, s.Name) {
			continue
		}
		want, params, err := kernelFor(e.Cluster, s)
		if err != nil {
			return err
		}
		n, ok := e.Nodes[s.Name].(hostMemoryNode)
		if !ok || want.NrHugepages == 0 {
			continue
		}
		if changedOnly {
			if e.Previous == nil {
				return nil
			}
			o, _ := e.Previous.Server(s.Name)
			if before, _, err := kernelFor(e.Previous, o); err != nil || want.NrHugepages <= before.NrHugepages {
				continue
			}
			if e.away(s.Name) && params["huge_pages"] == "on" {
				return fmt.Errorf("%s does not answer. It has to reserve memory for shared_buffers %s first, or its PostgreSQL does not start with the new values: wait until the server is back, or set huge_pages to try on it", s.Name, params["shared_buffers"])
			}
		}
		if e.away(s.Name) {
			continue
		}
		f, err := e.Nodes[s.Name].Facts(ctx)
		if err == nil && f.HugePagesTotal >= want.NrHugepages {
			continue
		}
		e.emit("host-memory", s.Name, orchestrator.Started, fmt.Sprintf("reserving %d huge pages for shared_buffers %s", want.NrHugepages, params["shared_buffers"]))
		if _, err = n.SetHostMemory(ctx, hostMemory(want)); err == nil {
			e.emit("host-memory", s.Name, orchestrator.OK, "reserved")
			continue
		}
		detail := err.Error()
		fits := false
		if sb, perr := tune.ParseBytes(params["shared_buffers"], 8192); perr == nil {
			fits = int64(f.HugePagesTotal)*standards.HugePageSize > sb
		}
		oldAgent := strings.Contains(detail, "404")
		if oldAgent {
			detail = "the agent on this server is too old to reserve huge pages; update it"
		}
		switch {
		case params["huge_pages"] != "on":
			e.emit("host-memory", s.Name, orchestrator.Skipped, detail+"; PostgreSQL starts without huge pages (huge_pages is not on)")
		case !changedOnly && (fits || oldAgent):
			e.emit("host-memory", s.Name, orchestrator.Skipped, detail)
		default:
			e.emit("host-memory", s.Name, orchestrator.Failed, detail)
			err := errors.New("huge pages on " + s.Name + ": " + detail + ". Free memory or reboot the server and try again, or set huge_pages to try on it")
			if changedOnly {
				return err
			}
			bad = append(bad, err) // the others may have to start all the same
		}
	}
	return errors.Join(bad...)
}

func hostMemory(k standards.Kernel) agent.HostMemoryRequest {
	return agent.HostMemoryRequest{NrHugepages: k.NrHugepages, OvercommitRatio: k.OvercommitRatio}
}

// trimHostMemory gives huge pages back that no running or configured
// shared_buffers needs any more. Best effort: a larger reservation only
// wastes memory.
func (e *Executor) trimHostMemory(ctx context.Context) {
	if e.Cluster.ServersInUse {
		return // the pages belong to another program
	}
	cl, err := e.state(ctx)
	if err != nil {
		return
	}
	for _, s := range e.Cluster.With(spec.RoleDB) {
		n, ok := e.Nodes[s.Name].(hostMemoryNode)
		m, member := cl.Member(s.Name)
		if !ok || !member || m.PendingRestart || !m.Healthy() {
			continue
		}
		k, params, err := kernelFor(e.Cluster, s)
		if err != nil || s.RAMMB == 0 || (k.NrHugepages == 0 && params["huge_pages"] != "off") {
			continue
		}
		f, err := e.Nodes[s.Name].Facts(ctx)
		// Only pages nobody uses: something else on the host may own them.
		if err != nil || f.HugePagesTotal <= k.NrHugepages || f.HugePagesFree < f.HugePagesTotal-k.NrHugepages {
			continue
		}
		if _, err := n.SetHostMemory(ctx, hostMemory(k)); err != nil {
			e.emit("host-memory", s.Name, orchestrator.Skipped, "unused huge pages stay reserved: "+err.Error())
			continue
		}
		e.emit("host-memory", s.Name, orchestrator.OK, fmt.Sprintf("huge pages lowered from %d to %d", f.HugePagesTotal, k.NrHugepages))
	}
}
