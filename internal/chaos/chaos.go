// Package chaos runs failover drills (plan §17 item 1, "game day"): it
// injects one fault on the primary through its agent, measures how long the
// cluster takes to elect a new leader and to serve pg_rw through HAProxy
// again (RTO) and how much WAL the old primary had that the new one never
// received (RPO), compares both with the cluster's SLA, and always takes the
// fault back. The agent undoes the fault by itself if the controller does
// not (agent/chaos.go).
package chaos

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// Scenarios are the agent's faults.
const (
	KillPostgres  = agent.FaultKillPostgres
	KillContainer = agent.FaultKillContainer
	Network       = agent.FaultNetwork
	DiskFill      = agent.FaultDiskFill
)

// Scenario describes one drill for the panel.
type Scenario struct {
	Name        string `json:"name"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Failover    bool   `json:"failover"` // a new leader is expected
}

// Scenarios lists the drills.
var Scenarios = []Scenario{
	{KillPostgres, "Crash PostgreSQL on the primary",
		"pg_ctl stop -m immediate inside the postgres container. Patroni keeps the leader key and restarts PostgreSQL (crash recovery); measures the outage until pg_rw serves again.", false},
	{KillContainer, "Kill the primary's postgres container",
		"docker kill of Patroni and PostgreSQL together, like a node crash. The leader key expires and a replica is promoted. The container is started again afterwards and rejoins as a replica (pg_rewind).", true},
	{Network, "Cut the primary off the network",
		"An nftables table of its own drops all traffic between the primary and the other cluster servers (the controller stays reachable). The primary demotes itself, a replica is promoted, then the cut is removed.", true},
	{DiskFill, "Fill a data disk",
		"A balloon file fills one data filesystem of the primary to a used ratio (default 92%, at most 97%) for the hold time. Checks that the disk guard engages and pg_rw keeps serving; then the file is deleted.", false},
}

// Find returns the scenario with the name.
func Find(name string) (Scenario, bool) {
	for _, s := range Scenarios {
		if s.Name == name {
			return s, true
		}
	}
	return Scenario{}, false
}

// Request is what the operator asks for.
type Request struct {
	Scenario string `json:"scenario"`
	// MaxSeconds is the safety stop: the fault is taken back at the latest
	// then, recovered or not (default 300, 30 to 1800).
	MaxSeconds int `json:"max_seconds,omitempty"`
	// HoldSeconds keeps a disk-fill (default 60) or keeps the network cut
	// after the failover (default 0) before the undo.
	HoldSeconds int `json:"hold_seconds,omitempty"`
	// DiskPath and DiskRatio are the disk-fill target (agent.DefaultGuardPaths).
	DiskPath  string  `json:"disk_path,omitempty"`
	DiskRatio float64 `json:"disk_ratio,omitempty"`
	// AllowWatchdogReset accepts that killing Patroni on a node with a
	// watchdog may reset the host.
	AllowWatchdogReset bool `json:"allow_watchdog_reset,omitempty"`
}

// Normalize fills defaults and checks the limits.
func (r *Request) Normalize() error {
	if _, ok := Find(r.Scenario); !ok {
		names := make([]string, len(Scenarios))
		for i, s := range Scenarios {
			names[i] = s.Name
		}
		return fmt.Errorf("unknown scenario %q (known: %s)", r.Scenario, strings.Join(names, ", "))
	}
	if r.MaxSeconds == 0 {
		r.MaxSeconds = 300
	}
	if r.MaxSeconds < 30 || r.MaxSeconds > 1800 {
		return errors.New("max_seconds must be between 30 and 1800")
	}
	if r.HoldSeconds == 0 && r.Scenario == DiskFill {
		r.HoldSeconds = 60
	}
	if r.HoldSeconds < 0 || r.HoldSeconds >= r.MaxSeconds {
		return errors.New("hold_seconds must be between 0 and max_seconds")
	}
	if r.Scenario == DiskFill {
		if r.DiskPath == "" {
			r.DiskPath = "/app/postgres/data/wal"
		}
		if !slices.Contains(agent.DefaultGuardPaths, r.DiskPath) {
			return fmt.Errorf("disk_path must be one of %s", strings.Join(agent.DefaultGuardPaths, ", "))
		}
		if r.DiskRatio == 0 {
			r.DiskRatio = agent.ChaosDefaultRatio
		}
		if r.DiskRatio < 0.5 || r.DiskRatio > agent.ChaosMaxRatio {
			return fmt.Errorf("disk_ratio must be between 0.5 and %.2f", agent.ChaosMaxRatio)
		}
	}
	return nil
}

// WALStatus is the part of Patroni's GET /patroni a drill reads.
type WALStatus struct {
	Role             string    `json:"role"`
	State            string    `json:"state"`
	Timeline         int       `json:"timeline"`
	PostmasterStart  string    `json:"postmaster_start_time"`
	Location         uint64    `json:"-"` // primary: xlog.location; replica: received
	ReplayedLocation uint64    `json:"-"`
	Read             time.Time `json:"-"`
}

// Primary reports whether the member runs as a writable primary.
func (w WALStatus) Primary() bool { return w.Role == "primary" || w.Role == "master" }

// HistoryEntry is one line of Patroni's GET /history: the timeline that
// ended at LSN.
type HistoryEntry struct {
	Timeline int
	LSN      uint64
	Reason   string
	Time     string
	Leader   string
}

// RWView is what one load balancer's HAProxy reports for pg_rw.
type RWView struct {
	LB  string   `json:"lb"`
	Up  []string `json:"up"` // servers UP in pg_rw
	Err string   `json:"error,omitempty"`
}

// Env is everything a drill touches. The controller implements it with the
// Patroni REST API, HAProxy stats and the agents; tests use fakes.
type Env interface {
	// Members reads GET /cluster, asking avoid last.
	Members(ctx context.Context, avoid string) (*patroni.Cluster, error)
	WAL(ctx context.Context, node string) (WALStatus, error)
	History(ctx context.Context, node string) ([]HistoryEntry, error)
	// RW reads pg_rw on every load balancer except skip.
	RW(ctx context.Context, skip string) ([]RWView, error)
	Inject(ctx context.Context, node string, req agent.ChaosRequest) error
	Undo(ctx context.Context, node string) error
}

// Preflight is what the drill would do and what stops it.
type Preflight struct {
	Scenario Scenario `json:"scenario"`
	Target   string   `json:"target"` // the current primary
	Timeline int      `json:"timeline"`
	Replicas []string `json:"replicas"`
	// Peers are the addresses a network cut isolates the target from.
	Peers    []string `json:"peers,omitempty"`
	LBs      []string `json:"load_balancers"`
	Blockers []string `json:"blockers"`
	Warnings []string `json:"warnings"`
	SLA      spec.SLA `json:"sla"`
	Steps    []string `json:"steps"`
	// NonProduction is the cluster's chaos.non_production flag; other
	// clusters need four-eyes approval.
	NonProduction bool `json:"non_production"`
}

// Blocked reports whether the drill must not start.
func (p Preflight) Blocked() bool { return len(p.Blockers) > 0 }

// Check reads the live cluster and decides whether the drill may start.
func Check(ctx context.Context, env Env, c *spec.Cluster, r Request) (Preflight, error) {
	sc, _ := Find(r.Scenario)
	p := Preflight{Scenario: sc, Replicas: []string{}, Blockers: []string{}, Warnings: []string{}, SLA: c.Chaos.SLA, NonProduction: c.Chaos.NonProduction}
	block := func(f string, a ...any) { p.Blockers = append(p.Blockers, fmt.Sprintf(f, a...)) }
	warn := func(f string, a ...any) { p.Warnings = append(p.Warnings, fmt.Sprintf(f, a...)) }
	for _, s := range c.With(spec.RoleLB) {
		p.LBs = append(p.LBs, s.Name)
	}
	cl, err := env.Members(ctx, "")
	if err != nil {
		return p, err
	}
	if cl.Pause {
		block("Patroni is paused (maintenance mode): no failover would happen")
	}
	leader, ok := cl.Leader()
	switch {
	case !ok:
		block("the cluster has no leader")
	case leader.Role == "standby_leader":
		block("this is a standby cluster: drill the primary site instead")
	case !leader.Healthy():
		block("the leader %s is %s", leader.Name, leader.State)
	}
	p.Target, p.Timeline = leader.Name, leader.Timeline
	eligible := 0
	for _, m := range cl.Members {
		if m.Name == leader.Name {
			continue
		}
		p.Replicas = append(p.Replicas, m.Name)
		if !m.Healthy() {
			block("member %s is %s: drill a healthy cluster only", m.Name, m.State)
			continue
		}
		if nf, _ := m.Tags["nofailover"].(bool); nf {
			continue
		}
		if m.LagBytes() < 0 {
			warn("the lag of %s is unknown", m.Name)
		}
		eligible++
	}
	if sc.Failover && eligible == 0 {
		block("no healthy replica can take over (all are down or tagged nofailover)")
	}
	if !sc.Failover && len(p.Replicas) == 0 {
		warn("single-node cluster: an outage is all a drill can show")
	}
	if ok && len(p.LBs) > 0 {
		views, err := env.RW(ctx, "")
		if err != nil {
			return p, err
		}
		if okRW, why := rwServes(views, leader.Name); !okRW {
			block("pg_rw does not serve the leader before the drill: %s", why)
		}
	} else if len(p.LBs) == 0 {
		warn("no load balancer: the RTO is measured at Patroni, not at pg_rw")
	}

	var target spec.Server
	for _, s := range c.Servers {
		if s.Name == p.Target {
			target = s
		}
	}
	switch r.Scenario {
	case KillContainer:
		if c.Replication.Watchdog != "off" && !r.AllowWatchdogReset {
			block("the watchdog is %s: killing Patroni may reset the primary's host; set allow_watchdog_reset to accept that", c.Replication.Watchdog)
		} else if c.Replication.Watchdog != "off" {
			warn("the watchdog may reset %s", p.Target)
		}
	case Network:
		etcd, lost := 0, 0
		for _, s := range c.Servers {
			if s.Name == p.Target || s.IP == "" {
				if s.Has(spec.RoleEtcd) {
					etcd++
					lost++
				}
				continue
			}
			if s.Has(spec.RoleEtcd) {
				etcd++
			}
			if s.Has(spec.RoleController) {
				warn("%s runs the controller and stays reachable from %s during the cut", s.Name, p.Target)
				continue
			}
			p.Peers = append(p.Peers, s.IP)
		}
		if etcd > 0 && etcd-lost < etcd/2+1 {
			block("cutting %s off leaves %d of %d etcd members: no quorum, no failover", p.Target, etcd-lost, etcd)
		}
		if len(p.Peers) == 0 {
			block("no peer to cut %s off from", p.Target)
		}
		if target.Has(spec.RoleLB) {
			warn("%s is a load balancer: keepalived there may keep the VIP during the cut (the drill shows it)", p.Target)
		}
	case DiskFill:
		warn("DiskGuardEngaged and the disk usage alerts fire during the drill")
	}
	if sc.Failover {
		warn("PatroniFailoverOccurred fires after the drill")
	}
	p.Steps = steps(p, r)
	return p, nil
}

func steps(p Preflight, r Request) []string {
	s := []string{fmt.Sprintf("Read the WAL position of %s (timeline %d)", p.Target, p.Timeline)}
	switch r.Scenario {
	case KillPostgres:
		s = append(s, "Crash PostgreSQL on "+p.Target+" (pg_ctl stop -m immediate)")
	case KillContainer:
		s = append(s, "Kill the postgres container on "+p.Target)
	case Network:
		s = append(s, fmt.Sprintf("Drop all traffic between %s and %s", p.Target, strings.Join(p.Peers, ", ")))
	case DiskFill:
		s = append(s, fmt.Sprintf("Fill %s on %s to %.0f%% with a balloon file for %d s", r.DiskPath, p.Target, r.DiskRatio*100, r.HoldSeconds))
	}
	if r.Scenario == DiskFill {
		s = append(s, "Watch the leader and pg_rw through HAProxy during the hold time")
	} else {
		s = append(s, "Measure the time to a leader and to pg_rw serving it through HAProxy (RTO)")
	}
	s = append(s, fmt.Sprintf("Safety stop: take the fault back after %d s whatever happens; the agent does it by itself after %d s", r.MaxSeconds, r.MaxSeconds+60))
	if r.Scenario != KillPostgres {
		s = append(s, "Undo the fault")
	}
	if r.Scenario != DiskFill {
		s = append(s, "Measure the lost WAL from the new timeline's switch point (RPO)")
	}
	s = append(s, "Wait until "+p.Target+" is back as a healthy member", "Compare with the SLA and store the report")
	return s
}

// rwServes reports whether every load balancer that answered shows the
// leader, and only the leader, UP in pg_rw.
func rwServes(views []RWView, leader string) (bool, string) {
	answered := 0
	for _, v := range views {
		if v.Err != "" {
			continue
		}
		answered++
		if !slices.Contains(v.Up, leader) {
			return false, fmt.Sprintf("%s has %s UP", v.LB, orNone(v.Up))
		}
		if len(v.Up) > 1 {
			return false, fmt.Sprintf("%s has two primaries UP: %s", v.LB, strings.Join(v.Up, ", "))
		}
	}
	if answered == 0 {
		return false, "no load balancer answered"
	}
	return true, ""
}

func orNone(l []string) string {
	if len(l) == 0 {
		return "no server"
	}
	return strings.Join(l, ", ")
}
