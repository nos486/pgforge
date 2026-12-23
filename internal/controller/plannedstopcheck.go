package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// Levels of a finding about a planned stop.
const (
	stopOK      = "ok"
	stopNote    = "note"    // good to know
	stopRisk    = "risk"    // has to be accepted
	stopBlocker = "blocker" // the database would stop working
)

type stopItem struct {
	Level string `json:"level"`
	Text  string `json:"text"`
}

// stopPlan is what the check of a planned stop found.
type stopPlan struct {
	Servers []string   `json:"servers"`
	Minutes int        `json:"minutes"`
	Items   []stopItem `json:"items"`
	Blocked bool       `json:"blocked"`
	Risk    bool       `json:"risk"`
	// Primary is the primary now, and MoveTo the server that gets the role first.
	Primary string `json:"primary,omitempty"`
	MoveTo  string `json:"move_to,omitempty"`
	Site    bool   `json:"site,omitempty"`

	quiet []stopSilence
	boot  map[string]string
}

func (p *stopPlan) add(level, format string, a ...any) {
	p.Items = append(p.Items, stopItem{level, fmt.Sprintf(format, a...)})
	p.Blocked = p.Blocked || level == stopBlocker
	p.Risk = p.Risk || level == stopRisk
}

func (p *stopPlan) texts(level string) (out []string) {
	for _, i := range p.Items {
		if i.Level == level {
			out = append(out, i.Text)
		}
	}
	return out
}

// maxStop is as long as a planned stop can be. After more it is simpler to
// remove the server and to add it again.
const maxStop = 14 * 24 * time.Hour

func (in *stopRequest) valid(c *spec.Cluster) error {
	if len(in.Servers) == 0 {
		return errors.New("name the servers that will be off")
	}
	if in.Minutes < 5 || in.Minutes > int(maxStop/time.Minute) {
		return errors.New("minutes must be between 5 and 20160 (14 days)")
	}
	for _, n := range in.Servers {
		if _, ok := c.Server(n); !ok {
			return fmt.Errorf("the cluster has no server %q", n)
		}
	}
	return nil
}

// readLag is how far behind a replica may be to count as caught up: it gets
// reads again.
func readLag(c *spec.Cluster) int64 {
	if n, err := render.ParseSize(c.Replication.ROMaxLag); err == nil && n > 0 {
		return n
	}
	return 64 << 20
}

// planStop checks what happens when the servers are off for that time.
func (s *Server) planStop(ctx context.Context, sc *siteCtx, in stopRequest) (*stopPlan, error) {
	c := sc.c
	p := &stopPlan{Servers: in.Servers, Minutes: in.Minutes, Items: []stopItem{}, boot: map[string]string{}}
	for_ := time.Duration(in.Minutes) * time.Minute
	off := func(n string) bool { return slices.Contains(in.Servers, n) }
	view, err := s.replicationState(ctx, c)
	if err != nil {
		return nil, err
	}
	facts := askFacts(ctx, sc)
	for n, f := range facts {
		if off(n) && f.BootID != "" {
			p.boot[n] = f.BootID
		}
	}
	p.Primary = view.Primary

	// etcd: the rest needs the majority, or nobody may write.
	etcd, etcdLeft, etcdOff := c.With(spec.RoleEtcd), 0, false
	for _, sv := range etcd {
		if off(sv.Name) {
			etcdOff = true
		} else if etcdHealthy(ctx, sc, sv) {
			etcdLeft++
		}
	}
	quorum := len(etcd)/2 + 1
	noQuorum := len(etcd) > 0 && etcdLeft < quorum

	// Database servers that run and stay, and those that can become primary.
	var stay, able []ReplicationServer
	var dbOff []spec.Server
	for _, x := range view.Servers {
		sv, _ := c.Server(x.Name)
		if off(x.Name) {
			dbOff = append(dbOff, sv)
			continue
		}
		m := patroni.Member{State: x.State}
		if !m.Healthy() && !(m.Up() && c.IsStandbyCluster()) {
			continue
		}
		stay = append(stay, x)
		inSync := x.Status == "streaming" && x.Replica.BehindBytes <= readLag(c)
		if x.Name != view.Primary && sv.Promotable() && (inSync || c.IsStandbyCluster()) {
			able = append(able, x)
		}
	}
	p.Site = c.IsStandbyCluster() && (noQuorum || len(stay) == 0)
	if p.Site {
		return p, s.planSiteStop(ctx, sc, p, for_)
	}

	switch {
	case view.Primary == "":
		p.add(stopBlocker, "The cluster has no primary now. Repair that first.")
	case off(view.Primary) && len(able) == 0:
		p.add(stopBlocker, "%s is the primary, and no other server that stays on can take over now. The database would be off.", view.Primary)
	case off(view.Primary):
		// Patroni hands the role only to a server that confirms commits, when it has one.
		best := slices.MinFunc(able, func(a, b ReplicationServer) int {
			rank := func(x ReplicationServer) int64 {
				r := int64(0)
				if x.Role != "sync_standby" && x.Role != "quorum_standby" {
					r = 1 << 50
				}
				if x.Replica != nil {
					r += x.Replica.BehindBytes
				}
				return r
			}
			return int(min(1, max(-1, rank(a)-rank(b))))
		})
		p.MoveTo = best.Name
		p.add(stopOK, "%s is the primary. PGForge first moves that role to %s; writes pause for some seconds.", view.Primary, best.Name)
		able = slices.DeleteFunc(able, func(x ReplicationServer) bool { return x.Name == best.Name })
	}
	noStandby := len(able) == 0
	if !p.Blocked {
		if noStandby {
			p.add(stopRisk, "No other server can take over in that time. If the primary fails too, the database is off until one of them is back.")
		} else {
			names := make([]string, len(able))
			for i, x := range able {
				names[i] = x.Name
			}
			p.add(stopOK, "If the primary fails in that time, %s can take over.", strings.Join(names, " or "))
		}
	}

	noSync := false
	if c.Replication.SynchronousMode != "off" && c.SyncCandidates() > 1 {
		noSync = !slices.ContainsFunc(stay, func(x ReplicationServer) bool {
			sv, _ := c.Server(x.Name)
			return sv.SyncEligible() && x.Name != view.Primary && x.Name != p.MoveTo
		})
		if noSync && c.Replication.SynchronousStrict && !p.Blocked {
			p.add(stopBlocker, "Every write waits for a second server (synchronous_strict), and none stays on. Writes would stop.")
		}
	}

	if noQuorum {
		if etcdOff {
			p.add(stopBlocker, "etcd needs %d of its %d members, and only %d would run. The database would become read-only.", quorum, len(etcd), etcdLeft)
		} else {
			p.add(stopBlocker, "etcd has only %d of its %d members now and needs %d. Repair that first.", etcdLeft, len(etcd), quorum)
		}
	} else if etcdOff {
		p.add(stopOK, "etcd keeps its majority: %d of %d members stay on.", etcdLeft, len(etcd))
	}

	lbs, lbLeft := c.With(spec.RoleLB), 0
	lbOff := slices.ContainsFunc(lbs, func(x spec.Server) bool { return off(x.Name) })
	for _, sv := range lbs {
		if _, ok := facts[sv.Name]; ok && !off(sv.Name) {
			lbLeft++
		}
	}
	switch {
	case lbOff && lbLeft == 0:
		p.add(stopBlocker, "No load balancer stays on. Applications could not reach the database at its address.")
	case lbOff:
		p.add(stopOK, "Another load balancer stays on. If the shared address is on the one that goes off, connections break once and can connect again after some seconds.")
	}

	repoOff := s.stopsRepo(c, in.Servers)
	if len(dbOff) > 0 {
		if c.IsStandbyCluster() { // its own leader writes nothing; the WAL is that of the primary site
			if psc, err := s.siteContext(ctx, c.DR.StandbyOf.Cluster, nil); err == nil {
				if pv, err := s.replicationState(ctx, psc.c); err == nil {
					view.Rate, view.PeakRate = pv.Rate, pv.PeakRate
				}
			}
		}
		s.planWALRoom(p, walRoom{c: c, view: view, dbOff: dbOff, move: p.MoveTo, off: off, time: for_, archive: c.HasArchive() && !repoOff})
	}
	if repoOff && c.HasArchive() {
		planQueue(p, view, for_)
	}
	for _, x := range []struct {
		role spec.Role
		text string
	}{
		{spec.RoleController, "This panel runs on %s. While it is off there is no panel and PGForge sends no alerts, but the databases go on. Two database servers report the lost controller; that message cannot be kept quiet."},
		{spec.RoleMinIO, "The second backup location is on %s and gets nothing in that time."},
	} {
		for _, sv := range c.With(x.role) {
			if off(sv.Name) {
				p.add(stopNote, x.text, sv.Name)
			}
		}
	}

	// What this stop causes stays quiet. The alerts about WAL that is about to
	// be lost are not among it, and neither are those of other servers.
	quiet := func(x Silence) { p.quiet = append(p.quiet, stopSilence{c.Name, x}) }
	alerts := []string{"DriftCheckFailing"}
	for _, n := range in.Servers {
		quiet(Silence{Node: n})
	}
	for _, sv := range dbOff {
		quiet(Silence{Alert: "PgSlotInactive", Slot: slotName(sv.Name)})
		quiet(Silence{Alert: "PgReplicationLagBytes", Replica: sv.Name})
		quiet(Silence{Alert: "PgReplicationLagBytesCritical", Replica: sv.Name})
	}
	if len(dbOff) > 0 {
		alerts = append(alerts, "PgReplicaCountLow", "HaproxyRoPoolDegraded")
		if noStandby {
			alerts = append(alerts, "PatroniNoFailoverCandidate")
		}
		if noSync {
			alerts = append(alerts, "PgSyncDegraded")
		}
	}
	if len(dbOff) > 1 {
		alerts = append(alerts, "PatroniMembersDown")
	}
	if repoOff {
		alerts = append(alerts, "PgArchiveFailing", "PgArchiveLagSeconds", "WalArchiveStalled")
	}
	for _, a := range alerts {
		quiet(Silence{Alert: a})
	}
	return p, nil
}

// planSiteStop is the stop of a whole DR site: nobody works there, but the
// primary site has to keep the WAL for it.
func (s *Server) planSiteStop(ctx context.Context, sc *siteCtx, p *stopPlan, for_ time.Duration) error {
	so := sc.c.DR.StandbyOf
	p.add(stopRisk, "The whole DR site is off, or cannot go on with what stays on. If the primary site is lost in that time, the database is off until this site is back.")
	psc, err := s.siteContext(ctx, so.Cluster, nil)
	if err != nil {
		return fmt.Errorf("primary site: %w", err)
	}
	p.quiet = []stopSilence{{Cluster: sc.c.Name}}
	if so.Source == spec.DRSourceArchive {
		p.add(stopOK, "The site reads its changes from the second backup location and goes on there when it is back.")
		return nil
	}
	view, err := s.replicationState(ctx, psc.c)
	if err != nil {
		return fmt.Errorf("primary site: %w", err)
	}
	r := replicaIn(primaryWAL(ctx, psc, view.Primary), psc.c.DRSlot())
	s.planWALRoom(p, walRoom{c: psc.c, view: view, site: true, slot: r, off: func(string) bool { return false }, time: for_, archive: so.Archive != nil})
	p.quiet = append(p.quiet, stopSilence{psc.c.Name, Silence{Alert: "PgSlotInactive", Slot: psc.c.DRSlot()}})
	return nil
}

// walRoom is the question whether the primary can keep the WAL for the time.
type walRoom struct {
	c       *spec.Cluster
	view    *ReplicationView
	dbOff   []spec.Server
	site    bool
	slot    *agent.ReplicaWAL // of a DR site
	move    string
	off     func(string) bool
	time    time.Duration
	archive bool // the servers can read missing WAL from the repository
}

func (s *Server) planWALRoom(p *stopPlan, q walRoom) {
	b := q.view.Policy.Budget
	behind := int64(0)
	if q.slot != nil {
		behind = q.slot.BehindBytes
	}
	for _, x := range q.view.Servers {
		if q.off(x.Name) && x.Replica != nil {
			behind = max(behind, x.Replica.BehindBytes)
		}
	}
	secs := q.time.Seconds()
	usual, busy := behind+int64(q.view.Rate*secs), behind+int64(max(q.view.PeakRate, q.view.Rate)*secs)
	measured := q.view.Rate >= 1 || q.view.PeakRate >= 1
	hours := humanTime(q.time)

	after := "Then it reads the rest from the backup repository when it is back, which takes longer."
	level := stopNote
	if !q.archive {
		after, level = "Then it needs a full new copy of the database.", stopRisk
	}
	raise := ""
	if b.SlotLimit >= 0 {
		raise = fmt.Sprintf(" To avoid that, set the WAL limit to %s or more under Server settings, Replication and WAL.", tune.FormatBytes((busy+busy/5)>>30<<30+1<<30))
	}
	ttl, err := spec.ParsePatroniTime(q.c.Patroni.MemberSlotsTTL)
	switch {
	case !q.site && err == nil && q.time >= ttl:
		p.add(level, "The primary keeps the WAL for an absent server for %s only (time limit under Server settings, Replication and WAL). %s", humanTime(ttl), after)
	case q.site && b.SlotLimit < 0:
	case !measured:
		if q.view.Primary != "" {
			p.add(level, "How much is written has not been measured yet, so PGForge cannot tell how long the WAL limit lasts. If it is not enough: %s", strings.ToLower(after[:1])+after[1:])
		}
	case b.SlotLimit >= 0 && usual > b.SlotLimit:
		last := time.Duration(float64(max(0, b.SlotLimit-behind)) / max(q.view.Rate, 1) * float64(time.Second))
		p.add(level, "The WAL limit of %s lasts for about %s at the write rate of the last hour, not for %s. %s%s", tune.HumanBytes(b.SlotLimit), humanTime(last), hours, after, raise)
	case b.SlotLimit >= 0 && busy > b.SlotLimit:
		p.add(level, "The WAL limit of %s is enough for %s at the write rate of the last hour (%s), but not at the busiest hour of the last day (%s). %s%s",
			tune.HumanBytes(b.SlotLimit), hours, tune.HumanBytes(usual), tune.HumanBytes(busy), after, raise)
	default:
		p.add(stopOK, "The primary can keep all changes for %s: about %s, at most %s at the busiest hour of the last day.", hours, tune.HumanBytes(usual), tune.HumanBytes(busy))
	}

	// The disks of the servers that are or can become primary meanwhile.
	grown := func(need int64) int64 {
		if b.SlotLimit >= 0 {
			need = min(need, b.SlotLimit)
		}
		return max(need, b.WALKeep) + b.MaxWAL
	}
	for _, x := range q.view.Servers {
		sv, _ := q.c.Server(x.Name)
		if x.Disk == nil || q.off(x.Name) || !sv.Promotable() && x.Name != q.view.Primary {
			continue
		}
		// The disk guard stops writes at 90% full.
		room := int64(x.Disk.AvailBytes) + x.WALBytes - int64(x.Disk.SizeBytes/10)
		switch {
		case measured && grown(usual) > room:
			p.add(stopBlocker, "The WAL disk of %s has room for %s, and about %s would be kept there. It would fill up, and writes would stop. Lower the WAL limit or free space first.",
				x.Name, tune.HumanBytes(max(0, room)), tune.HumanBytes(grown(usual)))
		case grown(busy) > room || !measured && b.Peak > room:
			p.add(stopRisk, "The WAL disk of %s has room for %s. That can be too little when much is written, and writes would stop. Lower the WAL limit or free space first.", x.Name, tune.HumanBytes(max(0, room)))
		}
	}
}

// planQueue is the stop of the backup server: the primary keeps the WAL that
// waits for it, up to a limit.
func planQueue(p *stopPlan, view *ReplicationView, for_ time.Duration) {
	limit := view.Policy.Budget.ArchiveQueue
	busy := int64(max(view.PeakRate, view.Rate) * for_.Seconds())
	if limit > 0 && busy > limit {
		p.add(stopRisk, "The backup server is off: there are no backups, and up to %s of WAL waits for it. At the busiest hour of the last day %s would be written. What is above the limit is skipped, so a restore to a moment in that time is not possible until the next backup.",
			tune.HumanBytes(limit), tune.HumanBytes(busy))
		return
	}
	p.add(stopNote, "The backup server is off: there are no backups in that time. The WAL waits on the primary and is saved when it is back.")
}
