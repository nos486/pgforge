package readiness

import (
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/chaos"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

const (
	failoverTestMaxAge = 180 * 24 * time.Hour
	probeMaxAge        = 5 * time.Minute
	drDrillMaxAge      = 120 * 24 * time.Hour // the default schedule is quarterly
)

func init() {
	Register(
		Check{
			ID: "ha.members", Area: AreaHA, Level: Critical,
			Title: "Every database server is running",
			Why:   "A cluster that already misses a server has used up its spare. The next failure can stop the service.",
			Fix:   Fix{Page: "overview", How: "The Members table shows which server is not running. Restart it there, or open its alert for the steps."},
			Eval:  members,
		},
		Check{
			ID: "ha.standby_ready", Area: AreaHA, Level: Critical,
			Title: "A replica is ready to take over now",
			Why:   "When the primary fails, a replica takes over by itself, but only if it runs, is close behind and automatic failover is not paused.",
			Fix:   Fix{Page: "overview", How: "Look at State and Lag in the Members table. Reinitialize a replica that is stopped or far behind, and end maintenance mode if Patroni is paused."},
			Eval:  standbyReady,
		},
		Check{
			ID: "ha.clients", Area: AreaHA, Level: Critical,
			Title: "Applications can connect and write",
			Why:   "Every part can look healthy while applications still get no connection. This is tested all the time through the cluster address, the way an application connects.",
			Fix:   Fix{Page: "monitoring", How: "Look at the load balancers, the cluster address and the connection pooler. The alert ClusterWriteFailed has the steps."},
			Eval:  clients,
		},
		Check{
			ID: "ha.any_server", Area: AreaHA, Level: Critical,
			Title: "The service survives the loss of any one server",
			Why:   "Servers fail. If one of them is the only one of its kind, the database stops with it until a person repairs it.",
			Fix:   Fix{Page: "nodes", Tab: "Nodes and etcd", How: "Add the missing server: a second database server, a second load balancer, or etcd members until there are three."},
			Eval:  anyServer,
		},
		Check{
			ID: "ha.failover_tested", Area: AreaHA, Level: Important,
			Title: "A failover was tested",
			Why:   "A drill breaks the primary on purpose and measures how long the service is away. Without it, the first real test is a real outage.",
			Fix:   Fix{Page: "hadr", Tab: "Failover drill", How: "Choose a scenario, press Check, then start the drill at a quiet time. Writes stop for some seconds while it runs."},
			Eval:  failoverTested,
		},
		Check{
			ID: "ha.no_data_loss", Area: AreaHA, Level: Advice,
			Title: "A failover does not lose confirmed changes",
			Why:   "Without synchronous replication, the last changes before a crash can be lost although the application was told they were saved. The price of it is slightly slower writes.",
			Fix:   Fix{Page: "hadr", Tab: "Failover safety", How: "Set Confirmed changes to Wait for one other server, save it as a new version and press Apply version on the Overview page."},
			Eval:  noDataLoss,
		},
		Check{
			ID: "ha.watchdog", Area: AreaHA, Level: Advice,
			Title: "A frozen primary is switched off",
			Why:   "A server that hangs and wakes up later may still think it is the primary. The watchdog restarts it before two servers accept writes.",
			Fix:   Fix{Page: "hadr", Tab: "Failover safety", How: "Set Watchdog to Required, after checking that every database server has /dev/watchdog. Save it as a new version and press Apply version on the Overview page."},
			Eval:  watchdog,
		},
		Check{
			ID: "dr.second_site", Area: AreaDR, Level: Advice,
			Title: "There is a second site",
			Why:   "Fire, a power cut or a broken network can take a whole site away, with every server and backup in it.",
			Fix:   Fix{Page: "hadr", Tab: "DR site", How: "Create a second cluster at another site that follows this one. The DR guide in the documentation has the steps."},
			Eval: func(e *Evidence) Result {
				if e.Cluster.IsStandbyCluster() {
					return pass("This cluster is the second site of %s.", e.Cluster.DR.StandbyOf.Cluster)
				}
				l, ok := e.DRSites.Get()
				switch {
				case !ok:
					return unknown("the list of clusters (%s).", e.DRSites.Err())
				case len(l) == 0:
					return fail("No second site follows this cluster.")
				}
				if w, ok := e.WAL.Get(); ok && e.Cluster.DR.SiteSlot {
					for _, sl := range w.Slots {
						if sl.Name == e.Cluster.DRSlot() && !sl.Active {
							return fail("The second site is not connected, so it falls behind.")
						}
					}
				}
				// No names: the report is shared by everyone who can read this
				// cluster, and they may not have access to the other one.
				return pass("Clusters that follow this one as a second site: %d.", len(l))
			},
		},
		Check{
			ID: "dr.drill", Area: AreaDR, Level: Important,
			Title: "The second site passed its drill",
			Why:   "A second site that is behind, or has different settings, cannot take over on the day it is needed.",
			Fix:   Fix{Page: "hadr", Tab: "DR site", How: "Press Run DR drill (check). It changes nothing and lists what would stop a takeover."},
			Eval: func(e *Evidence) Result {
				if !e.Cluster.IsStandbyCluster() {
					return notApplicable("Checked on the cluster of the second site, if there is one.")
				}
				d, ok := e.DRDrill.Get()
				switch {
				case !ok:
					return unknown("the drill reports (%s).", e.DRDrill.Err())
				case d == nil:
					return fail("No DR drill ran yet.")
				case !d.OK:
					return fail("The last DR drill, %s, found problems.", ago(e.Now, d.At))
				case e.Now.Sub(d.At) > drDrillMaxAge:
					return fail("The last DR drill was %s; run one every three months.", ago(e.Now, d.At))
				}
				return pass("The last DR drill passed %s.", ago(e.Now, d.At))
			},
		},
	)
}

func members(e *Evidence) Result {
	cl, ok := e.Patroni.Get()
	if !ok {
		return unknown("the state of the database servers (%s).", e.Patroni.Err())
	}
	var down, catching []string
	db := e.Cluster.With(spec.RoleDB)
	for _, s := range db {
		switch m, found := cl.Member(s.Name); {
		case !found || !m.Up():
			down = append(down, s.Name)
		case !m.Healthy():
			catching = append(catching, s.Name)
			if !s.WeakNetwork {
				down = append(down, s.Name+" (it catches up from the archive)")
			}
		}
	}
	if _, found := cl.Leader(); !found {
		return fail("There is no primary: the database accepts no writes.")
	}
	if len(down) > 0 {
		return fail("Not running as they should: %s.", strings.Join(down, ", "))
	}
	if len(catching) > 0 {
		return pass("All %d database servers are running. Behind a weak network, %s catches up from the archive.", len(db), strings.Join(catching, ", "))
	}
	return pass("All %d database servers are running.", len(db))
}

func standbyReady(e *Evidence) Result {
	if len(e.Cluster.With(spec.RoleDB)) < 2 {
		return fail("There is only one database server, so nothing can take over.")
	}
	cl, ok := e.Patroni.Get()
	if !ok {
		return unknown("the state of the replicas (%s).", e.Patroni.Err())
	}
	if cl.Pause {
		return fail("Automatic failover is paused (maintenance mode).")
	}
	leader, found := cl.Leader()
	if !found {
		return fail("There is no primary and no replica took over.")
	}
	var ready, unsure []string
	for _, s := range e.Cluster.With(spec.RoleDB) {
		m, found := cl.Member(s.Name)
		if !found || m.IsLeader() || !m.Healthy() || !s.Promotable() || m.Tags["nofailover"] == true {
			continue
		}
		switch lag := m.LagBytes(); {
		case len(m.Lag) == 0 || lag < 0:
			unsure = append(unsure, s.Name)
		case lag <= e.Cluster.Replication.MaxLagOnFailover:
			ready = append(ready, s.Name)
		}
	}
	switch {
	case len(ready) > 0:
		return pass("If %s fails, %s can take over.", leader.Name, strings.Join(ready, " or "))
	case len(unsure) > 0:
		return unknown("how far %s is behind the primary.", strings.Join(unsure, ", "))
	}
	return fail("If %s fails, no replica can take over right now.", leader.Name)
}

func clients(e *Evidence) Result {
	if e.Cluster.IsStandbyCluster() {
		return notApplicable("This is a DR site. Applications write to the primary site.")
	}
	p, ok := e.ClientProbe.Get()
	switch {
	case !ok:
		return unknown("a test connection (%s).", e.ClientProbe.Err())
	case e.Now.Sub(p.At) > probeMaxAge:
		return unknown("the last test connection was %s.", ago(e.Now, p.At))
	case !p.OK:
		return fail("A test write through the cluster address failed.")
	}
	return pass("A test write through the cluster address works.")
}

// anyServer removes one server at a time from the layout and asks whether a
// primary can still be elected and reached. It is about the layout, not
// about what runs right now (that is ha.members and ha.standby_ready).
func anyServer(e *Evidence) Result {
	c := e.Cluster
	etcd, lb := c.With(spec.RoleEtcd), c.With(spec.RoleLB)
	left := func(l []spec.Server, gone string, ok func(spec.Server) bool) int {
		n := 0
		for _, s := range l {
			if s.Name != gone && ok(s) {
				n++
			}
		}
		return n
	}
	anyOf := func(spec.Server) bool { return true }
	var bad []string
	for _, s := range c.Servers {
		var why []string
		if s.Has(spec.RoleDB) && left(c.With(spec.RoleDB), s.Name, spec.Server.Promotable) == 0 {
			why = append(why, "no other database server can take over")
		}
		if s.Has(spec.RoleEtcd) && left(etcd, s.Name, anyOf) < len(etcd)/2+1 {
			why = append(why, "too few etcd members remain to choose a primary")
		}
		if s.Has(spec.RoleLB) && left(lb, s.Name, anyOf) == 0 {
			why = append(why, "applications lose their address")
		}
		if len(why) > 0 {
			bad = append(bad, s.Name+" ("+strings.Join(why, "; ")+")")
		}
	}
	if len(bad) > 0 {
		return fail("The service stops if this server fails: %s.", strings.Join(bad, ", "))
	}
	return pass("By its layout, the cluster keeps working without any one of its servers.")
}

func failoverTested(e *Evidence) Result {
	if e.Cluster.IsStandbyCluster() {
		return notApplicable("Failover drills run on the primary site.")
	}
	l, ok := e.Drills.Get()
	if !ok {
		return unknown("the drill reports (%s).", e.Drills.Err())
	}
	// A drill that was stopped or could not start proves nothing either way.
	i := slices.IndexFunc(l, func(r chaos.Report) bool { return r.Status == chaos.StatusPassed || r.Status == chaos.StatusFailed })
	if i < 0 {
		return fail("No failover drill was finished on this cluster.")
	}
	d := l[i]
	switch {
	case d.Status == chaos.StatusFailed:
		return fail("The last failover drill, %s, failed.", ago(e.Now, d.Started))
	case e.Now.Sub(d.Started) > failoverTestMaxAge:
		return fail("The last failover drill was %s; run one every six months.", ago(e.Now, d.Started))
	case d.RTOSeconds != nil:
		return pass("A drill passed %s; writes were back after %.0f seconds.", ago(e.Now, d.Started), *d.RTOSeconds)
	}
	return pass("A drill passed %s.", ago(e.Now, d.Started))
}

func noDataLoss(e *Evidence) Result {
	if e.Cluster.IsStandbyCluster() {
		return notApplicable("Decided on the primary site.")
	}
	if e.Cluster.Replication.SynchronousMode == "off" {
		return fail("Replication is asynchronous: a crash can lose the last changes.")
	}
	cl, ok := e.Patroni.Get()
	if !ok {
		return unknown("whether a synchronous replica is connected (%s).", e.Patroni.Err())
	}
	if !slices.ContainsFunc(cl.Members, func(m patroni.Member) bool {
		return (m.Role == "sync_standby" || m.Role == "quorum_standby") && m.Healthy()
	}) {
		return fail("Synchronous replication is on, but no synchronous replica is connected.")
	}
	return pass("Every confirmed change is already on a second server.")
}

func watchdog(e *Evidence) Result {
	switch e.Cluster.Replication.Watchdog {
	case "required":
		return pass("A server only becomes primary with a working watchdog.")
	case "off":
		return fail("The watchdog is turned off.")
	}
	var without, unread []string
	for _, s := range e.Cluster.With(spec.RoleDB) {
		if f, ok := e.Facts[s.Name].Get(); !ok {
			unread = append(unread, s.Name)
		} else if !f.Watchdog {
			without = append(without, s.Name)
		}
	}
	switch {
	case len(without) > 0:
		return fail("No watchdog device on %s.", strings.Join(without, ", "))
	case len(unread) > 0:
		return unknown("whether %s has a watchdog device.", strings.Join(unread, ", "))
	}
	return pass("Every database server has a watchdog device.")
}
