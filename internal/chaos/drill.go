package chaos

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

// Report statuses.
const (
	StatusRunning = "running"
	StatusPassed  = "passed"  // recovered within the SLA (or no SLA set)
	StatusFailed  = "failed"  // recovered late, lost too much, or not at all
	StatusStopped = "stopped" // the operator pressed the safety stop
	StatusError   = "error"   // the drill could not run (preflight, fault)
)

// Event is one line of the drill's timeline.
type Event struct {
	Time   time.Time `json:"time"`
	Stage  string    `json:"stage"`
	Node   string    `json:"node,omitempty"`
	Detail string    `json:"detail"`
}

// Report is the stored and exported result of one drill.
type Report struct {
	ID       string    `json:"id"`
	Cluster  string    `json:"cluster"`
	Scenario string    `json:"scenario"`
	Request  Request   `json:"request"`
	Actor    string    `json:"actor"`
	Reason   string    `json:"reason"`
	Approval string    `json:"approval,omitempty"`
	Status   string    `json:"status"`
	Started  time.Time `json:"started"`
	Finished time.Time `json:"finished,omitzero"`

	Target      string `json:"target"`
	OldTimeline int    `json:"old_timeline"`
	NewLeader   string `json:"new_leader,omitempty"`
	NewTimeline int    `json:"new_timeline,omitempty"`

	FaultAt    *time.Time `json:"fault_at,omitempty"`
	LeaderAt   *time.Time `json:"leader_at,omitempty"`
	RWAt       *time.Time `json:"rw_at,omitempty"`
	UndoneAt   *time.Time `json:"undone_at,omitempty"`
	RejoinedAt *time.Time `json:"rejoined_at,omitempty"`

	// Seconds from the fault.
	LeaderSeconds *float64 `json:"leader_seconds,omitempty"`
	RTOSeconds    *float64 `json:"rto_seconds,omitempty"`
	RejoinSeconds *float64 `json:"rejoin_seconds,omitempty"`
	// RWUnavailableSeconds sums the polls from the fault on where pg_rw did
	// not serve a recovered primary.
	RWUnavailableSeconds float64 `json:"rw_unavailable_seconds"`

	// OldLSN is the last WAL position read on the old primary; SwitchLSN
	// where the new timeline starts. RPOBytes = max(0, OldLSN - SwitchLSN).
	OldLSN    uint64 `json:"old_lsn,omitempty"`
	SwitchLSN uint64 `json:"switch_lsn,omitempty"`
	RPOBytes  *int64 `json:"rpo_bytes,omitempty"`

	SLA   spec.SLA `json:"sla"`
	RTOOK *bool    `json:"rto_ok,omitempty"`
	RPOOK *bool    `json:"rpo_ok,omitempty"`

	Preflight Preflight `json:"preflight"`
	Findings  []string  `json:"findings"`
	Timeline  []Event   `json:"timeline"`
	Error     string    `json:"error,omitempty"`
}

// Drill runs one drill. Run it once.
type Drill struct {
	Env     Env
	Cluster *spec.Cluster
	Request Request
	Report  *Report
	// OnEvent sees every timeline event (the job log).
	OnEvent func(Event)
	// OnUpdate sees the report after each step (the panel's live view).
	OnUpdate func(Report)
	// Poll is the sampling interval (default 500 ms); RejoinTimeout how
	// long the old primary has to come back (default 10 min).
	Poll          time.Duration
	RejoinTimeout time.Duration
	Now           func() time.Time
	// Sleep waits d or until ctx ends; tests replace it with a fake clock.
	Sleep func(ctx context.Context, d time.Duration) error
}

func (d *Drill) defaults() {
	if d.Poll <= 0 {
		d.Poll = 500 * time.Millisecond
	}
	if d.RejoinTimeout <= 0 {
		d.RejoinTimeout = 10 * time.Minute
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Sleep == nil {
		d.Sleep = func(ctx context.Context, t time.Duration) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(t):
				return nil
			}
		}
	}
}

func (d *Drill) now() time.Time { return d.Now().UTC() }

func (d *Drill) event(stage, node, f string, a ...any) {
	e := Event{Time: d.now(), Stage: stage, Node: node, Detail: fmt.Sprintf(f, a...)}
	d.Report.Timeline = append(d.Report.Timeline, e)
	if d.OnEvent != nil {
		d.OnEvent(e)
	}
}

func (d *Drill) finding(f string, a ...any) {
	d.Report.Findings = append(d.Report.Findings, fmt.Sprintf(f, a...))
}

func (d *Drill) update() {
	if d.OnUpdate != nil {
		d.OnUpdate(*d.Report)
	}
}

func ptr[T any](v T) *T { return &v }

func (d *Drill) since(t time.Time) *float64 {
	return ptr(t.Sub(*d.Report.FaultAt).Seconds())
}

// Run executes the drill. A cancelled ctx is the safety stop: the fault is
// undone at once and the report says stopped. Run never leaves a fault
// behind on purpose; if the undo fails, the agent's timer still undoes it.
func (d *Drill) Run(ctx context.Context) *Report {
	d.defaults()
	rep := d.Report
	rep.Status = StatusRunning
	rep.Scenario = d.Request.Scenario
	rep.Request = d.Request
	rep.SLA = d.Cluster.Chaos.SLA
	if rep.Started.IsZero() {
		rep.Started = d.now()
	}
	if rep.Findings == nil {
		rep.Findings = []string{}
	}
	if rep.Timeline == nil {
		rep.Timeline = []Event{}
	}
	defer func() {
		rep.Finished = d.now()
		d.update()
	}()
	fail := func(err error) *Report {
		rep.Status, rep.Error = StatusError, err.Error()
		d.event("error", "", "%v", err)
		return rep
	}

	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	pf, err := Check(pctx, d.Env, d.Cluster, d.Request)
	cancel()
	rep.Preflight = pf
	if err != nil {
		return fail(fmt.Errorf("preflight: %w", err))
	}
	if pf.Blocked() {
		return fail(fmt.Errorf("preflight blocked: %s", pf.Blockers[0]))
	}
	rep.Target, rep.OldTimeline = pf.Target, pf.Timeline
	target := pf.Target
	before, err := d.Env.WAL(ctx, target)
	if err != nil {
		return fail(fmt.Errorf("read the WAL position of %s: %w", target, err))
	}
	rep.OldLSN = before.Location
	d.event("preflight", target, "primary on timeline %d at LSN %s; %d replica(s)", pf.Timeline, LSN(before.Location), len(pf.Replicas))

	// Inject. The agent's own deadline is a minute after ours.
	req := agent.ChaosRequest{Fault: d.Request.Scenario, DrillID: rep.ID, UndoAfterSeconds: d.Request.MaxSeconds + 60,
		Peers: pf.Peers, DiskPath: d.Request.DiskPath, DiskRatio: d.Request.DiskRatio}
	// One last LSN read right before the fault narrows the RPO window.
	if w, err := d.Env.WAL(ctx, target); err == nil && w.Location > rep.OldLSN {
		rep.OldLSN = w.Location
	}
	injectErr := d.Env.Inject(ctx, target, req)
	rep.FaultAt = ptr(d.now())
	needsUndo := d.Request.Scenario != KillPostgres
	// A killed Patroni leaves the watchdog armed: it resets the host within
	// the TTL.
	resetExpected := d.Request.Scenario == KillContainer && d.Cluster.Replication.Watchdog != "off"
	undo := func() {
		if !needsUndo || rep.UndoneAt != nil {
			return
		}
		limit := time.Minute
		if resetExpected {
			limit = 5 * time.Minute
		}
		uctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		err := d.Env.Undo(uctx, target)
		for err != nil && resetExpected && uctx.Err() == nil {
			// The host may still be booting.
			if d.Sleep(uctx, 5*time.Second) != nil {
				break
			}
			err = d.Env.Undo(uctx, target)
		}
		if err != nil {
			d.event("undo", target, "FAILED: %v (the agent retries and undoes by itself at its deadline)", err)
			d.finding("The undo failed: %v. The agent retries every 30 s and undoes the fault by itself at its deadline.", err)
			return
		}
		rep.UndoneAt = ptr(d.now())
		d.event("undo", target, "fault taken back")
	}
	defer undo() // whatever happens below
	if injectErr != nil {
		undo()
		return fail(fmt.Errorf("inject %s on %s: %w", d.Request.Scenario, target, injectErr))
	}
	d.event("fault", target, "%s injected", d.Request.Scenario)
	d.update()

	stopped := d.observe(ctx, target, before)
	if resetExpected {
		// Starting the container before that reset would let it hit pg_rewind
		// half way, which leaves a data directory only a reinit can repair.
		if wait := rep.FaultAt.Add(time.Duration(d.Cluster.Patroni.TTL+5) * time.Second).Sub(d.now()); wait > 0 {
			d.event("watchdog", target, "waiting until the watchdog had time to reset the host")
			_ = d.Sleep(context.Background(), wait)
		}
	}
	undo()
	d.update()
	if stopped {
		rep.Status = StatusStopped
		d.event("stop", "", "safety stop pressed: fault taken back, recovery not awaited")
		d.finding("The drill was stopped by an operator before it finished.")
		return rep
	}
	d.rpo(ctx)
	d.rejoin(ctx, target)
	d.verdict()
	return rep
}

// observe samples the cluster from the fault until it recovers (or, for a
// disk-fill, until the hold time passes) or the safety stop. It returns
// true if ctx was cancelled.
func (d *Drill) observe(ctx context.Context, target string, before WALStatus) bool {
	rep := d.Report
	sc, _ := Find(d.Request.Scenario)
	deadline := rep.FaultAt.Add(time.Duration(d.Request.MaxSeconds) * time.Second)
	holdUntil := rep.FaultAt.Add(time.Duration(d.Request.HoldSeconds) * time.Second)
	skipLB := ""
	if d.Request.Scenario == Network {
		skipLB = target // its HAProxy cannot see the others
	}
	lastPoll := *rep.FaultAt
	noAnswerSince := time.Time{}
	oldGone, rwDown := false, false
	for {
		now := d.now()
		if !now.Before(deadline) {
			d.event("safety-stop", "", "no recovery within max_seconds (%d s): taking the fault back", d.Request.MaxSeconds)
			d.finding("The cluster did not recover within the %d s safety limit.", d.Request.MaxSeconds)
			return false
		}
		// Writes the old primary still accepts are what a failover loses.
		if !oldGone && sc.Failover {
			if w, err := d.Env.WAL(ctx, target); err == nil && w.Primary() {
				if w.Location > rep.OldLSN {
					rep.OldLSN = w.Location
				}
			} else {
				oldGone = true
			}
		}
		cl, err := d.Env.Members(ctx, target)
		leaderName, leaderOK := "", false
		if err != nil {
			if noAnswerSince.IsZero() {
				noAnswerSince = now
			}
		} else {
			noAnswerSince = time.Time{}
			if l, ok := cl.Leader(); ok && l.Healthy() {
				leaderName, leaderOK = l.Name, true
				if rep.NewTimeline == 0 || l.Timeline > rep.NewTimeline {
					rep.NewTimeline = l.Timeline
				}
			}
		}
		measuresRTO := d.Request.Scenario != DiskFill
		recovered := false
		if leaderOK {
			switch {
			case leaderName != target:
				recovered = true
			case d.Request.Scenario == DiskFill:
				recovered = true // nothing should fail: the leader serving is the goal
			case d.Request.Scenario == KillPostgres || d.Request.Scenario == KillContainer:
				// Same leader: recovered once a new postmaster runs. After a
				// watchdog reset the host can be back before the leader key
				// expires (etcd renews leases when its own leader changes).
				if w, err := d.Env.WAL(ctx, target); err == nil && w.Primary() && w.State == "running" {
					recovered = w.PostmasterStart != before.PostmasterStart
				}
			}
		}
		if measuresRTO && recovered && rep.LeaderAt == nil {
			rep.LeaderAt, rep.NewLeader = ptr(now), leaderName
			rep.LeaderSeconds = d.since(now)
			if leaderName != target {
				d.event("leader", leaderName, "new leader after %.1f s (timeline %d)", *rep.LeaderSeconds, rep.NewTimeline)
			} else {
				d.event("leader", leaderName, "PostgreSQL runs again on the same leader after %.1f s", *rep.LeaderSeconds)
			}
			d.update()
		}
		if measuresRTO && rep.LeaderAt != nil && leaderName != "" && leaderName != rep.NewLeader {
			d.finding("The leader changed again during the drill: %s, then %s.", rep.NewLeader, leaderName)
			d.event("leader", leaderName, "the leader changed again")
			rep.NewLeader, rep.LeaderAt = leaderName, ptr(now)
			rep.RWAt, rep.RTOSeconds = nil, nil
		}
		if !measuresRTO && leaderName != "" && leaderName != target && !containsFinding(rep.Findings, "unexpected failover") {
			d.finding("An unexpected failover to %s happened during the disk-fill.", leaderName)
			d.event("leader", leaderName, "unexpected failover")
		}

		// pg_rw through HAProxy (or Patroni alone without load balancers).
		rwOK, why := false, "no healthy leader"
		if recovered {
			if len(rep.Preflight.LBs) == 0 {
				rwOK = true
			} else if views, err := d.Env.RW(ctx, skipLB); err != nil {
				why = err.Error()
			} else {
				rwOK, why = rwServes(views, leaderName)
			}
		} else if leaderOK {
			why = "waiting for " + target + " to recover or a replica to take over"
		}
		if !rwOK {
			if !rwDown {
				rwDown = true
				d.event("pg_rw", "", "pg_rw does not serve a recovered primary: %s", why)
			}
			rep.RWUnavailableSeconds += now.Sub(lastPoll).Seconds()
		} else if rwDown && !measuresRTO {
			rwDown = false
			d.event("pg_rw", leaderName, "pg_rw serves %s again", leaderName)
		}
		lastPoll = now
		if measuresRTO && rwOK && rep.RWAt == nil {
			rep.RWAt = ptr(now)
			rep.RTOSeconds = d.since(now)
			d.event("pg_rw", rep.NewLeader, "pg_rw serves %s after %.1f s", rep.NewLeader, *rep.RTOSeconds)
			d.update()
		}
		if !noAnswerSince.IsZero() && now.Sub(noAnswerSince) > 60*time.Second {
			d.event("safety-stop", "", "no Patroni member answered for 60 s: taking the fault back")
			d.finding("No Patroni member answered for 60 s during the drill.")
			return false
		}
		done := rep.RWAt != nil
		if d.Request.Scenario == DiskFill || d.Request.HoldSeconds > 0 {
			done = !now.Before(holdUntil) && (done || d.Request.Scenario == DiskFill)
		}
		if done {
			return false
		}
		if err := d.Sleep(ctx, d.Poll); err != nil {
			return true
		}
	}
}

func containsFinding(fs []string, sub string) bool {
	return slices.ContainsFunc(fs, func(f string) bool { return strings.Contains(f, sub) })
}

// rpo compares the old primary's last WAL position with the switch point of
// the new timeline.
func (d *Drill) rpo(ctx context.Context) {
	rep := d.Report
	if rep.NewLeader == "" {
		return
	}
	if rep.NewLeader == rep.Target {
		rep.RPOBytes = ptr(int64(0))
		d.event("rpo", rep.Target, "same leader, same timeline: no WAL lost")
		return
	}
	hist, err := d.Env.History(ctx, rep.NewLeader)
	if err != nil {
		d.finding("The timeline history of %s could not be read (%v): RPO unknown.", rep.NewLeader, err)
		return
	}
	var sw *HistoryEntry
	for i := range hist {
		if hist[i].Timeline == rep.OldTimeline {
			sw = &hist[i]
		}
	}
	if sw == nil && len(hist) > 0 {
		sw = &hist[len(hist)-1]
	}
	if sw == nil {
		d.finding("%s has no timeline history: RPO unknown.", rep.NewLeader)
		return
	}
	rep.SwitchLSN = sw.LSN
	lost := int64(0)
	if rep.OldLSN > sw.LSN {
		lost = int64(rep.OldLSN - sw.LSN)
	}
	rep.RPOBytes = &lost
	d.event("rpo", rep.NewLeader, "timeline %d ends at %s, the old primary was at %s: %d bytes lost", sw.Timeline, LSN(sw.LSN), LSN(rep.OldLSN), lost)
	if lost > 0 {
		d.finding("%d bytes of WAL the old primary had were not on %s: transactions committed in that window are lost. Synchronous replication (replication.synchronous_mode: on) makes this 0.", lost, rep.NewLeader)
	}
}

// rejoin waits until every member is healthy again and the old primary is
// one of them.
func (d *Drill) rejoin(ctx context.Context, target string) {
	rep := d.Report
	deadline := d.now().Add(d.RejoinTimeout)
	for {
		cl, err := d.Env.Members(ctx, "")
		if err == nil {
			healthy, seen := true, false
			for _, m := range cl.Members {
				healthy = healthy && m.Healthy()
				seen = seen || m.Name == target
			}
			if healthy && seen {
				rep.RejoinedAt = ptr(d.now())
				rep.RejoinSeconds = d.since(*rep.RejoinedAt)
				d.event("rejoin", target, "every member is healthy again (%.0f s after the fault)", *rep.RejoinSeconds)
				return
			}
		}
		if !d.now().Before(deadline) {
			d.finding("%s did not come back as a healthy member within %s: check pg_rewind in its Patroni log, or reinitialize it.", target, d.RejoinTimeout)
			d.event("rejoin", target, "not healthy after %s", d.RejoinTimeout)
			return
		}
		if d.Sleep(ctx, 2*time.Second) != nil {
			d.finding("Waiting for %s to rejoin was interrupted.", target)
			return
		}
	}
}

// verdict compares with the SLA.
func (d *Drill) verdict() {
	rep := d.Report
	rep.Status = StatusPassed
	sc, _ := Find(rep.Scenario)
	if rep.RWAt == nil && rep.Scenario != DiskFill {
		rep.Status = StatusFailed
		d.finding("pg_rw never served a primary again during the drill.")
	}
	if rep.Scenario == DiskFill && rep.RWUnavailableSeconds > 0 {
		d.finding("pg_rw did not serve for about %.0f s while the disk was full.", rep.RWUnavailableSeconds)
	}
	if sc.Failover && rep.NewLeader == rep.Target && rep.NewLeader != "" {
		d.finding("No failover happened: %s stayed the leader.", rep.Target)
	}
	if t := rep.SLA.RTOSeconds; t > 0 && rep.Scenario != DiskFill {
		ok := rep.RTOSeconds != nil && *rep.RTOSeconds <= float64(t)
		rep.RTOOK = &ok
		if !ok {
			rep.Status = StatusFailed
		}
	}
	if p := rep.SLA.RPOBytes; p != nil && rep.Scenario != DiskFill {
		ok := rep.RPOBytes != nil && *rep.RPOBytes <= *p
		rep.RPOOK = &ok
		if !ok {
			rep.Status = StatusFailed
		}
	}
	if rep.RejoinedAt == nil {
		rep.Status = StatusFailed
	}
	d.event("verdict", "", "%s", rep.Status)
}

// LSN formats a WAL position as PostgreSQL does (X/X).
func LSN(v uint64) string { return fmt.Sprintf("%X/%X", v>>32, uint32(v)) }
