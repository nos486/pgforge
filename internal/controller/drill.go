package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// DR drill (plan §11.24 "quarterly DR drill with a report"). Two modes:
//
//	check       non-disruptive: readiness checks and the measured lag (the
//	            RPO of a promotion right now). Scheduled quarterly by default.
//	switchover  a planned switchover to the DR site and back: measures the
//	            real RTO in both directions and proves RPO 0 (four-eyes; writes
//	            stop twice for the duration of each switch).

// DrillCheck is one readiness check.
type DrillCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// DrillReport is a stored drill.
type DrillReport struct {
	ID       string       `json:"id"`
	Cluster  string       `json:"cluster"` // the DR site
	Primary  string       `json:"primary"`
	Mode     string       `json:"mode"`
	Actor    string       `json:"actor"`
	Reason   string       `json:"reason"`
	Started  time.Time    `json:"started"`
	Finished time.Time    `json:"finished"`
	Checks   []DrillCheck `json:"checks"`
	Lag      *DRLag       `json:"lag,omitempty"`
	// RPO is what a promotion would have lost (check) or lost (switchover).
	RPOBytes *int64 `json:"rpo_bytes,omitempty"`
	RPO      string `json:"rpo"`
	// RTO is the measured time to a writable primary on the DR site and,
	// for a switchover drill, back on the primary site.
	RTO       string `json:"rto"`
	RTOBack   string `json:"rto_back,omitempty"`
	RTOTarget string `json:"rto_target,omitempty"`
	RPOTarget string `json:"rpo_target,omitempty"`
	MeetsRTO  *bool  `json:"meets_rto,omitempty"`
	MeetsRPO  *bool  `json:"meets_rpo,omitempty"`
	OK        bool   `json:"ok"`
	Error     string `json:"error,omitempty"`
	Job       string `json:"job,omitempty"`
}

const drillsKept = 40

func (s *Server) drDrills(ctx context.Context, cluster string) []DrillReport {
	var out []DrillReport
	if v, err := s.Store.Setting(ctx, "dr-drills/"+cluster); err == nil && v != "" {
		_ = json.Unmarshal([]byte(v), &out)
	}
	return out
}

func (s *Server) saveDrill(ctx context.Context, rep DrillReport) {
	l := append([]DrillReport{rep}, s.drDrills(ctx, rep.Cluster)...)
	if len(l) > drillsKept {
		l = l[:drillsKept]
	}
	b, _ := json.Marshal(l)
	_ = s.Store.PutSetting(ctx, "dr-drills/"+rep.Cluster, string(b), rep.Actor)
	_ = s.Store.Audit(ctx, rep.Actor, "dr.drill", rep.Cluster, fmt.Sprintf("%s drill %s: ok=%v rpo=%s rto=%s", rep.Mode, rep.ID, rep.OK, rep.RPO, rep.RTO))
}

// lastDrillTime is when the schedule last ran a drill (or was first seen).
func (s *Server) lastDrillTime(ctx context.Context, cluster string) time.Time {
	if l := s.drDrills(ctx, cluster); len(l) > 0 {
		return l[0].Started
	}
	key := "dr-drill-anchor/" + cluster
	if v, err := s.Store.Setting(ctx, key); err == nil && v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			return t
		}
	}
	now := s.now().UTC()
	_ = s.Store.PutSetting(ctx, key, now.Format(time.RFC3339), "scheduler")
	return now
}

// nextDrill is the next scheduled drill after last (zero when off).
func nextDrill(c *spec.Cluster, last, now time.Time) time.Time {
	if !c.IsStandbyCluster() || c.DR.DrillSchedule == "" || c.DR.DrillSchedule == "off" {
		return time.Time{}
	}
	sch, err := cron.Parse(c.DR.DrillSchedule)
	if err != nil {
		return time.Time{}
	}
	loc, err := time.LoadLocation(c.Timezone)
	if err != nil {
		loc = time.UTC
	}
	return sch.Next(last.In(loc))
}

// drillChecks runs the readiness checks of a DR site and measures its lag.
func (s *Server) drillChecks(ctx context.Context, rep *DrillReport, d, p *siteCtx) {
	add := func(name string, ok bool, f string, a ...any) {
		rep.Checks = append(rep.Checks, DrillCheck{Name: name, OK: ok, Detail: fmt.Sprintf(f, a...)})
	}
	if cl, err := d.ex.State(ctx); err != nil {
		add("standby_leader", false, "%v", err)
	} else {
		m, ok := cl.Leader()
		add("standby_leader", ok && m.Role == "standby_leader" && m.Up(), "%s %s %s", m.Name, m.Role, m.State)
		healthy := 0
		for _, mm := range cl.Members {
			if mm.Up() {
				healthy++
			}
		}
		n := len(d.c.With(spec.RoleDB))
		add("members", healthy == n, "%d of %d database servers healthy", healthy, n)
	}
	if p == nil {
		add("primary site", false, "the primary site is unreachable")
	} else {
		lag, err := s.measureLag(ctx, d, p)
		if err != nil {
			add("lag", false, "%v", err)
		} else {
			rep.Lag, rep.RPOBytes = lag, &lag.Bytes
			rep.RPO = tune.HumanBytes(lag.Bytes) + " not yet received"
			if lag.ReplayDelay != "" {
				rep.RPO += ", replay " + lag.ReplayDelay + " behind"
			}
			src := "streaming"
			if lag.FromArchive {
				src = "archive replay only"
			}
			add("replication", !lag.FromArchive || d.c.DR.StandbyOf.Source == spec.DRSourceArchive, "%s (WAL receiver: %q)", src, lag.WALReceiver)
		}
		if slot := p.c.DR.SlotName; p.c.DR.SiteSlot {
			if si := s.slotInfo(ctx, p, slot); si == nil {
				add("slot", false, "slot %s not found on %s", slot, p.c.Name)
			} else {
				ret := int64(0)
				if si.RetainedBytes != nil {
					ret = *si.RetainedBytes
				}
				add("slot", si.Active && si.WALStatus != "lost", "%s: active=%v wal_status=%s retained=%s", slot, si.Active, si.WALStatus, tune.HumanBytes(ret))
			}
		}
		var lower []string
		for _, pd := range paramDiffs(d.c, p.c) {
			if pd.Required && pd.Lower {
				lower = append(lower, pd.Name)
			}
		}
		add("parameters", len(lower) == 0, "%s", orNone(lower, "required parameters lower on the DR site: "))
		diff := s.drSecretsDiffer(ctx, d.c, p.c.Name)
		add("secrets", len(diff) == 0, "%s", orNone(diff, "differ from the primary site (Sync secrets): "))
		var blockers []string
		for _, f := range drFindings(d.c, p.c) {
			if f.Severity == spec.Blocker {
				blockers = append(blockers, f.Message)
			}
		}
		add("configuration", len(blockers) == 0, "%s", orNone(blockers, ""))
	}
	if len(d.c.With(spec.RoleRepo)) == 0 {
		add("backups after promotion", false, "the DR site has no backup repository")
	} else {
		add("backups after promotion", true, "stanza %s is created on promotion", d.c.Backup.Stanza)
	}
}

func orNone(l []string, prefix string) string {
	if len(l) == 0 {
		return "ok"
	}
	return prefix + strings.Join(l, "; ")
}

// judge compares the report with the targets and sets OK.
func judge(rep *DrillReport, rto time.Duration) {
	rep.OK = rep.Error == ""
	for _, c := range rep.Checks {
		rep.OK = rep.OK && c.OK
	}
	if rep.RTOTarget != "" && rto > 0 {
		if t, err := time.ParseDuration(rep.RTOTarget); err == nil {
			ok := rto <= t
			rep.MeetsRTO = &ok
			rep.OK = rep.OK && ok
		}
	}
	if rep.RPOTarget != "" && rep.RPOBytes != nil {
		var ok bool
		if t, err := time.ParseDuration(rep.RPOTarget); err == nil {
			delay := time.Duration(0)
			if rep.Lag != nil && rep.Lag.ReplayDelay != "" {
				delay, _ = time.ParseDuration(rep.Lag.ReplayDelay)
			}
			ok = delay <= t
		} else if b, err := tune.ParseBytes(rep.RPOTarget, 1); err == nil {
			ok = *rep.RPOBytes <= b
		}
		rep.MeetsRPO = &ok
		rep.OK = rep.OK && ok
	}
}

func newDrill(d *spec.Cluster, mode, who, reason string, now time.Time) DrillReport {
	return DrillReport{ID: newID(), Cluster: d.Name, Primary: d.DR.StandbyOf.Cluster, Mode: mode, Actor: who, Reason: reason,
		Started: now.UTC(), RTOTarget: d.DR.RTOTarget, RPOTarget: d.DR.RPOTarget, RTO: "not measured (check drill)"}
}

// runCheckDrill runs and stores a check drill.
func (s *Server) runCheckDrill(ctx context.Context, name, who, reason string) (DrillReport, error) {
	d, err := s.siteContext(ctx, name, nil)
	if err != nil {
		return DrillReport{}, err
	}
	if !d.c.IsStandbyCluster() {
		return DrillReport{}, fmt.Errorf("%s is not a DR site", name)
	}
	rep := newDrill(d.c, "check", who, reason, s.now())
	p, err := s.siteContext(ctx, d.c.DR.StandbyOf.Cluster, nil)
	if err != nil {
		p = nil
	}
	s.drillChecks(ctx, &rep, d, p)
	for _, prev := range s.drDrills(ctx, name) {
		if prev.Mode == "switchover" && prev.Error == "" {
			rep.RTO = "not measured (check drill); last switchover drill " + prev.Started.Format("2006-01-02") + ": " + prev.RTO
			break
		}
	}
	judge(&rep, 0)
	rep.Finished = s.now().UTC()
	s.saveDrill(ctx, rep)
	return rep, nil
}

type drillBody struct {
	Mode    string `json:"mode"` // check (default) | switchover
	Confirm string `json:"confirm,omitempty"`
}

func (s *Server) drillStart(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b drillBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	name := r.PathValue("name")
	switch b.Mode {
	case "", "check":
		rep, err := s.runCheckDrill(r.Context(), name, actor(r), reason)
		if err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		writeJSON(w, http.StatusOK, rep)
		return
	case "switchover":
	default:
		writeErr(w, http.StatusBadRequest, errors.New("mode must be check or switchover"))
		return
	}
	if p := principalOf(r); p != nil && !p.Can(PermConfigApply) {
		writeErr(w, http.StatusForbidden, errors.New("a switchover drill needs the config-apply permission"))
		return
	}
	if b.Confirm != name {
		writeErr(w, http.StatusBadRequest, errors.New("confirm must be the DR site's name: a switchover drill stops writes twice"))
		return
	}
	ctx := r.Context()
	d, err := s.siteContext(ctx, name, nil)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if !d.c.IsStandbyCluster() {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is not a DR site", name))
		return
	}
	p, err := s.siteContext(ctx, d.c.DR.StandbyOf.Cluster, nil)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if s.jobs.busy(p.c.Name) {
		writeErr(w, http.StatusConflict, fmt.Errorf("an operation is running on %s", p.c.Name))
		return
	}
	if lag, probs := s.switchChecks(ctx, d, p, drSlack); len(probs) > 0 {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "the switchover drill cannot start", "problems": probs, "lag": lag})
		return
	}
	if r.URL.Query().Get("dry_run") == "1" {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "steps": []string{
			"readiness checks and lag", "planned switchover " + p.c.Name + " → " + name + " (measured RTO, RPO 0)",
			"planned switchover back " + name + " → " + p.c.Name, "report stored and exportable as Markdown"}})
		return
	}
	who := actor(r)
	rep := newDrill(d.c, "switchover", who, reason, s.now())
	s.startJobOn(w, r, []string{name, p.c.Name}, "dr-drill", name, d.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := evFunc(emit)
		withEmit(d, emit)
		withEmit(p, emit)
		s.drillChecks(ctx, &rep, d, p)
		finish := func(err error, rto time.Duration) (string, error) {
			if err != nil {
				rep.Error = err.Error()
			}
			judge(&rep, rto)
			rep.Finished = s.now().UTC()
			s.saveDrill(context.Background(), rep)
			ev("report", "", orchestrator.OK, "drill %s: ok=%v RTO %s / back %s, RPO %s", rep.ID, rep.OK, rep.RTO, rep.RTOBack, rep.RPO)
			return "", err
		}
		there, err := s.siteSwitch(ctx, d, p, who, "DR drill "+rep.ID+": "+reason, false, ev)
		if there == nil {
			return finish(err, 0)
		}
		rpo := int64(0)
		rep.RPOBytes, rep.RPO = &rpo, "0 (planned switchover: "+there.To+" received everything up to "+there.FinalLSN+")"
		rep.RTO = there.RTO.Round(time.Second).String()
		if err != nil {
			return finish(err, there.RTO)
		}
		// Back: the old primary site is now the DR site.
		var probs []string
		deadline := time.Now().Add(drFollowLimit)
		for {
			_, probs = s.switchChecks(ctx, p, d, drSlack)
			if len(probs) == 0 || time.Now().After(deadline) {
				break
			}
			time.Sleep(s.pitrPoll())
		}
		if len(probs) > 0 {
			s.startBackups(ctx, d, ev) // it stays the primary site
			return finish(fmt.Errorf("cannot switch back to %s: %s (the primary stays on %s; switch back by hand)", p.c.Name, strings.Join(probs, "; "), d.c.Name), there.RTO)
		}
		back, err := s.siteSwitch(ctx, p, d, who, "DR drill "+rep.ID+" (back): "+reason, true, ev)
		if back != nil {
			rep.RTOBack = back.RTO.Round(time.Second).String()
		}
		rto := there.RTO
		if back != nil && back.RTO > rto {
			rto = back.RTO
		}
		return finish(err, rto)
	})
}

func (s *Server) drillList(w http.ResponseWriter, r *http.Request) {
	l := s.drDrills(r.Context(), r.PathValue("name"))
	if l == nil {
		l = []DrillReport{}
	}
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) drillGet(w http.ResponseWriter, r *http.Request) {
	for _, rep := range s.drDrills(r.Context(), r.PathValue("name")) {
		if rep.ID != r.PathValue("id") {
			continue
		}
		if r.URL.Query().Get("format") == "md" {
			w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
			w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="dr-drill-%s-%s.md"`, rep.Cluster, rep.Started.Format("20060102")))
			_, _ = io.WriteString(w, DrillMarkdown(rep))
			return
		}
		writeJSON(w, http.StatusOK, rep)
		return
	}
	writeErr(w, http.StatusNotFound, errors.New("no such drill"))
}

// DrillMarkdown renders a drill report for auditors and change records.
func DrillMarkdown(r DrillReport) string {
	var b strings.Builder
	yes := func(p *bool, target string) string {
		switch {
		case p == nil && target == "":
			return "no target"
		case p == nil:
			return "not measured"
		case *p:
			return "met"
		}
		return "**missed**"
	}
	result := "PASSED"
	if !r.OK {
		result = "FAILED"
	}
	fmt.Fprintf(&b, "# DR drill %s: %s\n\n", r.ID, result)
	fmt.Fprintf(&b, "| | |\n|---|---|\n| DR site | %s |\n| Primary site | %s |\n| Mode | %s |\n| Started | %s |\n| Finished | %s |\n| By | %s |\n| Reason | %s |\n\n",
		r.Cluster, r.Primary, r.Mode, r.Started.Format(time.RFC3339), r.Finished.Format(time.RFC3339), r.Actor, strings.ReplaceAll(r.Reason, "|", "/"))
	fmt.Fprintf(&b, "## Objectives\n\n| | Measured | Target | |\n|---|---|---|---|\n| RPO | %s | %s | %s |\n| RTO | %s | %s | %s |\n",
		r.RPO, orDash(r.RPOTarget), yes(r.MeetsRPO, r.RPOTarget), r.RTO, orDash(r.RTOTarget), yes(r.MeetsRTO, r.RTOTarget))
	if r.RTOBack != "" {
		fmt.Fprintf(&b, "| RTO back | %s | %s | |\n", r.RTOBack, orDash(r.RTOTarget))
	}
	b.WriteString("\n## Checks\n\n| Check | Result | Detail |\n|---|---|---|\n")
	for _, c := range r.Checks {
		st := "ok"
		if !c.OK {
			st = "**fail**"
		}
		fmt.Fprintf(&b, "| %s | %s | %s |\n", c.Name, st, strings.ReplaceAll(c.Detail, "|", "/"))
	}
	if r.Lag != nil {
		fmt.Fprintf(&b, "\n## Lag at %s\n\n- primary LSN %s, received %s, replayed %s\n- %d bytes not received, %d bytes not replayed\n",
			r.Lag.At.Format(time.RFC3339), r.Lag.PrimaryLSN, orDash(r.Lag.ReceiveLSN), r.Lag.ReplayLSN, r.Lag.Bytes, r.Lag.ReplayBytes)
	}
	if r.Error != "" {
		fmt.Fprintf(&b, "\n## Error\n\n%s\n", r.Error)
	}
	return b.String()
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// RunDueDrills runs the scheduled check drills of every DR site.
func (s *Server) RunDueDrills(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	for _, row := range rows {
		c, _, err := s.loadDRSpec(ctx, row.Name)
		if err != nil || !c.IsStandbyCluster() || s.jobs.busy(c.Name) {
			continue
		}
		next := nextDrill(c, s.lastDrillTime(ctx, c.Name), s.now())
		if next.IsZero() || next.After(s.now()) {
			continue
		}
		if s.Connect == nil {
			continue
		}
		rep, err := s.runCheckDrill(ctx, c.Name, "scheduler", "scheduled DR drill ("+c.DR.DrillSchedule+")")
		if err != nil {
			s.Log.Warn("scheduled DR drill", "cluster", c.Name, "err", err)
			continue
		}
		s.Log.Info("scheduled DR drill", "cluster", c.Name, "ok", rep.OK, "rpo", rep.RPO)
	}
}
