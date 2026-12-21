package chaos

import (
	"fmt"
	"strings"
	"time"
)

// Markdown renders the report for a change ticket or a post-mortem file.
func (r *Report) Markdown() string {
	var b strings.Builder
	p := func(f string, a ...any) { fmt.Fprintf(&b, f+"\n", a...) }
	sc, _ := Find(r.Scenario)
	p("# Failover drill %s: %s", r.ID, strings.ToUpper(r.Status))
	p("")
	p("| | |")
	p("| --- | --- |")
	p("| Cluster | %s |", r.Cluster)
	p("| Scenario | %s (`%s`) |", sc.Title, r.Scenario)
	p("| Started | %s |", r.Started.Format(time.RFC3339))
	if !r.Finished.IsZero() {
		p("| Finished | %s |", r.Finished.Format(time.RFC3339))
	}
	p("| Requested by | %s |", r.Actor)
	if r.Approval != "" {
		p("| Approval | %s |", r.Approval)
	}
	p("| Reason | %s |", mdCell(r.Reason))
	p("| Primary before | %s (timeline %d) |", r.Target, r.OldTimeline)
	if r.NewLeader != "" {
		p("| Primary after | %s (timeline %d) |", r.NewLeader, r.NewTimeline)
	}
	p("")
	p("## Result")
	p("")
	p("| Measure | Value | SLA | Met |")
	p("| --- | --- | --- | --- |")
	if r.Scenario != DiskFill {
		p("| Time to a leader | %s | | |", secs(r.LeaderSeconds))
		p("| RTO (fault to pg_rw serving the primary) | %s | %s | %s |", secs(r.RTOSeconds), slaSecs(r.SLA.RTOSeconds), met(r.RTOOK))
		rpo := "unknown"
		if r.RPOBytes != nil {
			rpo = fmt.Sprintf("%d bytes", *r.RPOBytes)
		}
		sla := "not set"
		if r.SLA.RPOBytes != nil {
			sla = fmt.Sprintf("%d bytes", *r.SLA.RPOBytes)
		}
		p("| RPO (WAL lost) | %s | %s | %s |", rpo, sla, met(r.RPOOK))
		if r.SwitchLSN > 0 {
			p("| Old primary last LSN / switch point | %s / %s | | |", LSN(r.OldLSN), LSN(r.SwitchLSN))
		}
	}
	p("| pg_rw unavailable | %.1f s | | |", r.RWUnavailableSeconds)
	p("| Old primary healthy again | %s | | |", secs(r.RejoinSeconds))
	if r.Error != "" {
		p("")
		p("**Error:** %s", r.Error)
	}
	if len(r.Findings) > 0 {
		p("")
		p("## Findings")
		p("")
		for _, f := range r.Findings {
			p("- %s", f)
		}
	}
	if len(r.Preflight.Warnings) > 0 {
		p("")
		p("## Preflight warnings")
		p("")
		for _, w := range r.Preflight.Warnings {
			p("- %s", w)
		}
	}
	p("")
	p("## Timeline")
	p("")
	p("| Time | +s | Stage | Node | Detail |")
	p("| --- | --- | --- | --- | --- |")
	for _, e := range r.Timeline {
		rel := ""
		if r.FaultAt != nil {
			rel = fmt.Sprintf("%+.1f", e.Time.Sub(*r.FaultAt).Seconds())
		}
		p("| %s | %s | %s | %s | %s |", e.Time.Format("15:04:05.000"), rel, e.Stage, e.Node, mdCell(e.Detail))
	}
	p("")
	p("RPO is measured from the last WAL position read on the old primary (at most one sample interval before it stopped answering); it is a lower bound when the primary kept writing after that. With no write traffic during the drill it is 0.")
	return b.String()
}

func secs(v *float64) string {
	if v == nil {
		return "not reached"
	}
	return fmt.Sprintf("%.1f s", *v)
}

func slaSecs(v int) string {
	if v <= 0 {
		return "not set"
	}
	return fmt.Sprintf("%d s", v)
}

func met(v *bool) string {
	switch {
	case v == nil:
		return ""
	case *v:
		return "yes"
	default:
		return "**no**"
	}
}

func mdCell(s string) string {
	return strings.NewReplacer("|", "\\|", "\n", " ").Replace(s)
}
