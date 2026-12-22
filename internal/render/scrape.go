package render

import "github.com/nos486/pgforge/internal/spec"

// AgentJob is one scrape job of the agents.
type AgentJob struct {
	Name     string
	Instance string // which backups the agent reports; "" its only ones
	Servers  []spec.Server
}

// AgentJobs splits the agents by the backups to ask for. A shared controller
// server can hold the repositories of several clusters; each cluster must see
// its own backups there, or none.
func (d data) AgentJobs() []AgentJob {
	all := AgentJob{Name: "agent"}
	var out []AgentJob
	for _, s := range d.C.Servers {
		in := ""
		switch {
		case s.Has(spec.RoleRepo):
			in = d.C.RepoInstance()
		case s.Has(spec.RoleController) && len(d.Guests) > 0:
			in = NoBackupInstance
		}
		if in == "" {
			all.Servers = append(all.Servers, s)
		} else {
			out = append(out, AgentJob{Name: "agent-" + s.Name, Instance: in, Servers: []spec.Server{s}})
		}
	}
	if len(all.Servers) == 0 {
		return out
	}
	return append([]AgentJob{all}, out...)
}

// NoBackupInstance asks an agent to leave the backups out of its metrics.
const NoBackupInstance = "-"
