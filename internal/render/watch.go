package render

import (
	"encoding/json"
	"net"
	"slices"
	"strconv"

	"github.com/nos486/pgforge/internal/spec"
)

// WatchJobPath is where an agent reads that it watches the controller.
const WatchJobPath = "/app/pgforge-agent/config/watch.json"

// watchers is how many servers of a cluster watch the controller: a second
// one, because the first may be lost together with the controller.
const watchers = 2

// WatchJob tells an agent to watch the controller. Every alert is sent from
// the controller, so nobody else would report that it is gone.
type WatchJob struct {
	Cluster    string `json:"cluster"`
	Node       string `json:"node"`
	Controller string `json:"controller"` // host:port of the registry gateway, which every node may reach
	Runbooks   string `json:"runbooks"`

	WebhookURL    string   `json:"webhook_url,omitempty"`
	SMTPSmarthost string   `json:"smtp_smarthost,omitempty"`
	SMTPFrom      string   `json:"smtp_from,omitempty"`
	EmailTo       []string `json:"email_to,omitempty"`
}

// Watchers are the servers that watch the controller. Load balancers and the
// repository host come first: they have the least to do.
func Watchers(c *spec.Cluster) []spec.Server {
	var out []spec.Server
	for _, r := range []spec.Role{spec.RoleLB, spec.RoleRepo, spec.RoleMinIO, spec.RoleEtcd, spec.RoleDB} {
		for _, s := range c.With(r) {
			same := func(o spec.Server) bool { return o.IP == s.IP }
			if len(out) < watchers && !s.Has(spec.RoleController) && !slices.ContainsFunc(out, same) {
				out = append(out, s)
			}
		}
	}
	return out
}

// watchJob returns the job of one server. A server that does not watch gets
// an empty one, which also ends an earlier watch.
func watchJob(d data) ([]byte, error) {
	m := d.C.Monitoring
	if d.Ctrl.IP == "" || (m.WebhookURL == "" && !m.SendsEmail()) ||
		!slices.ContainsFunc(Watchers(d.C), func(s spec.Server) bool { return s.Name == d.S.Name }) {
		return []byte("{}\n"), nil
	}
	j := WatchJob{Cluster: d.C.Name, Node: d.S.Name, WebhookURL: m.WebhookURL,
		Controller: net.JoinHostPort(d.Ctrl.IP, strconv.Itoa(d.P.Registry)), Runbooks: "https://" + d.Ctrl.IP + "/runbooks"}
	if m.SendsEmail() {
		j.SMTPSmarthost, j.SMTPFrom, j.EmailTo = m.SMTPSmarthost, m.SMTPFrom, m.EmailTo
	}
	b, err := json.MarshalIndent(j, "", "  ")
	return append(b, '\n'), err
}
