package render

import (
	"encoding/json"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
)

// MonitorJobPath is where an agent reads what it should find on its server.
const MonitorJobPath = "/app/pgforge-agent/config/monitor.json"

// MonitorJob tells the agent what belongs on its server, so that a service
// that is gone is reported and not just missing from the metrics. The
// controller server gets one file for all its clusters, so nothing in it may
// name a cluster.
type MonitorJob struct {
	// Projects are the compose projects under /app that should be running.
	Projects []string `json:"projects"`
	Firewall string   `json:"firewall"`           // nftables | firewalld
	VIP      string   `json:"vip,omitempty"`      // load balancers only
	Etcd     string   `json:"etcd,omitempty"`     // local client URL, etcd members only
	MinIO    string   `json:"minio,omitempty"`    // host:port, MinIO server only
	Postgres bool     `json:"postgres,omitempty"` // database servers only
}

// monitorJob derives the job from the files rendered for the server.
func monitorJob(d data, files []File) ([]byte, error) {
	j := MonitorJob{Firewall: d.C.FirewallOn(d.S), Postgres: d.S.Has(spec.RoleDB)}
	for _, f := range files {
		p, ok := strings.CutSuffix(strings.TrimPrefix(f.Path, "/app/"), "/docker-compose.yml")
		if ok && !slices.Contains(j.Projects, p) {
			j.Projects = append(j.Projects, p)
		}
	}
	if d.S.Has(spec.RoleController) {
		j.Projects = append(j.Projects, "pgforge") // installed by install.sh
		if len(d.LokiClusters()) > 0 {
			for _, p := range []string{"loki", "alloy"} {
				if !slices.Contains(j.Projects, p) {
					j.Projects = append(j.Projects, p)
				}
			}
		}
	}
	slices.Sort(j.Projects)
	if d.S.Has(spec.RoleLB) {
		j.VIP = d.C.Network.VIP
	}
	if d.S.Has(spec.RoleEtcd) {
		j.Etcd = "https://127.0.0.1:" + strconv.Itoa(d.P.EtcdClient)
	}
	if d.S.Has(spec.RoleMinIO) {
		j.MinIO = net.JoinHostPort(d.S.IP, strconv.Itoa(d.MinIOPort()))
	}
	b, err := json.MarshalIndent(j, "", "  ")
	return append(b, '\n'), err
}
