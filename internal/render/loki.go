package render

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/nos486/pgforge/internal/spec"
)

// UIDLoki is the user of the upstream Loki image.
const UIDLoki = 10001

// lokiData adds what the Loki and Alloy templates need to data.
type lokiData struct {
	data
	// Clusters are the clusters of this controller that ship logs, by name.
	Clusters []*spec.Cluster
	// Label is the cluster label of this server's logs.
	Label     string
	ConfigSHA string
	LogDirs   []string
	// Repos are the clusters with a backup repository of their own here.
	Repos          []*spec.Cluster
	RetentionHours int
	RateMB         int
	BurstMB        int
}

// LokiClusters are the clusters of this controller that ship logs.
func (d data) LokiClusters() []*spec.Cluster {
	var out []*spec.Cluster
	for _, c := range d.Sharing {
		if c.Monitoring.Loki.Enabled {
			out = append(out, c)
		}
	}
	return out
}

// LogDirs are the log directories of a server's roles that Alloy reads
// (plan §4.1, §11.10), plus the containers' json-file logs.
func LogDirs(c *spec.Cluster, s spec.Server) []string {
	d := []string{"/app/pgforge-agent/logs"}
	if s.Has(spec.RoleDB) {
		d = append(d, "/app/postgres/logs", "/app/pgbouncer/logs")
	}
	if s.Has(spec.RoleDB) || s.Has(spec.RoleRepo) && c.RepoInstance() == "" {
		d = append(d, "/app/pgbackrest/logs")
	}
	if s.Has(spec.RoleRepo) && c.RepoInstance() != "" {
		d = append(d, c.RepoDir()+"/logs")
	}
	if s.Has(spec.RoleEtcd) {
		d = append(d, "/app/etcd/logs")
	}
	if s.Has(spec.RoleLB) {
		d = append(d, "/app/haproxy/logs", "/app/keepalived/logs")
	}
	if s.Has(spec.RoleController) {
		d = append(d, "/app/pgforge/logs")
	}
	return append(d, "/app/docker/data/containers")
}

// SharedLogDirs are the log directories without those of Repos.
func (d lokiData) SharedLogDirs() []string {
	return slices.DeleteFunc(slices.Clone(d.LogDirs), func(dir string) bool {
		return slices.ContainsFunc(d.Repos, func(c *spec.Cluster) bool { return dir == c.RepoDir()+"/logs" })
	})
}

// LokiPort is Loki's port on the controller.
func (d data) LokiPort() int { return spec.LokiPort }

func executeAny(name string, d any) ([]byte, error) {
	var buf bytes.Buffer
	t := tmpl.Lookup(name)
	if t == nil {
		return nil, fmt.Errorf("render: no template %s", name)
	}
	if err := t.Execute(&buf, d); err != nil {
		return nil, fmt.Errorf("render %s: %w", name, err)
	}
	return buf.Bytes(), nil
}

// lokiFiles renders Loki on the controller and Alloy on every server when
// monitoring.loki is enabled. Each compose file carries the hash of its
// configuration, so a configuration change recreates the container. The
// controller has one Loki and one Alloy for all its clusters: the ingestion
// budgets add up, each cluster keeps its own retention, and the controller's
// own logs carry the first cluster's name.
func lokiFiles(d data) ([]File, error) {
	if !d.C.Monitoring.Loki.Enabled {
		return nil, nil
	}
	if d.Ctrl.IP == "" {
		return nil, fmt.Errorf("render: monitoring.loki needs a controller server")
	}
	ld := lokiData{data: d, Clusters: d.LokiClusters()}
	ld.Label = ld.Clusters[0].Name
	for _, c := range ld.Clusters {
		ld.RetentionHours = max(ld.RetentionHours, 24*c.Monitoring.Loki.RetentionDays)
		ld.RateMB += c.Monitoring.Loki.IngestionRateMB
		for _, s := range c.Servers {
			if s.IP != d.S.IP {
				continue
			}
			if s.Has(spec.RoleRepo) && c.RepoInstance() != "" {
				ld.Repos = append(ld.Repos, c)
			}
			for _, dir := range LogDirs(c, s) {
				if !slices.Contains(ld.LogDirs, dir) {
					ld.LogDirs = append(ld.LogDirs, dir)
				}
			}
		}
	}
	ld.BurstMB = 2 * ld.RateMB
	var out []File
	pair := func(dir, conf, confTmpl, composeTmpl string, uid int) error {
		c, err := executeAny(confTmpl, ld)
		if err != nil {
			return err
		}
		ld.ConfigSHA = Hash(c)
		comp, err := executeAny(composeTmpl, ld)
		if err != nil {
			return err
		}
		out = append(out,
			File{Path: dir + "/config/" + conf, Mode: 0o640, UID: uid, GID: uid, Content: c},
			File{Path: dir + "/docker-compose.yml", Mode: 0o640, UID: 0, GID: 0, Content: comp})
		return nil
	}
	if d.S.Has(spec.RoleController) {
		if err := pair("/app/loki", "loki.yml", "loki.yml.tmpl", "loki-compose.yml.tmpl", UIDLoki); err != nil {
			return nil, err
		}
	}
	if err := pair("/app/alloy", "config.alloy", "alloy.alloy.tmpl", "alloy-compose.yml.tmpl", 0); err != nil {
		return nil, err
	}
	return out, nil
}
