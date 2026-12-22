package spec

// LokiPort is where Loki listens on the controller (TLS, client certificate
// required; only the cluster's servers may connect).
const LokiPort = 3100

// LokiSettings configure the optional central logs (plan §8 step 9,
// §11.10): Loki on the controller, and Grafana Alloy on every server
// shipping /app/*/logs and the containers' json-file logs. Off by default.
type LokiSettings struct {
	Enabled bool `yaml:"enabled" json:"enabled"`
	// RetentionDays is how long Loki keeps logs (default 14).
	RetentionDays int `yaml:"retention_days,omitempty" json:"retention_days,omitempty"`
	// IngestionRateMB is the per-cluster ingestion budget in MB/s (default 4);
	// a log storm is cut there instead of filling the controller disk.
	IngestionRateMB int `yaml:"ingestion_rate_mb,omitempty" json:"ingestion_rate_mb,omitempty"`
}

// RetentionHours is the retention in the unit Loki reads.
func (l LokiSettings) RetentionHours() int { return 24 * l.RetentionDays }

func (c *Cluster) lokiDefaults() {
	l := &c.Monitoring.Loki
	if !l.Enabled {
		return
	}
	setInt(&l.RetentionDays, 14)
	setInt(&l.IngestionRateMB, 4)
	setStr(&c.Images.Loki, "pgforge/loki:3.7.0")
	setStr(&c.Images.Alloy, "pgforge/alloy:v1.22.0")
}

func (c *Cluster) validateLoki() []Finding {
	l := c.Monitoring.Loki
	if !l.Enabled {
		return nil
	}
	var fs []Finding
	if len(c.With(RoleController)) == 0 {
		fs = append(fs, Finding{Blocker, "monitoring.loki", "Loki runs on the controller: add a server with the controller role or disable monitoring.loki"})
	}
	if l.RetentionDays < 1 || l.RetentionDays > 3650 {
		fs = append(fs, Finding{Blocker, "monitoring.loki", "retention_days must be between 1 and 3650"})
	}
	if l.IngestionRateMB < 1 || l.IngestionRateMB > 1024 {
		fs = append(fs, Finding{Blocker, "monitoring.loki", "ingestion_rate_mb must be between 1 and 1024"})
	}
	if l.RetentionDays > 90 {
		fs = append(fs, Finding{Warning, "monitoring.loki", "a long log retention needs a large controller disk; size it from the ingestion budget"})
	}
	return fs
}
