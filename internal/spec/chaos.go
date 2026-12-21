package spec

// Chaos holds the failover drill settings of a cluster (plan §17 item 1).
type Chaos struct {
	// NonProduction allows failover drills without a second approver. A
	// drill on any other cluster needs four-eyes approval.
	NonProduction bool `yaml:"non_production,omitempty" json:"non_production,omitempty"`
	// SLA is what a drill's measured RTO and RPO are compared with.
	SLA SLA `yaml:"sla,omitempty" json:"sla,omitempty"`
}

// SLA is the recovery objective of the cluster. An unset field is not
// compared.
type SLA struct {
	// RTOSeconds is the longest acceptable time from the fault until pg_rw
	// accepts connections on the new primary again.
	RTOSeconds int `yaml:"rto_seconds,omitempty" json:"rto_seconds,omitempty"`
	// RPOBytes is the most WAL that may be lost in a failover: 0 means no
	// loss (synchronous replication), nil means not set.
	RPOBytes *int64 `yaml:"rpo_bytes,omitempty" json:"rpo_bytes,omitempty"`
}

func (c *Cluster) validateChaos(add func(Severity, string, string, ...any)) {
	if c.Chaos.SLA.RTOSeconds < 0 {
		add(Blocker, "chaos.sla", "rto_seconds must not be negative")
	}
	if p := c.Chaos.SLA.RPOBytes; p != nil && *p < 0 {
		add(Blocker, "chaos.sla", "rpo_bytes must not be negative")
	}
	if c.Chaos.NonProduction && c.Profile == ProfileProduction {
		add(Warning, "chaos.non_production", "a production-profile cluster is marked non-production: failover drills run without a second approver")
	}
}
