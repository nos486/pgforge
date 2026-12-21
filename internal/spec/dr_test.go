package spec

import (
	"strings"
	"testing"
)

func drBlockers(c *Cluster) string {
	var b []string
	for _, f := range c.validateDR() {
		if f.Severity == Blocker {
			b = append(b, f.Message)
		}
	}
	return strings.Join(b, "\n")
}

func TestValidateDR(t *testing.T) {
	base := func() *Cluster {
		c := &Cluster{Name: "dr", Network: Network{EnableRWDirect: true}, Backup: Backup{Stanza: "pgf-dr"}}
		return c
	}
	cases := []struct {
		name string
		dr   DR
		rw   bool
		want string // substring of the blockers, "" for none
	}{
		{"slot needs nets", DR{SiteSlot: true}, true, "site_slot needs site_nets"},
		{"slot needs rw_direct", DR{SiteSlot: true, SiteNets: []string{"10.30.0.0/24"}}, false, "enable_rw_direct"},
		{"slot ok", DR{SiteSlot: true, SiteNets: []string{"10.30.0.0/24"}}, true, ""},
		{"nets alone", DR{SiteNets: []string{"10.30.0.0/24"}}, true, "only for a primary site"},
		{"open nets", DR{SiteSlot: true, SiteNets: []string{"0.0.0.0/0"}}, true, "opens replication"},
		{"standby needs cluster", DR{StandbyOf: &StandbyOf{Host: "10.50.0.100"}}, true, "standby_of.cluster"},
		{"standby needs host", DR{StandbyOf: &StandbyOf{Cluster: "main"}}, true, "standby_of.host"},
		{"standby ok", DR{StandbyOf: &StandbyOf{Cluster: "main", Host: "10.50.0.100"}}, true, ""},
		{"both roles", DR{SiteSlot: true, SiteNets: []string{"10.10.0.0/24"}, StandbyOf: &StandbyOf{Cluster: "main", Host: "10.50.0.100"}}, true, "not both"},
		{"archive needs archive", DR{StandbyOf: &StandbyOf{Cluster: "main", Source: DRSourceArchive}}, true, "needs standby_of.archive"},
		{"same stanza", DR{StandbyOf: &StandbyOf{Cluster: "main", Host: "h", Archive: &DRArchive{Stanza: "pgf-dr", Type: Repo2S3, Endpoint: "s3:443"}}}, true, "its own backup.stanza"},
		{"bad schedule", DR{StandbyOf: &StandbyOf{Cluster: "main", Host: "h"}, DrillSchedule: "quarterly"}, true, "drill_schedule"},
		{"bad targets", DR{StandbyOf: &StandbyOf{Cluster: "main", Host: "h"}, RTOTarget: "soon", RPOTarget: "16 MB"}, true, "rto_target"},
	}
	for _, tc := range cases {
		c := base()
		c.DR, c.Network.EnableRWDirect = tc.dr, tc.rw
		c.drDefaults()
		got := drBlockers(c)
		if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: blockers %q, want %q", tc.name, got, tc.want)
		}
	}
	c := base()
	c.DR = DR{StandbyOf: &StandbyOf{Cluster: "main", Host: "10.50.0.100"}}
	c.drDefaults()
	if so := c.DR.StandbyOf; so.Port != 5434 || so.SlotName != DefaultDRSlot || so.Source != DRSourceStream || c.DR.DrillSchedule != DefaultDrillSchedule {
		t.Fatalf("defaults: %+v %q", so, c.DR.DrillSchedule)
	}
}
