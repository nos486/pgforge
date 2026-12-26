package controller

import (
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/sizing"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/tune"
)

// A cluster that was just set up has nothing left to recommend and no
// warning, whatever the servers look like.
func TestNewClusterNeedsNoTuning(t *testing.T) {
	for _, ram := range [][3]int{{3900, 3900, 3900}, {7900, 7900, 7900}, {16000, 16000, 16000}, {31900, 31900, 31900}, {64200, 64200, 64200}, {64200, 64200, 128700}, {16000, 64200, 257000}} {
		for _, cpus := range []int{2, 4, 16, 64} {
			for _, inUse := range []bool{false, true} {
				in := SetupRequest{Name: "main", VIP: "10.10.0.100", InUse: inUse}
				in.Servers = append(in.Servers, SetupServer{IP: "10.10.0.5", Name: "ctl", RAMMB: 16000, CPUs: 4, CIDR: "10.10.0.0/24", Interface: "eth0", Controller: true})
				for i, m := range ram {
					in.Servers = append(in.Servers, SetupServer{IP: "10.10.0.1" + string(rune('1'+i)), Name: "pg-" + string(rune('1'+i)), RAMMB: m, CPUs: cpus, CIDR: "10.10.0.0/24", Interface: "eth0"})
				}
				p, err := Propose(in)
				if err != nil {
					t.Fatal(err)
				}
				c := p.Spec
				ch, _ := sizing.Recommend(c, sizing.SpecHardware(c))
				if n := len(ch.Parameters) + len(ch.Overrides) + len(ch.PgBouncer) + len(ch.ServerPgBouncer) + len(ch.FailoverPriority) + len(ch.Hardware); n != 0 {
					t.Errorf("%v MB, %d CPUs, in use %v: %d changes recommended at once: %+v", ram, cpus, inUse, n, ch)
				}
				checks, err := sizing.Check(c, sizing.SpecHardware(c))
				if err != nil {
					t.Fatal(err)
				}
				for _, sc := range checks {
					for _, i := range sc.Issues {
						if i.Level == tune.Blocker || i.Param == "max_connections" {
							t.Errorf("%v MB, %d CPUs, in use %v: %s: %s", ram, cpus, inUse, sc.Server, i.Message)
						}
					}
					if sc.Connections.PerUser < min(50, sc.Connections.Limit) {
						t.Errorf("%v MB, %d CPUs: %s: only %d connections for a user", ram, cpus, sc.Server, sc.Connections.PerUser)
					}
				}
				if len(c.With(spec.RoleDB)) != 3 || !strings.Contains(strings.Join(p.Notes, " "), "Applications can open") {
					t.Errorf("%v", p.Notes)
				}
			}
		}
	}
}
