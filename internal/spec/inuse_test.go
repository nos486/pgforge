package spec

import (
	"strings"
	"testing"
)

func findingText(fs []Finding, rule string) (out string) {
	for _, f := range fs {
		if f.Rule == rule {
			out += string(f.Severity) + " " + f.Message + "\n"
		}
	}
	return out
}

func TestPortsAreFilledOneByOne(t *testing.T) {
	c := Cluster{Network: Network{Ports: Ports{Postgres: 5442}}}
	c.ApplyDefaults()
	want := DefaultPorts()
	want.Postgres = 5442
	if c.Network.Ports != want {
		t.Fatalf("%+v", c.Network.Ports)
	}
}

func TestSamePortTwice(t *testing.T) {
	c, err := Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if got := findingText(c.Validate(), "network.ports"); got != "" {
		t.Fatal(got)
	}
	c.Network.Ports.PgBouncer = c.Network.Ports.Postgres
	c.Network.Ports.RO = c.Network.Ports.RW
	c.Network.Ports.Agent = 70000
	got := findingText(c.Validate(), "network.ports")
	for _, want := range []string{"PostgreSQL and PgBouncer", "read-write and read-only", "agent must be between"} {
		if !strings.Contains(got, want) {
			t.Errorf("no %q in\n%s", want, got)
		}
	}
}

func TestValidateInUse(t *testing.T) {
	c, _ := Load("../../examples/standard.yaml")
	c.ServersInUse = true
	c.Parameters = map[string]string{"huge_pages": "on"}
	fs := c.Validate()
	if !strings.Contains(findingText(fs, "servers_in_use"), "blocker") || !strings.Contains(findingText(fs, "watchdog"), "warning") || !strings.Contains(findingText(fs, "network.firewall"), "warning") {
		t.Fatal(fs)
	}
	s := Server{RAMMB: 16384, OtherRAMMB: 8192}
	if s.OwnRAMMB() != 8192 || (Server{RAMMB: 16384}).OwnRAMMB() != 16384 {
		t.Fatal(s.OwnRAMMB())
	}
}

func TestServersInUseExample(t *testing.T) {
	c, err := Load("../../examples/servers-in-use.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if r := c.Validate(); Blocked(r) {
		t.Fatalf("%+v", r)
	}
}
