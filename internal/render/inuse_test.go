package render

import (
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/spec"
)

func TestServersInUseFiles(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.ServersInUse, c.Replication.Watchdog, c.Network.Firewall = true, "off", spec.FirewallNone
	p := &c.Network.Ports
	p.RW, p.Postgres, p.NodeExporter, p.PostgresExporter, p.PgBouncerExporter = 5442, 5442, 9110, 9197, 9137
	files, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	scrape := false
	for node, l := range files {
		for _, f := range l {
			s := string(f.Content)
			if f.Path == NftablesPath || f.Path == FirewalldPath || strings.Contains(s, "- alert: UnexpectedOpenPort") {
				t.Errorf("%s: %s", node, f.Path)
			}
			for _, port := range []string{":5432", "port: 5432", "port=5432", ":9100", ":9187", ":9127", "/dev/watchdog"} {
				if strings.Contains(s, port) {
					t.Errorf("%s: %s has %s", node, f.Path, port)
				}
			}
			scrape = scrape || strings.Contains(s, ":9197\"]")
		}
	}
	if !scrape {
		t.Error("the new port of the exporter is not read")
	}
	for i := range c.Servers {
		c.Servers[i].RAMMB, c.Servers[i].OtherRAMMB = 131072, 65536
	}
	params, err := ClusterParameters(c)
	if err != nil || params["huge_pages"] == "on" || params["shared_buffers"] != "16GB" {
		t.Fatalf("%v %s %s", err, params["huge_pages"], params["shared_buffers"])
	}
}
