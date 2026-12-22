package standards

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func load(t *testing.T) *spec.Cluster {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func file(fs []render.File, p string) string {
	for _, f := range fs {
		if f.Path == p {
			return string(f.Content)
		}
	}
	return ""
}

func TestDBNode(t *testing.T) {
	c := load(t)
	s, _ := c.Server("pg-node1") // 64GB, shared_buffers 16GB
	files, k, err := Files(c, Host{Server: s, RHEL: true, SELinux: true})
	if err != nil {
		t.Fatal(err)
	}
	// (16GB × 1.05 + 128MB) / 2MB = 8666 pages
	if k.NrHugepages != 8666 || k.OvercommitMemory != 2 || k.OvercommitRatio < 50 || k.OvercommitRatio > 95 {
		t.Fatalf("kernel %+v", k)
	}
	sys := file(files, "/etc/sysctl.d/90-pgforge.conf")
	for _, want := range []string{"vm.overcommit_memory = 2", "vm.nr_hugepages = 8666", "vm.swappiness = 1"} {
		if !strings.Contains(sys, want) {
			t.Errorf("sysctl missing %q", want)
		}
	}
	if strings.Contains(sys, "ip_nonlocal_bind") {
		t.Error("db node must not get ip_nonlocal_bind")
	}
	if file(files, "/etc/udev/rules.d/90-pgforge-watchdog.rules") == "" {
		t.Error("watchdog udev rule missing")
	}
	var d map[string]any
	if err := json.Unmarshal([]byte(file(files, "/etc/docker/daemon.json")), &d); err != nil || d["live-restore"] != true || d["data-root"] != "/app/docker/data" {
		t.Fatalf("daemon.json %v %v", d, err)
	}
	ch := file(files, "/etc/chrony.conf")
	if !strings.Contains(ch, "server 10.10.0.5 iburst prefer") || !strings.Contains(ch, "peer 10.10.0.12") || !strings.Contains(ch, "orphan") || strings.Contains(ch, "peer 10.10.0.5") {
		t.Errorf("chrony:\n%s", ch)
	}
	sc := ApplyScript(c, Host{Server: s, RHEL: true, SELinux: true})
	for _, want := range []string{"useradd -r -u 999", "install -d -o 999 -g 999 -m 0700 /app/postgres/data/pgdata", "semanage fcontext", "dnf-automatic", "# BEGIN PGFORGE", "10.50.0.100     main-vip"} {
		if !strings.Contains(sc, want) {
			t.Errorf("apply script missing %q", want)
		}
	}
}

func TestLBNode(t *testing.T) {
	c := load(t)
	s, _ := c.Server("lb-a")
	files, k, err := Files(c, Host{Server: s})
	if err != nil {
		t.Fatal(err)
	}
	if k.OvercommitMemory != 0 || k.NrHugepages != 0 {
		t.Fatalf("lb kernel %+v", k)
	}
	if !strings.Contains(file(files, "/etc/sysctl.d/90-pgforge.conf"), "net.ipv4.ip_nonlocal_bind = 1") {
		t.Error("LB needs ip_nonlocal_bind")
	}
	sc := ApplyScript(c, Host{Server: s})
	if !strings.Contains(sc, "ufw disable") || strings.Contains(sc, "/app/postgres") || !strings.Contains(sc, "/app/haproxy/data") {
		t.Errorf("lb script:\n%s", sc)
	}
}

func TestSmallDBNoHugepages(t *testing.T) {
	c := load(t)
	for i := range c.Servers {
		if c.Servers[i].Has(spec.RoleDB) {
			c.Servers[i].RAMMB = 16 * 1024
		}
	}
	s, _ := c.Server("pg-node1")
	_, k, _ := Files(c, Host{Server: s})
	if k.NrHugepages != 0 || k.OvercommitMemory != 2 {
		t.Fatalf("16GB node: %+v", k)
	}
}

func TestTinyDBKeepsOvercommit(t *testing.T) {
	c := load(t)
	for i := range c.Servers {
		if c.Servers[i].Has(spec.RoleDB) {
			c.Servers[i].RAMMB = 3 * 1024
		}
	}
	s, _ := c.Server("pg-node1")
	files, k, _ := Files(c, Host{Server: s})
	if k.OvercommitMemory != 0 || !strings.Contains(file(files, "/etc/sysctl.d/90-pgforge.conf"), "vm.overcommit_memory = 0") {
		t.Fatalf("3GB node: %+v", k)
	}
}
