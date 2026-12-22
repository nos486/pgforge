package standards

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestSELinuxDBNode(t *testing.T) {
	c := load(t)
	s, _ := c.Server("pg-node1")
	h := Host{Server: s, RHEL: true, SELinux: true}
	files, _, err := Files(c, h)
	if err != nil {
		t.Fatal(err)
	}
	var d map[string]any
	if err := json.Unmarshal([]byte(file(files, "/etc/docker/daemon.json")), &d); err != nil || d["selinux-enabled"] != true {
		t.Fatalf("Docker must label containers under enforcing SELinux: %v %v", d, err)
	}
	mod := file(files, SELinuxModulePath)
	if !strings.Contains(mod, "(allow container_t watchdog_device_t (chr_file") || strings.Contains(mod, "rawip_socket") {
		t.Errorf("db module:\n%s", mod)
	}
	sc := ApplyScript(c, h)
	for _, want := range []string{
		"semanage fcontext -a -t container_file_t '/app(/.*)?'",
		"semanage fcontext -a -e /var/lib/docker /app/docker/data",
		"restorecon -R /app",
		"semodule -i " + SELinuxModulePath,
		"setsebool -P virt_use_nfs 1",
		"/app/pgbackrest/data/spool",
	} {
		if !strings.Contains(sc, want) {
			t.Errorf("apply script missing %q", want)
		}
	}
	// Labels are set before Docker restarts with selinux-enabled.
	if strings.Index(sc, "restorecon -R /app") > strings.Index(sc, "systemctl restart docker") {
		t.Error("relabel must come before the Docker restart")
	}
	for _, bad := range []string{"setenforce", "SELINUX=disabled", "SELINUX=permissive", "container_use_devices"} {
		if strings.Contains(sc, bad) {
			t.Errorf("apply script must not loosen SELinux: %q", bad)
		}
	}
}

func TestSELinuxLBAndEtcdOnly(t *testing.T) {
	c := load(t)
	lb, _ := c.Server("lb-a")
	files, _, _ := Files(c, Host{Server: lb, RHEL: true, SELinux: true})
	if m := file(files, SELinuxModulePath); !strings.Contains(m, "rawip_socket") || strings.Contains(m, "watchdog") {
		t.Errorf("lb module:\n%s", m)
	}
	c.Servers = append(c.Servers, spec.Server{Name: "witness", IP: "10.10.0.30", Roles: []spec.Role{spec.RoleEtcd}})
	w, _ := c.Server("witness")
	h := Host{Server: w, RHEL: true, SELinux: true}
	files, _, _ = Files(c, h)
	if file(files, SELinuxModulePath) != "" {
		t.Error("an etcd-only node needs no module")
	}
	if sc := ApplyScript(c, h); !strings.Contains(sc, "semodule -r pgforge") || strings.Contains(sc, "semodule -i") {
		t.Errorf("etcd-only node must drop a stale module:\n%s", sc)
	}
}

func TestNoSELinuxOffRHEL(t *testing.T) {
	c := load(t)
	s, _ := c.Server("pg-node1")
	for _, h := range []Host{{Server: s}, {Server: s, RHEL: true}, {Server: s, SELinux: true}} {
		files, _, _ := Files(c, h)
		if file(files, SELinuxModulePath) != "" || strings.Contains(file(files, "/etc/docker/daemon.json"), "selinux-enabled") {
			t.Errorf("%+v: SELinux files rendered", h)
		}
		if strings.Contains(ApplyScript(c, h), "semanage") {
			t.Errorf("%+v: SELinux commands in the script", h)
		}
	}
}

func TestFirewalldStandards(t *testing.T) {
	c := load(t)
	s, _ := c.Server("pg-node1")
	if strings.Contains(ApplyScript(c, Host{Server: s, RHEL: true}), "firewalld") {
		t.Error("nftables backend must not touch firewalld")
	}
	c.Network.Firewall = spec.FirewallFirewalld
	sc := ApplyScript(c, Host{Server: s, RHEL: true})
	if !strings.Contains(sc, "install -d -m 0750 /etc/firewalld/policies") || !strings.Contains(sc, "systemctl is-active --quiet firewalld") {
		t.Errorf("firewalld script:\n%s", sc)
	}
	for _, bad := range []string{"systemctl stop firewalld", "systemctl disable --now firewalld", "--set-default-zone"} {
		if strings.Contains(sc, bad) {
			t.Errorf("PGForge must not reconfigure firewalld: %q", bad)
		}
	}
}

// The generated shell must parse (sh -n) for every role mix.
func TestSELinuxScriptsParse(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	c := load(t)
	c.Network.Firewall = spec.FirewallFirewalld
	dir := t.TempDir()
	for _, s := range c.Servers {
		for name, sc := range map[string]string{
			"apply": ApplyScript(c, Host{Server: s, RHEL: true, SELinux: true}),
			"probe": SELinuxProbe(c, s, "registry.pgforge.local:5000/pgforge/pgforge-agent:0.1.0"),
		} {
			p := filepath.Join(dir, s.Name+"-"+name+".sh")
			if err := os.WriteFile(p, []byte(sc), 0o600); err != nil {
				t.Fatal(err)
			}
			if out, err := exec.Command("sh", "-n", p).CombinedOutput(); err != nil {
				t.Errorf("%s %s: %v %s", s.Name, name, err, out)
			}
		}
	}
}
