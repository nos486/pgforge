package standards

import (
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/spec"
)

// On a server in use nothing may restart Docker or change what others need.
func TestServersInUse(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.ServersInUse, c.Replication.Watchdog, c.Network.Firewall = true, "off", spec.FirewallNone
	for _, s := range c.Servers {
		for _, rhel := range []bool{false, true} {
			h := Host{Server: s, RHEL: rhel, CAPEM: []byte("ca"), Docker: &DockerStorage{Root: "/var/lib/docker"}}
			files, k, err := Files(c, h)
			if err != nil || k != (Kernel{}) {
				t.Fatal(k, err)
			}
			for _, f := range files {
				switch {
				case f.Path == "/etc/logrotate.d/pgfort":
					if strings.Contains(string(f.Content), "/app/*/") || !strings.Contains(string(f.Content), "/app/pgfort-agent/logs/*.log") {
						t.Errorf("%s: the logs of others:\n%s", s.Name, f.Content)
					}
				case f.Path == registryCAPath(c):
				case f.Path == "/etc/sysctl.d/90-pgfort.conf" && s.Has(spec.RoleLB):
					if strings.Contains(string(f.Content), "vm.") {
						t.Errorf("%s: %s", s.Name, f.Content)
					}
				default:
					t.Errorf("%s: %s is not PgFort's", s.Name, f.Path)
				}
			}
			for _, l := range strings.Split(ApplyScript(c, h), "\n") {
				for _, bad := range []string{"docker\n", "restart", "reload docker", "ufw", "chrony", "timesyncd", "unattended", "tuned", "journald", "sysctl --system"} {
					if !strings.HasPrefix(l, "#") && strings.Contains(l+"\n", bad) {
						t.Errorf("%s: %q", s.Name, l)
					}
				}
			}
		}
	}
}

func TestUfwStaysWithoutPgFortsFirewall(t *testing.T) {
	c, _ := spec.Load("../../examples/standard.yaml")
	for fw, want := range map[string]bool{"": true, spec.FirewallNone: false} {
		c.Network.Firewall = fw
		if got := strings.Contains(ApplyScript(c, Host{Server: c.Servers[0]}), "ufw disable"); got != want {
			t.Errorf("%q: ufw disable %v", fw, got)
		}
	}
}

// Another program can have /app and a user named postgres already.
func TestInUseKeepsOwners(t *testing.T) {
	c := &spec.Cluster{ServersInUse: true}
	s := spec.Server{Name: "a", Roles: []spec.Role{spec.RoleDB}}
	got := DirScript(c, s)
	for _, want := range []string{"[ -d /app ] || install -d -o 0 -g 0 -m 0755 /app\n", "|| getent passwd postgres >/dev/null ||"} {
		if !strings.Contains(got, want) {
			t.Errorf("no %q in\n%s", want, got)
		}
	}
	c.ServersInUse = false
	if got := DirScript(c, s); !strings.Contains(got, "\ninstall -d -o 0 -g 0 -m 0755 /app\n") {
		t.Error("a blank server gets its /app set up")
	}
}
