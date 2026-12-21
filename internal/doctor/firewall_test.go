package doctor

import (
	"context"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestFirewallBackendCheck(t *testing.T) {
	cases := []struct {
		name    string
		mode    string
		active  bool
		version string
		want    Status
	}{
		{"no spec, firewalld off", "", false, "", Pass},
		{"no spec, firewalld on", "", true, "1.3.4", Warn},
		{"nftables, firewalld off", spec.FirewallNftables, false, "", Pass},
		{"nftables next to firewalld", spec.FirewallNftables, true, "1.3.4", Fail},
		{"firewalld not running", spec.FirewallFirewalld, false, "", Fail},
		{"firewalld 1.x", spec.FirewallFirewalld, true, "1.3.4", Pass},
		{"firewalld 0.9 (RHEL 8.10)", spec.FirewallFirewalld, true, "0.9.11", Pass},
		{"firewalld 0.8", spec.FirewallFirewalld, true, "0.8.2", Fail},
	}
	for _, tc := range cases {
		h := rhel9DB()
		if tc.active {
			h.cmds["systemctl is-active firewalld"] = "active\n"
			h.cmds["firewall-cmd --version"] = tc.version + "\n"
		}
		o := opts(t)
		o.Firewall = tc.mode
		r := Run(context.Background(), h, o)
		if got := status(r, "net.firewall"); got != tc.want {
			t.Errorf("%s: got %s", tc.name, got)
		}
		if tc.mode == "" && r.Ready != true {
			t.Errorf("%s: without a spec the check must not block", tc.name)
		}
	}
}
