package doctor

import (
	"strconv"
	"strings"

	"github.com/nos486/pgfort/internal/spec"
)

// firewallChecks matches the host's firewalld state with the cluster's
// firewall backend (plan §5b.4). PgFort never stops or starts firewalld.
func (c *collector) firewallChecks() {
	out, err := c.h.Run(c.ctx, "systemctl", "is-active", "firewalld")
	active := err == nil && strings.TrimSpace(out) == "active"
	ch := Check{ID: "net.firewall", Category: "network", Title: "Host firewall backend", Required: c.o.Firewall != ""}
	switch {
	case c.o.Firewall == spec.FirewallNone || c.o.Firewall == "" && c.o.InUse:
		var on []string
		if active {
			on = append(on, "firewalld")
		}
		if out, err := c.h.Run(c.ctx, "ufw", "status"); err == nil && strings.Contains(out, "Status: active") {
			on = append(on, "ufw")
		}
		ch.Status, ch.Detail = Pass, "PgFort leaves the firewall alone"
		if len(on) > 0 {
			ch.Status = Warn
			ch.Detail = strings.Join(on, " and ") + " is on. With the firewall setting none PgFort does not change it: let the servers of the cluster reach each other there"
			if len(c.o.Ports) > 0 {
				var l []string
				for _, p := range c.o.Ports {
					l = append(l, strconv.Itoa(p))
				}
				ch.Detail += " on TCP " + strings.Join(l, ", ")
			}
			if has(c.o.Roles, spec.RoleLB) {
				ch.Detail += ", and the load balancers with VRRP (IP protocol 112)"
			}
		}
	case c.o.Firewall == "":
		ch.Status, ch.Detail = Pass, "firewalld not running: the nftables backend can be used"
		if active {
			ch.Status, ch.Detail = Warn, "firewalld is running: choose network.firewall: firewalld, or nftables only if the organization stops firewalld"
		}
	case c.o.Firewall == spec.FirewallNftables && active:
		ch.Status = Fail
		ch.Detail = "firewalld is running and would still filter next to the nftables backend; PgFort does not stop it. Set network.firewall: firewalld, or stop firewalld if the organization allows it"
		ch.Fix = "systemctl disable --now firewalld"
	case c.o.Firewall == spec.FirewallNftables:
		ch.Status, ch.Detail = Pass, "nftables backend, firewalld not running"
	case !active:
		ch.Status, ch.Detail, ch.Fix = Fail, "network.firewall is firewalld but firewalld is not running", "systemctl enable --now firewalld"
	default:
		v, _ := c.h.Run(c.ctx, "firewall-cmd", "--version")
		v = strings.TrimSpace(v)
		if firewalldPolicies(v) {
			ch.Status, ch.Detail = Pass, "firewalld "+v+" running; PgFort adds only its policy"
		} else {
			ch.Status, ch.Detail = Fail, "firewalld "+v+" has no policy objects; 0.9 or later is needed (RHEL 8.10 ships 0.9, RHEL 9 ships 1.x)"
		}
	}
	c.add(ch)
}

// firewalldPolicies reports whether a firewalld version supports policy
// objects (0.9.0 and later).
func firewalldPolicies(v string) bool {
	parts := strings.SplitN(v, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return false
	}
	return major > 0 || minor >= 9
}
