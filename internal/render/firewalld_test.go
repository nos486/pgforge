package render

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/spec"
)

func TestFirewallBackendFiles(t *testing.T) {
	c := example(t)
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for name, files := range all {
		if find(files, NftablesPath) == nil || find(files, FirewalldPath) != nil {
			t.Errorf("%s: nftables is the default backend", name)
		}
		ac := string(find(files, "/app/pgfort-agent/docker-compose.yml").Content)
		if !strings.Contains(ac, `security_opt: ["label=disable"]`) || strings.Contains(ac, "system_bus_socket") {
			t.Errorf("%s agent compose:\n%s", name, ac)
		}
	}

	c.Network.Firewall = spec.FirewallFirewalld
	all, err = Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for name, files := range all {
		if find(files, NftablesPath) != nil {
			t.Errorf("%s: nftables ruleset rendered with the firewalld backend", name)
		}
		f := find(files, FirewalldPath)
		if f == nil {
			t.Fatalf("%s: no firewalld policy", name)
		}
		if f.Mode != 0o600 || len(SecretNames(f.Content)) != 0 {
			t.Errorf("%s: mode %o", name, f.Mode)
		}
		if _, err := ParseFirewalld(f.Content); err != nil {
			t.Errorf("%s: %v\n%s", name, err, f.Content)
		}
		ac := string(find(files, "/app/pgfort-agent/docker-compose.yml").Content)
		for _, want := range []string{"/etc/firewalld/policies:/host/etc/firewalld/policies", "/run/dbus/system_bus_socket:/run/dbus/system_bus_socket"} {
			if !strings.Contains(ac, want) {
				t.Errorf("%s agent compose misses %s", name, want)
			}
		}
	}
}

// One server may use the other backend, such as a controller without firewalld.
func TestFirewallPerServer(t *testing.T) {
	c := example(t)
	c.Network.Firewall = spec.FirewallFirewalld
	c.Servers[0].Firewall = spec.FirewallNftables
	for i, s := range c.Servers[:2] {
		files, err := Server(c, s)
		if err != nil {
			t.Fatal(err)
		}
		mounted := strings.Contains(string(find(files, "/app/pgfort-agent/docker-compose.yml").Content), "system_bus_socket")
		if (find(files, NftablesPath) != nil) != (i == 0) || (find(files, FirewalldPath) != nil) != (i == 1) || mounted != (i == 1) {
			t.Errorf("%s: wrong backend", s.Name)
		}
	}
}

func TestFirewalldPolicyShape(t *testing.T) {
	c := example(t)
	c.Network.Firewall = spec.FirewallFirewalld
	lb, _ := c.Server("lb-a")
	b, err := Firewalld(c, lb)
	if err != nil {
		t.Fatal(err)
	}
	x := string(b)
	for _, want := range []string{
		`<policy target="CONTINUE" priority="-100">`,
		`<ingress-zone name="ANY"></ingress-zone>`,
		`<egress-zone name="HOST"></egress-zone>`,
		`<destination address="10.50.0.100"></destination>`,
		`<protocol value="vrrp"></protocol>`,
		`<limit value="5/s"></limit>`,
	} {
		if !strings.Contains(x, want) {
			t.Errorf("missing %s\n%s", want, x)
		}
	}
	// SSH and ICMP stay with the organization's zones.
	if strings.Contains(x, `port="22"`) || strings.Contains(x, "icmp") {
		t.Errorf("policy must not manage SSH or ICMP:\n%s", x)
	}
	p, _ := ParseFirewalld(b)
	seenDrop := false
	for _, r := range p.Rules {
		if r.Drop != nil {
			seenDrop = true
			if r.Priority <= firewalldAcceptPriority || r.Source != nil {
				t.Errorf("drop rule %+v", r)
			}
		} else if seenDrop || r.Priority >= firewalldDropPriority {
			t.Errorf("accept after drop: %+v", r)
		}
	}
}

func TestParseFirewalldRejects(t *testing.T) {
	for _, bad := range []string{
		`<zone/>`,
		`<policy priority="10"><ingress-zone name="ANY"/><egress-zone name="HOST"/></policy>`,
		`<policy priority="-1"><ingress-zone name="public"/><egress-zone name="HOST"/></policy>`,
		`<policy priority="-1"><ingress-zone name="ANY"/><egress-zone name="HOST"/><rule><port port="1" protocol="tcp"/><accept/></rule></policy>`,
		`<policy priority="-1"><ingress-zone name="ANY"/><egress-zone name="HOST"/><rule><source address="1.2.3.4"/><accept/></rule></policy>`,
		`<policy priority="-1"><ingress-zone name="ANY"/><egress-zone name="HOST"/><rule><port port="1" protocol="tcp"/><reject/></rule></policy>`,
		`not xml`,
	} {
		if _, err := ParseFirewalld([]byte(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

var (
	nftSetRE  = regexp.MustCompile(`set (\w+)\s*\{[^}]*elements = \{ ([^}]*) \} \}`)
	nftRuleRE = regexp.MustCompile(`(?m)^\s*(?:ip daddr (\S+) )?(?:(tcp|udp) dport (\{[^}]*\}|\d+)|ip protocol (\w+)) ip saddr @(\w+) accept$`)
)

// The firewalld policy opens exactly what the nftables ruleset opens, apart
// from SSH, so the two backends cannot drift apart.
func TestFirewalldMatchesNftables(t *testing.T) {
	c := example(t)
	c.Network.EnableRWDirect = true
	c.Network.StandbyControllers = []string{"10.50.0.8"}
	c.Entry = spec.Entry{Enabled: true}
	for i := range c.Servers {
		if c.Servers[i].Name == c.With(spec.RoleDB)[2].Name {
			c.Servers[i].ReadServer = &spec.ReadServer{Databases: []string{"sales"}}
		}
	}
	c.ApplyDefaults()
	other := *c
	other.Entry, other.Network.EntrySources = spec.Entry{}, []string{"10.99.0.21"}
	other.Network.MoveReaders = []string{"10.99.0.11"}
	other.Servers = []spec.Server{{Name: "x1", IP: "10.60.0.11", Roles: []spec.Role{spec.RoleDB}}}
	other.Network.AdminNets = []string{"10.60.9.0/24"}
	ctl := c.With(spec.RoleController)[0]
	ctl.Roles = []spec.Role{spec.RoleController, spec.RoleRepo, spec.RoleEtcd, spec.RoleLB}
	other.Servers = append(other.Servers, ctl)
	SameController = func(*spec.Cluster) ([]*spec.Cluster, error) { return []*spec.Cluster{&other}, nil }
	defer func() { SameController = nil }()
	for _, s := range c.Servers {
		files, err := Server(c, s)
		if err != nil {
			t.Fatal(err)
		}
		nft := string(find(files, NftablesPath).Content)
		sets := map[string][]string{}
		for _, m := range nftSetRE.FindAllStringSubmatch(nft, -1) {
			for _, e := range strings.Split(m[2], ",") {
				sets[m[1]] = append(sets[m[1]], strings.TrimSpace(e))
			}
		}
		var want []string
		for _, m := range nftRuleRE.FindAllStringSubmatch(nft, -1) {
			dest, proto, ports, ipproto, set := m[1], m[2], m[3], m[4], m[5]
			var ps []string
			if ipproto != "" {
				if ipproto == "112" { // by number in nftables, see the template
					ipproto = "vrrp"
				}
				proto, ps = ipproto, []string{"0"}
			} else {
				ps = strings.Split(strings.Trim(ports, "{} "), ",")
			}
			for _, p := range ps {
				p = strings.TrimSpace(p)
				if p == "22" {
					continue
				}
				for _, src := range sets[set] {
					want = append(want, fmt.Sprint(proto, "/", p, " ", dest, " <- ", src))
				}
			}
		}
		pol, err := ParseFirewalld(mustFirewalld(t, c, s))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range pol.Rules {
			if r.Accept == nil {
				continue
			}
			proto, port := "", "0"
			if r.Port != nil {
				proto, port = r.Port.Protocol, r.Port.Port
			} else {
				proto = r.Protocol.Value
			}
			dest := ""
			if r.Destination != nil {
				dest = r.Destination.Address
			}
			got = append(got, fmt.Sprint(proto, "/", port, " ", dest, " <- ", r.Source.Address))
		}
		sort.Strings(want)
		sort.Strings(got)
		want = dedupe(want)
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: firewalld and nftables differ\nfirewalld:\n%s\nnftables:\n%s", s.Name, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		if len(got) == 0 {
			t.Errorf("%s: no rules", s.Name)
		}
	}
}

func mustFirewalld(t *testing.T, c *spec.Cluster, s spec.Server) []byte {
	b, err := Firewalld(c, s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func dedupe(s []string) []string {
	var out []string
	for i, x := range s {
		if i == 0 || x != s[i-1] {
			out = append(out, x)
		}
	}
	return out
}
