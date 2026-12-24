package render

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"sort"
	"strconv"

	"github.com/nos486/pgfort/internal/spec"
)

// FirewalldPath is where the rendered firewalld policy is written; the agent
// copies it to /etc/firewalld/policies/pgfort.xml and reloads firewalld.
const FirewalldPath = "/app/pgfort-agent/config/firewalld.xml"

// NftablesPath is the rendered nftables ruleset (the default backend).
const NftablesPath = "/app/pgfort-agent/config/nftables.nft"

// Rich rule priorities inside the policy: every accept runs before every drop.
const (
	firewalldAcceptPriority = -20
	firewalldDropPriority   = -10
)

// FirewalldPolicy is the XML of a firewalld policy object (firewalld >= 0.9).
// PgFort coexists with the organization's zones (plan §5b.4): the policy
// covers traffic from ANY zone to the HOST, runs before the zones (negative
// priority) and only ever names PgFort's own ports. SSH, ICMP and anything
// else stay with the organization's zones.
type FirewalldPolicy struct {
	XMLName     xml.Name        `xml:"policy"`
	Target      string          `xml:"target,attr"`
	Priority    int             `xml:"priority,attr"`
	Short       string          `xml:"short"`
	Description string          `xml:"description"`
	Ingress     []FirewalldZone `xml:"ingress-zone"`
	Egress      []FirewalldZone `xml:"egress-zone"`
	Rules       []FirewalldRule `xml:"rule"`
}

// FirewalldZone names a zone (or the ANY/HOST pseudo zones).
type FirewalldZone struct {
	Name string `xml:"name,attr"`
}

// FirewalldRule is one rich rule.
type FirewalldRule struct {
	Family      string             `xml:"family,attr"`
	Priority    int                `xml:"priority,attr"`
	Source      *FirewalldAddr     `xml:"source"`
	Destination *FirewalldAddr     `xml:"destination"`
	Port        *FirewalldPort     `xml:"port"`
	Protocol    *FirewalldProtocol `xml:"protocol"`
	Log         *FirewalldLog      `xml:"log"`
	Accept      *struct{}          `xml:"accept"`
	Drop        *struct{}          `xml:"drop"`
}

// FirewalldAddr is a source or destination address or CIDR.
type FirewalldAddr struct {
	Address string `xml:"address,attr"`
}

// FirewalldPort is a port and protocol.
type FirewalldPort struct {
	Port     string `xml:"port,attr"`
	Protocol string `xml:"protocol,attr"`
}

// FirewalldProtocol matches an IP protocol (vrrp).
type FirewalldProtocol struct {
	Value string `xml:"value,attr"`
}

// FirewalldLog logs the drops, rate limited like the nftables ruleset.
type FirewalldLog struct {
	Prefix string          `xml:"prefix,attr"`
	Level  string          `xml:"level,attr"`
	Limit  *FirewalldLimit `xml:"limit"`
}

// FirewalldLimit is a rate such as 5/s.
type FirewalldLimit struct {
	Value string `xml:"value,attr"`
}

// fwService is one PgFort listener and who may reach it.
type fwService struct {
	proto string // tcp, udp or an IP protocol such as vrrp
	port  int    // 0 for an IP protocol
	dest  string // optional destination address
	from  []string
}

// firewallServices is the port matrix of plan §6.2 for one server. It is the
// same matrix as nftables.nft.tmpl (a test keeps the two in step), except
// for SSH and ICMP, which firewalld leaves to the organization's zones.
func firewallServices(d data) []fwService {
	ips := func(ss ...[]spec.Server) []string {
		var out []string
		for _, l := range ss {
			for _, s := range l {
				out = append(out, s.IP)
			}
		}
		return out
	}
	one := func(s spec.Server) []spec.Server {
		if s.IP == "" {
			return nil
		}
		return []spec.Server{s}
	}
	ctrl, repo := d.Controllers(), ips(one(d.Repo))
	net := d.C.Network
	var out []fwService
	add := func(proto string, port int, dest string, from ...[]string) {
		var all []string
		for _, f := range from {
			all = append(all, f...)
		}
		if len(all) > 0 {
			out = append(out, fwService{proto, port, dest, all})
		}
	}
	p := d.P
	add("tcp", p.Agent, "", ctrl)
	add("tcp", p.NodeExporter, "", ctrl)
	if d.S.Has(spec.RoleLB) {
		add("tcp", p.RW, net.VIP, net.ClientNets, d.EntryFrom(), ctrl)
		if p.RO != p.RW {
			add("tcp", p.RO, net.VIP, net.ClientNets, ctrl)
		}
		for _, s := range d.ReadServers() {
			add("tcp", s.ReadServer.Port, net.VIP, net.ClientNets, ctrl)
		}
		if net.EnableRWDirect {
			// The DR site's standby_leader streams through rw_direct (plan §11.24).
			add("tcp", p.RWDirect, net.VIP, net.AdminNets, d.C.DR.SiteNets)
		}
		if e := d.C.Entry; e.Enabled {
			add("tcp", e.Port, net.VIP, net.ClientNets, ctrl)
			add("tcp", spec.EntryPoolPort, "", ips(d.LB))
		}
		add("tcp", p.HAStats, "", ctrl, ips(d.LB)) // they ask each other whether they reach the primary
		add("vrrp", 0, "", ips(d.LB))
	}
	if d.S.Has(spec.RoleDB) {
		add("tcp", p.Postgres, d.S.IP, ips(d.DB), repo, ctrl, net.MoveReaders)
		if net.EnableRWDirect {
			add("tcp", p.Postgres, d.S.IP, ips(d.LB)) // HAProxy's rw_direct listener
		}
		add("tcp", p.PgBouncer, "", ips(d.LB))
		add("tcp", p.PatroniAPI, "", ips(d.LB), ips(d.DB), ctrl)
		add("tcp", p.PgBackRest, "", repo)
		add("tcp", p.PostgresExporter, "", ctrl)
		add("tcp", p.PgBouncerExporter, "", ctrl)
	}
	if d.S.Has(spec.RoleEtcd) {
		add("tcp", p.EtcdClient, "", ips(d.DB), ips(d.Etcd), ctrl)
		add("tcp", p.EtcdPeer, "", ips(d.Etcd))
		add("tcp", p.EtcdMetrics, "", ctrl)
	}
	if d.S.Has(spec.RoleRepo) {
		add("tcp", p.PgBackRest, "", ips(d.DB))
	}
	if d.S.Has(spec.RoleMinIO) {
		add("tcp", spec.MinIOPort, "", ips(d.DB), repo, d.C.DR.SiteNets)
	}
	if d.S.Has(spec.RoleController) {
		add("tcp", 443, "", net.AdminNets)
		if len(net.StandbyControllers) > 0 {
			add("tcp", 443, "", ctrl)
			add("tcp", p.Registry, "", ctrl)
		}
		minio := one(d.MinIO)
		if d.MinIO.IP == d.Repo.IP {
			minio = nil // already in the list as the repository host
		}
		nodes := append(ips(d.DB, d.Etcd, d.LB, one(d.Repo), minio), d.Others...)
		add("tcp", p.Registry, "", nodes)
		add("tcp", p.Registry, "", net.RegistryConsumerNets)
		add("udp", 123, "", nodes)
		if len(d.LokiClusters()) > 0 {
			add("tcp", spec.LokiPort, "", nodes)
		}
	}
	for _, g := range d.Guests {
		out = append(out, firewallServices(g)...)
	}
	return out
}

// Firewalld renders the firewalld policy of one server.
func Firewalld(c *spec.Cluster, s spec.Server) ([]byte, error) {
	d, err := newData(c, s)
	if err != nil {
		return nil, err
	}
	return firewalldPolicy(d)
}

func firewalldPolicy(d data) ([]byte, error) {
	pol := FirewalldPolicy{
		Target:      "CONTINUE",
		Priority:    -100,
		Short:       "PgFort",
		Description: "Rendered by PgFort (plan §5b.4) for " + d.S.Name + ". Only this policy is managed; edits are replaced on the next apply.",
		Ingress:     []FirewalldZone{{"ANY"}},
		Egress:      []FirewalldZone{{"HOST"}},
	}
	type key struct {
		proto string
		port  int
	}
	seenAccept := map[string]bool{}
	seenDrop := map[key]bool{}
	var drops []key
	for _, sv := range firewallServices(d) {
		k := key{sv.proto, sv.port}
		if !seenDrop[k] {
			seenDrop[k] = true
			drops = append(drops, k)
		}
		for _, src := range sv.from {
			id := fmt.Sprint(sv.proto, sv.port, sv.dest, src)
			if seenAccept[id] {
				continue
			}
			seenAccept[id] = true
			r := FirewalldRule{Family: "ipv4", Priority: firewalldAcceptPriority, Source: &FirewalldAddr{src}, Accept: &struct{}{}}
			setMatch(&r, sv.proto, sv.port)
			if sv.dest != "" {
				r.Destination = &FirewalldAddr{sv.dest}
			}
			pol.Rules = append(pol.Rules, r)
		}
	}
	sort.SliceStable(drops, func(i, j int) bool {
		if drops[i].proto != drops[j].proto {
			return drops[i].proto < drops[j].proto
		}
		return drops[i].port < drops[j].port
	})
	for _, k := range drops {
		r := FirewalldRule{Family: "ipv4", Priority: firewalldDropPriority, Drop: &struct{}{},
			Log: &FirewalldLog{Prefix: "pgfort-drop: ", Level: "info", Limit: &FirewalldLimit{"5/s"}}}
		setMatch(&r, k.proto, k.port)
		pol.Rules = append(pol.Rules, r)
	}
	var b bytes.Buffer
	b.WriteString(xml.Header)
	enc := xml.NewEncoder(&b)
	enc.Indent("", "  ")
	if err := enc.Encode(pol); err != nil {
		return nil, err
	}
	b.WriteString("\n")
	return b.Bytes(), nil
}

func setMatch(r *FirewalldRule, proto string, port int) {
	if port == 0 {
		r.Protocol = &FirewalldProtocol{proto}
		return
	}
	r.Port = &FirewalldPort{strconv.Itoa(port), proto}
}

// ParseFirewalld checks a rendered policy before the agent hands it to
// firewalld: well-formed, a policy from ANY to HOST, and nothing but accept
// and drop rules on explicit ports or protocols.
func ParseFirewalld(b []byte) (*FirewalldPolicy, error) {
	var p FirewalldPolicy
	if err := xml.Unmarshal(b, &p); err != nil {
		return nil, fmt.Errorf("firewalld policy: %w", err)
	}
	if len(p.Ingress) != 1 || p.Ingress[0].Name != "ANY" || len(p.Egress) != 1 || p.Egress[0].Name != "HOST" {
		return nil, fmt.Errorf("firewalld policy: must go from ANY to HOST")
	}
	if p.Priority >= 0 {
		return nil, fmt.Errorf("firewalld policy: priority must be negative to run before the zones")
	}
	for i, r := range p.Rules {
		if (r.Accept == nil) == (r.Drop == nil) {
			return nil, fmt.Errorf("firewalld policy: rule %d must either accept or drop", i+1)
		}
		if (r.Port == nil) == (r.Protocol == nil) {
			return nil, fmt.Errorf("firewalld policy: rule %d must name one port or protocol", i+1)
		}
		if r.Accept != nil && r.Source == nil {
			return nil, fmt.Errorf("firewalld policy: accept rule %d has no source", i+1)
		}
	}
	return &p, nil
}
