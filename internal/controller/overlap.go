package controller

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"

	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/store"
)

// overlap checks c against the other stored clusters. A server has one
// /app/postgres, one /app/haproxy, one pgBackRest repository and one firewall,
// so a second cluster on it would overwrite the files of the first. Only the
// controller server can be shared (SameController), by clusters that do not
// have the same other role there; each can keep its own backup repository.
//
// An overlap that is already stored must not lock the cluster that was there
// first out of its own changes: it gets a warning, and so does a stored
// overlap on the controller server, where both clusters can be running.
//
// The other cluster is named only to a caller (in ctx) who may read it. Work
// without a caller names none, because everyone sees its results.
func (s *Server) overlap(ctx context.Context, c *spec.Cluster) []spec.Finding {
	if s.Store == nil {
		return nil
	}
	fail := func(err error) []spec.Finding {
		return []spec.Finding{{Severity: spec.Blocker, Rule: "server.shared", Message: "cannot compare with the other clusters: " + err.Error()}}
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return fail(err)
	}
	var stored *spec.Cluster
	created := ""
	switch row, err := s.Store.GetCluster(ctx, c.Name); {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		return fail(err)
	default:
		if stored, _, err = parseSpec(strings.NewReader(row.Spec)); err != nil {
			return fail(err)
		}
		v, err := s.Store.GetVersion(ctx, c.Name, 1)
		if err != nil {
			return fail(err)
		}
		created = v.CreatedAt
	}

	var fs []spec.Finding
	if stored != nil && len(stored.With(spec.RoleRepo)) > 0 && stored.RepoInstance() != c.RepoInstance() {
		fs = append(fs, spec.Finding{Severity: spec.Blocker, Rule: "backup.own_instance",
			Message: "backup.own_instance is chosen when the cluster is created: changing it would start an empty repository and leave the backups behind"})
	}
	for _, row := range rows {
		if row.Name == c.Name {
			continue
		}
		full, err := s.Store.GetCluster(ctx, row.Name)
		if err != nil {
			return fail(err)
		}
		o, _, err := parseSpec(strings.NewReader(full.Spec))
		if err != nil {
			if !namesCluster(ctx, row.Name) {
				return fail(errors.New("the stored spec of one cannot be read"))
			}
			return fail(fmt.Errorf("cluster %s: %w", row.Name, err))
		}
		known := map[string]bool{}
		first := false
		if stored != nil {
			for _, x := range clashes(stored, o, false) {
				known[x.key] = true
			}
			v, err := s.Store.GetVersion(ctx, row.Name, 1)
			if err != nil {
				return fail(err)
			}
			first = created < v.CreatedAt
		}
		for _, x := range clashes(c, o, namesCluster(ctx, o.Name)) {
			sev := spec.Blocker
			if known[x.key] && (first || x.controller) {
				sev = spec.Warning
			}
			fs = append(fs, spec.Finding{Severity: sev, Rule: x.rule, Message: x.msg})
		}
		fs = append(fs, sharedHost(c, o)...)
	}
	return fs
}

func namesCluster(ctx context.Context, name string) bool {
	p, _ := ctx.Value(principalKey{}).(*Principal)
	return p != nil && p.CanOn(PermRead, name)
}

// sharedHost checks what two clusters on one controller server have to agree
// on: the server has one agent, one node exporter and one firewall.
func sharedHost(c, o *spec.Cluster) []spec.Finding {
	var fs []spec.Finding
	for _, s := range c.With(spec.RoleController) {
		for _, t := range o.With(spec.RoleController) {
			if addr(s.IP) != addr(t.IP) {
				continue
			}
			add := func(rule, format string, a ...any) {
				fs = append(fs, spec.Finding{Severity: spec.Blocker, Rule: rule, Message: fmt.Sprintf(format, a...)})
			}
			p, q := c.Network.Ports, o.Network.Ports
			if p.Agent != q.Agent || p.NodeExporter != q.NodeExporter {
				add("network.ports", "server %q is the controller of another cluster too, and has one agent (port %d) and one node exporter (port %d): use the same ports", s.Name, q.Agent, q.NodeExporter)
			}
			if a, b := c.FirewallOn(s), o.FirewallOn(t); a != b && (a == spec.FirewallNone || b == spec.FirewallNone) {
				add("server.firewall", "server %q is the controller of another cluster too, and its firewall setting there is %s: give the server the same one (firewall: %s)", s.Name, b, b)
			}
		}
	}
	return fs
}

type clash struct {
	key, rule, msg string
	controller     bool // the server is the controller of both clusters
}

// clashes lists the addresses that c and o cannot both use; named puts the
// names of o and its servers in the messages.
func clashes(c, o *spec.Cluster, named bool) []clash {
	var out []clash
	other := "another cluster"
	if named {
		other = fmt.Sprintf("cluster %q", o.Name)
	}
	theirs := map[string]spec.Server{}
	for _, s := range o.Servers {
		theirs[addr(s.IP)] = s
	}
	for _, s := range c.Servers {
		t, ok := theirs[addr(s.IP)]
		if !ok || canShare(c, o, s, t) {
			continue
		}
		x := clash{key: "server " + addr(s.IP), rule: "server.shared", controller: s.Has(spec.RoleController) && t.Has(spec.RoleController)}
		if x.controller {
			x.msg = fmt.Sprintf("server %q (%s) is the controller of %s too, and a database cannot run there", s.Name, s.IP, other)
			if both := bothRun(c, o, s, t); len(both) > 0 {
				x.msg = fmt.Sprintf("server %q (%s) is the controller of %s too, and both use it for %s; move that role to another server", s.Name, s.IP, other, strings.Join(both, ", "))
				if both[0] == string(spec.RoleRepo) {
					x.msg += ", or give this cluster its own repository there (backup.own_instance and another network.ports.pgbackrest)"
				}
			}
		} else {
			x.msg = fmt.Sprintf("server %q (%s) already belongs to %s; installing a second cluster there would overwrite it. If that one is gone for good, remove it first: its page Nodes and components, Remove from PgFort (detailed view)", s.Name, s.IP, other)
		}
		out = append(out, x)
	}
	vip, their := addr(c.Network.VIP), addr(o.Network.VIP)
	if vip != "" {
		if vip == their {
			out = append(out, clash{key: "vip " + vip, rule: "network.vip", msg: fmt.Sprintf("VIP %s is already the VIP of %s", c.Network.VIP, other)})
		} else if t, ok := theirs[vip]; ok {
			server := "a server"
			if named {
				server = fmt.Sprintf("server %q", t.Name)
			}
			out = append(out, clash{key: "vip " + vip, rule: "network.vip", msg: fmt.Sprintf("VIP %s is the address of %s of %s", c.Network.VIP, server, other)})
		}
	}
	if their != "" {
		for _, s := range c.Servers {
			if addr(s.IP) == their {
				out = append(out, clash{key: "their vip " + their, rule: "server.ip", msg: fmt.Sprintf("the address of server %q (%s) is the VIP of %s", s.Name, s.IP, other)})
			}
		}
	}
	return out
}

// canShare reports whether two clusters can have this server: it is the
// controller of both, and no other role is there for both of them. Two backup
// repositories fit when they are separate instances on their own ports. A
// database always needs its own server (its exporters use the controller's file).
func canShare(c, o *spec.Cluster, a, b spec.Server) bool {
	if !a.Has(spec.RoleController) || !b.Has(spec.RoleController) || a.Has(spec.RoleDB) || b.Has(spec.RoleDB) {
		return false
	}
	return len(bothRun(c, o, a, b)) == 0
}

// bothRun names the roles besides controller that get in each other's way.
func bothRun(c, o *spec.Cluster, a, b spec.Server) []string {
	var out []string
	for _, r := range a.Roles {
		if r == spec.RoleController || !b.Has(r) ||
			r == spec.RoleRepo && c.RepoInstance() != o.RepoInstance() && c.Network.Ports.PgBackRest != o.Network.Ports.PgBackRest {
			continue
		}
		out = append(out, string(r))
	}
	return out
}

func onlyController(s spec.Server) bool {
	return len(s.Roles) == 1 && s.Roles[0] == spec.RoleController
}

// addr is the canonical text of an IP address.
func addr(ip string) string {
	if a, err := netip.ParseAddr(ip); err == nil {
		return a.Unmap().String()
	}
	return ip
}
