// Package pgobjects compares the users, databases and extensions of the
// desired state with the live instance and builds the operations that
// create or align them. It never drops anything: objects that are live but
// not declared are reported as unmanaged.
package pgobjects

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

// Item is one line of the comparison.
type Item struct {
	Kind     string `json:"kind"` // user | database | extension
	Name     string `json:"name"`
	Database string `json:"database,omitempty"` // extensions
	Status   string `json:"status"`             // ok | missing | differs | unmanaged | update
	Detail   string `json:"detail,omitempty"`
	Managed  bool   `json:"managed"`
}

// Plan is the result of Diff.
type Plan struct {
	Ops   []agent.ObjectOp `json:"ops"`
	Items []Item           `json:"items"`
}

// SecretName is the controller secret that holds a user's password.
func SecretName(user string) string { return "user_" + user }

func limit(n int) int {
	if n <= 0 {
		return -1
	}
	return n
}

func ptr[T any](v T) *T { return &v }

// Diff compares desired and live. verifier returns the SCRAM verifier for a
// new login user (nil while only reporting: the create op then has none).
func Diff(c *spec.Cluster, live *agent.PGObjects, verifier func(user string) (string, error)) (Plan, error) {
	p := Plan{Ops: []agent.ObjectOp{}, Items: []Item{}}
	roles := map[string]agent.PGRole{}
	for _, r := range live.Roles {
		roles[r.Name] = r
	}
	dbs := map[string]agent.PGDatabase{}
	for _, d := range live.Databases {
		dbs[d.Name] = d
	}
	declaredUsers := map[string]bool{}
	var grants []agent.ObjectOp

	for _, u := range c.Users {
		declaredUsers[u.Name] = true
		r, exists := roles[u.Name]
		login := !u.NoLogin
		if !exists {
			op := agent.ObjectOp{Op: "create_role", Name: u.Name, Login: ptr(login), CreateDB: ptr(u.CreateDB), CreateRole: ptr(u.CreateRole), ConnLimit: ptr(limit(u.ConnectionLimit))}
			if login && verifier != nil {
				v, err := verifier(u.Name)
				if err != nil {
					return p, err
				}
				op.Password = v
			}
			p.Ops = append(p.Ops, op)
			p.Items = append(p.Items, Item{Kind: "user", Name: u.Name, Status: "missing", Managed: true, Detail: "will be created"})
			for _, g := range u.MemberOf {
				grants = append(grants, agent.ObjectOp{Op: "grant_role", Name: u.Name, Role: g})
			}
			continue
		}
		alter := agent.ObjectOp{Op: "alter_role", Name: u.Name}
		var diffs []string
		if r.Login != login {
			alter.Login = ptr(login)
			diffs = append(diffs, fmt.Sprintf("login %v -> %v", r.Login, login))
		}
		if r.CreateDB != u.CreateDB {
			alter.CreateDB = ptr(u.CreateDB)
			diffs = append(diffs, fmt.Sprintf("createdb %v -> %v", r.CreateDB, u.CreateDB))
		}
		if r.CreateRole != u.CreateRole {
			alter.CreateRole = ptr(u.CreateRole)
			diffs = append(diffs, fmt.Sprintf("createrole %v -> %v", r.CreateRole, u.CreateRole))
		}
		if r.ConnLimit != limit(u.ConnectionLimit) {
			alter.ConnLimit = ptr(limit(u.ConnectionLimit))
			diffs = append(diffs, fmt.Sprintf("connection limit %d -> %d", r.ConnLimit, limit(u.ConnectionLimit)))
		}
		if len(diffs) > 0 {
			p.Ops = append(p.Ops, alter)
		}
		for _, g := range u.MemberOf {
			if !slices.Contains(r.MemberOf, g) {
				grants = append(grants, agent.ObjectOp{Op: "grant_role", Name: u.Name, Role: g})
				diffs = append(diffs, "grant "+g)
			}
		}
		for _, g := range r.MemberOf {
			if !slices.Contains(u.MemberOf, g) {
				grants = append(grants, agent.ObjectOp{Op: "revoke_role", Name: u.Name, Role: g})
				diffs = append(diffs, "revoke "+g)
			}
		}
		it := Item{Kind: "user", Name: u.Name, Status: "ok", Managed: true}
		if len(diffs) > 0 {
			it.Status, it.Detail = "differs", strings.Join(diffs, ", ")
		}
		p.Items = append(p.Items, it)
	}
	p.Ops = append(p.Ops, grants...)

	for _, r := range live.Roles {
		if !declaredUsers[r.Name] && !spec.ReservedRoles[r.Name] && !strings.HasPrefix(r.Name, spec.EntryRolePrefix) {
			p.Items = append(p.Items, Item{Kind: "user", Name: r.Name, Status: "unmanaged", Detail: roleSummary(r)})
		}
	}

	var extOps []agent.ObjectOp
	declaredDBs := map[string]bool{}
	for _, d := range c.Databases {
		declaredDBs[d.Name] = true
		owner := d.Owner
		if owner == "" {
			owner = "postgres"
		}
		ld, exists := dbs[d.Name]
		if !exists {
			p.Ops = append(p.Ops, agent.ObjectOp{Op: "create_database", Name: d.Name, Owner: owner, ConnLimit: ptr(limit(d.ConnectionLimit))})
			p.Items = append(p.Items, Item{Kind: "database", Name: d.Name, Status: "missing", Managed: true, Detail: "will be created, owner " + owner})
		} else {
			alter := agent.ObjectOp{Op: "alter_database", Name: d.Name}
			var diffs []string
			if ld.Owner != owner {
				alter.Owner = owner
				diffs = append(diffs, "owner "+ld.Owner+" -> "+owner)
			}
			if ld.ConnLimit != limit(d.ConnectionLimit) {
				alter.ConnLimit = ptr(limit(d.ConnectionLimit))
				diffs = append(diffs, fmt.Sprintf("connection limit %d -> %d", ld.ConnLimit, limit(d.ConnectionLimit)))
			}
			it := Item{Kind: "database", Name: d.Name, Status: "ok", Managed: true}
			if len(diffs) > 0 {
				p.Ops = append(p.Ops, alter)
				it.Status, it.Detail = "differs", strings.Join(diffs, ", ")
			}
			p.Items = append(p.Items, it)
		}
		installed := map[string]agent.PGExtension{}
		for _, e := range ld.Extensions {
			installed[e.Name] = e
		}
		for _, e := range d.Extensions {
			if le, ok := installed[e]; ok {
				it := Item{Kind: "extension", Name: e, Database: d.Name, Status: "ok", Managed: true, Detail: le.Version}
				if le.DefaultVersion != "" && le.DefaultVersion != le.Version {
					it.Status, it.Detail = "update", le.Version+" -> "+le.DefaultVersion
				}
				p.Items = append(p.Items, it)
				continue
			}
			extOps = append(extOps, agent.ObjectOp{Op: "create_extension", Name: e, Database: d.Name, Cascade: true})
			p.Items = append(p.Items, Item{Kind: "extension", Name: e, Database: d.Name, Status: "missing", Managed: true, Detail: "will be created (with the extensions it needs)"})
		}
		for _, le := range ld.Extensions {
			if le.Name == "plpgsql" || slices.Contains(d.Extensions, le.Name) {
				continue
			}
			it := Item{Kind: "extension", Name: le.Name, Database: d.Name, Status: "unmanaged", Detail: le.Version}
			if le.DefaultVersion != "" && le.DefaultVersion != le.Version {
				it.Detail += " (update to " + le.DefaultVersion + " available)"
			}
			p.Items = append(p.Items, it)
		}
	}
	p.Ops = append(p.Ops, extOps...)
	for _, d := range live.Databases {
		if !declaredDBs[d.Name] && !spec.ReservedDatabases[d.Name] {
			p.Items = append(p.Items, Item{Kind: "database", Name: d.Name, Status: "unmanaged", Detail: "owner " + d.Owner})
		}
	}
	order := map[string]int{"user": 0, "database": 1, "extension": 2}
	sort.SliceStable(p.Items, func(i, j int) bool {
		a, b := p.Items[i], p.Items[j]
		if order[a.Kind] != order[b.Kind] {
			return order[a.Kind] < order[b.Kind]
		}
		if a.Database != b.Database {
			return a.Database < b.Database
		}
		return a.Name < b.Name
	})
	return p, nil
}

func roleSummary(r agent.PGRole) string {
	var f []string
	if r.Superuser {
		f = append(f, "superuser")
	}
	if r.Login {
		f = append(f, "login")
	} else {
		f = append(f, "nologin")
	}
	if len(r.MemberOf) > 0 {
		f = append(f, "member of "+strings.Join(r.MemberOf, ", "))
	}
	return strings.Join(f, ", ")
}
