package pgconfig

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// DBRoleChange is one per-database or per-role difference (plan §8b.5).
type DBRoleChange struct {
	Database string `json:"database,omitempty"`
	Role     string `json:"role,omitempty"`
	Name     string `json:"name"`
	Before   string `json:"before"`
	After    string `json:"after"` // "" means RESET
}

// Scope is the change's target in Change.Scope form: "db:<name>",
// "role:<name>" or "role:<name>@db:<name>". Server names never contain ':'.
func ScopeOf(database, role string) string {
	switch {
	case role != "" && database != "":
		return "role:" + role + "@db:" + database
	case role != "":
		return "role:" + role
	default:
		return "db:" + database
	}
}

func dbRoleKey(database, role, name string) string { return database + "\x00" + role + "\x00" + name }

// flattenDBRole maps every (database, role, parameter) to its value.
func flattenDBRole(l []spec.DBRoleSetting) map[string]string {
	out := map[string]string{}
	for _, d := range l {
		for k, v := range d.Parameters {
			out[dbRoleKey(d.Database, d.Role, k)] = v
		}
	}
	return out
}

// NormalizeDBRole compares values the way PostgreSQL stores them: numbers in
// base units, and list parameters without quotes or spaces.
func NormalizeDBRole(cat *catalog.Catalog, name, value string) string {
	if name == "search_path" || name == "temp_tablespaces" || strings.HasSuffix(name, "_preload_libraries") {
		var parts []string
		for _, p := range strings.Split(value, ",") {
			parts = append(parts, strings.Trim(strings.TrimSpace(p), `"`))
		}
		return strings.Join(parts, ",")
	}
	return cat.Normalize(name, value)
}

// diffDBRole adds the per-database and per-role changes to the plan.
func (p *Plan) diffDBRole(old, cur *spec.Cluster, cat *catalog.Catalog) {
	before, after := flattenDBRole(old.DBRoleSettings), flattenDBRole(cur.DBRoleSettings)
	for _, k := range unionKeys(before, after) {
		b, a := before[k], after[k]
		if (b == "") == (a == "") && NormalizeDBRole(cat, nameOf(k), b) == NormalizeDBRole(cat, nameOf(k), a) {
			continue
		}
		parts := strings.SplitN(k, "\x00", 3)
		ch := DBRoleChange{Database: parts[0], Role: parts[1], Name: parts[2], Before: b, After: a}
		p.DBRole = append(p.DBRole, ch)
		scope := ScopeOf(ch.Database, ch.Role)
		p.Changes = append(p.Changes, Change{Name: ch.Name, Scope: scope, Before: b, After: a, Apply: "new-session"})
		if a == "" || cat == nil {
			continue
		}
		par, known := cat.Params[ch.Name]
		if !known {
			p.Warnings = append(p.Warnings, ch.Name+" is not in the parameter catalog; it is checked by PostgreSQL only")
			continue
		}
		if par.Context != "user" && par.Context != "superuser" {
			p.Problems = append(p.Problems, fmt.Sprintf("%s (%s) cannot be set per database or role; only user and superuser parameters can", ch.Name, scope))
		}
		if err := cat.Check(ch.Name, a); err != nil {
			p.Problems = append(p.Problems, scope+": "+err.Error())
		}
	}
	if len(p.DBRole) > 0 {
		p.Warnings = append(p.Warnings, "database and role settings apply to new sessions; with PgBouncer in transaction mode, pooled server connections keep the old values until server_lifetime")
	}
}

func nameOf(key string) string { return key[strings.LastIndexByte(key, 0)+1:] }

// agentChanges turns plan changes into ALTER ... SET/RESET requests; revert
// swaps before and after.
func agentChanges(l []DBRoleChange, revert bool) []agent.DBRoleChange {
	var out []agent.DBRoleChange
	for _, c := range l {
		v := c.After
		if revert {
			v = c.Before
		}
		out = append(out, agent.DBRoleChange{Database: c.Database, Role: c.Role, Name: c.Name, Value: v, Reset: v == ""})
	}
	return out
}

// leader returns the current primary's name.
func (e *Executor) leader(ctx context.Context) (string, error) {
	cl, err := e.state(ctx)
	if err != nil {
		return "", err
	}
	for _, m := range cl.Members {
		if m.IsLeader() {
			return m.Name, nil
		}
	}
	return "", fmt.Errorf("the cluster has no leader")
}

// applyDBRole runs the database/role changes in one transaction on the primary.
func (e *Executor) applyDBRole(ctx context.Context, changes []agent.DBRoleChange) error {
	if len(changes) == 0 {
		return nil
	}
	name, err := e.leader(ctx)
	if err != nil {
		return err
	}
	n, ok := e.Nodes[name]
	if !ok {
		return fmt.Errorf("no agent for the primary %s", name)
	}
	e.emit("db-role", name, orchestrator.Started, fmt.Sprintf("%d settings", len(changes)))
	if err := n.ApplyDBRole(ctx, changes); err != nil {
		e.emit("db-role", name, orchestrator.Failed, err.Error())
		return err
	}
	e.emit("db-role", name, orchestrator.OK, "ALTER DATABASE/ROLE ... SET committed on the primary")
	return nil
}

// LiveDBRole reads pg_db_role_setting from the primary as (database, role,
// parameter) -> value.
func (e *Executor) LiveDBRole(ctx context.Context) (map[string]string, error) {
	name, err := e.leader(ctx)
	if err != nil {
		return nil, err
	}
	n, ok := e.Nodes[name]
	if !ok {
		return nil, fmt.Errorf("no agent for the primary %s", name)
	}
	rows, err := n.DBRoleSettings(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, r := range rows {
		if r.Role == agent.BrowseReadRole || r.Role == agent.BrowseWriteRole {
			continue // the agent sets these with the roles of the database browser
		}
		for _, kv := range r.Settings {
			k, v, _ := strings.Cut(kv, "=")
			out[dbRoleKey(r.Database, r.Role, k)] = v
		}
	}
	return out, nil
}

// DBRoleDiff compares the desired settings with the live ones: missing or
// different values and settings made outside the panel.
func DBRoleDiff(desired []spec.DBRoleSetting, live map[string]string, cat *catalog.Catalog) []DBRoleChange {
	want := flattenDBRole(desired)
	var out []DBRoleChange
	for _, k := range unionKeys(want, live) {
		w, l := want[k], live[k]
		_, inLive := live[k]
		if _, inWant := want[k]; inWant && inLive && NormalizeDBRole(cat, nameOf(k), w) == NormalizeDBRole(cat, nameOf(k), l) {
			continue
		}
		parts := strings.SplitN(k, "\x00", 3)
		out = append(out, DBRoleChange{Database: parts[0], Role: parts[1], Name: parts[2], Before: l, After: w})
	}
	sort.SliceStable(out, func(i, j int) bool {
		return ScopeOf(out[i].Database, out[i].Role)+out[i].Name < ScopeOf(out[j].Database, out[j].Role)+out[j].Name
	})
	return out
}

// Leader returns the name of the current Patroni leader.
func (e *Executor) Leader(ctx context.Context) (string, error) { return e.leader(ctx) }
