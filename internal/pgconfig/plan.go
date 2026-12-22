// Package pgconfig is the PostgreSQL parameter editor of plan §8b: it diffs
// two desired states into a change plan (DCS patch, node overrides, apply
// mode, restart order), applies it through Patroni, confirms that every node
// really runs the new values, reverts automatically on a bad value, and runs
// the rolling restart.
package pgconfig

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Scope of a change.
const ScopeCluster = "cluster"

// Restart orders (plan §8b.3: parameters a standby needs ≥ the primary).
const (
	ReplicasFirst = "replicas-first"
	PrimaryFirst  = "primary-first"
)

// StandbyAtLeastPrimary are the parameters whose value on a standby must not
// be lower than on the primary.
var StandbyAtLeastPrimary = map[string]bool{
	"max_connections": true, "max_worker_processes": true, "max_wal_senders": true,
	"max_prepared_transactions": true, "max_locks_per_transaction": true,
}

// Change is one parameter difference.
type Change struct {
	Name   string `json:"name"`
	Scope  string `json:"scope"` // "cluster" or a server name
	Before string `json:"before"`
	After  string `json:"after"` // "" means removed (PostgreSQL default)
	Apply  string `json:"apply"` // reload | restart | new-session | readonly | unknown
	Danger string `json:"danger,omitempty"`
}

// Plan is what a change set does.
type Plan struct {
	Changes []Change `json:"changes"`
	// Patch is the PATCH /config body; nil when cluster-wide values are unchanged.
	Patch map[string]any `json:"dcs_patch,omitempty"`
	// Revert undoes Patch.
	Revert map[string]any `json:"-"`
	// Nodes get a new local patroni.yml (per-node overrides changed).
	Nodes []string `json:"nodes,omitempty"`
	// Containers get a new postgres compose file (shared memory changed); the
	// rolling restart recreates the container with it.
	Containers []string `json:"containers,omitempty"`
	// DBRole are ALTER DATABASE/ROLE ... SET changes run on the primary.
	DBRole []DBRoleChange `json:"db_role,omitempty"`
	// Pools get a new pgbouncer.ini (connection limits changed).
	Pools   []PoolChange `json:"pools,omitempty"`
	Restart bool         `json:"restart"`
	// Order of the rolling restart when Restart is set.
	Order    string   `json:"order,omitempty"`
	Problems []string `json:"problems"`
	Warnings []string `json:"warnings"`
}

// Blocked reports whether the plan must not be applied.
func (p *Plan) Blocked() bool { return len(p.Problems) > 0 }

func applyMode(cat *catalog.Catalog, name string) (string, string) {
	if cat != nil {
		if p, ok := cat.Params[name]; ok {
			return p.Apply, p.Danger
		}
	}
	if render.GlobalOnly[name] {
		return "restart", ""
	}
	return "unknown", ""
}

// Diff compares the effective parameters of two desired states.
func Diff(old, cur *spec.Cluster, cat *catalog.Catalog) Plan {
	p := Plan{Problems: []string{}, Warnings: []string{}, Changes: []Change{}}
	oldP, err := render.ClusterParameters(old)
	if err != nil {
		p.Problems = append(p.Problems, "current state: "+err.Error())
	}
	newP, err := render.ClusterParameters(cur)
	if err != nil {
		p.Problems = append(p.Problems, err.Error())
	}
	params, revert := map[string]any{}, map[string]any{}
	for _, k := range unionKeys(oldP, newP) {
		before, after := oldP[k], newP[k]
		if cat.Normalize(k, before) == cat.Normalize(k, after) && (before == "") == (after == "") {
			continue
		}
		p.add(cat, k, ScopeCluster, before, after)
		if after == "" {
			params[k] = nil
		} else {
			params[k] = after
		}
		if before == "" {
			revert[k] = nil
		} else {
			revert[k] = before
		}
	}
	if len(params) > 0 {
		p.Patch = map[string]any{"postgresql": map[string]any{"parameters": params}}
		p.Revert = map[string]any{"postgresql": map[string]any{"parameters": revert}}
	}

	oldServers := map[string]spec.Server{}
	for _, s := range old.With(spec.RoleDB) {
		oldServers[s.Name] = s
	}
	for _, s := range cur.With(spec.RoleDB) {
		o, existed := oldServers[s.Name]
		if !existed {
			continue // a new node is a topology change, not a parameter change
		}
		before, err := render.NodeParameters(o)
		if err != nil {
			p.Problems = append(p.Problems, "current state: "+err.Error())
		}
		after, err := render.NodeParameters(s)
		if err != nil {
			p.Problems = append(p.Problems, err.Error())
			continue
		}
		touched := false
		var own []string
		for _, k := range unionKeys(before, after) {
			if cat.Normalize(k, before[k]) == cat.Normalize(k, after[k]) && (before[k] == "") == (after[k] == "") {
				continue
			}
			touched = true
			p.add(cat, k, s.Name, before[k], after[k])
			if after[k] != "" {
				own = append(own, k)
			}
		}
		if len(own) > 0 {
			p.Warnings = append(p.Warnings, fmt.Sprintf("%s runs with its own %s, also while it is the primary; after a failover the other servers use theirs", s.Name, strings.Join(own, ", ")))
		}
		for _, k := range unionKeys(oldP, newP) {
			if _, changed := params[k]; changed && after[k] != "" {
				p.Warnings = append(p.Warnings, fmt.Sprintf("%s keeps its own %s = %s; the new cluster value does not reach it", s.Name, k, after[k]))
			}
		}
		if p.diffServer(o, s) {
			touched = true
		}
		if touched {
			p.Nodes = append(p.Nodes, s.Name)
		}
	}
	p.diffPools(old, cur, oldP, newP)
	p.diffDBRole(old, cur, cat)
	p.order(cat)
	return p
}

func (p *Plan) add(cat *catalog.Catalog, name, scope, before, after string) {
	mode, danger := applyMode(cat, name)
	p.Changes = append(p.Changes, Change{Name: name, Scope: scope, Before: before, After: after, Apply: mode, Danger: danger})
	if after != "" && cat != nil {
		if _, known := cat.Params[name]; known {
			if err := cat.Check(name, after); err != nil {
				p.Problems = append(p.Problems, err.Error())
			}
		} else {
			p.Warnings = append(p.Warnings, name+" is not in the parameter catalog; it is checked by PostgreSQL only")
		}
	}
	switch mode {
	case "restart":
		p.Restart = true
	case "readonly":
		p.Problems = append(p.Problems, name+" is fixed at initdb and cannot be changed")
	case "new-session":
		p.Warnings = append(p.Warnings, name+" applies to new connections only; with PgBouncer that can take until server_lifetime")
	case "unknown":
		p.Restart = true // decided by pending_restart after the reload
	}
	switch danger {
	case catalog.DangerBlocked:
		p.Problems = append(p.Problems, name+" = "+after+" is not allowed")
	case catalog.DangerFourEyes, catalog.DangerConfirm:
		p.Warnings = append(p.Warnings, name+" is a dangerous setting; a second approver is required")
	}
}

// order picks the restart order from the standby ≥ primary parameters.
func (p *Plan) order(cat *catalog.Catalog) {
	if !p.Restart {
		return
	}
	up, down := false, false
	for _, c := range p.Changes {
		if !StandbyAtLeastPrimary[c.Name] || c.Scope != ScopeCluster {
			continue
		}
		b, e1 := strconv.ParseFloat(cat.Normalize(c.Name, c.Before), 64)
		a, e2 := strconv.ParseFloat(cat.Normalize(c.Name, c.After), 64)
		if e1 != nil || e2 != nil {
			continue
		}
		if a > b {
			up = true
		} else if a < b {
			down = true
		}
	}
	switch {
	case up && down:
		p.Problems = append(p.Problems, "this change raises some and lowers other standby-sensitive parameters; split it into two change sets")
	case down:
		p.Order = PrimaryFirst
		p.Warnings = append(p.Warnings, "lowering a standby-sensitive parameter restarts the primary first: a short outage, use a maintenance window")
	default:
		p.Order = ReplicasFirst
	}
}

func unionKeys(a, b map[string]string) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range []map[string]string{a, b} {
		for k := range m {
			if !seen[k] {
				seen[k] = true
				out = append(out, k)
			}
		}
	}
	sort.Strings(out)
	return out
}
