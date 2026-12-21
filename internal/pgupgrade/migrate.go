// Package pgupgrade plans a PostgreSQL major upgrade (plan §11.23b): it
// moves the desired state's parameters to the new major's catalog and
// lists what blocks the upgrade. The orchestration lives in the controller.
package pgupgrade

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/spec"
)

// Severities of a finding.
const (
	Blocker = "blocker"
	Warning = "warning"
	Info    = "info"
)

// Finding is one result of the plan.
type Finding struct {
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Message  string `json:"message"`
	Fix      string `json:"fix,omitempty"`
}

// ParamChange is what happens to one stored parameter.
type ParamChange struct {
	Scope  string `json:"scope"` // cluster, node <name>, database/role setting
	Name   string `json:"name"`
	Value  string `json:"value"`
	Action string `json:"action"` // rename, remove, invalid
	To     string `json:"to,omitempty"`
	ToVal  string `json:"to_value,omitempty"`
	Reason string `json:"reason"`
}

// change is a parameter that was renamed or removed in a major.
type change struct {
	major  int    // first major without the old name
	to     string // new name ("" = removed)
	reason string
	value  func(string) (string, error)
}

// changes lists renamed and removed server parameters (release notes of
// PostgreSQL 13 to 18).
var changes = map[string]change{
	"wal_keep_segments":                 {13, "wal_keep_size", "replaced by wal_keep_size", segmentsToSize},
	"operator_precedence_warning":       {14, "", "removed in PostgreSQL 14", nil},
	"vacuum_cleanup_index_scale_factor": {14, "", "removed in PostgreSQL 14", nil},
	"stats_temp_directory":              {15, "", "statistics live in shared memory since PostgreSQL 15", nil},
	"vacuum_defer_cleanup_age":          {16, "", "removed in PostgreSQL 16; use hot_standby_feedback or replication slots", nil},
	"promote_trigger_file":              {16, "", "removed in PostgreSQL 16; Patroni promotes with pg_promote()", nil},
	"force_parallel_mode":               {16, "debug_parallel_query", "renamed in PostgreSQL 16", nil},
	"old_snapshot_threshold":            {17, "", "removed in PostgreSQL 17", nil},
	"db_user_namespace":                 {17, "", "removed in PostgreSQL 17", nil},
	"trace_recovery_messages":           {17, "", "removed in PostgreSQL 17", nil},
}

func segmentsToSize(v string) (string, error) {
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return "", fmt.Errorf("wal_keep_segments %q is not a number", v)
	}
	return strconv.Itoa(n*16) + "MB", nil
}

// Migrate returns a copy of the cluster on major to, with every stored
// parameter moved to that major: renamed ones get the new name, removed
// ones are dropped, and values the new catalog refuses are blockers. cat
// is the new major's catalog (nil skips the catalog checks).
func Migrate(c *spec.Cluster, to int, cat *catalog.Catalog) (*spec.Cluster, []ParamChange, []Finding) {
	out := clone(c)
	out.PGMajor = to
	var pcs []ParamChange
	var fs []Finding
	from := c.PGMajor
	if to <= from {
		fs = append(fs, Finding{Blocker, "major.order", fmt.Sprintf("the target major %d is not newer than %d", to, from), "pick a newer major"})
		return out, nil, fs
	}

	fix := func(scope string, m map[string]string) {
		for _, name := range slices.Sorted(maps.Keys(m)) {
			v := m[name]
			if ch, ok := changes[name]; ok && ch.major > from && ch.major <= to {
				delete(m, name)
				pc := ParamChange{Scope: scope, Name: name, Value: v, Reason: ch.reason}
				if ch.to == "" {
					pc.Action = "remove"
				} else {
					nv := v
					if ch.value != nil {
						var err error
						if nv, err = ch.value(v); err != nil {
							pc.Action = "invalid"
							pcs = append(pcs, pc)
							fs = append(fs, Finding{Blocker, "param.value", scope + ": " + err.Error(), "fix the value before the upgrade"})
							continue
						}
					}
					if _, exists := m[ch.to]; exists {
						pc.Action, pc.Reason = "remove", ch.reason+"; "+ch.to+" is already set"
					} else {
						m[ch.to] = nv
						pc.Action, pc.To, pc.ToVal = "rename", ch.to, nv
					}
				}
				pcs = append(pcs, pc)
				continue
			}
			if cat == nil {
				continue
			}
			if err := cat.Check(name, v); err != nil {
				pcs = append(pcs, ParamChange{Scope: scope, Name: name, Value: v, Action: "invalid", Reason: err.Error()})
				fs = append(fs, Finding{Blocker, "param.catalog", fmt.Sprintf("%s: %v on PostgreSQL %d", scope, err, to), "change or remove it before the upgrade"})
			}
		}
	}
	fix("cluster", out.Parameters)
	for i := range out.Servers {
		fix("node "+out.Servers[i].Name, out.Servers[i].Overrides)
	}
	for i := range out.DBRoleSettings {
		d := &out.DBRoleSettings[i]
		fix("setting database="+d.Database+" role="+d.Role, d.Parameters)
	}
	sort.SliceStable(pcs, func(i, j int) bool { return pcs[i].Scope < pcs[j].Scope })
	for _, pc := range pcs {
		if pc.Action == "remove" {
			fs = append(fs, Finding{Warning, "param.removed", fmt.Sprintf("%s: %s = %s is dropped (%s)", pc.Scope, pc.Name, pc.Value, pc.Reason), ""})
		}
	}
	if to-from > 1 {
		fs = append(fs, Finding{Info, "major.skip", fmt.Sprintf("upgrading across %d majors at once; pg_upgrade supports it, read every release note in between", to-from), ""})
	}
	return out, pcs, fs
}

// clone deep-copies the maps Migrate changes.
func clone(c *spec.Cluster) *spec.Cluster {
	out := *c
	out.Parameters = maps.Clone(c.Parameters)
	if out.Parameters == nil {
		out.Parameters = map[string]string{}
	}
	out.Servers = slices.Clone(c.Servers)
	for i := range out.Servers {
		out.Servers[i].Overrides = maps.Clone(c.Servers[i].Overrides)
	}
	out.DBRoleSettings = slices.Clone(c.DBRoleSettings)
	for i := range out.DBRoleSettings {
		out.DBRoleSettings[i].Parameters = maps.Clone(c.DBRoleSettings[i].Parameters)
	}
	return &out
}
