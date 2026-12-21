package pgconfig

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// SandboxParams is the effective parameter set of a node, adjusted for a
// throwaway server: no TLS files, no archiving, little shared memory, and
// none of the settings Patroni owns.
func SandboxParams(c *spec.Cluster, s spec.Server) (map[string]string, error) {
	p, err := render.ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	node, err := render.NodeParameters(s)
	if err != nil {
		return nil, err
	}
	for k, v := range node {
		p[k] = v
	}
	for k := range p {
		if render.Managed[k] && k != "allow_alter_system" {
			delete(p, k)
		}
	}
	p["ssl"] = "off"
	p["archive_mode"] = "off"
	p["shared_buffers"] = "32MB"
	p["huge_pages"] = "off"
	return p, nil
}

// SandboxRun is one sandbox check; nodes with the same effective parameters
// share a run.
type SandboxRun struct {
	Nodes  []string            `json:"nodes"`
	RanOn  string              `json:"ran_on"`
	Result agent.SandboxResult `json:"result"`
}

// SandboxOK reports whether every run passed.
func SandboxOK(runs []SandboxRun) bool {
	for _, r := range runs {
		if !r.Result.OK {
			return false
		}
	}
	return true
}

// Sandbox checks the desired parameters of every DB node with PostgreSQL
// itself, in a throwaway container on one of the DB nodes (plan §8b.3).
func (e *Executor) Sandbox(ctx context.Context, start bool) ([]SandboxRun, error) {
	type group struct {
		nodes  []string
		params map[string]string
	}
	var groups []*group
	byKey := map[string]*group{}
	for _, s := range e.Cluster.With(spec.RoleDB) {
		p, err := SandboxParams(e.Cluster, s)
		if err != nil {
			return nil, err
		}
		key := paramKey(p)
		if g, ok := byKey[key]; ok {
			g.nodes = append(g.nodes, s.Name)
			continue
		}
		g := &group{nodes: []string{s.Name}, params: p}
		byKey[key] = g
		groups = append(groups, g)
	}
	image := e.Cluster.Images.Registry + "/" + e.Cluster.Images.Postgres
	pgBin := fmt.Sprintf("/usr/lib/postgresql/%d/bin", e.Cluster.PGMajor)
	var runs []SandboxRun
	for _, g := range groups {
		var res *agent.SandboxResult
		var last error
		ranOn := ""
		// Prefer a node of the group (same hardware), then any DB node.
		cands := append(append([]string{}, g.nodes...), e.dbNames()...)
		for _, n := range cands {
			node, ok := e.Nodes[n]
			if !ok {
				continue
			}
			e.emit("sandbox", n, orchestrator.Started, "checking the parameters of "+strings.Join(g.nodes, ", "))
			res, last = node.Sandbox(ctx, agent.SandboxRequest{Image: image, PGBin: pgBin, Params: g.params, Start: start})
			if last == nil {
				ranOn = n
				break
			}
		}
		if ranOn == "" {
			return runs, fmt.Errorf("the sandbox could not run on any DB node: %v", last)
		}
		st := orchestrator.OK
		detail := "PostgreSQL accepts the configuration (" + res.Duration + ")"
		if !res.OK {
			st, detail = orchestrator.Failed, strings.Join(res.Errors, "; ")
		}
		e.emit("sandbox", ranOn, st, detail)
		runs = append(runs, SandboxRun{Nodes: g.nodes, RanOn: ranOn, Result: *res})
	}
	return runs, nil
}

func (e *Executor) dbNames() []string {
	var out []string
	for _, s := range e.Cluster.With(spec.RoleDB) {
		out = append(out, s.Name)
	}
	return out
}

func paramKey(p map[string]string) string {
	keys := make([]string, 0, len(p))
	for k := range p {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k + "=" + p[k] + "\x00")
	}
	return b.String()
}
