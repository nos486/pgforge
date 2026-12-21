package adopt

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func TestExtract(t *testing.T) {
	tmpl := []byte("a={{ secret:one }}\nb=x{{ secret:two }}y\nc={{ secret:one }}")
	got, ok := Extract(tmpl, []byte("a=p1\nb=xp2y\nc=p1"))
	if !ok || got["one"] != "p1" || got["two"] != "p2" {
		t.Fatalf("%v %v", ok, got)
	}
	for _, live := range []string{
		"a=p1\nb=xp2y\nc=p9",   // the same secret twice with two values
		"a=p1\nb=Xp2y\nc=p1",   // a literal differs
		"a=p1\nb=xp2y\nc=p1\n", // trailing content
		"a=p1\nb=x\ny\nc=p1",   // a multi-line value
		"a=\nb=xp2y\nc=",       // empty value
	} {
		if _, ok := Extract(tmpl, []byte(live)); ok {
			t.Errorf("accepted %q", live)
		}
	}
	if _, ok := Extract([]byte("{{ secret:a }}{{ secret:b }}"), []byte("xy")); ok {
		t.Error("adjacent placeholders split")
	}
	if got, ok := Extract([]byte("plain"), []byte("plain")); !ok || len(got) != 0 {
		t.Error("no placeholders")
	}
}

type fakeNode struct {
	files  map[string][]byte
	states []agent.ControllerState
	dcs    map[string]any
	down   bool
}

func (f *fakeNode) ReadFile(_ context.Context, p string) ([]byte, error) {
	b, ok := f.files[p]
	if !ok {
		return nil, os.ErrNotExist
	}
	return b, nil
}
func (f *fakeNode) States(context.Context) ([]agent.ControllerState, error) { return f.states, nil }
func (f *fakeNode) PatroniConfig(context.Context) (map[string]any, error) {
	if f.dcs == nil {
		return nil, errors.New("patroni is not running")
	}
	return f.dcs, nil
}
func (f *fakeNode) Close() error { return nil }

// cluster builds the nodes of examples/standard.yaml as the old controller left them.
func cluster(t *testing.T) (*spec.Cluster, string, map[string]string, map[string]*fakeNode) {
	t.Helper()
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := yaml.Marshal(c)
	text := string(b)
	all, err := render.Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	secrets := map[string]string{}
	for _, files := range all {
		for _, f := range files {
			for _, n := range render.SecretNames(f.Content) {
				secrets[n] = fmt.Sprintf("%x", len(n)*7919) + n
			}
		}
	}
	params, _ := render.ClusterParameters(c)
	dcsParams := map[string]any{}
	for k, v := range params {
		dcsParams[k] = v
	}
	nodes := map[string]*fakeNode{}
	for _, s := range c.Servers {
		n := &fakeNode{files: map[string][]byte{}, states: []agent.ControllerState{{Cluster: "main", Version: 7, UpdatedAt: "2026-12-20T10:00:00Z", Spec: text}}}
		for _, f := range all[s.Name] {
			res, err := render.ResolveSecrets(f.Content, secrets)
			if err != nil {
				t.Fatal(err)
			}
			n.files[f.Path] = res
		}
		if s.Has(spec.RoleDB) {
			n.dcs = map[string]any{"ttl": 30, "postgresql": map[string]any{"parameters": dcsParams}}
		}
		nodes[s.IP] = n
	}
	return c, text, secrets, nodes
}

func dialer(nodes map[string]*fakeNode) Dialer {
	return func(_ context.Context, _, host string) (Remote, error) {
		n, ok := nodes[host]
		if !ok || n.down {
			return nil, fmt.Errorf("dial %s: connection refused", host)
		}
		return n, nil
	}
}

func TestAdopt(t *testing.T) {
	c, text, secrets, nodes := cluster(t)
	rep, err := Run(context.Background(), Options{Seeds: []string{"10.10.0.11"}, Dial: dialer(nodes)})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Cluster != "main" || rep.Version != 7 || rep.SpecText != text || len(rep.Nodes) != len(c.Servers) {
		t.Fatalf("%+v", rep)
	}
	if len(rep.Missing) != 0 || len(rep.Conflicts) != 0 || len(rep.Recovered) != len(secrets) {
		t.Fatalf("secrets: recovered %v missing %v conflicts %v", rep.Recovered, rep.Missing, rep.Conflicts)
	}
	for n, v := range secrets {
		if rep.Secrets[n] != v {
			t.Errorf("secret %s: %q, want %q", n, rep.Secrets[n], v)
		}
	}
	for _, n := range rep.Nodes {
		if n.Error != "" || len(n.Drifted) != 0 || n.Files == 0 || n.Version != 7 {
			t.Errorf("node %+v", n)
		}
	}
	if rep.DCSError != "" || len(rep.DCS) != 0 {
		t.Fatalf("dcs: %v %v", rep.DCSError, rep.DCS)
	}
}

func TestAdoptDriftAndOutages(t *testing.T) {
	_, _, secrets, nodes := cluster(t)
	// pg-node1 is down; the DCS is read from pg-node2.
	nodes["10.10.0.11"].down = true
	// Break-glass edits: a parameter through patronictl edit-config and a hand-edited file.
	pg := nodes["10.10.0.12"].dcs["postgresql"].(map[string]any)["parameters"].(map[string]any)
	pg["work_mem"] = "64MB"
	pg["custom_setting"] = true
	nodes["10.10.0.21"].files["/app/haproxy/config/haproxy.cfg"] = append(nodes["10.10.0.21"].files["/app/haproxy/config/haproxy.cfg"], []byte("# hand edit\n")...)
	// The repository host holds an older state.
	nodes["10.10.0.6"].states[0].Version = 6

	rep, err := Run(context.Background(), Options{Seeds: []string{"10.10.0.11", "10.10.0.6", "10.10.0.13"}, Dial: dialer(nodes)})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Version != 7 {
		t.Fatalf("version %d", rep.Version)
	}
	byName := map[string]NodeReport{}
	for _, n := range rep.Nodes {
		byName[n.Name] = n
	}
	if byName["pg-node1"].Error == "" || len(byName["lb-a"].Drifted) != 1 || !strings.Contains(byName["lb-a"].Drifted[0], "haproxy.cfg") {
		t.Fatalf("nodes: %+v", rep.Nodes)
	}
	// haproxy_stats is still found on lb-b; nothing is missing.
	if rep.Secrets["haproxy_stats"] != secrets["haproxy_stats"] || len(rep.Missing) != 0 {
		t.Fatalf("missing %v", rep.Missing)
	}
	keys := []string{}
	for _, d := range rep.DCS {
		keys = append(keys, d.Name+"="+d.Live)
	}
	if strings.Join(keys, ",") != "custom_setting=on,work_mem=64MB" {
		t.Fatalf("dcs: %v (%s)", keys, rep.DCSError)
	}
	warned := false
	for _, w := range rep.Warnings {
		if strings.Contains(w, "older version 6") {
			warned = true
		}
	}
	if !warned {
		t.Fatalf("warnings: %v", rep.Warnings)
	}

	// Both LB nodes drifted: the stats password cannot be recovered.
	nodes["10.10.0.22"].files["/app/haproxy/config/haproxy.cfg"] = []byte("edited")
	rep, err = Run(context.Background(), Options{Seeds: []string{"10.10.0.12"}, Dial: dialer(nodes)})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(rep.Missing, ",") != "haproxy_stats" {
		t.Fatalf("missing: %v", rep.Missing)
	}
}

func TestChoose(t *testing.T) {
	a := Candidate{Node: "a", Cluster: "main", Version: 3, SHA256: "x"}
	b := Candidate{Node: "b", Cluster: "main", Version: 3, SHA256: "y"}
	o := Candidate{Node: "c", Cluster: "other", Version: 9, SHA256: "z"}
	if _, err := choose(nil, "", ""); err == nil {
		t.Fatal("no candidates")
	}
	if _, err := choose([]Candidate{a, o}, "", ""); err == nil || !strings.Contains(err.Error(), "-cluster") {
		t.Fatalf("several clusters: %v", err)
	}
	if _, err := choose([]Candidate{a, b}, "main", ""); err == nil || !strings.Contains(err.Error(), "-from") {
		t.Fatalf("same version, different spec: %v", err)
	}
	if c, err := choose([]Candidate{a, b}, "main", "b"); err != nil || c.Node != "b" {
		t.Fatalf("from: %v %v", c, err)
	}
	if _, err := choose([]Candidate{a}, "main", "zz"); err == nil {
		t.Fatal("unknown -from")
	}
	a2 := a
	a2.Node, a2.Version = "d", 4
	if c, _ := choose([]Candidate{a, a2, o}, "main", ""); c.Node != "d" {
		t.Fatalf("newest: %v", c)
	}
}
