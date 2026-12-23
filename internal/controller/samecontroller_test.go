package controller

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Two clusters of one controller: its firewall lets the servers of both in.
func TestControllerFirewallCoversItsOtherClusters(t *testing.T) {
	ts, s, _, _ := registryServer(t)
	b, _ := os.ReadFile("../../examples/standard.yaml")
	text := ownServers(string(b), "second", 1)
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/second", []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	render.SameController = s.SameController
	defer func() { render.SameController = nil }()
	c, _, err := parseSpec(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	for _, sv := range c.Servers {
		files, err := render.Server(c, sv)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if f.Path == render.NftablesPath && strings.Contains(string(f.Content), "10.10.0.111") != sv.Has(spec.RoleController) {
				t.Errorf("%s: only the controller serves the other cluster\n%s", sv.Name, f.Content)
			}
		}
	}

	// A setup opens it before the new servers pull from the registry.
	n := &firewallNode{okNode: okNode{make(chan struct{})}}
	conn := &orchestrator.Conn{Nodes: map[string]orchestrator.Node{c.With(spec.RoleController)[0].Name: n}}
	if err := s.openShared(context.Background(), c, conn, orchestrator.Options{}, func(orchestrator.Event) {}); err != nil {
		t.Fatal(err)
	}
	if !n.confirmed || len(n.files) == 0 || !strings.Contains(string(n.files[0].Content), "10.10.0.111") {
		t.Fatalf("confirmed %v, wrote %d files", n.confirmed, len(n.files))
	}
	for _, f := range n.files {
		if f.Path != render.NftablesPath && f.Path != render.FirewalldPath {
			t.Errorf("wrote %s", f.Path)
		}
	}
}

type firewallNode struct {
	okNode
	files     []agent.FileSpec
	confirmed bool
}

func (n *firewallNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.files = r.Files
	return nil, nil
}

func (n *firewallNode) ConfirmFirewall(context.Context) error { n.confirmed = true; return nil }

// The controller's server is set up for what its other clusters run: admin
// networks one of them saved and never rolled out are not loaded by the
// rollout of another, and what a removed cluster took along is asked for
// with the browser check (regression review, SF3).
func TestSharedControllerGoesByWhatRuns(t *testing.T) {
	ts, s, _, _ := registryServer(t) // stores main
	ctx := context.Background()
	b, _ := os.ReadFile("../../examples/standard.yaml")
	put := func(text, ver string) {
		t.Helper()
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/second", []byte(text), map[string]string{"If-Match": ver, "X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
			t.Fatalf("put: %d %v", resp.StatusCode, out)
		}
	}
	const own, saved = "admin_nets: [10.20.0.0/24]", "admin_nets: [10.20.0.0/24, 198.51.100.0/24]"
	second := ownServers(string(b), "second", 1)
	if !strings.Contains(second, own) {
		t.Fatal("the example has other admin networks")
	}
	put(strings.Replace(second, own, "admin_nets: [10.20.0.0/24, 192.0.2.0/24]", 1), "0")
	main, _, _, err := s.storedCluster(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	nets := func() []string {
		t.Helper()
		others, err := s.SameController(main)
		if err != nil || len(others) != 1 {
			t.Fatalf("%v %v", others, err)
		}
		return others[0].Network.AdminNets
	}
	// A cluster that never ran has only its stored version.
	if got := nets(); !slices.Contains(got, "192.0.2.0/24") {
		t.Fatalf("never rolled out: %v", got)
	}
	if err := s.Store.AddApply(ctx, store.Apply{Job: "j1", Cluster: "second", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	put(strings.Replace(second, own, saved, 1), "1")
	if got := nets(); slices.Contains(got, "198.51.100.0/24") || !slices.Contains(got, "192.0.2.0/24") {
		t.Fatalf("saved and never rolled out networks reach the shared server: %v", got)
	}

	// What only the cluster that goes brings.
	other, _, _, _ := s.storedCluster(ctx, "second")
	if lost := adminNetsLost(other, []*spec.Cluster{main}); !slices.Equal(lost, []string{"198.51.100.0/24"}) {
		t.Fatalf("lost %v", lost)
	}
	if adminNetsLost(other, nil) != nil {
		t.Fatal("no cluster stays: nothing rolls a smaller firewall out")
	}

	// After a removal the next rollout asks the browser although the
	// cluster's own networks did not change, once.
	s.OperatorCheck = true
	if err := s.Store.AddApply(ctx, store.Apply{Job: "j2", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	asked := 0
	check := func(context.Context, spec.Server) error { asked++; return nil }
	if s.operatorConfirmOf(ctx, "main", main, check) != nil {
		t.Fatal("a browser check with nothing changed")
	}
	if err := s.Store.PutSetting(ctx, shrunkSetting(main), "198.51.100.0/24", "test"); err != nil {
		t.Fatal(err)
	}
	hook := s.operatorConfirmOf(ctx, "main", main, check)
	if hook == nil {
		t.Fatal("no browser check after a removed cluster took admin networks along")
	}
	if err := hook(ctx, main.With(spec.RoleDB)[0]); err != nil || s.operatorConfirmOf(ctx, "main", main, check) == nil {
		t.Fatal("a database server settled the controller's firewall")
	}
	if err := hook(ctx, main.With(spec.RoleController)[0]); err != nil || asked != 2 {
		t.Fatalf("%v, asked %d", err, asked)
	}
	if s.operatorConfirmOf(ctx, "main", main, check) != nil {
		t.Fatal("the check stays after the browser got through")
	}
}
