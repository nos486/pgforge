package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

func TestSharedAddress(t *testing.T) {
	ts, s, _, _ := registryServer(t) // stores main
	b, _ := os.ReadFile("../../examples/standard.yaml")
	for i, name := range []string{"second", "third"} {
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/"+name, []byte(ownServers(string(b), name, i+1)), map[string]string{"If-Match": "0", "X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
			t.Fatalf("%s: %d %v", name, resp.StatusCode, out)
		}
	}
	s.Connect = func(*spec.Cluster) (*orchestrator.Conn, error) { return nil, errors.New("down") } // does not hold up a route
	reason := map[string]string{"X-PGForge-Reason": "test"}
	put := func(cluster, body string) (int, map[string]any) {
		resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/"+cluster+"/entry", []byte(body), reason)
		return resp.StatusCode, out
	}
	load := func(name string) *spec.Cluster {
		c, err := s.loadSpec(context.Background(), name)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	if _, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/entry", nil, nil); out["entry"].(map[string]any)["enabled"] != nil || len(out["clusters"].([]any)) != 2 {
		t.Errorf("off by default: %v", out)
	}
	for body, want := range map[string]int{
		`{"enabled":true,"routes":[{"database":"orders","cluster":"nope"}]}`:                                  400,
		`{"enabled":true,"routes":[{"database":"orders","cluster":"main"}]}`:                                  422,
		`{"enabled":true,"routes":[{"database":"postgres","cluster":"second"}]}`:                              422,
		`{"enabled":true,"port":5432,"routes":[]}`:                                                            422,
		`{"enabled":true,"routes":[{"database":"a","cluster":"second"},{"database":"a","cluster":"second"}]}`: 422,
		"{\"enabled\":true,\"routes\":[{\"database\":\"a = host=x\\nb\",\"cluster\":\"second\"}]}":            422,
	} {
		if code, out := put("main", body); code != want {
			t.Errorf("%s: %d %v", body, code, out)
		}
	}
	if load("second").Network.EntrySources != nil {
		t.Fatal("a refused change was stored")
	}

	code, out := put("main", `{"enabled":true,"routes":[{"database":"orders","cluster":"second"},{"database":"shop","cluster":"third"}]}`)
	if code != 200 || fmt.Sprint(out["apply"]) != "[second third main]" {
		t.Fatalf("%d %v", code, out)
	}
	main, second := load("main"), load("second")
	if r := main.Entry.Routes[0]; r.Host != second.Network.VIP || r.Port != 5432 || main.Entry.Port != 5435 || !agrees(main, second) {
		t.Errorf("%+v %v", main.Entry, second.Network.EntrySources)
	}
	// One shared address per group of clusters.
	if code, _ := put("second", `{"enabled":true,"routes":[]}`); code != 422 {
		t.Errorf("a target got its own shared address: %d", code)
	}

	// Apply makes the roles; where the shared address left, it closes them.
	dbs, pg, open := map[string]*fakeDB{}, &livePG{dcs: map[string]string{}}, make(chan struct{})
	close(open)
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		if dbs[c.Name] == nil {
			dbs[c.Name] = &fakeDB{}
		}
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = objNode{liveNode{okNode{open}, pg}, dbs[c.Name]}
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
	}
	sync := func() {
		if err := s.syncEntry(context.Background(), load("main"), func(orchestrator.Event) {}); err != nil {
			t.Fatal(err)
		}
	}
	last := func(name string) agent.ObjectOp {
		if dbs[name] == nil || len(dbs[name].ops) == 0 {
			t.Fatalf("nothing ran on %s", name)
		}
		return dbs[name].ops[len(dbs[name].ops)-1]
	}
	sync()
	for _, n := range []string{"main", "second", "third"} {
		if op := last(n); op.Op != "entry_role" || op.Name != spec.EntryRole(n) || !strings.HasPrefix(op.Password, "SCRAM-SHA-256$") {
			t.Errorf("%s: %+v", n, op)
		}
	}
	if code, out := put("main", `{"enabled":true,"routes":[{"database":"orders","cluster":"second"}]}`); code != 200 || fmt.Sprint(out["apply"]) != "[main third]" {
		t.Fatalf("%d %v", code, out)
	}
	sync()
	if op := last("third"); op.Password != "" || load("third").Network.EntrySources != nil {
		t.Errorf("third stays open: %+v", op)
	}
	if sec, _ := s.Store.Secrets(context.Background(), "main"); sec[spec.EntrySecret("third")] != "" || sec[spec.EntrySecret("second")] == "" {
		t.Error("the stored passwords do not follow the routes")
	}
	// A spec alone cannot make a role on a cluster that does not agree.
	x := load("main")
	x.Entry.Routes = append(x.Entry.Routes, resolveRoute("shop", load("third")))
	_ = s.Store.PutSecret(context.Background(), "main", spec.EntrySecret("third"), "pw")
	if err := s.syncEntry(context.Background(), x, func(orchestrator.Event) {}); err == nil {
		t.Error("a role was made on a cluster that does not accept the shared address")
	}
	if code, _ := put("main", `{"enabled":false}`); code != 200 {
		t.Fatal(code)
	}
	sync()
	if b, _ := json.Marshal(load("main").Entry); string(b) != "{}" || last("main").Password != "" || last("second").Password != "" {
		t.Errorf("after turning it off: %s", b)
	}
}
