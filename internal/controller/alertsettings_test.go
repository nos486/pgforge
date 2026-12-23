package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

func TestAlertSettings(t *testing.T) {
	ts := monitoringServer(t, MonitoringURLs{})
	u := ts.URL + "/api/v1/clusters/main/alerts/settings"
	why := map[string]string{"X-PGForge-Reason": "receivers"}

	if resp, _ := req(t, "PUT", u, []byte(`{}`), nil); resp.StatusCode != 400 {
		t.Errorf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "PUT", u, []byte(`{"scrape_interval":"1h"}`), why); resp.StatusCode != 400 {
		t.Errorf("unknown field: %d", resp.StatusCode)
	}
	if resp, m := req(t, "PUT", u, []byte(`{"alerts":{"Nope":{"disabled":true}}}`), why); resp.StatusCode != 422 {
		t.Errorf("unknown alert: %d %v", resp.StatusCode, m)
	}
	resp, m := req(t, "PUT", u, []byte(`{"telegram":{"chat_id":-100}}`), why)
	if resp.StatusCode != 400 || !strings.Contains(m["error"].(string), "token") {
		t.Errorf("bot without a token: %d %v", resp.StatusCode, m)
	}
	_, m = req(t, "GET", ts.URL+"/api/v1/clusters/main", nil, nil)
	if m["version"].(float64) != 1 {
		t.Errorf("a refused change was stored: %v", m["version"])
	}

	_, m = req(t, "GET", ts.URL+"/api/v1/clusters/main/alerts/rules", nil, nil)
	if n := len(m["rules"].([]any)); n < 80 {
		t.Errorf("%d rules", n)
	}
	_, m = req(t, "GET", u, nil, nil)
	if m["telegram_token_set"] != false || m["receiver"] != false {
		t.Errorf("%v", m)
	}
	if b, _ := json.Marshal(m); strings.Contains(string(b), `_password":`) || strings.Contains(string(b), `_token":`) {
		t.Errorf("the settings show a secret: %s", b)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/alerts/test", nil, nil); resp.StatusCode != 409 {
		t.Errorf("test alert without a receiver: %d", resp.StatusCode)
	}
}

// recordNode keeps the apply requests it gets.
type recordNode struct {
	okNode
	mu   *sync.Mutex
	name string
	got  *map[string]agent.ApplyRequest
}

func (n recordNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	(*n.got)[n.name] = r
	return nil, nil
}

func TestAlertSettingsApply(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	got := map[string]agent.ApplyRequest{}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = recordNode{mu: &mu, name: sv.Name, got: &got}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	if err := st.AddApply(t.Context(), store.Apply{Job: "j1", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	resp, m := req(t, "PUT", ts.URL+"/api/v1/clusters/main/alerts/settings",
		[]byte(`{"telegram":{"chat_id":-100},"telegram_token":"12:abc","alerts":{"NodeCpuHigh":{"threshold":0.7}}}`), map[string]string{"X-PGForge-Reason": "bot"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, m)
	}
	for i := 0; ; i++ {
		_, j := req(t, "GET", ts.URL+"/api/v1/jobs/"+m["job"].(string), nil, nil)
		if j["running"] == false {
			if j["error"] != nil {
				t.Fatal(j["error"])
			}
			break
		}
		if i > 500 {
			t.Fatal("the job does not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 || got["controller"].Files == nil || got["lb-a"].Files == nil || got["lb-b"].Files == nil {
		t.Fatalf("%d servers were written, want the controller and the two that watch it", len(got))
	}
	for name, r := range got {
		if r.Secrets[spec.SecretTelegramToken] != "12:abc" || len(r.Secrets) != 1 {
			t.Errorf("wrong secrets sent: %d", len(r.Secrets))
		}
		if name != "controller" {
			for _, f := range r.Files {
				if !strings.HasPrefix(f.Path, "/app/pgforge-agent/config/watch.") {
					t.Errorf("%s was written on %s", f.Path, name)
				}
			}
			continue
		}
		rules := false
		for _, f := range r.Files {
			if !strings.HasPrefix(f.Path, "/app/vmalert/") && !strings.HasPrefix(f.Path, "/app/alertmanager/") {
				t.Errorf("%s was written", f.Path)
			}
			rules = rules || strings.Contains(string(f.Content), "> 0.7")
		}
		if !rules {
			t.Error("the new limit is not in the rules")
		}
	}
	applied, _, err := st.LatestApplies(t.Context())
	if err != nil || applied["main"].Version != 2 {
		t.Errorf("version 2 is not marked as applied: %+v %v", applied["main"], err)
	}
}

// watchNode is a server that reports a dead controller.
type watchNode struct {
	okNode
	name string
}

func (n watchNode) TestWatch(context.Context) ([]agent.WatchDelivery, error) {
	if n.name == "lb-b" {
		return nil, errors.New("does not answer")
	}
	return []agent.WatchDelivery{{Channel: "webhook"}, {Channel: "mail", Error: "refused"}}, nil
}

func TestAlertTestAsksTheWatchers(t *testing.T) {
	b, _ := os.ReadFile("../../examples/standard.yaml")
	c, _, err := parseSpec(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	s := &Server{Store: st, Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = watchNode{name: sv.Name}
		}
		return &orchestrator.Conn{Nodes: nodes}, nil
	}}
	got := s.testWatchers(t.Context(), c)
	want := []watcherTest{{"lb-a", "webhook", ""}, {"lb-a", "mail", "refused"}, {"lb-b", "", "does not answer"}}
	if !slices.Equal(got, want) {
		t.Errorf("%v", got)
	}
}
